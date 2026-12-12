//! llm-proxy-engine: the one request engine the server, the embedded router,
//! the SDK and the bindings all share. It runs the full pipeline — admission,
//! routing, credential selection, guards, cache, the upstream attempt, and
//! settlement — with no HTTP layer: it takes
//! [`core`](llm_proxy_protocol::core) types in and returns a
//! [`CoreResponse`](llm_proxy_protocol::core::CoreResponse) or a stream of
//! [`CoreEvent`](llm_proxy_protocol::core::CoreEvent)s out.
//!
//! Pipeline slots, in order (plan 03):
//!
//! 1. Authenticate the caller — the HTTP layer's job; the engine records the
//!    identity it is given.
//! 2. Apply caller limits and key allowlists — the per-key allowlists are
//!    [`Admission::authorize`], asked as soon as slot 3 names the first
//!    member and before slots 4 and 5; the per-IP rate limit is server
//!    middleware, and per-key windows and budgets are reserved at slot 6.
//! 3. Resolve the route — [`Router`].
//! 4. Claim the idempotency key — [`IdempotencyStore`] (opt-in; 409 only
//!    while the first request runs, replay after).
//! 5. Look up the cache, then join or lead per-caller single-flight —
//!    [`Cache`], [`SingleFlight`], [`StreamShares`].
//! 6. Reserve budget — [`Admission`].
//! 7. Pre-call guards — [`Guard`]. Numbered where plan 03 put them, run
//!    before step 3: in order, each guard inspects the request and then
//!    rewrites it, so a refusal wins over a replay, a cache hit or a
//!    single-flight join. A refusal then reserves at step 6 and settles as
//!    failed, so it counts toward the caller's windows; a reservation refused
//!    there is the answer instead.
//! 8. Apply request mutations in their fixed phases — adapter encode
//!    (same-format passthrough or the cross-format field policy).
//! 9. The attempt loop — pick credential ([`CredentialSource`]), encode, send
//!    via the transport, retry or fail over (later plan).
//! 10. Hold the stream until it can be committed — the first-byte window of
//!     [`Engine::execute_stream`].
//! 11. Streaming and post-call guards — [`Guard`].
//! 12. Encode for the client — the server's codec layer.
//! 13. Settle budget, write usage rows, store cache results — [`Admission`]
//!     settlement, [`UsageSink`], [`Cache`].

#![deny(missing_docs)]

// The crate's one public surface is the root: each module below is private
// and re-exports its complete public API here, so every public item is
// reachable through exactly one path. `lifecycle`, `preflight` and `probe`
// stay public modules with no re-export.
mod admission;
mod admission_backend;
mod cache;
mod catalog;
mod classification;
mod error;
mod error_policy;
mod headers;
mod health;
pub mod lifecycle;
mod ordering;
pub mod preflight;
pub mod probe;
mod traits;
mod types;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use llm_proxy_adapters::{ProviderAdapterRegistry, ProviderAdapterTarget};
use llm_proxy_core::{
    AppConfig, Counter, MAX_PROVIDER_NAME_LEN, Metrics, ProviderRegistry, is_valid_provider_name,
};
use llm_proxy_storage::EventBus;
use llm_proxy_transport::{DiscoveryClient, ProxyClient};

pub use admission::{
    CallerUsage, KeyPolicy, PolicyAdmission, WindowRule, seed_windows, window_starts,
};
pub use admission_backend::{
    AdmissionBackend, LeaseId, LimitWindow, MemoryAdmissionBackend, MicroUsd, ReservationDemand,
    Settlement, WindowBucket, WindowDemand, WindowLoad, WindowUsage, from_micro_usd, to_micro_usd,
};
pub use cache::{
    DEFAULT_MAX_SHARED_STREAM_BYTES, IdempotencyClaim, IdempotencyStore, MemoryCache, SingleFlight,
    StoredOutcome, StreamShares,
};
pub use catalog::{ModelCatalogService, write_catalog_atomic};
pub use classification::{
    ErrorClass, MAX_ADVERTISED_RETRY_AFTER_SECS, classify, next_wait, parse_duration_suffix,
    parse_retry_after, rate_limit_reset, rate_limit_reset_at,
};
pub use error::{
    AuthOwner, EngineError, fully_sanitize_upstream_error, map_provider_error, map_upstream_status,
    retry_after_from_headers, sanitize_upstream_error_body,
};
pub use error_policy::{STATUS_POLICY, StatusCodePolicy, policy_for, should_retry};
pub use headers::select_forwarded_headers;
pub use health::{
    Affinity, AffinityPin, AffinityTable, CooldownReason, CooldownStore, Cooldowns, RestingCooldown,
};
pub use traits::{
    Admission, AdmissionClaim, AdmissionOutcome, AdmissionTicket, AllowAllAdmission, Cache,
    CacheEntry, CacheKey, ConfigCredentialSource, ConfigSource, CredentialFeedback, CredentialPick,
    CredentialQuery, CredentialSource, EventBusSink, Guard, GuardDecision, InboundHeaders, NoCache,
    RegistryRouter, ResolvedTarget, RoutePlan, RouteQuery, Router, StaticConfigSource, StreamId,
    SwappingConfigSource, UnsettledLeaseGuard, UsageSink,
};
pub use types::{ClientDialect, EngineRequest, EngineResponse, EngineStream, InboundRequest};

/// Validates a provider name from the URL path against the same canonical
/// form config load enforces ([`llm_proxy_core::is_valid_provider_name`]).
///
/// # Errors
///
/// [`EngineError::InvalidProviderName`] when the name is empty, too long, or
/// contains characters outside `[a-z0-9_-]`.
pub fn validate_provider_name(name: &str) -> Result<(), EngineError> {
    if name.is_empty() {
        return Err(EngineError::InvalidProviderName(
            "provider name is empty".to_owned(),
        ));
    }
    if name.len() > MAX_PROVIDER_NAME_LEN {
        return Err(EngineError::InvalidProviderName(format!(
            "provider name exceeds maximum length of {MAX_PROVIDER_NAME_LEN} characters"
        )));
    }
    if !is_valid_provider_name(name) {
        return Err(EngineError::InvalidProviderName(format!(
            "provider name \"{name}\" contains invalid characters; \
             only lowercase ASCII letters, digits, hyphens, and underscores are allowed"
        )));
    }
    Ok(())
}

/// Shared, immutable engine state.
pub(crate) struct EngineInner {
    pub(crate) config: Arc<dyn ConfigSource>,
    pub(crate) providers: Arc<ProviderRegistry>,
    pub(crate) adapters: Arc<ProviderAdapterRegistry>,
    pub(crate) transport: TransportTable,
    pub(crate) router: Arc<dyn Router>,
    pub(crate) admission: Arc<dyn Admission>,
    pub(crate) cache: Arc<dyn Cache>,
    pub(crate) guards: Vec<Arc<dyn Guard>>,
    pub(crate) credentials: Arc<dyn CredentialSource>,
    pub(crate) usage: Arc<dyn UsageSink>,
    pub(crate) catalogs: Arc<ModelCatalogService>,
    pub(crate) metrics: Arc<Metrics>,
    /// Passive upstream health (plan 04 steps 3, 9): provider and
    /// credential cooldowns keyed to real reset times. Behind the
    /// [`Cooldowns`] trait since plan 09, so a replica deployment can hold
    /// one cooldown view across instances.
    pub(crate) health: Arc<dyn Cooldowns>,
    /// Sticky-session pins (plan 04 step 10), behind the [`Affinity`] trait
    /// so an engine rebuilt at a reload, or a replica deployment, keeps the
    /// pins the last engine made.
    pub(crate) affinity: Arc<dyn Affinity>,
    /// The turn and running weights of pools routed `rotate` or `weighted`,
    /// and the first-event samples of those routed `fastest` (plan 04 step
    /// 4).
    pub(crate) ordering: ordering::OrderingState,
    /// The token counter behind the input estimate admission and preflight
    /// share (plan 05 steps 4 and 8).
    pub(crate) counter: Counter,
    /// Per-caller single-flight for non-streaming requests (plan 06 step 2).
    pub(crate) singleflight: Arc<SingleFlight>,
    /// Per-caller single-flight for streaming requests (plan 06 step 2).
    pub(crate) stream_shares: Arc<StreamShares>,
    /// The opt-in `Idempotency-Key` store (plan 06 step 3); `None` when the
    /// feature is off, in which case the header is ignored.
    pub(crate) idempotency: Option<Arc<IdempotencyStore>>,
    /// The per-share byte cap the stream-share registry records under
    /// (see EngineBuilder::max_shared_stream_bytes).
    pub(crate) max_shared_stream_bytes: usize,
    /// Assigns [`StreamId`]s to committed stream attempts (slot 11): one
    /// counter per engine, so ids are unique across every stream this
    /// engine serves.
    pub(crate) stream_ids: AtomicU64,
}

impl std::fmt::Debug for EngineInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EngineInner")
            .field("config", &self.config)
            .field("providers", &self.providers)
            .field("adapters", &self.adapters)
            .field("transport", &self.transport)
            .field("router", &self.router)
            .field("admission", &self.admission)
            .field("cache", &self.cache)
            .field("guards", &self.guards.len())
            .field("credentials", &self.credentials)
            .field("usage", &self.usage)
            .field("metrics", &self.metrics)
            .field("health", &self.health)
            .field("affinity", &self.affinity)
            .field("ordering", &self.ordering)
            .field("counter", &self.counter)
            .field("singleflight", &self.singleflight)
            .field("stream_shares", &self.stream_shares)
            .field("idempotency", &self.idempotency)
            .field("max_shared_stream_bytes", &self.max_shared_stream_bytes)
            .field("stream_ids", &self.stream_ids)
            .finish()
    }
}

/// The transport clients the engine sends with: one shared client plus the
/// per-provider egress-proxy overrides wired from config.
#[derive(Debug, Clone)]
pub struct TransportTable {
    shared: Arc<ProxyClient>,
    egress: Arc<HashMap<String, Arc<ProxyClient>>>,
}

impl TransportTable {
    /// Everyone on one client.
    #[must_use]
    pub fn new(shared: Arc<ProxyClient>) -> Self {
        Self {
            shared,
            egress: Arc::new(HashMap::new()),
        }
    }

    /// Per-provider egress overrides.
    #[must_use]
    pub fn with_egress(mut self, egress: HashMap<String, Arc<ProxyClient>>) -> Self {
        self.egress = Arc::new(egress);
        self
    }

    /// The client for an upstream request to `provider`: its wired
    /// `[provider.egress]` client, or the shared client otherwise.
    pub fn client_for(&self, provider: &str) -> &ProxyClient {
        if let Some(client) = self.egress.get(provider) {
            return client;
        }
        &self.shared
    }

    /// The per-provider egress overrides as an owned `Arc` (plan 07 step
    /// 11): a hot reload reads the previous engine's map to reuse unchanged
    /// providers' clients instead of rebuilding their pools.
    #[must_use]
    pub fn egress_clients(&self) -> Arc<HashMap<String, Arc<ProxyClient>>> {
        Arc::clone(&self.egress)
    }
}

/// The request engine. Clone is cheap (`Arc`-shared); build one with
/// [`EngineBuilder`] and share it across handlers, tasks or embedders.
#[derive(Debug, Clone)]
pub struct Engine {
    inner: Arc<EngineInner>,
}

impl Engine {
    /// Run one non-streaming request end to end.
    ///
    /// # Errors
    ///
    /// [`EngineError`] when any stage fails; usage rows are written for every
    /// failure.
    pub async fn execute(&self, request: EngineRequest) -> Result<EngineResponse, EngineError> {
        lifecycle::execute(Arc::clone(&self.inner), request).await
    }

    /// Run one streaming request. Resolves when the first events are decoded
    /// (the pre-commit window) so the caller can still return an HTTP error;
    /// afterwards the returned [`EngineStream`] carries the events.
    ///
    /// # Errors
    ///
    /// [`EngineError`] for any failure before the first byte is committed.
    pub async fn execute_stream(
        &self,
        request: EngineRequest,
    ) -> Result<EngineStream, EngineError> {
        lifecycle::execute_stream(Arc::clone(&self.inner), request).await
    }

    /// The provider registry backing the default router.
    #[must_use]
    pub fn providers(&self) -> &ProviderRegistry {
        &self.inner.providers
    }

    /// The provider registry as an owned `Arc` (plan 07 step 11): handlers
    /// that read the live provider set per request follow the current engine
    /// after a hot reload swaps it.
    #[must_use]
    pub fn provider_registry(&self) -> Arc<ProviderRegistry> {
        Arc::clone(&self.inner.providers)
    }

    /// The provider adapter registry (the open provider set).
    #[must_use]
    pub fn adapters(&self) -> &ProviderAdapterRegistry {
        &self.inner.adapters
    }

    /// The transport clients this engine sends with: handlers that egress
    /// outside the chat lifecycle (the non-chat endpoint families, plan 09
    /// step 7) pick a provider's client here, so `[provider.egress]`
    /// governs every surface and follows hot reloads with the engine.
    #[must_use]
    pub fn transport(&self) -> &TransportTable {
        &self.inner.transport
    }

    /// The model catalog service (discovery cache and enforcement).
    #[must_use]
    pub fn catalogs(&self) -> &ModelCatalogService {
        &self.inner.catalogs
    }

    /// Runtime metrics.
    #[must_use]
    pub fn metrics(&self) -> &Metrics {
        &self.inner.metrics
    }

    /// The usage sink (default: an [`EventBusSink`] over the configured
    /// event bus).
    #[must_use]
    pub fn usage_sink(&self) -> &Arc<dyn UsageSink> {
        &self.inner.usage
    }

    /// The admission step this engine reserves through, shared with
    /// sidecar surfaces (the MCP gateway, plan 09 step 6) so one budget
    /// bounds every surface.
    #[must_use]
    pub fn shared_admission(&self) -> Arc<dyn Admission> {
        Arc::clone(&self.inner.admission)
    }

    /// The configuration snapshot source.
    #[must_use]
    pub fn config_source(&self) -> &Arc<dyn ConfigSource> {
        &self.inner.config
    }
}

/// Builds an [`Engine`] from code: providers, adapters (built-in plus any
/// registered customs), transport, and the extension traits. The TOML
/// [`AppConfig`] is one [`ConfigSource`] (see [`StaticConfigSource`]); an
/// embedder may supply its own.
#[derive(Debug)]
pub struct EngineBuilder {
    config: Arc<dyn ConfigSource>,
    providers: Arc<ProviderRegistry>,
    adapters: Arc<ProviderAdapterRegistry>,
    shared_client: Option<Arc<ProxyClient>>,
    egress: HashMap<String, Arc<ProxyClient>>,
    router: Option<Arc<dyn Router>>,
    admission: Option<Arc<dyn Admission>>,
    cache: Option<Arc<dyn Cache>>,
    guards: Vec<Arc<dyn Guard>>,
    credentials: Option<Arc<dyn CredentialSource>>,
    usage: Option<Arc<dyn UsageSink>>,
    catalogs: Option<Arc<ModelCatalogService>>,
    metrics: Option<Arc<Metrics>>,
    counter: Option<Counter>,
    cooldowns: Option<Arc<dyn Cooldowns>>,
    affinity: Option<Arc<dyn Affinity>>,
    max_shared_stream_bytes: Option<usize>,
}

impl EngineBuilder {
    /// Start from a configuration snapshot, an empty provider registry, the
    /// built-in adapters and a shared transport client built from the
    /// snapshot's `[server.upstream_timeouts]` in [`Self::build`].
    #[must_use]
    pub fn new(config: AppConfig) -> Self {
        Self {
            config: Arc::new(StaticConfigSource::new(Arc::new(config))),
            providers: Arc::new(ProviderRegistry::empty()),
            adapters: Arc::new(ProviderAdapterRegistry::builtin()),
            shared_client: None,
            egress: HashMap::new(),
            router: None,
            admission: None,
            cache: None,
            guards: Vec::new(),
            credentials: None,
            usage: None,
            catalogs: None,
            metrics: None,
            counter: None,
            cooldowns: None,
            affinity: None,
            max_shared_stream_bytes: None,
        }
    }

    /// Start from explicit parts.
    #[must_use]
    pub fn from_parts(
        config: Arc<dyn ConfigSource>,
        providers: Arc<ProviderRegistry>,
        adapters: Arc<ProviderAdapterRegistry>,
        shared_client: Arc<ProxyClient>,
    ) -> Self {
        Self {
            config,
            providers,
            adapters,
            shared_client: Some(shared_client),
            egress: HashMap::new(),
            router: None,
            admission: None,
            cache: None,
            guards: Vec::new(),
            credentials: None,
            usage: None,
            catalogs: None,
            metrics: None,
            counter: None,
            cooldowns: None,
            affinity: None,
            max_shared_stream_bytes: None,
        }
    }

    /// Replace the provider registry.
    #[must_use]
    pub fn providers(mut self, providers: Arc<ProviderRegistry>) -> Self {
        self.providers = providers;
        self
    }

    /// Replace the adapter registry (e.g. one with custom protocols
    /// registered).
    #[must_use]
    pub fn adapters(mut self, adapters: Arc<ProviderAdapterRegistry>) -> Self {
        self.adapters = adapters;
        self
    }

    /// Register a custom provider adapter; the provider set is open.
    ///
    /// # Errors
    ///
    /// [`llm_proxy_adapters::RegistrationError`] when the protocol name is
    /// already taken.
    pub fn register_adapter(
        mut self,
        adapter: Arc<dyn llm_proxy_adapters::ProviderAdapter>,
    ) -> Result<Self, llm_proxy_adapters::RegistrationError> {
        let mut registry = (*self.adapters).clone();
        registry.register(adapter)?;
        self.adapters = Arc::new(registry);
        Ok(self)
    }

    /// Wire the per-provider egress clients.
    #[must_use]
    pub fn egress_clients(mut self, egress: HashMap<String, Arc<ProxyClient>>) -> Self {
        self.egress = egress;
        self
    }

    /// Replace the router (default: [`RegistryRouter`]).
    #[must_use]
    pub fn router(mut self, router: Arc<dyn Router>) -> Self {
        self.router = Some(router);
        self
    }

    /// Replace the admission step (default: [`AllowAllAdmission`]).
    #[must_use]
    pub fn admission(mut self, admission: Arc<dyn Admission>) -> Self {
        self.admission = Some(admission);
        self
    }

    /// Replace the cache (default: [`NoCache`]).
    #[must_use]
    pub fn cache(mut self, cache: Arc<dyn Cache>) -> Self {
        self.cache = Some(cache);
        self
    }

    /// Add a guard (default: none).
    #[must_use]
    pub fn guard(mut self, guard: Arc<dyn Guard>) -> Self {
        self.guards.push(guard);
        self
    }

    /// Replace the credential source (default:
    /// [`ConfigCredentialSource`]).
    #[must_use]
    pub fn credentials(mut self, credentials: Arc<dyn CredentialSource>) -> Self {
        self.credentials = Some(credentials);
        self
    }

    /// Send usage rows to this event bus (default: [`NoopBus`]).
    #[must_use]
    pub fn event_bus(mut self, bus: Arc<dyn EventBus>) -> Self {
        self.usage = Some(Arc::new(EventBusSink::new(bus)));
        self
    }

    /// Replace the usage sink (default: an [`EventBusSink`] over
    /// [`NoopBus`]). The last setter wins: installing a sink after
    /// [`Self::event_bus`] replaces the bus-backed sink.
    #[must_use]
    pub fn usage_sink(mut self, sink: Arc<dyn UsageSink>) -> Self {
        self.usage = Some(sink);
        self
    }

    /// Provide the model catalog service (default: no cache dir).
    #[must_use]
    pub fn catalogs(mut self, catalogs: Arc<ModelCatalogService>) -> Self {
        self.catalogs = Some(catalogs);
        self
    }

    /// Provide the metrics registry (default: fresh).
    #[must_use]
    pub fn metrics(mut self, metrics: Arc<Metrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Provide the token counter the input estimate uses (default: a fresh
    /// [`Counter`]; sharing the server's keeps one BPE cache).
    #[must_use]
    pub fn counter(mut self, counter: Counter) -> Self {
        self.counter = Some(counter);
        self
    }

    /// Provide the cooldown view (plan 09 step 1): the local
    /// [`CooldownStore`] by default, or a shared-store backend from an
    /// optional replica crate, so every replica sees the same member
    /// cooldowns.
    #[must_use]
    pub fn cooldowns(mut self, cooldowns: Arc<dyn Cooldowns>) -> Self {
        self.cooldowns = Some(cooldowns);
        self
    }

    /// Provide the pin store (plan 04 step 10): the local
    /// [`AffinityTable`] by default, or one shared store, so pins made by
    /// the engine a reload replaces, or by another replica, still hold.
    #[must_use]
    pub fn affinity(mut self, affinity: Arc<dyn Affinity>) -> Self {
        self.affinity = Some(affinity);
        self
    }

    /// Cap what one stream share records, in conservatively estimated
    /// event bytes (default: DEFAULT_MAX_SHARED_STREAM_BYTES, 8 MiB).
    /// Past the cap a share stops recording and is marked exhausted: a
    /// late joiner runs its own request instead of replaying it, while
    /// a joiner that already joined keeps the events recorded up to
    /// the leader's terminal. The leader's own stream is unaffected.
    /// A zero cap disables stream sharing entirely: no share is taken
    /// or joined and every request runs its own upstream call.
    #[must_use]
    pub fn max_shared_stream_bytes(mut self, bytes: usize) -> Self {
        self.max_shared_stream_bytes = Some(bytes);
        self
    }

    /// Assemble the engine.
    ///
    /// # Errors
    ///
    /// [`EngineError::Internal`] when a configured provider names a protocol
    /// no registered adapter serves, or when the transport client cannot be
    /// built. The [`ConfigSource`]'s own error when the configuration
    /// snapshot cannot be loaded, whether for the transport client's
    /// timeouts or for the idempotency store.
    pub fn build(self) -> Result<Engine, EngineError> {
        let shared_client = match self.shared_client {
            Some(client) => client,
            None => {
                let config = self.config.load()?;
                Arc::new(
                    ProxyClient::try_with_timeouts(&config.server.upstream_timeouts)
                        .map_err(|error| EngineError::Internal(error.to_string()))?,
                )
            }
        };
        let catalogs = match self.catalogs {
            Some(catalogs) => catalogs,
            None => Arc::new(ModelCatalogService::new(
                None,
                DiscoveryClient::try_new()
                    .map_err(|error| EngineError::Internal(error.to_string()))?,
            )),
        };
        let known_protocols = self.adapters.protocol_names();
        self.providers
            .validate_protocols(known_protocols.iter().map(String::as_str))
            .map_err(|error| EngineError::Internal(error.to_string()))?;
        let usage: Arc<dyn UsageSink> = self.usage.unwrap_or_else(|| {
            Arc::new(EventBusSink::new(
                Arc::new(llm_proxy_storage::NoopBus) as Arc<dyn EventBus>
            ))
        });
        let health = self
            .cooldowns
            .unwrap_or_else(|| Arc::new(CooldownStore::new()));
        let affinity = self
            .affinity
            .unwrap_or_else(|| Arc::new(AffinityTable::default()));
        let config = self.config.load()?;
        let idempotency = config.server.idempotency.enabled.then(|| {
            Arc::new(IdempotencyStore::new(
                config.server.idempotency.ttl,
                config.server.idempotency.max_entries,
            ))
        });
        let router: Arc<dyn Router> = match self.router {
            Some(router) => router,
            None => Arc::new(
                RegistryRouter::new(Arc::clone(&self.providers), Arc::clone(&catalogs))
                    .with_affinity(Arc::clone(&affinity)),
            ),
        };
        let max_shared_stream_bytes = self
            .max_shared_stream_bytes
            .unwrap_or(DEFAULT_MAX_SHARED_STREAM_BYTES);
        let inner = EngineInner {
            config: self.config,
            providers: self.providers,
            adapters: self.adapters,
            transport: TransportTable::new(shared_client).with_egress(self.egress),
            router,
            admission: self
                .admission
                .unwrap_or_else(|| Arc::new(AllowAllAdmission)),
            cache: self.cache.unwrap_or_else(|| Arc::new(NoCache)),
            guards: self.guards,
            credentials: self
                .credentials
                .unwrap_or_else(|| Arc::new(ConfigCredentialSource::new())),
            usage,
            catalogs,
            metrics: self.metrics.unwrap_or_else(|| Arc::new(Metrics::new())),
            health,
            affinity,
            ordering: ordering::OrderingState::default(),
            counter: self.counter.unwrap_or_default(),
            singleflight: Arc::new(SingleFlight::new()),
            stream_shares: Arc::new(StreamShares::with_max_shared_stream_bytes(
                max_shared_stream_bytes,
            )),
            idempotency,
            max_shared_stream_bytes,
            stream_ids: AtomicU64::new(0),
        };
        let inner = Arc::new(inner);
        crate::probe::spawn_pool_probes(&inner);
        Ok(Engine { inner })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A config source that always fails: neither in-tree implementor
    /// can, so nothing exercised that `build` fails closed on load.
    #[derive(Debug)]
    struct FailingConfigSource;

    impl ConfigSource for FailingConfigSource {
        fn load(&self) -> Result<Arc<AppConfig>, EngineError> {
            Err(EngineError::Internal("config source exploded".to_owned()))
        }
    }

    #[test]
    fn engine_builder_propagates_a_fallible_config_sources_error() {
        let shared = Arc::new(ProxyClient::try_new().expect("client"));
        let built = EngineBuilder::from_parts(
            Arc::new(FailingConfigSource),
            Arc::new(ProviderRegistry::empty()),
            Arc::new(ProviderAdapterRegistry::builtin()),
            shared,
        )
        .build();
        match built {
            Err(EngineError::Internal(message)) => {
                assert!(
                    message.contains("config source exploded"),
                    "build must propagate the source's own error, got {message}"
                );
            }
            Ok(_) => panic!("a fallible config source must fail the build closed"),
            Err(other) => panic!("the source's error must propagate as-is, got {other:?}"),
        }
    }

    #[test]
    fn transport_table_picks_the_wired_egress_client_only_for_that_provider() {
        let shared = Arc::new(ProxyClient::try_new().expect("client"));
        let egress = Arc::new(
            ProxyClient::try_with_egress_proxy("socks5h://127.0.0.1:1080")
                .expect("egress proxy client builds"),
        );
        let table = TransportTable::new(Arc::clone(&shared)).with_egress(
            std::collections::HashMap::from([("opencode-go".to_owned(), Arc::clone(&egress))]),
        );

        assert!(
            std::ptr::eq(table.client_for("opencode-go"), egress.as_ref()),
            "the provider with egress must use its wired client"
        );
        assert!(
            std::ptr::eq(table.client_for("opencode-zen"), shared.as_ref()),
            "providers without egress must keep the shared client"
        );
    }

    #[test]
    fn provider_names_are_validated_before_routing() {
        validate_provider_name("openai-go").expect("valid name accepted");
        assert!(validate_provider_name("").is_err());
        assert!(validate_provider_name("UPPER").is_err());
        assert!(validate_provider_name("has space").is_err());
        assert!(validate_provider_name(&"x".repeat(129)).is_err());
    }

    #[test]
    fn path_validator_rejects_the_same_unsafe_provider_names_as_config() {
        // The same table the config-side validator is tested against, so the
        // URL path and config load accept exactly the same set of names.
        for name in [
            "a/b", "a\\b", "a.b", "a b", "a\tb", "a\nb", "A", "", "é", "../x",
        ] {
            match validate_provider_name(name) {
                Err(EngineError::InvalidProviderName(_)) => {}
                other => {
                    panic!("name {name:?} must be rejected with InvalidProviderName, got {other:?}")
                }
            }
        }
        validate_provider_name("a-b_1").expect("canonical slug stays accepted");
    }

    #[test]
    fn provider_name_longer_than_core_limit_is_rejected_by_the_path_validator() {
        let err = validate_provider_name(&"a".repeat(65)).expect_err(
            "a 65-char name exceeds the 64-char shared limit and must not pass the path validator",
        );
        assert!(
            matches!(err, EngineError::InvalidProviderName(_)),
            "expected InvalidProviderName, got {err:?}"
        );
        validate_provider_name(&"a".repeat(64)).expect("64-char name is accepted");
    }
}
