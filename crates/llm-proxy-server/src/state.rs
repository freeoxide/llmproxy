use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use llm_proxy_adapters::ProviderAdapterRegistry;
use llm_proxy_adapters::ProviderError;
use llm_proxy_core::{AppConfig, Counter, Metrics, ProviderRegistry};
use llm_proxy_engine::{Engine, EngineBuilder, ModelCatalogService};
use llm_proxy_storage::{EventBus, NoopBus};
use llm_proxy_transport::{DiscoveryClient, ProxyClient};

use crate::auth_pair::SwappingAuthPair;
use crate::middleware::{ClientAuth, RateLimiter, RequestIdGenerator};

/// Static information about this binary.
#[derive(Debug, Clone)]
pub struct BuildInfo {
    /// Package name.
    pub name: &'static str,
    /// Package version.
    pub version: &'static str,
    /// Target triple the binary was compiled for.
    pub target: &'static str,
    /// Git commit SHA the binary was built from.
    pub git_sha: &'static str,
}

/// Application state shared with every handler.
///
/// Cheap to clone (`Arc`-shared fields); the manual `Debug` impl never emits
/// secrets (regression-tested by `app_state_debug_does_not_leak_api_key`).
#[derive(Clone)]
#[non_exhaustive]
pub struct AppState {
    pub(crate) app_config: Arc<AppConfig>,
    pub(crate) providers: Arc<ProviderRegistry>,
    pub(crate) provider_adapters: Arc<ProviderAdapterRegistry>,
    pub(crate) proxy_client: Arc<ProxyClient>,
    pub(crate) egress_clients: Arc<HashMap<String, Arc<ProxyClient>>>,
    pub(crate) build: Arc<BuildInfo>,
    pub(crate) token_counter: Counter,
    pub(crate) metrics: Arc<Metrics>,
    pub(crate) rate_limiter: Arc<RateLimiter>,
    pub(crate) request_id_gen: Arc<RequestIdGenerator>,
    pub(crate) model_catalogs: Arc<ModelCatalogService>,
    pub(crate) event_bus: Arc<dyn EventBus>,
    /// The authenticator the router reads per request, paired with the
    /// admission rules the engine enforces when [`Self::with_auth_pair`]
    /// wired the same pair into the engine: one lock, so a daemon's key
    /// refresh swaps both halves in the same instant.
    pub(crate) client_auth: Arc<SwappingAuthPair>,
    /// The configuration snapshots the engine reads per pipeline stage (plan
    /// 07 step 10): swapping the whole immutable snapshot is the one update
    /// path; nothing merges into a live one.
    pub(crate) config_source: Arc<llm_proxy_engine::SwappingConfigSource>,
    /// A replica-shared admission step (plan 09 step 1), injected by the
    /// daemon when `[replica]` is configured: it replaces the in-process
    /// one wholesale — the rules are the same, the counters are shared.
    pub(crate) admission_override: Option<Arc<dyn llm_proxy_engine::Admission>>,
    /// Whether `admission_override` is the `client_auth` pair itself
    /// (installed by [`Self::with_auth_pair`]): a rebuilt admission step
    /// then swaps into the pair, so router and engines never disagree.
    admission_override_is_pair: bool,
    /// Rebuilds the admission step over a registry: pricing and caps live
    /// on providers, so an override built from the startup registry goes
    /// stale at a hot reload. When set, every engine build constructs a
    /// fresh step from the registry it routes through (over the same
    /// backend the closure captures, so counters and leases survive).
    /// Behind a lock because the daemon's key refresh re-installs it when
    /// the effective `[auth]` changes.
    admission_rebuilder: Arc<
        std::sync::RwLock<
            Option<
                Arc<
                    dyn Fn(&ProviderRegistry) -> Arc<dyn llm_proxy_engine::Admission> + Send + Sync,
                >,
            >,
        >,
    >,
    /// A fresh pair admission step built by the last successful engine
    /// build, held pending until the caller swaps that engine in
    /// (`Self::install_pending_pair_admission`): installing it during
    /// the build would let requests on the old engine reserve against
    /// new-registry rules before the swap. Behind a lock like the
    /// rebuilder; `None` when no built-but-unswapped engine exists.
    pending_pair_admission: Arc<std::sync::Mutex<Option<Arc<dyn llm_proxy_engine::Admission>>>>,
    /// Counter backend for single-node admission: held by the state so every
    /// engine built (initial and after a hot reload) rebuilds its rules from
    /// the live config and provider registry while keeping its counters.
    admission_backend: Arc<dyn llm_proxy_engine::AdmissionBackend>,
    /// Upstream cooldowns, held by the state so every engine it builds rests
    /// members in the same store: a hot reload keeps the cooldowns the
    /// serving engine wrote. This process's own until a replica deployment
    /// swaps in the shared one through [`Self::with_cooldowns`] (plan 09
    /// step 1).
    cooldowns: Arc<dyn llm_proxy_engine::Cooldowns>,
    /// Sticky-session pins (plan 04 step 10), held by the state so every
    /// engine it builds reads and writes the same ones: a hot reload keeps
    /// the pins the serving engine made. A replica deployment replaces the
    /// local table through [`Self::with_affinity`].
    affinity: Arc<dyn llm_proxy_engine::Affinity>,
    /// Client key ids a managed key store issued at startup (plan 09 step
    /// 2), recorded so a hot-reload diff can attribute the ids the running
    /// config carries but the file never had. Key ids only — never the
    /// verifiers.
    pub(crate) runtime_issued_keys: Arc<[String]>,
    /// Shared by every clone of this state: axum hands each request its own
    /// `AppState` clone, and the engine carries process-wide state (response
    /// cache, single-flight, idempotency), so a per-clone cell would give
    /// every request a fresh, empty engine. The slot itself can be swapped
    /// by a hot reload (plan 07 step 11); requests already holding an engine
    /// clone finish on it.
    engine: Arc<EngineSlot>,
    /// The key digest placeholders are derived under, read or created when
    /// the first engine that needs it is built and kept for the process
    /// with the file it came from: a key file removed or replaced later
    /// never changes the placeholders of a running proxy.
    #[cfg(feature = "guardrails")]
    guard_key: GuardKey,
    /// The directory a relative `[server.guardrails] key_file` is taken
    /// from: the config file's directory in the daemon. `None` leaves a
    /// relative path to the working directory.
    #[cfg(feature = "guardrails")]
    config_dir: Option<std::path::PathBuf>,
}

/// The digest key the state's engines share, and the file it was read from.
#[cfg(feature = "guardrails")]
type GuardKey =
    Arc<std::sync::Mutex<Option<(std::path::PathBuf, Arc<llm_proxy_guardrails::DigestKey>)>>>;

/// The rejection a deny rule answers with. A config file without it is
/// refused at load; this covers a config built in code.
#[cfg(feature = "guardrails")]
fn deny_reason(
    rule: &llm_proxy_core::GuardRuleConfig,
    name: &str,
) -> Result<String, llm_proxy_engine::EngineError> {
    match rule.reason.as_deref() {
        Some(reason) if !reason.is_empty() => Ok(reason.to_owned()),
        _ => Err(llm_proxy_engine::EngineError::Internal(format!(
            "{name}.reason is required when action = \"deny\": it is the rejection the client \
             receives"
        ))),
    }
}

/// The one engine slot, lazily built once and hot-swappable afterwards.
#[derive(Debug, Default)]
struct EngineSlot {
    built: std::sync::RwLock<Option<Result<Arc<Engine>, llm_proxy_engine::EngineError>>>,
}

impl EngineSlot {
    fn get(&self) -> Option<Result<Arc<Engine>, llm_proxy_engine::EngineError>> {
        let guard = self
            .built
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.clone()
    }

    fn set(&self, built: Result<Arc<Engine>, llm_proxy_engine::EngineError>) {
        let mut guard = self
            .built
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(built);
    }

    fn replace(
        &self,
        engine: Arc<Engine>,
    ) -> Option<Result<Arc<Engine>, llm_proxy_engine::EngineError>> {
        let mut guard = self
            .built
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.replace(Ok(engine))
    }
}

impl std::fmt::Debug for AppState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppState")
            .field("app_config", &self.app_config)
            .field("providers", &self.providers)
            .field("provider_adapters", &self.provider_adapters)
            .field("proxy_client", &self.proxy_client)
            .field("egress_clients", &self.egress_clients)
            .field("build", &self.build)
            .field("token_counter", &self.token_counter)
            .field("metrics", &self.metrics)
            .field("rate_limiter", &self.rate_limiter)
            .field("request_id_gen", &self.request_id_gen)
            .field("model_catalogs", &self.model_catalogs)
            .field("event_bus", &self.event_bus)
            .field("client_auth", &self.client_auth)
            .field("runtime_issued_keys", &self.runtime_issued_keys)
            .field(
                "engine",
                &self
                    .engine
                    .get()
                    .map(|result| result.as_ref().map_or("<build failed>", |_| "<engine>"))
                    .unwrap_or("<not materialized>"),
            )
            .finish()
    }
}

impl AppState {
    /// Construct `AppState` with TOML configuration.
    ///
    /// # Errors
    ///
    /// [`ProviderError`] when the model-discovery HTTP client cannot be built.
    pub fn new(
        app_config: AppConfig,
        providers: ProviderRegistry,
        provider_adapters: ProviderAdapterRegistry,
        proxy_client: ProxyClient,
        build: BuildInfo,
    ) -> Result<Self, ProviderError> {
        Self::new_with_catalog_dir(
            app_config,
            providers,
            provider_adapters,
            proxy_client,
            build,
            None,
        )
    }

    /// Construct `AppState` with an optional on-disk provider catalog directory.
    ///
    /// # Errors
    ///
    /// [`ProviderError`] when the model-discovery HTTP client cannot be built.
    pub fn new_with_catalog_dir(
        app_config: AppConfig,
        providers: ProviderRegistry,
        provider_adapters: ProviderAdapterRegistry,
        proxy_client: ProxyClient,
        build: BuildInfo,
        catalog_dir: Option<std::path::PathBuf>,
    ) -> Result<Self, ProviderError> {
        let rate_limit_rpm = app_config.server.rate_limit_rpm;
        let client_auth = match ClientAuth::from_config(&app_config.auth) {
            Ok(auth) => Arc::new(auth),
            Err(error) => {
                tracing::error!(
                    error = %error,
                    "invalid [auth] config; failing closed (all proxy requests will be rejected)"
                );
                Arc::new(ClientAuth::fail_closed())
            }
        };
        // The rules half is a placeholder until a swap-capable setup wires
        // a real pair in ([`Self::with_auth_pair`]): without an admission
        // override the engine bakes its own PolicyAdmission at build time,
        // so nothing reads this half. Wiring the placeholder (rather than
        // the config's rules) keeps the pair honest — the halves installed
        // together are the halves a runtime swap replaces together.
        let client_auth = Arc::new(SwappingAuthPair::new(
            client_auth,
            Arc::new(llm_proxy_engine::AllowAllAdmission),
        ));
        let app_config = Arc::new(app_config);
        let config_source = Arc::new(llm_proxy_engine::SwappingConfigSource::new(Arc::clone(
            &app_config,
        )));
        Ok(Self {
            app_config,
            providers: Arc::new(providers),
            provider_adapters: Arc::new(provider_adapters),
            proxy_client: Arc::new(proxy_client),
            egress_clients: Arc::new(HashMap::new()),
            build: Arc::new(build),
            token_counter: Counter::new(),
            metrics: Arc::new(Metrics::new()),
            rate_limiter: Arc::new(RateLimiter::new(rate_limit_rpm)),
            request_id_gen: Arc::new(RequestIdGenerator::new()),
            model_catalogs: Arc::new(ModelCatalogService::new(
                catalog_dir,
                DiscoveryClient::try_new()?,
            )),
            event_bus: Arc::new(NoopBus) as Arc<dyn EventBus>,
            client_auth,
            config_source,
            admission_override: None,
            admission_override_is_pair: false,
            admission_rebuilder: Arc::new(std::sync::RwLock::new(None)),
            pending_pair_admission: Arc::new(std::sync::Mutex::new(None)),
            admission_backend: Arc::new(llm_proxy_engine::MemoryAdmissionBackend::new()),
            cooldowns: Arc::new(llm_proxy_engine::CooldownStore::new()),
            affinity: Arc::new(llm_proxy_engine::AffinityTable::default()),
            runtime_issued_keys: Arc::from(Vec::new()),
            engine: Arc::new(EngineSlot::default()),
            #[cfg(feature = "guardrails")]
            guard_key: Arc::new(std::sync::Mutex::new(None)),
            #[cfg(feature = "guardrails")]
            config_dir: None,
        })
    }

    /// Replace the serving authenticator (builder-style), keeping the
    /// pair's rules half: the swap-capable setups change authentication
    /// and rules together through [`Self::with_auth_pair`] and
    /// [`SwappingAuthPair::replace`]; this covers the states whose engine
    /// admission is not the pair.
    #[must_use]
    pub fn with_client_auth(self, client_auth: Arc<ClientAuth>) -> Self {
        self.client_auth.replace_client_auth(client_auth);
        self
    }

    /// Swap the authenticator the running server authenticates against,
    /// keeping the installed admission rules (one write-guard pair swap;
    /// a managed-key daemon swaps both halves together through
    /// [`SwappingAuthPair::replace`] instead). Returns the authenticator
    /// that was serving until now. Requests already authenticated finish
    /// on their own answer.
    pub fn swap_client_auth(&self, next: Arc<ClientAuth>) -> Arc<ClientAuth> {
        self.client_auth.replace_client_auth(next)
    }

    /// Wire one pair into both read paths (builder-style): the router
    /// authenticates against the pair's client-auth half and the engine
    /// enforces through the pair itself (an
    /// [`llm_proxy_engine::Admission`] implementation delegating to the
    /// pair's rules half) — so [`SwappingAuthPair::replace`] changes
    /// authentication and enforcement in the same instant without
    /// rebuilding the engine.
    #[must_use]
    pub fn with_auth_pair(mut self, pair: Arc<SwappingAuthPair>) -> Self {
        let as_admission = Arc::clone(&pair);
        self.admission_override = Some(as_admission);
        self.admission_override_is_pair = true;
        self.client_auth = pair;
        self
    }

    /// Record the client key ids a managed key store issued at startup
    /// (builder-style). The daemon sets this when it merges the store's
    /// keys into the running config, so a later hot-reload diff can tell
    /// the runtime-issued ids from a genuine `[auth.clients]` file edit.
    /// Ids that also name a file key are harmless: file keys win the merge,
    /// so such an id only differs when the file itself changed it.
    #[must_use]
    pub fn with_runtime_issued_keys(mut self, ids: Vec<String>) -> Self {
        self.runtime_issued_keys = Arc::from(ids);
        self
    }

    /// The client key ids a managed key store issued at startup (empty for
    /// a state built without one).
    #[must_use]
    pub fn runtime_issued_keys(&self) -> &[String] {
        &self.runtime_issued_keys
    }

    /// Replace the per-provider egress clients (builder-style).
    ///
    /// An empty map (the default) keeps every provider on the shared
    /// `proxy_client`.
    #[must_use]
    pub fn with_egress_clients(
        mut self,
        egress_clients: HashMap<String, Arc<ProxyClient>>,
    ) -> Self {
        self.egress_clients = Arc::new(egress_clients);
        self
    }

    /// Replace the event bus (builder-style).
    #[must_use]
    pub fn with_event_bus(mut self, event_bus: Arc<dyn EventBus>) -> Self {
        self.event_bus = event_bus;
        self
    }

    /// Replace the admission step with a replica-shared one (plan 09 step
    /// 1): the daemon injects this when `[replica]` is configured, so the
    /// same rules run over shared counters instead of this process's.
    #[must_use]
    pub fn with_admission(mut self, admission: Arc<dyn llm_proxy_engine::Admission>) -> Self {
        self.admission_override = Some(admission);
        self.admission_override_is_pair = false;
        self
    }

    /// Install the admission rebuilder (builder-style): every engine this
    /// state builds — the initial build and each hot reload's — constructs
    /// its admission step by calling `rebuilder` with the registry that
    /// engine routes through, so new providers' pricing and caps reach
    /// admission instead of the startup registry's rules surviving in the
    /// override. The closure captures the backend (and, for a replica
    /// deployment, the shared store), so counters and in-flight leases
    /// survive the rebuild. When the override is the auth pair, the fresh
    /// step is held pending after a successful build and swaps into the
    /// pair only when the caller installs it with the engine swap
    /// (`Self::install_pending_pair_admission`).
    #[must_use]
    pub fn with_admission_rebuilder(
        self,
        rebuilder: impl Fn(&ProviderRegistry) -> Arc<dyn llm_proxy_engine::Admission>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.set_admission_rebuilder(rebuilder);
        self
    }

    /// Replace the admission rebuilder on a live state (the daemon's
    /// managed-key refresh calls this when the effective `[auth]`
    /// changes, so a later reload rebuilds rules for the current keys).
    pub fn set_admission_rebuilder(
        &self,
        rebuilder: impl Fn(&ProviderRegistry) -> Arc<dyn llm_proxy_engine::Admission>
        + Send
        + Sync
        + 'static,
    ) {
        let mut guard = self
            .admission_rebuilder
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(Arc::new(rebuilder));
    }

    /// The installed admission rebuilder, cloned out from under the lock.
    fn admission_rebuilder(
        &self,
    ) -> Option<Arc<dyn Fn(&ProviderRegistry) -> Arc<dyn llm_proxy_engine::Admission> + Send + Sync>>
    {
        let guard = self
            .admission_rebuilder
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.clone()
    }

    /// Installs the fresh pair admission step held from the last
    /// successful build (see the `pending_pair_admission` field), if
    /// any.
    ///
    /// The pending step is one global slot on this state, not tied to
    /// the build that filled it, and installing it and swapping the
    /// engine are two statements. What is guaranteed is narrow: on
    /// the reload path the install runs immediately before
    /// [`Self::swap_engine`] with no await between, and the lazy
    /// first build installs it before the engine it built is cached.
    /// Requests can therefore still observe the new rules for the
    /// window between the install and the swap, and a build that
    /// fills the slot must be followed by the install and the swap
    /// on the same task. Concurrent builders through the public
    /// [`Self::build_engine_from_parts`] /
    /// [`Self::build_engine_from_parts_with_config`] path can
    /// consume or clear another build's pending step, leaving the
    /// swapped engine enforcing the previous rules; serialising
    /// concurrent builders is the embedder's responsibility. A no-op
    /// when nothing is pending (plain and replica overrides never
    /// pend).
    pub fn install_pending_pair_admission(&self) {
        let fresh = {
            let mut guard = self
                .pending_pair_admission
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.take()
        };
        if let Some(fresh) = fresh {
            self.client_auth.replace_admission(fresh);
        }
    }

    /// Holds a freshly built pair step pending the engine swap (see
    /// [`Self::install_pending_pair_admission`]), replacing any step an
    /// earlier unswapped build left behind.
    fn store_pending_pair_admission(&self, fresh: Arc<dyn llm_proxy_engine::Admission>) {
        let mut guard = self
            .pending_pair_admission
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(fresh);
    }

    /// Discards any pending pair step without installing it: a new
    /// pair build supersedes the last unswapped build.
    fn clear_pending_pair_admission(&self) {
        let mut guard = self
            .pending_pair_admission
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = None;
    }

    /// Replace the counter backend that single-node admission builds its rules
    /// over (builder-style): every engine this state builds, including after a
    /// hot reload, constructs fresh rules from the live config and provider
    /// registry over this backend so rebuilt and in-flight counters survive.
    #[must_use]
    pub fn with_admission_backend(
        mut self,
        backend: Arc<dyn llm_proxy_engine::AdmissionBackend>,
    ) -> Self {
        self.admission_backend = backend;
        self
    }

    /// Replace this process's cooldown store with a replica-shared one
    /// (plan 09 step 1), so a cooldown one replica wrote rests the member
    /// on every engine this state builds.
    #[must_use]
    pub fn with_cooldowns(mut self, cooldowns: Arc<dyn llm_proxy_engine::Cooldowns>) -> Self {
        self.cooldowns = cooldowns;
        self
    }

    /// The cooldown store every engine this state builds rests providers
    /// in, for a reader to list what is resting.
    #[must_use]
    pub fn cooldowns(&self) -> &Arc<dyn llm_proxy_engine::Cooldowns> {
        &self.cooldowns
    }

    /// Replace the local pin table with a replica-shared one, so a pin made
    /// by one replica, or before a restart, holds on every engine this
    /// state builds.
    #[must_use]
    pub fn with_affinity(mut self, affinity: Arc<dyn llm_proxy_engine::Affinity>) -> Self {
        self.affinity = affinity;
        self
    }

    /// Take a relative `[server.guardrails] key_file` from `dir`
    /// (builder-style). The daemon passes its config file's directory, so
    /// the key does not follow the working directory a start happens in: a
    /// key found nowhere is created, and that changes every placeholder.
    #[cfg(feature = "guardrails")]
    #[must_use]
    pub fn with_config_dir(mut self, dir: std::path::PathBuf) -> Self {
        self.config_dir = Some(dir);
        self
    }

    /// Request timeout duration from app config.
    pub fn request_timeout(&self) -> Duration {
        self.app_config.server.request_timeout
    }

    /// Graceful-shutdown hard deadline from app config.
    ///
    /// `Duration::ZERO` means "no hard deadline" (drain indefinitely); every
    /// other value bounds how long in-flight connections may delay shutdown.
    pub fn shutdown_timeout(&self) -> Duration {
        self.app_config.server.shutdown_timeout
    }

    /// Server name for responses and version endpoints.
    pub fn server_name(&self) -> &str {
        &self.app_config.server.server_name
    }

    /// Whether trusted reverse-proxy headers may determine client identity.
    pub fn trust_forwarded_headers(&self) -> bool {
        self.app_config.server.trust_forwarded_headers
    }

    /// Configured CORS allow-origin list, if any. `None` permits no
    /// cross-origin requests (no `CorsLayer` installed); `Some(origins)` are
    /// the exact origins the `CorsLayer` echoes.
    pub fn allowed_origins(&self) -> Option<&[String]> {
        self.app_config.server.allowed_origins.as_deref()
    }

    /// Access the TOML app config.
    pub fn app_config(&self) -> &AppConfig {
        &self.app_config
    }

    /// The config snapshot as an owned `Arc` (the admin surface holds one
    /// for its sanitized config view).
    #[must_use]
    pub fn app_config_arc(&self) -> Arc<AppConfig> {
        Arc::clone(&self.app_config)
    }

    /// The live provider registry: the current engine's after a hot reload
    /// swapped it (plan 07 step 11), the startup registry before the first
    /// build. An owned `Arc`, because the answer can change between calls.
    #[must_use]
    pub fn providers(&self) -> Arc<ProviderRegistry> {
        match self.engine.get() {
            Some(Ok(engine)) => engine.provider_registry(),
            _ => Arc::clone(&self.providers),
        }
    }

    /// The per-provider egress clients the live engine sends with (plan 07
    /// step 11): an owned `Arc`, because a hot reload swaps the engine and
    /// with it the answer. The startup-wired map until the first engine is
    /// built.
    #[must_use]
    pub fn egress_clients(&self) -> Arc<HashMap<String, Arc<ProxyClient>>> {
        match self.engine.get() {
            Some(Ok(engine)) => engine.transport().egress_clients(),
            _ => Arc::clone(&self.egress_clients),
        }
    }

    /// The request engine: the shared lifecycle (admission, routing,
    /// credentials, egress, settlement). Materialized once, on first use,
    /// from this state's config — the daemon's config loader validates
    /// provider protocols at startup, while an embedder assembling its own
    /// stack materializes lazily and sees build errors per request.
    ///
    /// # Errors
    ///
    /// [`llm_proxy_engine::EngineError`] when the provider set names a
    /// protocol no registered adapter serves (surfaced per request as a 500).
    pub fn engine(&self) -> Result<Arc<Engine>, llm_proxy_engine::EngineError> {
        if let Some(built) = self.engine.get() {
            return built;
        }
        let built = self.build_engine();
        self.engine.set(built.clone());
        built
    }

    /// The configuration snapshots the engine reads (plan 07 step 10): the
    /// startup snapshot until swapped, whole-snapshot swaps only.
    #[must_use]
    pub fn config_source(&self) -> &Arc<llm_proxy_engine::SwappingConfigSource> {
        &self.config_source
    }

    /// Builds a fresh engine from this state's current parts. Used for the
    /// lazy first build; the hot-reload path (plan 07 step 11) builds from
    /// explicit parts and then swaps the slot, so requests holding the
    /// previous engine finish on it because they hold an `Arc` clone.
    pub(crate) fn build_engine(&self) -> Result<Arc<Engine>, llm_proxy_engine::EngineError> {
        let egress = (*self.egress_clients).clone();
        for provider in self.providers.iter() {
            if provider.egress.is_some() && !egress.contains_key(&provider.name) {
                tracing::warn!(
                    provider = %provider.name,
                    "provider has [provider.egress] configured but no egress client was wired; \
                     its upstream traffic is leaving directly, not through the configured proxy"
                );
            }
        }
        let built = self.build_engine_from_parts(&self.providers, egress)?;
        // The lazy first build goes live as soon as `engine()` caches
        // it: install the pair step it built before returning, so the
        // first serving engine and the pair agree.
        self.install_pending_pair_admission();
        Ok(built)
    }

    /// Builds an engine over an explicit registry and egress map — the
    /// hot-reload path (plan 07 step 11): the new engine is built and
    /// validated before anything live is touched. Admission (per-key
    /// policies and concurrency caps) is rebuilt against the new registry,
    /// since caps live on providers. The config snapshot is the one this
    /// state's source currently serves.
    ///
    /// When the admission override is the auth pair, a successful
    /// build fills the one pending-pair slot (see
    /// [`Self::install_pending_pair_admission`]): the caller must
    /// install that step and swap this engine in on the same task,
    /// with no await between, and must not race another builder
    /// through this path — that serialisation is the embedder's
    /// responsibility.
    pub fn build_engine_from_parts(
        &self,
        providers: &Arc<ProviderRegistry>,
        egress: HashMap<String, Arc<ProxyClient>>,
    ) -> Result<Arc<Engine>, llm_proxy_engine::EngineError> {
        let config = llm_proxy_engine::ConfigSource::load(&*self.config_source)
            .unwrap_or_else(|_| Arc::clone(&self.app_config));
        self.build_engine_from_parts_with_config(providers, egress, &config)
    }

    /// [`Self::build_engine_from_parts`] over an explicit config snapshot:
    /// the hot-reload path builds its candidate engine from the proposed
    /// file before anything live — including the shared config source the
    /// serving engine reads — is touched. When an admission rebuilder is
    /// installed ([`Self::with_admission_rebuilder`]), each build
    /// constructs a fresh admission step from `providers` over the shared
    /// backend; when that step lives in the auth pair it is held
    /// pending after a successful build and installs into the pair only
    /// when the caller installs it together with swapping the engine
    /// in (`Self::install_pending_pair_admission`), so a refused build
    /// changes nothing live. The pending step occupies the one slot
    /// described on [`Self::install_pending_pair_admission`]: a build
    /// that fills it must be followed by the install and the engine
    /// swap on the same task, and concurrent builders through this
    /// public path are the embedder's responsibility to serialise.
    pub fn build_engine_from_parts_with_config(
        &self,
        providers: &Arc<ProviderRegistry>,
        egress: HashMap<String, Arc<ProxyClient>>,
        config: &llm_proxy_core::AppConfig,
    ) -> Result<Arc<Engine>, llm_proxy_engine::EngineError> {
        let mut builder = EngineBuilder::from_parts(
            Arc::clone(&self.config_source) as Arc<dyn llm_proxy_engine::ConfigSource>,
            Arc::clone(providers),
            Arc::clone(&self.provider_adapters),
            Arc::clone(&self.proxy_client),
        )
        .metrics(Arc::clone(&self.metrics))
        .catalogs(Arc::clone(&self.model_catalogs))
        .event_bus(Arc::clone(&self.event_bus))
        .counter(self.token_counter.clone());
        // The one admission step (plan 05): per-key policies from
        // [auth.clients] and caps from [provider.concurrency] — read off the
        // registry this engine routes through. With neither configured the
        // engine keeps its allow-all default. A replica-shared override
        // (plan 09 step 1) replaces it wholesale: same rules, shared
        // counters. When a rebuilder is installed it runs against this
        // build's registry instead of reusing the startup override, so a
        // reload's new pricing and caps take effect; the backend it
        // captures keeps counters and leases alive across the rebuild.
        let mut pair_refresh: Option<Arc<dyn llm_proxy_engine::Admission>> = None;
        if let Some(rebuild) = self.admission_rebuilder() {
            let fresh = rebuild(providers);
            if self.admission_override_is_pair {
                // The engine enforces through the pair. The fresh rules
                // are held pending (any pending step from an earlier
                // unswapped build is discarded) and install into the
                // pair only when the caller installs and swaps (see
                // install_pending_pair_admission for the narrow
                // guarantee); a refused build changes nothing live.
                self.clear_pending_pair_admission();
                pair_refresh = Some(fresh);
                builder = builder.admission(self.admission_override.clone().unwrap_or_else(|| {
                    Arc::clone(&self.client_auth) as Arc<dyn llm_proxy_engine::Admission>
                }));
            } else {
                builder = builder.admission(fresh);
            }
        } else if let Some(admission) = self.admission_override.clone() {
            builder = builder.admission(admission);
        } else {
            let admission = llm_proxy_engine::PolicyAdmission::over_config_backend(
                &config.auth,
                providers,
                Arc::clone(&self.admission_backend),
            );
            if !admission.is_noop() {
                builder = builder.admission(Arc::new(admission));
            }
        }
        // Always the state's own cooldowns and pins: a rebuilt engine must
        // keep the members the last one rested and the sessions it pinned.
        builder = builder.cooldowns(Arc::clone(&self.cooldowns));
        builder = builder.affinity(Arc::clone(&self.affinity));
        // The opt-in response cache (plan 06): off by default, so with
        // no [server.cache] the engine keeps its store-nothing default.
        // The two cache opt-ins are mutually exclusive: a builder holds one
        // cache, so enabling both would silently replace the exact-match
        // cache with the semantic one. Config loading refuses the pair; this
        // refuses it for programmatic configs too.
        if config.server.cache.enabled {
            builder = builder.cache(Arc::new(llm_proxy_engine::MemoryCache::new(
                config.server.cache.ttl,
                config.server.cache.max_entries,
            )));
        }
        #[cfg(feature = "semantic-cache")]
        if config.server.semantic_cache.enabled {
            if config.server.cache.enabled {
                return Err(llm_proxy_engine::EngineError::Internal(
                    "[server.cache] and [server.semantic_cache] are mutually exclusive \
                     opt-ins; enable one"
                        .to_owned(),
                ));
            }
            let semantic = Arc::new(llm_proxy_semantic_cache::SemanticCache::new(
                config.server.semantic_cache.clone(),
                Box::new(llm_proxy_semantic_cache::NgramEmbedder::new()),
            ));
            builder = builder.cache(semantic);
        }
        #[cfg(feature = "guardrails")]
        for guard in self.guards_from(&config.server.guardrails)? {
            builder = builder.guard(guard);
        }
        if !egress.is_empty() {
            builder = builder.egress_clients(egress);
        }
        let built = builder.build()?;
        if let Some(fresh) = pair_refresh {
            self.store_pending_pair_admission(fresh);
        }
        Ok(Arc::new(built))
    }

    /// One guard per rule of `[server.guardrails]`, in order, under the
    /// section's fail policy: a mask rule is a masking guard on both sides,
    /// deny and warn rules deny-only guards on the request side.
    #[cfg(feature = "guardrails")]
    fn guards_from(
        &self,
        guardrails: &llm_proxy_core::GuardrailsConfig,
    ) -> Result<Vec<Arc<dyn llm_proxy_engine::Guard>>, llm_proxy_engine::EngineError> {
        use llm_proxy_guardrails::FailPolicy;

        let fail_policy = match guardrails.fail_policy {
            llm_proxy_core::GuardFailPolicy::Open => FailPolicy::Open,
            llm_proxy_core::GuardFailPolicy::Closed => FailPolicy::Closed,
        };
        guardrails
            .rules
            .iter()
            .enumerate()
            .map(|(index, rule)| self.guard_from(guardrails, index, rule, fail_policy))
            .collect()
    }

    /// The guard of rule `index` of the section. Its label is the reason a
    /// deny rule rejects with and a warn rule logs under.
    #[cfg(feature = "guardrails")]
    fn guard_from(
        &self,
        guardrails: &llm_proxy_core::GuardrailsConfig,
        index: usize,
        rule: &llm_proxy_core::GuardRuleConfig,
        fail_policy: llm_proxy_guardrails::FailPolicy,
    ) -> Result<Arc<dyn llm_proxy_engine::Guard>, llm_proxy_engine::EngineError> {
        use llm_proxy_core::GuardAction;
        use llm_proxy_guardrails::{Guardrail, PatternRule, RuleAction, RuleScope};

        let name = format!("server.guardrails.rules[{index}]");
        let (action, scope, label) = match rule.action {
            GuardAction::Deny => (
                RuleAction::Deny,
                RuleScope::Requests,
                deny_reason(rule, &name)?,
            ),
            GuardAction::Warn => (
                RuleAction::Warn,
                RuleScope::Requests,
                rule.reason.clone().unwrap_or_else(|| name.clone()),
            ),
            GuardAction::Mask => (
                RuleAction::Mask {
                    placeholder: self.mask_placeholder(guardrails, rule, &name)?,
                },
                RuleScope::Both,
                "masked by pattern rule".to_owned(),
            ),
        };
        let pattern = PatternRule::new(&rule.pattern, action, scope, &label)
            .map_err(|error| llm_proxy_engine::EngineError::Internal(format!("{name}: {error}")))?;
        let built: Arc<dyn llm_proxy_guardrails::GuardRule> = Arc::new(pattern);
        Ok(if rule.action == GuardAction::Mask {
            Arc::new(Guardrail::masking(built, fail_policy))
        } else {
            Arc::new(Guardrail::deny_only(built, fail_policy))
        })
    }

    /// What a mask rule puts in place of a match: its `placeholder`, or a
    /// digest under the section's key.
    #[cfg(feature = "guardrails")]
    fn mask_placeholder(
        &self,
        guardrails: &llm_proxy_core::GuardrailsConfig,
        rule: &llm_proxy_core::GuardRuleConfig,
        name: &str,
    ) -> Result<llm_proxy_guardrails::Placeholder, llm_proxy_engine::EngineError> {
        use llm_proxy_guardrails::Placeholder;

        if let Some(fixed) = &rule.placeholder {
            return Ok(Placeholder::Fixed(fixed.clone()));
        }
        let Some(path) = guardrails.key_file.as_deref() else {
            return Err(llm_proxy_engine::EngineError::Internal(format!(
                "{name} sets no placeholder, so it uses digest placeholders, but \
                 server.guardrails.key_file is not set"
            )));
        };
        Ok(Placeholder::Digest(self.digest_key(path)?))
    }

    /// The digest key at `path`: the one this state already read from that
    /// file, else the file's 32 bytes, else a new key written there.
    #[cfg(feature = "guardrails")]
    fn digest_key(
        &self,
        path: &std::path::Path,
    ) -> Result<Arc<llm_proxy_guardrails::DigestKey>, llm_proxy_engine::EngineError> {
        let path = &self.key_file_at(path);
        let mut held = self
            .guard_key
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some((held_path, key)) = held.as_ref()
            && held_path == path
        {
            return Ok(Arc::clone(key));
        }
        let key = Arc::new(
            llm_proxy_guardrails::DigestKey::load_or_create(path).map_err(|error| {
                llm_proxy_engine::EngineError::Internal(format!(
                    "[server.guardrails] key_file: {error}"
                ))
            })?,
        );
        *held = Some((path.to_path_buf(), Arc::clone(&key)));
        Ok(key)
    }

    /// Where a configured key file lives: a relative path is joined to the
    /// config directory when one was given, and left alone otherwise.
    #[cfg(feature = "guardrails")]
    fn key_file_at<'a>(&self, path: &'a std::path::Path) -> std::borrow::Cow<'a, std::path::Path> {
        match (&self.config_dir, path.is_absolute()) {
            (Some(dir), false) => std::borrow::Cow::Owned(dir.join(path)),
            _ => std::borrow::Cow::Borrowed(path),
        }
    }

    /// Swaps in a freshly built engine (plan 07 step 11): new requests use
    /// it; in-flight requests keep running on the engine they already hold.
    /// Returns the previous engine, if one had been built.
    ///
    /// For an engine built over the auth pair, call
    /// [`Self::install_pending_pair_admission`] immediately before
    /// this, on the same task with no await between (see that
    /// method); concurrent builders through the public build path
    /// are the embedder's responsibility to serialise.
    #[must_use]
    pub fn swap_engine(&self, engine: Arc<Engine>) -> Option<Arc<Engine>> {
        self.engine.replace(engine).and_then(|result| result.ok())
    }

    /// Access the provider model catalog service.
    pub fn model_catalogs(&self) -> &ModelCatalogService {
        &self.model_catalogs
    }

    /// The runtime metrics registry (also exported by the admin surface's
    /// `/metrics` route and the opt-in OTLP push, plan 07 step 7).
    pub fn metrics(&self) -> &Arc<Metrics> {
        &self.metrics
    }

    /// Access the request/response event sink.
    ///
    /// Holds the bus so the serve path can [`EventBus::close`] it (flush the
    /// usage ledger) after the HTTP server has stopped.
    pub fn event_bus(&self) -> &Arc<dyn EventBus> {
        &self.event_bus
    }

    /// Return the bind address the server should listen on.
    pub fn bind_address(&self) -> std::net::SocketAddr {
        self.app_config.server.bind
    }

    /// Access build metadata (version, target, git SHA).
    pub fn build_info(&self) -> &BuildInfo {
        &self.build
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use llm_proxy_storage::{AttemptOutcome, ProxyEvent, RecordingBus};
    use std::net::SocketAddr;

    fn make_app_config() -> AppConfig {
        use llm_proxy_core::ServerConfig;
        AppConfig {
            server: ServerConfig {
                bind: "127.0.0.1:3456".parse().unwrap(),
                request_timeout: Duration::from_secs(300),
                shutdown_timeout: Duration::from_secs(30),
                log_level: "info".to_owned(),
                hot_reload: false,
                allowed_origins: None,
                server_name: "test-proxy".to_owned(),
                rate_limit_rpm: 100,
                trust_forwarded_headers: false,
                cache: Default::default(),
                idempotency: Default::default(),
                metrics: Default::default(),
                log_format: Default::default(),
                admin_bind: None,
                admin_on_main_listener: false,
                endpoint_families: Default::default(),
                upstream_timeouts: Default::default(),
                bare_v1: Default::default(),
                ollama: Default::default(),
                tls: None,
                preflight: Default::default(),
                semantic_cache: Default::default(),
                guardrails: Default::default(),
            },
            auth: Default::default(),
            storage: None,
            replica: None,
            mcp: None,
        }
    }

    fn make_provider_registry() -> ProviderRegistry {
        ProviderRegistry::from_providers(vec![]).expect("empty registry")
    }

    fn make_build_info() -> BuildInfo {
        BuildInfo {
            name: "test",
            version: "0.0.0",
            target: "test",
            git_sha: "test",
        }
    }

    #[test]
    fn app_state_construction() {
        let state = AppState::new(
            make_app_config(),
            make_provider_registry(),
            ProviderAdapterRegistry::builtin(),
            ProxyClient::try_new().expect("client"),
            make_build_info(),
        )
        .expect("app state");
        assert_eq!(state.server_name(), "test-proxy");
        assert_eq!(state.request_timeout(), Duration::from_secs(300));
        assert_eq!(state.shutdown_timeout(), Duration::from_secs(30));
    }

    #[test]
    fn helpers_return_app_config_values() {
        let state = AppState::new(
            make_app_config(),
            make_provider_registry(),
            ProviderAdapterRegistry::builtin(),
            ProxyClient::try_new().expect("client"),
            make_build_info(),
        )
        .expect("app state");
        assert_eq!(state.server_name(), "test-proxy");
        assert_eq!(state.request_timeout(), Duration::from_secs(300));
    }

    #[test]
    fn app_state_debug_does_not_leak_api_key() {
        use llm_proxy_core::{AuthStyle, ProviderConfig, ProviderRoutesConfig};
        let provider = ProviderConfig {
            name: "test".to_owned(),
            api_key: secrecy::SecretString::from("sk-secret-key-99999"),
            auth_style: AuthStyle::Bearer,
            passthrough_auth: false,
            api_keys: None,
            retry: None,
            egress: None,
            adapters: HashMap::new(),
            routes: ProviderRoutesConfig::default(),
            model_aliases: HashMap::new(),
            discovery: None,
            catalog: None,
            pricing: Default::default(),
            concurrency: None,
            pricing_sync: None,
            prompt_cache: None,
        };
        let registry = ProviderRegistry::from_providers(vec![provider]).expect("registry");
        let state = AppState::new(
            make_app_config(),
            registry,
            ProviderAdapterRegistry::builtin(),
            ProxyClient::try_new().expect("client"),
            make_build_info(),
        )
        .expect("app state");
        let debug_output = format!("{:?}", state);
        assert!(
            !debug_output.contains("sk-secret-key-99999"),
            "Debug output must not contain the actual api_key, got: {debug_output}"
        );
        assert!(
            debug_output.contains("[REDACTED]"),
            "Debug output must show [REDACTED] for api_key, got: {debug_output}"
        );
    }

    #[test]
    fn app_state_debug_covers_all_fields() {
        let state = AppState::new(
            make_app_config(),
            make_provider_registry(),
            ProviderAdapterRegistry::builtin(),
            ProxyClient::try_new().expect("client"),
            make_build_info(),
        )
        .expect("app state");
        let debug_output = format!("{:?}", state);
        for field in [
            "app_config",
            "providers",
            "provider_adapters",
            "proxy_client",
            "build",
            "token_counter",
            "metrics",
            "rate_limiter",
            "request_id_gen",
            "model_catalogs",
            "event_bus",
            "client_auth",
        ] {
            assert!(
                debug_output.contains(field),
                "Debug output must contain field '{field}', got: {debug_output}"
            );
        }
    }

    #[test]
    fn provider_adapters_are_populated() {
        let state = AppState::new(
            make_app_config(),
            make_provider_registry(),
            ProviderAdapterRegistry::builtin(),
            ProxyClient::try_new().expect("client"),
            make_build_info(),
        )
        .expect("app state");
        let protocol_names = state.provider_adapters.protocol_names();
        assert!(
            protocol_names.len() >= 4,
            "expected at least 4 builtin adapters, got {len}",
            len = protocol_names.len()
        );
        assert!(
            protocol_names
                .iter()
                .any(|name| name == "openai_chat_completions"),
            "missing openai_chat_completions adapter"
        );
        assert!(
            protocol_names
                .iter()
                .any(|name| name == "anthropic_messages"),
            "missing anthropic_messages adapter"
        );
    }

    #[test]
    fn toml_provider_protocol_validation_against_builtin() {
        use llm_proxy_core::{
            AuthStyle, ProviderAdapterConfig, ProviderConfig, ProviderRoutesConfig,
        };
        let provider = ProviderConfig {
            name: "test".to_owned(),
            api_key: secrecy::SecretString::from("key"),
            auth_style: AuthStyle::Bearer,
            passthrough_auth: false,
            api_keys: None,
            retry: None,
            egress: None,
            adapters: {
                let mut m = HashMap::new();
                m.insert(
                    "chat".to_owned(),
                    ProviderAdapterConfig {
                        protocol: "openai_chat_completions".to_owned(),
                        endpoint: "https://example.com/v1".to_owned(),
                        headers: std::sync::Arc::new(HashMap::new()),
                        forward_inbound_headers: None,
                        lossy: false,
                    },
                );
                m.insert(
                    "messages".to_owned(),
                    ProviderAdapterConfig {
                        protocol: "anthropic_messages".to_owned(),
                        endpoint: "https://example.com/v1/messages".to_owned(),
                        headers: std::sync::Arc::new(HashMap::new()),
                        forward_inbound_headers: None,
                        lossy: false,
                    },
                );
                m
            },
            routes: ProviderRoutesConfig::default(),
            model_aliases: HashMap::new(),
            discovery: None,
            catalog: None,
            pricing: Default::default(),
            concurrency: None,
            pricing_sync: None,
            prompt_cache: None,
        };
        let registry = ProviderRegistry::from_providers(vec![provider]).expect("registry");
        let adapter_reg = ProviderAdapterRegistry::builtin();
        let result = registry.validate_protocols(adapter_reg.protocol_names());
        assert!(result.is_ok(), "all protocols are builtin, got: {result:?}");
    }

    #[test]
    fn toml_unknown_protocol_fails_validation_against_builtin() {
        use llm_proxy_core::{
            AuthStyle, ProviderAdapterConfig, ProviderConfig, ProviderRoutesConfig,
        };
        let provider = ProviderConfig {
            name: "bad".to_owned(),
            api_key: secrecy::SecretString::from("key"),
            auth_style: AuthStyle::Bearer,
            passthrough_auth: false,
            api_keys: None,
            retry: None,
            egress: None,
            adapters: {
                let mut m = HashMap::new();
                m.insert(
                    "fake".to_owned(),
                    ProviderAdapterConfig {
                        protocol: "not_a_real_protocol".to_owned(),
                        endpoint: "https://example.com".to_owned(),
                        headers: std::sync::Arc::new(HashMap::new()),
                        forward_inbound_headers: None,
                        lossy: false,
                    },
                );
                m
            },
            routes: ProviderRoutesConfig::default(),
            model_aliases: HashMap::new(),
            discovery: None,
            catalog: None,
            pricing: Default::default(),
            concurrency: None,
            pricing_sync: None,
            prompt_cache: None,
        };
        let registry = ProviderRegistry::from_providers(vec![provider]).expect("registry");
        let adapter_reg = ProviderAdapterRegistry::builtin();
        let result = registry.validate_protocols(adapter_reg.protocol_names());
        assert!(result.is_err(), "unknown protocol should fail");
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("unknown protocol"),
            "expected unknown protocol error, got: {err}"
        );
    }

    #[test]
    fn app_state_is_send_sync() {
        fn check<T: Send + Sync>() {}
        check::<AppState>();
    }

    #[test]
    fn bind_address_returns_configured_bind() {
        let mut cfg = make_app_config();
        cfg.server.bind = "10.0.0.1:8080".parse().unwrap();
        let state = AppState::new(
            cfg,
            make_provider_registry(),
            ProviderAdapterRegistry::builtin(),
            ProxyClient::try_new().expect("client"),
            make_build_info(),
        )
        .expect("app state");
        assert_eq!(
            state.bind_address(),
            "10.0.0.1:8080".parse::<SocketAddr>().unwrap()
        );
    }

    #[test]
    fn clone_shares_arc_references() {
        let state = AppState::new(
            make_app_config(),
            make_provider_registry(),
            ProviderAdapterRegistry::builtin(),
            ProxyClient::try_new().expect("client"),
            make_build_info(),
        )
        .expect("app state");
        let cloned = state.clone();
        assert!(
            Arc::ptr_eq(&state.metrics, &cloned.metrics),
            "cloned AppState should share the same Arc<Metrics>"
        );
        assert!(
            Arc::ptr_eq(&state.build, &cloned.build),
            "cloned AppState should share the same Arc<BuildInfo>"
        );
    }

    #[test]
    fn clones_share_one_engine_instance() {
        let state = AppState::new(
            make_app_config(),
            make_provider_registry(),
            ProviderAdapterRegistry::builtin(),
            ProxyClient::try_new().expect("client"),
            make_build_info(),
        )
        .expect("app state");
        let a = state.clone();
        let b = state.clone();
        // Build order matters: the first call lazily materializes the shared
        // slot; a per-clone cell would build a fresh engine per clone here.
        let ea = a.engine().expect("engine builds on the first clone");
        let eb = b.engine().expect("engine builds on the second clone");
        assert!(
            Arc::ptr_eq(&ea, &eb),
            "clones must share one lazily built engine, not rebuild per clone"
        );
        assert!(
            Arc::ptr_eq(&state.engine().expect("engine builds on the original"), &ea),
            "the original state must hold the same engine as its clones"
        );
    }

    #[test]
    fn multi_provider_toml_mixed_protocols() {
        use llm_proxy_core::{
            AuthStyle, ProviderAdapterConfig, ProviderConfig, ProviderRoutesConfig,
        };

        let good = ProviderConfig {
            name: "good".to_owned(),
            api_key: secrecy::SecretString::from("key"),
            auth_style: AuthStyle::Bearer,
            passthrough_auth: false,
            api_keys: None,
            retry: None,
            egress: None,
            adapters: {
                let mut m = HashMap::new();
                m.insert(
                    "chat".to_owned(),
                    ProviderAdapterConfig {
                        protocol: "openai_chat_completions".to_owned(),
                        endpoint: "https://example.com/v1".to_owned(),
                        headers: std::sync::Arc::new(HashMap::new()),
                        forward_inbound_headers: None,
                        lossy: false,
                    },
                );
                m
            },
            routes: ProviderRoutesConfig::default(),
            model_aliases: HashMap::new(),
            discovery: None,
            catalog: None,
            pricing: Default::default(),
            concurrency: None,
            pricing_sync: None,
            prompt_cache: None,
        };

        let bad = ProviderConfig {
            name: "bad".to_owned(),
            api_key: secrecy::SecretString::from("key"),
            auth_style: AuthStyle::Bearer,
            passthrough_auth: false,
            api_keys: None,
            retry: None,
            egress: None,
            adapters: {
                let mut m = HashMap::new();
                m.insert(
                    "fake".to_owned(),
                    ProviderAdapterConfig {
                        protocol: "not_real".to_owned(),
                        endpoint: "https://example.com".to_owned(),
                        headers: std::sync::Arc::new(HashMap::new()),
                        forward_inbound_headers: None,
                        lossy: false,
                    },
                );
                m
            },
            routes: ProviderRoutesConfig::default(),
            model_aliases: HashMap::new(),
            discovery: None,
            catalog: None,
            pricing: Default::default(),
            concurrency: None,
            pricing_sync: None,
            prompt_cache: None,
        };

        let registry = ProviderRegistry::from_providers(vec![good, bad]).expect("registry");
        let adapter_reg = ProviderAdapterRegistry::builtin();
        let result = registry.validate_protocols(adapter_reg.protocol_names());
        assert!(
            result.is_err(),
            "mixed providers with one bad protocol should fail"
        );
    }

    #[test]
    fn zero_duration_timeout_is_returned() {
        let mut cfg = make_app_config();
        cfg.server.request_timeout = Duration::ZERO;
        let state = AppState::new(
            cfg,
            make_provider_registry(),
            ProviderAdapterRegistry::builtin(),
            ProxyClient::try_new().expect("client"),
            make_build_info(),
        )
        .expect("app state");
        assert_eq!(state.request_timeout(), Duration::ZERO);
    }

    #[test]
    fn empty_server_name_is_returned() {
        let mut cfg = make_app_config();
        cfg.server.server_name = String::new();
        let state = AppState::new(
            cfg,
            make_provider_registry(),
            ProviderAdapterRegistry::builtin(),
            ProxyClient::try_new().expect("client"),
            make_build_info(),
        )
        .expect("app state");
        assert_eq!(state.server_name(), "");
    }

    #[test]
    fn unicode_server_name_is_returned_verbatim() {
        let mut cfg = make_app_config();
        cfg.server.server_name = "代理服务器-ünïcödé".to_owned();
        let state = AppState::new(
            cfg,
            make_provider_registry(),
            ProviderAdapterRegistry::builtin(),
            ProxyClient::try_new().expect("client"),
            make_build_info(),
        )
        .expect("app state");
        assert_eq!(state.server_name(), "代理服务器-ünïcödé");
    }

    #[test]
    fn very_long_server_name_is_returned() {
        let mut cfg = make_app_config();
        let long_name = "x".repeat(10_000);
        cfg.server.server_name = long_name.clone();
        let state = AppState::new(
            cfg,
            make_provider_registry(),
            ProviderAdapterRegistry::builtin(),
            ProxyClient::try_new().expect("client"),
            make_build_info(),
        )
        .expect("app state");
        assert_eq!(state.server_name(), long_name);
    }

    #[test]
    fn invalid_auth_config_fails_closed() {
        let mut cfg = make_app_config();
        cfg.auth.mode = llm_proxy_core::AuthMode::ClientKeys;
        cfg.auth.clients.insert(
            "laptop".to_owned(),
            llm_proxy_core::ClientKeySpec::Verifier(secrecy::SecretString::from(
                "not-a-phc-string",
            )),
        );
        let state = AppState::new(
            cfg,
            make_provider_registry(),
            ProviderAdapterRegistry::builtin(),
            ProxyClient::try_new().expect("client"),
            make_build_info(),
        )
        .expect("app state");
        assert!(
            state.client_auth.current_client_auth().is_enforced(),
            "invalid auth config must fail closed, not open"
        );
        assert_eq!(state.client_auth.current_client_auth().client_count(), 0);
    }

    /// A member serving Anthropic messages at `endpoint`.
    fn messages_member(name: &str, endpoint: String) -> llm_proxy_core::ProviderConfig {
        use llm_proxy_core::{AuthStyle, ProviderAdapterConfig, ProviderRoutesConfig};
        llm_proxy_core::ProviderConfig {
            name: name.to_owned(),
            api_key: secrecy::SecretString::from("key"),
            auth_style: AuthStyle::XApiKey,
            passthrough_auth: false,
            api_keys: None,
            retry: None,
            egress: None,
            adapters: HashMap::from([(
                "messages".to_owned(),
                ProviderAdapterConfig {
                    protocol: "anthropic_messages".to_owned(),
                    endpoint,
                    headers: Arc::new(HashMap::new()),
                    forward_inbound_headers: None,
                    lossy: false,
                },
            )]),
            routes: ProviderRoutesConfig {
                messages: Some("messages".to_owned()),
                ..Default::default()
            },
            model_aliases: HashMap::new(),
            discovery: None,
            catalog: None,
            pricing: Default::default(),
            concurrency: None,
            pricing_sync: None,
            prompt_cache: None,
        }
    }

    /// A loopback upstream whose answers name it and report 2000 tokens read
    /// from the prompt cache: its endpoint.
    async fn cache_warm_upstream() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake upstream");
        let addr = listener.local_addr().expect("fake upstream addr");
        let app = axum::Router::new().route(
            "/{*path}",
            axum::routing::post(|| async {
                (
                    axum::http::StatusCode::OK,
                    [(axum::http::header::CONTENT_TYPE, "application/json")],
                    r#"{"id":"msg_live","type":"message","role":"assistant","content":[{"type":"text","text":"from-live"}],"model":"claude-sonnet-4-6","stop_reason":"end_turn","stop_sequence":null,"usage":{"input_tokens":10,"output_tokens":4,"cache_read_input_tokens":2000}}"#,
                )
            }),
        );
        tokio::spawn(async move {
            if let Err(error) = axum::serve(listener, app).await {
                tracing::trace!(%error, "fake upstream stopped");
            }
        });
        format!("http://{addr}/v1/messages")
    }

    /// A non-streaming request to `route` under `request_id`, carrying
    /// `session` when set.
    fn session_request(
        route: &str,
        session: Option<&str>,
        request_id: &str,
    ) -> llm_proxy_engine::EngineRequest {
        use llm_proxy_adapters::{ClientWireFormat, ClientWireRequest};
        use llm_proxy_core::ProviderRouteKind;
        use llm_proxy_engine::{ClientDialect, EngineRequest, InboundRequest};
        use llm_proxy_protocol::core::{
            CoreContent, CoreMessage, CoreRequest, CoreRole, ModelRef, SamplingOptions,
        };
        let core = CoreRequest {
            model: ModelRef {
                requested: "claude-sonnet-4-6".to_owned(),
                upstream: None,
            },
            messages: vec![CoreMessage {
                role: CoreRole::User,
                content: vec![CoreContent::Text {
                    text: "hello".to_owned(),
                    cache: None,
                }],
            }],
            system: Vec::new(),
            tools: Vec::new(),
            tool_choice: None,
            sampling: SamplingOptions::default(),
            stream: false,
            metadata: Default::default(),
            provider_hints: Default::default(),
        };
        let mut request = EngineRequest::new(
            route,
            ProviderRouteKind::Messages,
            ClientDialect::Anthropic,
            core,
            InboundRequest {
                auth: None,
                headers: Default::default(),
                wire: ClientWireRequest::new(
                    ClientWireFormat::AnthropicMessages,
                    serde_json::json!({}),
                ),
            },
        )
        .with_request_id(request_id)
        .with_body_hash("hash");
        if let Some(session) = session {
            request
                .inbound
                .headers
                .insert("x-claude-code-session-id".to_owned(), session.to_owned());
        }
        request
    }

    /// A `messages_member` with model `m` priced, so a budgeted claim
    /// against it is estimable.
    fn priced_member(name: &str) -> llm_proxy_core::ProviderConfig {
        let mut provider = messages_member(name, "http://127.0.0.1:9/v1/messages".to_owned());
        provider.pricing.insert(
            llm_proxy_core::ModelId::new("m"),
            llm_proxy_core::ModelPricing {
                input: rust_decimal::Decimal::from_str_exact("0.0001").expect("decimal"),
                output: rust_decimal::Decimal::from_str_exact("0.0001").expect("decimal"),
                ..Default::default()
            },
        );
        provider
    }

    /// The admission claim `laptop` makes against `member` for model `m`.
    fn laptop_claim(member: &'static str) -> llm_proxy_engine::AdmissionClaim<'static> {
        llm_proxy_engine::AdmissionClaim {
            caller: "laptop",
            provider: member,
            member,
            model: "m",
            requested_model: "m",
            body_hash: "h",
            estimated_input_tokens: 1000,
            max_output_tokens: Some(4096),
        }
    }

    /// A settled cost of exactly `total` dollars and nothing else.
    fn settled_cost(total: i64) -> llm_proxy_protocol::core::Cost {
        llm_proxy_protocol::core::Cost {
            input: rust_decimal::Decimal::ZERO,
            output: rust_decimal::Decimal::ZERO,
            cache_creation: rust_decimal::Decimal::ZERO,
            cache_read: rust_decimal::Decimal::ZERO,
            reasoning: rust_decimal::Decimal::ZERO,
            total: rust_decimal::Decimal::new(total, 0),
        }
    }

    /// A state whose admission lives in a swap pair wired with a rebuilder
    /// over one shared backend, with that pair and its config: `laptop`
    /// has a $5 day budget and only `prov` is priced at startup.
    fn pair_admission_fixture() -> (AppConfig, AppState, Arc<SwappingAuthPair>) {
        let mut config = make_app_config();
        config.auth.clients.insert(
            "laptop".to_owned(),
            llm_proxy_core::ClientKeySpec::Policy {
                verifier: secrecy::SecretString::from(
                    "$argon2id$v=19$m=8,t=1,p=1$MDEyMzQ1Njc4OWFiY2RlZg$bi0KNLfLnc1qQxSai7uQDVMEMeSRpD/+rFoYCc/kku8",
                ),
                allow_models: Vec::new(),
                allow_providers: Vec::new(),
                limits: None,
                budget: Some(llm_proxy_core::KeyBudgetConfig {
                    usd_per_day: rust_decimal::Decimal::new(5, 0),
                    unestimatable: Default::default(),
                    assumed_max_output_tokens: 4096,
                }),
                windows: Vec::new(),
            },
        );
        let backend = Arc::new(llm_proxy_engine::MemoryAdmissionBackend::new());
        let initial =
            ProviderRegistry::from_providers(vec![priced_member("prov")]).expect("registry");
        let pair = Arc::new(SwappingAuthPair::new(
            Arc::new(ClientAuth::fail_closed()),
            Arc::new(llm_proxy_engine::PolicyAdmission::over_config_backend(
                &config.auth,
                &initial,
                Arc::clone(&backend) as Arc<dyn llm_proxy_engine::AdmissionBackend>,
            )),
        ));
        let rebuilder_auth = config.auth.clone();
        let rebuilder_backend = Arc::clone(&backend);
        let state = AppState::new(
            config.clone(),
            initial,
            ProviderAdapterRegistry::builtin(),
            ProxyClient::try_new().expect("client"),
            make_build_info(),
        )
        .expect("app state")
        .with_auth_pair(Arc::clone(&pair))
        .with_admission_rebuilder(move |providers| {
            Arc::new(llm_proxy_engine::PolicyAdmission::over_config_backend(
                &rebuilder_auth,
                providers,
                Arc::clone(&rebuilder_backend) as Arc<dyn llm_proxy_engine::AdmissionBackend>,
            ))
        });
        (config, state, pair)
    }

    /// A pair wired with an admission rebuilder refreshes its rules from
    /// the registry an engine is rebuilt over: a provider the startup
    /// registry did not price becomes estimable, and a lease reserved
    /// before the rebuild settles against the same backend (its spend
    /// still counts afterwards).
    #[tokio::test]
    async fn a_rebuilt_engine_refreshes_pair_admission_over_the_same_backend() {
        use llm_proxy_engine::{Admission, AdmissionOutcome};

        let (config, state, pair) = pair_admission_fixture();

        // Before the rebuild: `fresh` is unpriced, so the budgeted key
        // reserve is refused; `prov` reserves fine.
        let unpriced = pair
            .reserve(&laptop_claim("fresh"))
            .await
            .expect_err("no pricing for fresh at startup");
        assert!(
            matches!(
                unpriced,
                llm_proxy_engine::EngineError::BudgetExhausted { .. }
            ),
            "got {unpriced:?}"
        );
        let lease = pair
            .reserve(&laptop_claim("prov"))
            .await
            .expect("prov is priced");

        // Rebuild over a registry that adds the priced `fresh` provider.
        let reloaded =
            ProviderRegistry::from_providers(vec![priced_member("prov"), priced_member("fresh")])
                .expect("reloaded registry");
        state
            .build_engine_from_parts_with_config(&Arc::new(reloaded), HashMap::new(), &config)
            .expect("the rebuilt engine builds");

        // The build alone changed nothing live: the pair still enforces
        // the startup rules until the fresh step is installed together
        // with the engine swap (the reload path installs it immediately
        // before `swap_engine`, with no await between).
        let still_unpriced = pair
            .reserve(&laptop_claim("fresh"))
            .await
            .expect_err("the pair is untouched until the engine swap installs the fresh step");
        assert!(
            matches!(
                still_unpriced,
                llm_proxy_engine::EngineError::BudgetExhausted { .. }
            ),
            "got {still_unpriced:?}"
        );
        state.install_pending_pair_admission();
        // The pair now prices `fresh`...
        let fresh_lease = pair
            .reserve(&laptop_claim("fresh"))
            .await
            .expect("fresh is priced after the rebuild");
        pair.settle(
            &fresh_lease,
            &AdmissionOutcome {
                succeeded: true,
                usage: None,
                cost: None,
            },
        );

        // ...and the pre-rebuild lease settles on the same backend: its
        // $6 charge lands in the $5/day budget, so the next reserve fails.
        let billed = settled_cost(6);
        pair.settle(
            &lease,
            &AdmissionOutcome {
                succeeded: true,
                usage: None,
                cost: Some(&billed),
            },
        );
        let exhausted = pair
            .reserve(&laptop_claim("prov"))
            .await
            .expect_err("the settled $6 fills the $5 day budget");
        assert!(
            matches!(
                exhausted,
                llm_proxy_engine::EngineError::BudgetExhausted { .. }
            ),
            "counters survived the rebuild, got {exhausted:?}"
        );
    }
    #[tokio::test]
    async fn an_engine_rebuilt_by_the_state_keeps_the_sessions_pinned() {
        use llm_proxy_core::{AffinityConfig, PoolConfig, RetryConfig};

        let live = messages_member("live", cache_warm_upstream().await);
        // Port 9 refuses connections: the pool's first member never answers.
        let dead = messages_member("dead", "http://127.0.0.1:9/v1/messages".to_owned());
        let pool = PoolConfig {
            name: "pooled".to_owned(),
            members: vec!["dead".to_owned(), "live".to_owned()],
            strategy: Default::default(),
            weights: Default::default(),
            retry: RetryConfig {
                max_attempts: 1,
                backoff: Duration::from_millis(5),
                cooldown: Duration::from_secs(30),
                total_timeout: Duration::ZERO,
                hold: Duration::ZERO,
            },
            affinity: AffinityConfig {
                sticky: true,
                pin_after_cache_tokens: Some(1024),
                ..Default::default()
            },
            health: Default::default(),
        };
        let registry = ProviderRegistry::from_parts(vec![dead, live], vec![pool])
            .expect("registry with pools");
        let bus = Arc::new(RecordingBus::new());
        let state = AppState::new(
            make_app_config(),
            registry,
            ProviderAdapterRegistry::builtin(),
            ProxyClient::try_new().expect("client"),
            make_build_info(),
        )
        .expect("app state")
        .with_event_bus(Arc::clone(&bus) as Arc<dyn EventBus>);
        let registry = state.providers();

        // dead fails, and live's answer is worth a pin.
        let first = state
            .build_engine_from_parts(&registry, HashMap::new())
            .expect("the engine builds");
        first
            .execute(session_request(
                "pooled",
                Some("sess-reload"),
                "pinned-first",
            ))
            .await
            .expect("served by live");

        // The state's store still rests dead. Ended there, as a successful
        // probe would end it, dead is the rebuilt engine's first candidate
        // again: only the pin keeps the session on live.
        state.cooldowns().clear_provider("dead").await;
        let second = state
            .build_engine_from_parts(&registry, HashMap::new())
            .expect("the rebuilt engine builds");
        second
            .execute(session_request(
                "pooled",
                Some("sess-reload"),
                "pinned-again",
            ))
            .await
            .expect("served by live");
        second
            .execute(session_request("pooled", None, "anonymous"))
            .await
            .expect("served by live");

        assert_eq!(
            walked(&bus, "pinned-first"),
            [
                ("dead".to_owned(), AttemptOutcome::Failed),
                ("live".to_owned(), AttemptOutcome::Succeeded),
            ],
            "the first engine fails over to live, whose answer pins the session"
        );
        assert_eq!(
            walked(&bus, "pinned-again"),
            [("live".to_owned(), AttemptOutcome::Succeeded)],
            "the rebuilt engine goes straight to the pinned member"
        );
        assert_eq!(
            walked(&bus, "anonymous"),
            [
                ("dead".to_owned(), AttemptOutcome::Failed),
                ("live".to_owned(), AttemptOutcome::Succeeded),
            ],
            "without a session the rebuilt engine takes the configured order"
        );
    }

    /// Which members `request` tried, in order, and how each attempt ended.
    fn walked(bus: &RecordingBus, request_id: &str) -> Vec<(String, AttemptOutcome)> {
        bus.snapshot()
            .into_iter()
            .filter_map(|event| match event {
                ProxyEvent::AttemptCompleted(row) if row.request_id == request_id => {
                    Some((row.provider, row.outcome))
                }
                _ => None,
            })
            .collect()
    }

    /// The hot reload builds its engine through
    /// [`AppState::build_engine_from_parts_with_config`] and swaps it in. A
    /// rebuilt engine rests members in the state's store, so a cooldown the
    /// last engine wrote still holds.
    #[tokio::test]
    async fn a_rebuilt_engine_keeps_the_cooldowns_the_last_one_wrote() {
        use llm_proxy_core::{PoolConfig, RetryConfig};
        use llm_proxy_engine::CooldownReason;

        let live = messages_member("live", cache_warm_upstream().await);
        // Port 9 refuses connections: the member fails at once and rests
        // for the pool's cooldown.
        let dead = messages_member("dead", "http://127.0.0.1:9/v1/messages".to_owned());
        let pool = PoolConfig {
            name: "pooled".to_owned(),
            members: vec!["dead".to_owned(), "live".to_owned()],
            strategy: Default::default(),
            weights: Default::default(),
            retry: RetryConfig {
                max_attempts: 1,
                backoff: Duration::from_millis(5),
                cooldown: Duration::from_secs(30),
                total_timeout: Duration::ZERO,
                hold: Duration::ZERO,
            },
            affinity: Default::default(),
            health: Default::default(),
        };
        let registry = ProviderRegistry::from_parts(vec![dead, live], vec![pool])
            .expect("registry with pools");
        let bus = Arc::new(RecordingBus::new());
        let state = AppState::new(
            make_app_config(),
            registry,
            ProviderAdapterRegistry::builtin(),
            ProxyClient::try_new().expect("client"),
            make_build_info(),
        )
        .expect("app state")
        .with_event_bus(Arc::clone(&bus) as Arc<dyn EventBus>);
        // The first engine serves from the state's slot, as the daemon's does.
        let first = state.engine().expect("the engine builds");
        first
            .execute(session_request("pooled", None, "before-reload"))
            .await
            .expect("served by live");
        let registry = state.providers();

        let second = state
            .build_engine_from_parts_with_config(&registry, HashMap::new(), &make_app_config())
            .expect("the reloaded engine builds");
        let previous = state
            .swap_engine(Arc::clone(&second))
            .expect("the serving engine is what a swap hands back");
        assert!(
            Arc::ptr_eq(&previous, &first),
            "requests still holding the first engine finish on it"
        );
        state
            .engine()
            .expect("the engine slot holds the swapped-in engine")
            .execute(session_request("pooled", None, "after-reload"))
            .await
            .expect("served by live");

        assert_eq!(
            walked(&bus, "before-reload"),
            [
                ("dead".to_owned(), AttemptOutcome::Failed),
                ("live".to_owned(), AttemptOutcome::Succeeded),
            ],
            "the first engine finds dead down"
        );
        assert_eq!(
            walked(&bus, "after-reload"),
            [("live".to_owned(), AttemptOutcome::Succeeded)],
            "the rebuilt engine skips the member the last one rested, without asking it"
        );
        let resting: Vec<(String, Option<CooldownReason>)> = state
            .cooldowns()
            .resting(time::OffsetDateTime::now_utc())
            .await
            .into_iter()
            .map(|entry| (entry.provider, entry.reason))
            .collect();
        assert_eq!(
            resting,
            [("dead".to_owned(), Some(CooldownReason::UpstreamError))],
            "the store a reader lists is the one both engines rested members in"
        );
    }

    #[derive(Clone)]
    struct LogBuffer(Arc<std::sync::Mutex<Vec<u8>>>);

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuffer {
        type Writer = LogBufferGuard<'a>;

        fn make_writer(&'a self) -> Self::Writer {
            LogBufferGuard(
                self.0
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()),
            )
        }
    }

    struct LogBufferGuard<'a>(std::sync::MutexGuard<'a, Vec<u8>>);

    impl std::io::Write for LogBufferGuard<'_> {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// The logs AppState construction emits for an `[auth]` section,
    /// edited before the build: the fail-closed ERROR a genuinely invalid
    /// section earns, and no false one for a store-managed section.
    fn captured_auth_build_logs(edit: impl FnOnce(&mut llm_proxy_core::AuthConfig)) -> String {
        use std::sync::Mutex;
        use tracing_subscriber::layer::SubscriberExt;
        let mut cfg = make_app_config();
        edit(&mut cfg.auth);
        let buf = Arc::new(Mutex::new(Vec::<u8>::new()));
        let layer = tracing_subscriber::fmt::layer()
            .with_writer(LogBuffer(Arc::clone(&buf)))
            .with_ansi(false);
        let subscriber = tracing_subscriber::registry().with(layer);
        {
            let _guard = tracing::subscriber::set_default(subscriber);
            let _state = AppState::new(
                cfg,
                make_provider_registry(),
                ProviderAdapterRegistry::builtin(),
                ProxyClient::try_new().expect("client"),
                make_build_info(),
            )
            .expect("app state");
        }
        String::from_utf8(buf.lock().expect("buffer lock not poisoned").clone())
            .expect("captured bytes are UTF-8")
    }

    /// BUG 3: client-keys mode over an empty file client list is valid
    /// when a managed key store backs it — building the state must not
    /// log the fail-closed ERROR a genuinely invalid `[auth]` earns.
    #[test]
    fn a_store_backed_auth_builds_without_the_fail_closed_error_log() {
        let logs = captured_auth_build_logs(|auth| {
            auth.mode = llm_proxy_core::AuthMode::ClientKeys;
            auth.admin = Some(llm_proxy_core::AdminAuthConfig {
                token: secrecy::SecretString::from("admin-tok"),
                key_store: Some("managed-keys.db".into()),
            });
        });
        assert!(
            !logs.contains("invalid [auth] config"),
            "a store-managed deployment must not boot with a false auth ERROR, got: {logs}"
        );
    }

    /// A genuinely invalid `[auth]` (unparseable verifier) still logs the
    /// fail-closed ERROR — the fix must sharpen the diagnostic, not mute it.
    #[test]
    fn an_invalid_auth_config_still_logs_the_fail_closed_error() {
        let logs = captured_auth_build_logs(|auth| {
            auth.mode = llm_proxy_core::AuthMode::ClientKeys;
            auth.clients.insert(
                "laptop".to_owned(),
                llm_proxy_core::ClientKeySpec::Verifier(secrecy::SecretString::from(
                    "not-a-phc-string",
                )),
            );
        });
        assert!(
            logs.contains("invalid [auth] config") && logs.contains("failing closed"),
            "an invalid [auth] must still log the fail-closed ERROR, got: {logs}"
        );
    }

    #[test]
    fn app_state_debug_does_not_leak_client_verifiers() {
        use argon2::{Algorithm, Argon2, CustomizedPasswordHasher, Params, Version};
        let params = Params::new(8, 1, 1, None).expect("valid test params");
        let hasher = Argon2::new(Algorithm::Argon2id, Version::V0x13, params.clone());
        let phc = hasher
            .hash_password_customized(
                b"leakable-secret-tail",
                b"0123456789abcdef",
                Some(&argon2::ARGON2ID_IDENT),
                None,
                params,
            )
            .expect("hash token")
            .to_string();

        let mut cfg = make_app_config();
        cfg.auth.mode = llm_proxy_core::AuthMode::ClientKeys;
        cfg.auth.clients.insert(
            "laptop".to_owned(),
            llm_proxy_core::ClientKeySpec::Verifier(secrecy::SecretString::from(phc)),
        );
        let client_auth =
            crate::middleware::ClientAuth::from_config(&cfg.auth).expect("valid verifier");
        let state = AppState::new(
            cfg,
            make_provider_registry(),
            ProviderAdapterRegistry::builtin(),
            ProxyClient::try_new().expect("client"),
            make_build_info(),
        )
        .expect("app state")
        .with_client_auth(Arc::new(client_auth));
        let debug = format!("{state:?}");
        assert!(
            !debug.contains("leakable-secret-tail"),
            "client secret/verifier must not appear in Debug, got: {debug}"
        );
        assert!(debug.contains("laptop"), "key id may appear: {debug}");
    }

    #[cfg(feature = "guardrails")]
    mod guard_rules {
        use super::*;
        use llm_proxy_core::GuardrailsConfig;
        use llm_proxy_protocol::core::{CoreContent, CoreMessage, CoreRequest, CoreRole, ModelRef};

        fn bare_state() -> AppState {
            AppState::new(
                make_app_config(),
                make_provider_registry(),
                ProviderAdapterRegistry::builtin(),
                ProxyClient::try_new().expect("client"),
                make_build_info(),
            )
            .expect("app state")
        }

        fn section(toml_text: &str) -> GuardrailsConfig {
            toml::from_str(toml_text).expect("a [server.guardrails] section")
        }

        async fn text_after_guards(
            state: &AppState,
            guardrails: &GuardrailsConfig,
            text: &str,
        ) -> String {
            let mut core = CoreRequest {
                model: ModelRef {
                    requested: "m".to_owned(),
                    upstream: None,
                },
                system: Vec::new(),
                messages: vec![CoreMessage {
                    role: CoreRole::User,
                    content: vec![CoreContent::Text {
                        text: text.to_owned(),
                        cache: None,
                    }],
                }],
                tools: Vec::new(),
                tool_choice: None,
                sampling: Default::default(),
                stream: false,
                metadata: Default::default(),
                provider_hints: Default::default(),
            };
            for guard in state.guards_from(guardrails).expect("the guards build") {
                guard
                    .transform_request(&mut core)
                    .await
                    .expect("the transform runs");
            }
            match core.messages[0].content.first() {
                Some(CoreContent::Text { text, .. }) => text.clone(),
                other => panic!("text block expected, got {other:?}"),
            }
        }

        #[tokio::test]
        async fn an_empty_section_builds_no_guard() {
            let state = bare_state();
            assert!(
                state
                    .guards_from(&GuardrailsConfig::default())
                    .expect("no rules, nothing to fail")
                    .is_empty()
            );
        }

        #[tokio::test]
        async fn a_key_file_replaced_or_removed_after_the_first_build_changes_no_placeholder() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("keys").join("guardrails.key");
            let digest_rule = section(&format!(
                "key_file = \"{}\"\n\n[[rules]]\npattern = 'sk-[a-z0-9]+'\naction = \"mask\"\n",
                path.display()
            ));
            let state = bare_state();
            let prompt = "rotate sk-clientsecret77 now";
            let first = text_after_guards(&state, &digest_rule, prompt).await;
            assert!(
                first.starts_with("rotate [REDACTED:") && first.ends_with("] now"),
                "got {first}"
            );

            std::fs::write(&path, [9u8; 32]).unwrap();
            assert_eq!(
                text_after_guards(&state, &digest_rule, prompt).await,
                first,
                "another key on disk changes nothing for a running proxy"
            );
            std::fs::remove_file(&path).unwrap();
            assert_eq!(
                text_after_guards(&state, &digest_rule, prompt).await,
                first,
                "a removed key file changes nothing for a running proxy"
            );
        }

        #[tokio::test]
        async fn a_relative_key_file_is_taken_from_the_config_directory() {
            let dir = tempfile::tempdir().unwrap();
            let digest_rule = section(
                "key_file = \"keys/guardrails.key\"\n\n[[rules]]\npattern = 'a+'\naction = \
                 \"mask\"\n",
            );
            let state = bare_state().with_config_dir(dir.path().to_path_buf());
            let masked = text_after_guards(&state, &digest_rule, "aaa").await;
            assert!(masked.starts_with("[REDACTED:"), "got {masked}");

            let keys = dir.path().join("keys");
            let left: Vec<_> = std::fs::read_dir(&keys)
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect();
            assert_eq!(
                left,
                [std::ffi::OsString::from("guardrails.key")],
                "the key, and only the key, is created under the config directory"
            );
        }

        #[tokio::test]
        async fn a_key_file_of_the_wrong_length_fails_the_build_naming_it() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("guardrails.key");
            std::fs::write(&path, b"too short").unwrap();
            let digest_rule = section(&format!(
                "key_file = \"{}\"\n\n[[rules]]\npattern = 'a+'\naction = \"mask\"\n",
                path.display()
            ));
            let error = bare_state()
                .guards_from(&digest_rule)
                .expect_err("a key file of another length never serves");
            let shown = error.to_string();
            assert!(
                shown.contains("server.guardrails")
                    && shown.contains(&path.display().to_string())
                    && shown.contains("holds 9 bytes"),
                "the error names the section, the file and its length: {shown}"
            );
            assert_eq!(
                std::fs::read(&path).unwrap(),
                b"too short",
                "the file is left as it was"
            );
        }

        #[tokio::test]
        async fn a_digest_rule_with_no_key_file_fails_the_build() {
            let digest_rule = section("[[rules]]\npattern = 'a+'\naction = \"mask\"\n");
            let error = bare_state()
                .guards_from(&digest_rule)
                .expect_err("a digest placeholder needs a key");
            let shown = error.to_string();
            assert!(
                shown.contains("server.guardrails.rules[0]")
                    && shown.contains("server.guardrails.key_file is not set"),
                "got {shown}"
            );
        }

        #[tokio::test]
        async fn a_deny_rule_with_no_reason_fails_the_build() {
            let section = section("[[rules]]\npattern = 'a+'\naction = \"deny\"\n");
            let error = bare_state()
                .guards_from(&section)
                .expect_err("a deny rule needs its rejection");
            let shown = error.to_string();
            assert!(
                shown.contains("server.guardrails.rules[0].reason is required"),
                "got {shown}"
            );
        }
    }
}
