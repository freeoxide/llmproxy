//! The axum wiring for `llm-proxy`: routes and error mapping only. The
//! request lifecycle lives in `llm-proxy-engine`; this crate binds it to
//! HTTP, decodes client dialects, and renders errors.

#![deny(missing_docs)]

/// The live (authenticator, admission rules) pair, atomically swapped
/// together. Private module: [`SwappingAuthPair`] is exported once, at the
/// crate root, so it has exactly one external path.
mod auth_pair;
/// Host/Origin validation under anonymous auth (DNS-rebinding defense).
pub mod host_guard;
/// Ingress self-loop refusal (508 on requests carrying the egress hop marker).
pub mod loop_guard;
/// Middleware components (auth, rate limiter, request ID, IP extraction).
mod middleware;
/// Route handlers and router composition.
pub mod routes;
/// Graceful shutdown signal.
mod shutdown;
/// Shared application state and build metadata.
mod state;

pub use auth_pair::SwappingAuthPair;
pub use middleware::{
    CallerId, ClientAuth, ClientAuthError, OptionalConnectInfo, RateLimiter, RequestId,
    RequestIdGenerator, get_client_ip,
};
pub use shutdown::shutdown_signal;
pub use state::{AppState, BuildInfo};

use axum::Router;

/// Build the application router for the given state.
#[must_use = "the Router must be used with a server"]
pub fn build_router(state: AppState) -> Router {
    routes::router(state)
}

/// The `/usage` surface behind the `[auth.admin]` token, or `None` when no
/// `[auth.admin]` token or `[storage]` is configured.
#[cfg(feature = "admin")]
fn usage_api(state: &AppState) -> Option<llm_proxy_api::UsageApi> {
    use secrecy::ExposeSecret as _;
    let admin = state.app_config().auth.admin.as_ref()?;
    let storage = state.app_config().storage.as_ref()?;
    Some(
        llm_proxy_api::UsageApi::new(storage.path.clone(), admin.token.expose_secret())
            .with_metrics(std::sync::Arc::clone(state.metrics()))
            .with_cooldowns(std::sync::Arc::clone(state.cooldowns())),
    )
}

/// Build the `/usage` router for the dedicated admin listener, behind the
/// `[auth.admin]` token.
///
/// Returns `None` when no `[auth.admin]` token or `[storage]` is configured
/// or the `admin` cargo feature is off. The queries are `GET`s; the one
/// route that writes is `POST /usage/requests`, which takes usage an app
/// reports for calls it made straight to a vendor. `/usage/cooldowns` lists
/// what the state's cooldown store is resting, why, and until when.
///
/// Metrics (plan 07 step 7) is `Snapshot::to_prometheus_text` + a
/// token-gated `/metrics` route: on the `admin-ui` dedicated admin listener
/// (no `[storage]` needed), and on the `/usage` surface (dedicated or
/// `admin_on_main_listener`) when `[storage]` is configured — served here
/// behind the same admin token.
#[must_use = "the Router must be used with a server"]
pub fn admin_router_with_ingest(_state: &AppState) -> Option<Router> {
    #[cfg(feature = "admin")]
    {
        usage_api(_state).map(llm_proxy_api::UsageApi::router_with_ingest)
    }
    #[cfg(not(feature = "admin"))]
    {
        None
    }
}

/// Build the `/usage` router that `admin_on_main_listener` mounts on the
/// main listener: the same queries as [`admin_router_with_ingest`] and no
/// route that writes. `POST /usage/requests` is served on the dedicated
/// admin listener alone, because the main listener is the one that can
/// face a wider network than the operator's own.
///
/// Returns `None` under the same conditions as [`admin_router_with_ingest`].
#[must_use = "the Router must be used with a server"]
pub fn read_only_admin_router(_state: &AppState) -> Option<Router> {
    #[cfg(feature = "admin")]
    {
        usage_api(_state).map(llm_proxy_api::UsageApi::read_only_router)
    }
    #[cfg(not(feature = "admin"))]
    {
        None
    }
}
