//! The admin REST routes and their JSON handlers (shared verbatim with
//! the MCP tools): key management, the sanitized config view, and the
//! usage views over the ledger, which take one write: `POST
//! /usage/requests`, for usage an app reports. `/usage/cooldowns` reads the
//! cooldown store.

use std::collections::HashMap;
use std::sync::Arc;

use axum::Router;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::from_fn_with_state;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use llm_proxy_engine::CooldownReason;
use llm_proxy_storage::{
    MAX_PAGE_LIMIT, MAX_REPORTED_BODY_BYTES, RequestFilter, RequestsPage, SourceFilter, UsageIngest,
};
use serde_json::{Value, json};
use time::OffsetDateTime;
use tower_http::catch_panic::CatchPanicLayer;
use tower_http::set_header::SetResponseHeaderLayer;
use tower_http::trace::TraceLayer;

use crate::AdminSurface;
use crate::auth::NO_STORE;
use crate::keys::{IssuedKey, KeyPolicyInput};
use crate::mcp;
use crate::ui;

#[derive(Clone)]
pub(crate) struct AdminState {
    pub(crate) surface: Arc<AdminSurface>,
}

pub(crate) fn router(surface: AdminSurface) -> Router {
    let auth = Arc::clone(&surface.auth);
    let state = AdminState {
        surface: Arc::new(surface),
    };
    let mut routes = Router::new()
        .route("/", get(ui::index))
        .route("/keys", get(list_keys).post(create_key))
        .route("/keys/{key_id}/revoke", post(revoke_key))
        .route("/config", get(get_config))
        .route("/usage/summary", get(usage_summary))
        .route(
            "/usage/requests",
            get(usage_requests)
                .post(usage_ingest)
                .layer(DefaultBodyLimit::max(MAX_REPORTED_BODY_BYTES)),
        )
        .route("/usage/keys", get(usage_keys))
        .route("/mcp", post(mcp::endpoint));
    // Like `UsageApi`, the route does not exist unless the metrics
    // registry was attached, so the surface shape is unchanged for
    // embedders that never call `AdminSurface::metrics`.
    if state.surface.metrics.is_some() {
        routes = routes.route("/metrics", get(prometheus_metrics));
    }
    if state.surface.cooldowns_ref().is_some() {
        routes = routes.route("/usage/cooldowns", get(usage_cooldowns));
    }
    routes
        .layer(from_fn_with_state(auth, crate::auth::require_admin))
        .layer(TraceLayer::new_for_http())
        .layer(SetResponseHeaderLayer::overriding(
            header::X_CONTENT_TYPE_OPTIONS,
            HeaderValue::from_static("nosniff"),
        ))
        // Authenticated admin data must never be cached by an
        // intermediary (backlog 37).
        .layer(SetResponseHeaderLayer::overriding(
            header::CACHE_CONTROL,
            NO_STORE,
        ))
        .layer(SetResponseHeaderLayer::overriding(
            header::PRAGMA,
            HeaderValue::from_static("no-cache"),
        ))
        .layer(CatchPanicLayer::new())
        .with_state(state)
}

/// Prometheus exposition of the runtime counters (plan 07 step 7),
/// behind the admin token like every other route on this surface. The
/// route exists only when `AdminSurface::metrics` was called, so the
/// missing-registry arm is unreachable through the router.
async fn prometheus_metrics(State(state): State<AdminState>) -> Response {
    let Some(metrics) = state.surface.metrics_ref() else {
        return admin_error("no metrics were attached to this surface".to_owned());
    };
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
        )],
        metrics.get_snapshot().to_prometheus_text(),
    )
        .into_response()
}

async fn list_keys(State(state): State<AdminState>) -> Response {
    match list_keys_json(&state.surface) {
        Ok(keys) => (StatusCode::OK, axum::Json(json!({ "keys": keys }))).into_response(),
        Err(error) => admin_error(error),
    }
}

pub(crate) fn list_keys_json(surface: &AdminSurface) -> Result<Value, String> {
    let keys = surface
        .keys_ref()
        .ok_or_else(|| "no key store was attached to this surface".to_owned())?
        .list()
        .map_err(|error| format!("the key store failed: {error}"))?;
    serde_json::to_value(keys).map_err(|error| format!("serializing key records: {error}"))
}

async fn create_key(
    State(state): State<AdminState>,
    axum::Json(policy): axum::Json<KeyPolicyInput>,
) -> Response {
    // Argon2id and the SQLite insert are blocking work: run them on the
    // blocking pool, never on a Tokio worker. The closure owns its surface
    // clone; no lock is held across the await.
    let surface = Arc::clone(&state.surface);
    let joined = tokio::task::spawn_blocking(move || create_key_json(&surface, &policy)).await;
    match joined {
        Ok(Ok(issued)) => {
            use secrecy::ExposeSecret;
            (
                StatusCode::CREATED,
                axum::Json(json!({
                    "key_id": issued.key_id,
                    "token": issued.token.expose_secret(),
                    "created_at": issued.created_at,
                    "note": "the token is shown once; store it now",
                })),
            )
                .into_response()
        }
        Ok(Err(error)) => action_error(error),
        Err(join_error) => action_error(AdminActionError::internal(format!(
            "issuing the key failed: {join_error}"
        ))),
    }
}

/// An admin action failure with the HTTP status the client earned: the
/// operator's own input mistake is a 4xx, a broken surface or store is a
/// `500`. The MCP tools map 4xx to JSON-RPC `-32602` and the rest to
/// `-32603`.
pub(crate) struct AdminActionError {
    pub(crate) status: StatusCode,
    pub(crate) message: String,
}

impl AdminActionError {
    pub(crate) fn invalid(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
        }
    }

    pub(crate) fn internal(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: message.into(),
        }
    }

    /// Renders the JSON error body the REST routes answer with.
    pub(crate) fn into_response(self) -> Response {
        let kind = if self.status.is_client_error() {
            "invalid_request_error"
        } else {
            "internal_error"
        };
        (
            self.status,
            axum::Json(json!({
                "error": { "type": kind, "message": self.message },
            })),
        )
            .into_response()
    }
}

fn action_error(error: AdminActionError) -> Response {
    error.into_response()
}

pub(crate) fn create_key_json(
    surface: &AdminSurface,
    policy: &KeyPolicyInput,
) -> Result<IssuedKey, AdminActionError> {
    surface
        .keys_ref()
        .ok_or_else(|| AdminActionError::internal("no key store was attached to this surface"))?
        .create(policy)
        .map_err(|error| {
            let status = match &error {
                crate::keys::ManagedKeyError::InvalidPolicy(_) => StatusCode::BAD_REQUEST,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            AdminActionError {
                status,
                message: format!("issuing the key failed: {error}"),
            }
        })
}

async fn revoke_key(State(state): State<AdminState>, Path(key_id): Path<String>) -> Response {
    // The SQLite update runs on the blocking pool with the issuance.
    let surface = Arc::clone(&state.surface);
    let store_key_id = key_id.clone();
    let joined =
        tokio::task::spawn_blocking(move || revoke_key_json(&surface, &store_key_id)).await;
    match joined {
        Ok(Ok(())) => (StatusCode::OK, axum::Json(json!({ "revoked": key_id }))).into_response(),
        Ok(Err(error)) => action_error(error),
        Err(join_error) => action_error(AdminActionError::internal(format!(
            "revoking the key failed: {join_error}"
        ))),
    }
}

pub(crate) fn revoke_key_json(
    surface: &AdminSurface,
    key_id: &str,
) -> Result<(), AdminActionError> {
    let store = surface
        .keys_ref()
        .ok_or_else(|| AdminActionError::internal("no key store was attached to this surface"))?;
    store.revoke(key_id).map_err(|error| {
        let status = match &error {
            crate::keys::ManagedKeyError::UnknownKey(_) => StatusCode::NOT_FOUND,
            crate::keys::ManagedKeyError::AlreadyRevoked(_) => StatusCode::CONFLICT,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        AdminActionError {
            status,
            message: format!("revoking the key failed: {error}"),
        }
    })
}

async fn get_config(State(state): State<AdminState>) -> Response {
    match state.surface.config_ref() {
        Some(config) => (
            StatusCode::OK,
            axum::Json(crate::config_view::sanitize_config(config)),
        )
            .into_response(),
        None => admin_error("no config was attached to this surface".to_owned()),
    }
}

/// The usage summary over a humantime window, grouped by provider, model
/// or caller, over the rows `source` covers: the shape the REST route and
/// the MCP tool share.
pub(crate) async fn usage_summary_json(
    surface: &AdminSurface,
    window: &str,
    group_by: &str,
    source: SourceFilter,
) -> Result<Value, AdminActionError> {
    use llm_proxy_storage::{GroupBy, now_unix_millis};
    let reader = surface.usage_ref().ok_or_else(|| {
        AdminActionError::internal("no usage views were attached to this surface")
    })?;
    let parsed = humantime::parse_duration(window).map_err(|parse_error| {
        AdminActionError::invalid(format!(
            "window must be a duration like \"24h\", got {window:?} ({parse_error})"
        ))
    })?;
    if parsed.is_zero() {
        return Err(AdminActionError::invalid(
            "window must be a positive duration",
        ));
    }
    let group = GroupBy::parse(group_by).ok_or_else(|| {
        AdminActionError::invalid(format!(
            "group_by must be one of provider, model, caller; got {group_by:?}"
        ))
    })?;
    let until_ms = now_unix_millis();
    let since_ms = until_ms.saturating_sub(i64::try_from(parsed.as_millis()).unwrap_or(i64::MAX));
    let groups = reader
        .summary(since_ms, group, source)
        .await
        .map_err(|error| {
            AdminActionError::internal(format!("the usage ledger query failed: {error}"))
        })?;
    serde_json::to_value(json!({
        "since_ms": since_ms,
        "until_ms": until_ms,
        "group_by": group.as_str(),
        "groups": groups,
    }))
    .map_err(|error| AdminActionError::internal(format!("serializing the summary: {error}")))
}

#[derive(serde::Deserialize)]
struct SummaryParams {
    window: Option<String>,
    group_by: Option<String>,
    source: Option<String>,
}

/// The `source` query parameter of the usage views: the proxy's rows only
/// unless it names another source. Parsed by the `/usage` API's parser so
/// both surfaces refuse a bad value with the same message.
fn source_param(raw: Option<&str>) -> Result<SourceFilter, AdminActionError> {
    llm_proxy_api::parse_source_filter(raw).map_err(AdminActionError::invalid)
}

async fn usage_summary(
    State(state): State<AdminState>,
    Query(params): Query<SummaryParams>,
) -> Response {
    let source = match source_param(params.source.as_deref()) {
        Ok(source) => source,
        Err(error) => return action_error(error),
    };
    match usage_summary_json(
        &state.surface,
        params.window.as_deref().unwrap_or("24h"),
        params.group_by.as_deref().unwrap_or("provider"),
        source,
    )
    .await
    {
        Ok(summary) => (StatusCode::OK, axum::Json(summary)).into_response(),
        Err(error) => action_error(error),
    }
}

async fn usage_requests(
    State(state): State<AdminState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    match usage_requests_page(&state.surface, &params).await {
        Ok(page) => (
            StatusCode::OK,
            axum::Json(json!({ "rows": page.rows, "next_cursor": page.next_cursor })),
        )
            .into_response(),
        Err(error) => action_error(error),
    }
}

/// One page of request rows over the usage ledger: at most `limit` rows
/// (100 unless given, never more than [`MAX_PAGE_LIMIT`]) for `provider`
/// when it is given, bounded by `since`/`until` and continued with
/// `cursor` — validated by the `/usage` API's own parser, so both surfaces
/// page and refuse identically. A `limit` that is not such an integer is
/// the client's `400`; a missing usage reader or a failed query is a `500`.
async fn usage_requests_page(
    surface: &AdminSurface,
    params: &HashMap<String, String>,
) -> Result<RequestsPage, AdminActionError> {
    let reader = surface.usage_ref().ok_or_else(|| {
        AdminActionError::internal("no usage views were attached to this surface")
    })?;
    // The query arrives as strings here; only the integer spelling is this
    // surface's to refuse — the range, bounds and cursor refuse through
    // the shared parser below.
    let limit = match params.get("limit") {
        Some(raw) => Some(raw.parse::<i64>().map_err(|parse_error| {
            AdminActionError::invalid(format!(
                "limit must be an integer between 1 and {MAX_PAGE_LIMIT}, got {raw:?} ({parse_error})"
            ))
        })?),
        None => None,
    };
    let window = llm_proxy_api::parse_requests_window(
        params.get("since").map(String::as_str),
        params.get("until").map(String::as_str),
        limit,
        params.get("cursor").map(String::as_str),
    )
    .map_err(AdminActionError::invalid)?;
    // Observed rows only unless asked otherwise: a reported caller is a
    // label an app chose, not a key.
    let source = source_param(params.get("source").map(String::as_str))?;
    reader
        .requests(RequestFilter {
            since_ms: window.since_ms,
            until_ms: window.until_ms,
            provider: params.get("provider").cloned(),
            limit: window.limit,
            cursor: window.cursor,
            source,
        })
        .await
        .map_err(|error| {
            AdminActionError::internal(format!("the usage ledger query failed: {error}"))
        })
}

/// `POST /usage/requests` answers what the `/usage` API's route answers:
/// for each reported record, whether it was stored, or the row that already
/// held its id.
async fn usage_ingest(State(state): State<AdminState>, req: axum::extract::Request) -> Response {
    let Some(reader) = state.surface.usage_ref() else {
        return admin_error("no usage views were attached to this surface".to_owned());
    };
    let ingest = UsageIngest::new(reader.path());
    llm_proxy_api::ingest_usage_request(&ingest, req).await
}

async fn usage_keys(State(state): State<AdminState>) -> Response {
    let reader = match state.surface.usage_ref() {
        Some(reader) => reader,
        None => return admin_error("no usage views were attached to this surface".to_owned()),
    };
    match reader.callers().await {
        Ok(callers) => (StatusCode::OK, axum::Json(json!({ "callers": callers }))).into_response(),
        Err(error) => admin_error(format!("the usage ledger query failed: {error}")),
    }
}

fn unix_millis(at: OffsetDateTime) -> i64 {
    at.unix_timestamp()
        .saturating_mul(1000)
        .saturating_add(i64::from(at.millisecond()))
}

/// The same JSON as the `/usage` API's `/usage/cooldowns`: what the store
/// is resting, the reason and the moment it recovers, in unix milliseconds.
async fn usage_cooldowns(State(state): State<AdminState>) -> Response {
    let Some(cooldowns) = state.surface.cooldowns_ref() else {
        return admin_error("no cooldown store was attached to this surface".to_owned());
    };
    let now = OffsetDateTime::now_utc();
    let now_ms = unix_millis(now);
    let resting = cooldowns
        .resting(now)
        .await
        .into_iter()
        .map(|entry| {
            let until_ms = unix_millis(entry.until);
            json!({
                "provider": entry.provider,
                "credential_id": entry.credential_id,
                "until_ms": until_ms,
                "remaining_ms": until_ms - now_ms,
                "reason": entry.reason.map(CooldownReason::as_str),
            })
        })
        .collect::<Vec<Value>>();
    (
        StatusCode::OK,
        axum::Json(json!({ "now_ms": now_ms, "resting": resting })),
    )
        .into_response()
}

fn admin_error(message: impl Into<String>) -> Response {
    let message = message.into();
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        axum::Json(json!({
            "error": { "type": "internal_error", "message": message },
        })),
    )
        .into_response()
}
