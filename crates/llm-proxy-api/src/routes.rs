use std::path::PathBuf;
use std::sync::Arc;

use axum::Json;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, FromRequest, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::from_fn_with_state;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde::Deserialize;
use serde::Serialize;
use time::OffsetDateTime;
use tower_http::catch_panic::CatchPanicLayer;
use tower_http::set_header::SetResponseHeaderLayer;
use tower_http::trace::TraceLayer;

use crate::auth::{AdminAuth, require_admin};
use llm_proxy_engine::{CooldownReason, Cooldowns};
use llm_proxy_storage::{
    GroupBy, IngestOutcome, MAX_PAGE_LIMIT, MAX_REPORTED_BODY_BYTES, ReportedUsage, RequestFilter,
    SourceFilter, UsageIngest, UsageReader, now_unix_millis,
};

const DEFAULT_WINDOW: std::time::Duration = std::time::Duration::from_secs(24 * 3600);

#[derive(Clone, Debug)]
pub(crate) struct UsageState {
    pub(crate) reader: UsageReader,
    pub(crate) ingest: UsageIngest,
    pub(crate) admin: AdminAuth,
    pub(crate) metrics: Option<Arc<llm_proxy_core::Metrics>>,
    pub(crate) cooldowns: Option<Arc<dyn Cooldowns>>,
}

/// Admin-authenticated `/usage` surface over the usage ledger, behind the
/// admin bearer token, and no response carries request bodies. The queries
/// are `GET`s. The one route that writes is `POST /usage/requests`, which
/// takes usage an app reports for calls it made straight to a vendor (ids,
/// counts and costs only); only [`UsageApi::router_with_ingest`] serves it,
/// and [`UsageApi::read_only_router`] leaves it out. With metrics attached,
/// the same surface also serves `/metrics` (Prometheus exposition, plan 07
/// step 7) behind the same token; with a cooldown store attached,
/// `/usage/cooldowns`.
#[derive(Debug)]
pub struct UsageApi {
    state: UsageState,
}

impl UsageApi {
    /// Build the `/usage` surface over the ledger at `db_path`, guarded by
    /// `admin_token`.
    #[must_use]
    pub fn new(db_path: impl Into<PathBuf>, admin_token: &str) -> Self {
        let db_path = db_path.into();
        Self {
            state: UsageState {
                reader: UsageReader::new(db_path.clone()),
                ingest: UsageIngest::new(db_path),
                admin: AdminAuth::new(admin_token),
                metrics: None,
                cooldowns: None,
            },
        }
    }

    /// Attach the runtime metrics registry, enabling the `/metrics` route
    /// (backlog 21).
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<llm_proxy_core::Metrics>) -> Self {
        self.state.metrics = Some(metrics);
        self
    }

    /// Attach the cooldown store, enabling the `/usage/cooldowns` route.
    #[must_use]
    pub fn with_cooldowns(mut self, cooldowns: Arc<dyn Cooldowns>) -> Self {
        self.state.cooldowns = Some(cooldowns);
        self
    }

    /// The `/usage` router with state applied: the queries only, every route
    /// a `GET`, for a listener that must stay read-only. Admin middleware
    /// and `nosniff`/`no-store`/panic-catch/trace layers are already applied.
    #[must_use = "the Router must be used with a server or merged into one"]
    pub fn read_only_router(self) -> axum::Router {
        self.built_router(false)
    }

    /// [`Self::read_only_router`] plus `POST /usage/requests`, the one route
    /// that writes. It belongs on the dedicated admin listener: a mount that
    /// reaches a wider network than that listener should take the read-only
    /// router.
    #[must_use = "the Router must be used with a server or merged into one"]
    pub fn router_with_ingest(self) -> axum::Router {
        self.built_router(true)
    }

    fn built_router(self, with_ingest: bool) -> axum::Router {
        let state = self.state;
        let requests = get(requests);
        let requests = if with_ingest {
            requests
                .post(ingest)
                .layer(DefaultBodyLimit::max(MAX_REPORTED_BODY_BYTES))
        } else {
            requests
        };
        let mut routes = axum::Router::new()
            .route("/usage/summary", get(summary))
            .route("/usage/requests", requests)
            .route("/usage/keys", get(keys));
        if state.metrics.is_some() {
            routes = routes.route("/metrics", get(prometheus_metrics));
        }
        if state.cooldowns.is_some() {
            routes = routes.route("/usage/cooldowns", get(cooldowns));
        }
        routes
            .layer(from_fn_with_state(state.clone(), require_admin))
            .layer(TraceLayer::new_for_http())
            .layer(SetResponseHeaderLayer::if_not_present(
                header::X_CONTENT_TYPE_OPTIONS,
                HeaderValue::from_static("nosniff"),
            ))
            // Authenticated API responses must never be cached by an
            // intermediary (backlog 37, after done-hub's CDN-cached-admin
            // bypass): `overriding`, so a value set anywhere along the path
            // cannot win. `Pragma` covers HTTP/1.0 shared caches that never
            // learned `Cache-Control`.
            .layer(SetResponseHeaderLayer::overriding(
                header::CACHE_CONTROL,
                HeaderValue::from_static("no-store"),
            ))
            .layer(SetResponseHeaderLayer::overriding(
                header::PRAGMA,
                HeaderValue::from_static("no-cache"),
            ))
            .layer(CatchPanicLayer::new())
            .with_state(state)
    }
}

/// Prometheus exposition of the runtime counters (backlog 21): the same
/// counters the admin API reports, in a scraper's format, behind the admin
/// token.
async fn prometheus_metrics(
    State(state): State<UsageState>,
) -> Result<axum::response::Response, UsageApiError> {
    let Some(metrics) = state.metrics else {
        return Err(UsageApiError::InvalidParam(
            "metrics are not attached to this surface".to_owned(),
        ));
    };
    let body = metrics.get_snapshot().to_prometheus_text();
    Ok((
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
        )],
        body,
    )
        .into_response())
}

#[derive(Serialize)]
struct CooldownsBody {
    now_ms: i64,
    resting: Vec<RestingBody>,
}

#[derive(Serialize)]
struct RestingBody {
    provider: String,
    credential_id: Option<String>,
    until_ms: i64,
    remaining_ms: i64,
    reason: Option<&'static str>,
}

fn unix_millis(at: OffsetDateTime) -> i64 {
    at.unix_timestamp()
        .saturating_mul(1000)
        .saturating_add(i64::from(at.millisecond()))
}

/// What the cooldown store is resting: every provider and credential, the
/// reason it rests and the moment it recovers. The ledger routes' unit,
/// unix milliseconds.
async fn cooldowns(State(state): State<UsageState>) -> Result<Json<CooldownsBody>, UsageApiError> {
    let Some(cooldowns) = state.cooldowns.as_ref() else {
        return Err(UsageApiError::InvalidParam(
            "no cooldown store is attached to this surface".to_owned(),
        ));
    };
    let now = OffsetDateTime::now_utc();
    let now_ms = unix_millis(now);
    let resting = cooldowns
        .resting(now)
        .await
        .into_iter()
        .map(|entry| {
            let until_ms = unix_millis(entry.until);
            RestingBody {
                provider: entry.provider,
                credential_id: entry.credential_id,
                until_ms,
                remaining_ms: until_ms - now_ms,
                reason: entry.reason.map(CooldownReason::as_str),
            }
        })
        .collect();
    Ok(Json(CooldownsBody { now_ms, resting }))
}

#[derive(Debug)]
pub(crate) enum UsageApiError {
    InvalidParam(String),
    Query(llm_proxy_storage::UsageQueryError),
    /// A post's body is over the ingest limit.
    PayloadTooLarge,
    /// A post did not say its body is JSON.
    UnsupportedMediaType,
    /// Writing reported usage to the ledger failed.
    Ingest(llm_proxy_storage::StorageError),
}

#[derive(Serialize)]
struct ErrorBody {
    error: ErrorDetail,
}

#[derive(Serialize)]
struct ErrorDetail {
    r#type: &'static str,
    message: String,
}

fn error_response(status: StatusCode, r#type: &'static str, message: String) -> Response {
    (
        status,
        Json(ErrorBody {
            error: ErrorDetail { r#type, message },
        }),
    )
        .into_response()
}

impl IntoResponse for UsageApiError {
    fn into_response(self) -> Response {
        match self {
            Self::InvalidParam(message) => {
                error_response(StatusCode::BAD_REQUEST, "invalid_request", message)
            }
            Self::Query(error) => {
                tracing::error!(error = %error, "usage ledger query failed");
                error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal_error",
                    "usage ledger query failed".to_owned(),
                )
            }
            Self::PayloadTooLarge => error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                "payload_too_large",
                format!("the body is over {MAX_REPORTED_BODY_BYTES} bytes"),
            ),
            Self::UnsupportedMediaType => error_response(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "unsupported_media_type",
                "send the records as JSON, with Content-Type: application/json".to_owned(),
            ),
            // The body is not logged: only the ledger's error is, and it
            // names a file, a statement or a lock, never a record.
            Self::Ingest(error) => {
                tracing::error!(error = %error, "usage ledger write failed");
                error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal_error",
                    "usage ledger write failed".to_owned(),
                )
            }
        }
    }
}

#[derive(Deserialize)]
struct SummaryParams {
    window: Option<String>,
    group_by: Option<String>,
    source: Option<String>,
}

#[derive(Serialize)]
struct SummaryBody {
    since_ms: i64,
    until_ms: i64,
    group_by: &'static str,
    groups: Vec<llm_proxy_storage::SummaryGroup>,
}

/// The `source` query parameter: which rows a view covers, observed only by
/// default. Shared with the admin surface so both answer a bad value with
/// the same message.
///
/// # Errors
///
/// The message naming the accepted values when `raw` is present and is not
/// one of them.
pub fn parse_source_filter(raw: Option<&str>) -> Result<SourceFilter, String> {
    match raw {
        None => Ok(SourceFilter::Observed),
        Some(raw) => SourceFilter::parse(raw)
            .ok_or_else(|| format!("source must be one of observed, reported, all; got {raw:?}")),
    }
}

async fn summary(
    State(state): State<UsageState>,
    Query(params): Query<SummaryParams>,
) -> Result<Json<SummaryBody>, UsageApiError> {
    let until_ms = now_unix_millis();
    let window_ms = match &params.window {
        None => DEFAULT_WINDOW.as_millis(),
        Some(raw) => {
            let parsed = humantime::parse_duration(raw).map_err(|_parse_error| {
                UsageApiError::InvalidParam(format!(
                    "window must be a duration like \"1h\" or \"30m\", got {raw:?}"
                ))
            })?;
            if parsed.is_zero() {
                return Err(UsageApiError::InvalidParam(
                    "window must be a positive duration".to_owned(),
                ));
            }
            parsed.as_millis()
        }
    };
    let since_ms = until_ms.saturating_sub(i64::try_from(window_ms).unwrap_or(i64::MAX));
    let group = match params.group_by.as_deref() {
        None | Some("provider") => GroupBy::Provider,
        Some(other) => GroupBy::parse(other).ok_or_else(|| {
            UsageApiError::InvalidParam(format!(
                "group_by must be one of provider, model, caller; got {other:?}"
            ))
        })?,
    };
    let groups = state
        .reader
        .summary(
            since_ms,
            group,
            parse_source_filter(params.source.as_deref()).map_err(UsageApiError::InvalidParam)?,
        )
        .await
        .map_err(UsageApiError::Query)?;
    Ok(Json(SummaryBody {
        since_ms,
        until_ms,
        group_by: group.as_str(),
        groups,
    }))
}

#[derive(Deserialize)]
struct RequestsParams {
    since: Option<String>,
    until: Option<String>,
    provider: Option<String>,
    limit: Option<i64>,
    cursor: Option<String>,
    source: Option<String>,
}

#[derive(Serialize)]
struct RequestsBody {
    rows: Vec<llm_proxy_storage::RequestRow>,
    next_cursor: Option<String>,
}

fn parse_rfc3339_ms(name: &str, raw: &str) -> Result<i64, String> {
    use time::format_description::well_known::Rfc3339;
    time::OffsetDateTime::parse(raw, &Rfc3339)
        .map(|ts| {
            ts.unix_timestamp()
                .saturating_mul(1000)
                .saturating_add(i64::from(ts.millisecond()))
        })
        .map_err(|_parse_error| {
            format!("{name} must be an RFC 3339 timestamp like 2026-01-02T03:04:05Z, got {raw:?}")
        })
}

fn parse_cursor(raw: &str) -> Result<(i64, String), String> {
    let malformed = || "cursor is malformed; pass back the next_cursor value unchanged".to_owned();
    let Some((ts, id)) = raw.split_once(':') else {
        return Err(malformed());
    };
    let ts: i64 = ts.parse().map_err(|_parse_error| malformed())?;
    if id.is_empty() {
        return Err(malformed());
    }
    Ok((ts, id.to_owned()))
}

/// The validated `since`/`until`/`limit`/`cursor` window of
/// `GET /usage/requests`, shared by this crate's route and the admin
/// surface's so both page and refuse identically.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestsWindow {
    /// Rows at or after this UNIX-epoch millisecond timestamp, when
    /// `since` was given.
    pub since_ms: Option<i64>,
    /// Rows before this UNIX-epoch millisecond timestamp, when `until`
    /// was given.
    pub until_ms: Option<i64>,
    /// Page size: 100 unless given, between 1 and the ledger's maximum.
    pub limit: i64,
    /// `(timestamp_ms, request_id)` of the last row of the previous page,
    /// when `cursor` was given.
    pub cursor: Option<(i64, String)>,
}

/// Validates the `since`, `until`, `limit` and `cursor` query parameters
/// of `GET /usage/requests`.
///
/// # Errors
///
/// The message naming the offending parameter when a timestamp is not
/// RFC 3339, `since` is not before `until`, `limit` is out of range, or
/// `cursor` is not a `next_cursor` value this API issued.
pub fn parse_requests_window(
    since: Option<&str>,
    until: Option<&str>,
    limit: Option<i64>,
    cursor: Option<&str>,
) -> Result<RequestsWindow, String> {
    let since_ms = match since {
        Some(raw) => Some(parse_rfc3339_ms("since", raw)?),
        None => None,
    };
    let until_ms = match until {
        Some(raw) => Some(parse_rfc3339_ms("until", raw)?),
        None => None,
    };
    if let (Some(since), Some(until)) = (since_ms, until_ms)
        && since >= until
    {
        return Err("since must be before until".to_owned());
    }
    let limit = limit.unwrap_or(100);
    if !(1..=MAX_PAGE_LIMIT).contains(&limit) {
        return Err(format!(
            "limit must be between 1 and {MAX_PAGE_LIMIT}, got {limit}"
        ));
    }
    let cursor = match cursor {
        Some(raw) => Some(parse_cursor(raw)?),
        None => None,
    };
    Ok(RequestsWindow {
        since_ms,
        until_ms,
        limit,
        cursor,
    })
}

async fn requests(
    State(state): State<UsageState>,
    Query(params): Query<RequestsParams>,
) -> Result<Json<RequestsBody>, UsageApiError> {
    let window = parse_requests_window(
        params.since.as_deref(),
        params.until.as_deref(),
        params.limit,
        params.cursor.as_deref(),
    )
    .map_err(UsageApiError::InvalidParam)?;
    let page = state
        .reader
        .requests(RequestFilter {
            since_ms: window.since_ms,
            until_ms: window.until_ms,
            provider: params.provider,
            limit: window.limit,
            cursor: window.cursor,
            source: parse_source_filter(params.source.as_deref())
                .map_err(UsageApiError::InvalidParam)?,
        })
        .await
        .map_err(UsageApiError::Query)?;
    Ok(Json(RequestsBody {
        rows: page.rows,
        next_cursor: page.next_cursor,
    }))
}

#[derive(Serialize)]
struct IngestBody {
    results: Vec<IngestOutcome>,
}

/// Whether the request says its body is JSON: `application/json`, or a type
/// ending in `+json`, in either case and with any parameters.
fn is_json_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(|value| {
            value
                .split(';')
                .next()
                .unwrap_or_default()
                .trim()
                .to_ascii_lowercase()
        })
        .is_some_and(|essence| essence == "application/json" || essence.ends_with("+json"))
}

/// Handles `POST /usage/requests`: validates the JSON content type, reads the
/// bounded body, parses the batch, and writes it to `ingest`. Shared by the
/// `/usage` API and the admin surface so both answer identically.
pub async fn ingest_usage_request(ingest: &UsageIngest, req: axum::extract::Request) -> Response {
    match ingest_inner(ingest, req).await {
        Ok(body) => Json(body).into_response(),
        Err(error) => error.into_response(),
    }
}

/// `POST /usage/requests`: usage an app reports for calls it made straight
/// to a vendor, in one bounded batch. The body is read whole and checked
/// before anything is written, so one bad record refuses the batch and the
/// answer names that record and its field, never a byte of the body.
async fn ingest(State(state): State<UsageState>, req: axum::extract::Request) -> Response {
    ingest_usage_request(&state.ingest, req).await
}

async fn ingest_inner(
    ingest: &UsageIngest,
    req: axum::extract::Request,
) -> Result<IngestBody, UsageApiError> {
    if !is_json_content_type(req.headers()) {
        return Err(UsageApiError::UnsupportedMediaType);
    }
    // The body is read whole under the route's limit, and a refusal to
    // read it is answered in this surface's error shape, not the
    // extractor's plain text.
    let body = match Bytes::from_request(req, &()).await {
        Ok(body) => body,
        Err(rejection) if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => {
            return Err(UsageApiError::PayloadTooLarge);
        }
        Err(_) => {
            return Err(UsageApiError::InvalidParam(
                "the body could not be read".to_owned(),
            ));
        }
    };
    let records = ReportedUsage::parse_batch(&body, OffsetDateTime::now_utc())
        .map_err(|invalid| UsageApiError::InvalidParam(invalid.to_string()))?;
    let results = ingest
        .ingest(&records)
        .await
        .map_err(UsageApiError::Ingest)?;
    Ok(IngestBody { results })
}

#[derive(Serialize)]
struct KeysBody {
    callers: Vec<llm_proxy_storage::CallerSummary>,
}

async fn keys(State(state): State<UsageState>) -> Result<Json<KeysBody>, UsageApiError> {
    let callers = state.reader.callers().await.map_err(UsageApiError::Query)?;
    Ok(Json(KeysBody { callers }))
}
