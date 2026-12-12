//! Read-only queries over the persistent usage ledger (the `requests`
//! table written by [`crate::SqliteEventBus`]). The admin API crate surfaces
//! these over HTTP; nothing here writes.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::Connection;
use rusqlite::OpenFlags;
use rusqlite::OptionalExtension;
use rusqlite::types::Value as SqlValue;
use serde::Serialize;
use time::OffsetDateTime;

const SQLITE_BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// The rows the proxy wrote about its own requests: a `source` that is NULL
/// belongs to a row from before the column existed, or one the proxy has
/// only received or failed, and reads as observed.
const OBSERVED_ROWS: &str = "COALESCE(source, 'observed') = 'observed'";

/// The columns of a request row as [`map_request_row`] reads them, by
/// position. A new column goes at the end. `{now_ms}` stands for the query
/// time, which [`columns_at`] fills in.
const REQUEST_COLUMNS: &str = "request_id, received_at, completed_at, caller, provider, \
     route_kind, client_protocol, streaming, model_requested, model_upstream, input_tokens, \
     output_tokens, reasoning_tokens, cache_read_tokens, cache_creation_tokens, \
     usage_provenance, cost_input, cost_output, cost_cache_creation, cost_cache_read, \
     cost_reasoning, cost_total, stop_reason, error_kind, http_status, latency_ms, \
     body_hash, cache_hit, COALESCE(received_at, completed_at) AS ts, \
     CASE WHEN completed_at IS NULL THEN 'in_flight' \
          WHEN error_kind IS NOT NULL THEN 'failed' \
          ELSE 'completed' END AS state, \
     CASE WHEN completed_at IS NULL THEN {now_ms} - received_at ELSE NULL END AS elapsed_ms, \
     ttft_ms, cache_creation_1h_tokens, source";

/// Ceiling on the number of rows one `/usage/requests` page may return.
pub const MAX_PAGE_LIMIT: i64 = 1000;

/// Failures from querying the usage ledger.
#[derive(Debug, thiserror::Error)]
pub enum UsageQueryError {
    /// The SQLite query failed.
    #[error("usage ledger query failed: {0}")]
    Sqlite(#[from] rusqlite::Error),
    /// A stored cost value is not a valid decimal.
    #[error("usage ledger cost value is not a valid decimal: {0}")]
    Cost(String),
    /// The blocking query task failed.
    #[error("usage ledger query task failed: {0}")]
    Task(String),
}

/// The grouping key for usage summaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupBy {
    /// Group by provider name.
    Provider,
    /// Group by requested model.
    Model,
    /// Group by caller identity.
    Caller,
}

impl GroupBy {
    const fn column(self) -> &'static str {
        match self {
            Self::Provider => "provider",
            Self::Model => "model_requested",
            Self::Caller => "caller",
        }
    }

    /// Parse the query-parameter spelling (`provider`, `model`, `caller`).
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "provider" => Some(Self::Provider),
            "model" => Some(Self::Model),
            "caller" => Some(Self::Caller),
            _ => None,
        }
    }

    /// The query-parameter spelling of this grouping.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Provider => "provider",
            Self::Model => "model",
            Self::Caller => "caller",
        }
    }
}

/// Where a ledger row came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RowSource {
    /// The proxy wrote it about a request it handled.
    Observed,
    /// An app posted it for a call it made straight to a vendor.
    Reported,
}

impl RowSource {
    /// The spelling stored in the `source` column and served on a row.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Observed => "observed",
            Self::Reported => "reported",
        }
    }

    /// The source a stored `source` value names. Nothing but `reported` is
    /// reported, so a NULL from an older file is observed.
    pub(crate) fn of_column(value: Option<&str>) -> Self {
        match value {
            Some("reported") => Self::Reported,
            _ => Self::Observed,
        }
    }
}

/// Which rows a ledger query covers, by [`RowSource`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SourceFilter {
    /// Only the rows the proxy wrote about its own requests.
    #[default]
    Observed,
    /// Only the rows apps reported.
    Reported,
    /// Both kinds.
    All,
}

impl SourceFilter {
    /// The query-parameter spelling (`observed`, `reported`, `all`).
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "observed" => Some(Self::Observed),
            "reported" => Some(Self::Reported),
            "all" => Some(Self::All),
            _ => None,
        }
    }

    /// The SQL that keeps the rows this filter covers, or `None` for every
    /// row. Constant text, so it binds no parameter.
    pub(crate) fn predicate(self) -> Option<&'static str> {
        match self {
            Self::Observed => Some(OBSERVED_ROWS),
            Self::Reported => Some("source = 'reported'"),
            Self::All => None,
        }
    }
}

/// ` AND ` and the SQL that keeps one kind of row; empty for both kinds.
fn scope_sql(source: SourceFilter) -> String {
    source
        .predicate()
        .map_or_else(String::new, |predicate| format!(" AND {predicate}"))
}

/// Token totals over a summary window.
#[derive(Debug, Clone, Default, Serialize)]
pub struct TokenCounts {
    /// Input tokens.
    pub input: i64,
    /// Output tokens.
    pub output: i64,
    /// Reasoning tokens.
    pub reasoning: i64,
    /// Cache-read tokens.
    pub cache_read: i64,
    /// Cache-creation tokens.
    pub cache_creation: i64,
    /// The part of `cache_creation` written to 1-hour cache entries, as the
    /// provider reported it. `None` when no row in the window reported the
    /// split; it is a share of the total, never a bucket beside it.
    pub cache_creation_1h: Option<i64>,
}

/// Cost totals over a summary window, as decimal strings.
#[derive(Debug, Clone, Serialize)]
pub struct CostTotals {
    /// Input cost.
    pub input: String,
    /// Output cost.
    pub output: String,
    /// Cache-read cost.
    pub cache_read: String,
    /// Cache-creation cost.
    pub cache_creation: String,
    /// Reasoning cost.
    pub reasoning: String,
    /// Sum of all cost components.
    pub total: String,
}

/// One summary group: the grouped key plus its totals.
#[derive(Debug, Serialize)]
pub struct SummaryGroup {
    /// The grouped key (`None` groups rows with a NULL key).
    pub key: Option<String>,
    /// Completed requests.
    /// Completed requests.
    pub requests: i64,
    /// Failed requests.
    /// Failed requests.
    pub errors: i64,
    /// Token totals, when usage was reported. Served copies (cache hits,
    /// shared calls, replays) are excluded: their one upstream call's tokens
    /// are counted on the row that made the call.
    pub tokens: TokenCounts,
    /// Cost totals over the priced rows. `None` when no row in the group
    /// carries a computed cost: unpriced is a state, never a silent $0
    /// (BUG-24, plan 05 step 9).
    pub cost: Option<CostTotals>,
    /// Completed rows with reported usage but no computed cost: usage that
    /// happened on an unpriced model. Served copies never count: they
    /// charge nothing by design, so they are not unpriced either.
    pub unpriced: i64,
    /// `cost` covers only priced rows when true: the group also carries
    /// unpriced completions, so the total is partial, not the full cost.
    pub cost_partial: bool,
    /// Requests answered from the response cache (plan 05 step 6): they
    /// cost nothing by design.
    pub cache_hits: i64,
}

/// One request's ledger row (identifiers and totals only; no bodies).
#[derive(Debug, Serialize)]
pub struct RequestRow {
    /// Proxy-generated request identifier.
    pub request_id: String,
    /// When the request was received, UNIX-epoch milliseconds.
    pub received_at_ms: Option<i64>,
    /// When the response completed or failed, if it did.
    pub completed_at_ms: Option<i64>,
    /// Authenticated caller identity, when known.
    /// The caller identity (`None` groups rows with no caller).
    pub caller: Option<String>,
    /// Provider name from the URL.
    pub provider: Option<String>,
    /// Endpoint family: a provider route kind (`chat_completions`,
    /// `messages`, `responses`, `generate_content`, `embeddings`, `rerank`,
    /// `audio_transcriptions`, `audio_speech`, `images_generations`,
    /// `files`, `batches`), the token-count route (`count_tokens`) or a
    /// gateway tool call (`mcp`).
    pub route_kind: Option<String>,
    /// Client dialect (`openai_chat`, `anthropic`, `openai_responses`,
    /// `gemini`, `ollama`). A non-chat family request records its family
    /// name here as well as in `route_kind` (`embeddings`, `rerank`,
    /// `audio_transcriptions`, `audio_speech`, `images_generations`,
    /// `files`, `batches`), and a gateway tool call records `mcp`.
    pub client_protocol: Option<String>,
    /// Whether the request asked for a stream.
    pub streaming: Option<bool>,
    /// The model the client asked for.
    pub model_requested: Option<String>,
    /// The model that served the request, when aliased.
    pub model_upstream: Option<String>,
    /// Token totals, when usage was reported.
    pub tokens: Option<TokenCounts>,
    /// How the usage numbers were obtained.
    pub usage_provenance: Option<String>,
    /// Computed cost, when pricing was configured.
    pub cost: Option<CostTotals>,
    /// Why the model stopped generating.
    pub stop_reason: Option<String>,
    /// Error kind for failed rows.
    pub error_kind: Option<String>,
    /// HTTP status returned to the client.
    pub http_status: Option<i64>,
    /// Request latency in milliseconds.
    pub latency_ms: Option<i64>,
    /// Milliseconds from the request's start to its first token, when the
    /// row recorded one (`None` for failed rows, for surfaces that generate
    /// nothing, and for rows written before it was recorded).
    pub ttft_ms: Option<i64>,
    /// SHA-256 of the raw client body.
    pub body_hash: Option<String>,
    /// Whether the response came from the response cache.
    pub cache_hit: Option<bool>,
    /// Lifecycle state derived from the row (plan 07 step 8, backlog 27):
    /// `in_flight` while no completion is recorded (a row the ledger wrote
    /// at `RequestReceived` whose request is still running), `failed` when an
    /// error_kind is set, `completed` otherwise.
    pub state: String,
    /// For `in_flight` rows: milliseconds since the request was received,
    /// measured at query time. `None` for settled rows (`latency_ms` is the
    /// settled fact there).
    pub elapsed_ms: Option<i64>,
    /// Where the row came from.
    pub source: RowSource,
}

/// One page of request rows plus the cursor for the next page.
#[derive(Debug, Serialize)]
pub struct RequestsPage {
    /// The rows in this page.
    pub rows: Vec<RequestRow>,
    /// Cursor for the next page; `None` on the last page.
    pub next_cursor: Option<String>,
}

/// Per-caller request and error counts with last-seen time.
#[derive(Debug, Serialize)]
pub struct CallerSummary {
    /// Authenticated caller identity, when known.
    /// The caller identity (`None` groups rows with no caller).
    pub caller: Option<String>,
    /// Completed requests.
    pub requests: i64,
    /// Failed requests.
    pub errors: i64,
    /// When this caller was last seen, UNIX-epoch milliseconds.
    pub last_seen_ms: Option<i64>,
}

/// What one caller's requests for one model came to since an instant: what
/// a budget window is rebuilt from after a restart.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallerModelUsage {
    /// The caller identity.
    pub caller: String,
    /// The model the client asked for; `None` for a request that named none.
    pub model: Option<String>,
    /// Requests that were admitted into the proxy.
    pub requests: u64,
    /// The tokens those requests reported.
    pub tokens: u64,
    /// What those requests were charged, summed exactly; a request with no
    /// computed cost adds nothing.
    pub cost: rust_decimal::Decimal,
}

/// The `error_kind` of ledger rows the proxy answered before admission
/// reserved anything: the routing refusals ahead of it and admission's own
/// (`EngineError::kind_name` spells them). Such a request never counted
/// against a window, so a window rebuilt from the ledger leaves it out. A
/// request that passed admission and failed afterwards carries another
/// kind, and counts. `InvalidRequest` is among those on purpose: a preflight
/// or idempotency refusal writes it too, but the ledger cannot tell that
/// from a request a guard refused after admission, and counting both
/// refuses too early where leaving both out would let a key past its window.
const REFUSED_BEFORE_ADMISSION: [&str; 9] = [
    "InvalidProviderName",
    "UnknownProvider",
    "UnsupportedRoute",
    "ModelNotAllowed",
    "IdempotencyInFlight",
    "RateLimited",
    "BudgetExhausted",
    "Overloaded",
    "Forbidden",
];

/// Filters for the request-row query.
#[derive(Debug, Default)]
pub struct RequestFilter {
    /// Only rows at or after this UNIX-epoch millisecond timestamp.
    pub since_ms: Option<i64>,
    /// Only rows before this UNIX-epoch millisecond timestamp.
    pub until_ms: Option<i64>,
    /// Only rows for this provider.
    /// Provider name from the URL.
    pub provider: Option<String>,
    /// Page size (bounded by [`MAX_PAGE_LIMIT`]).
    pub limit: i64,
    /// Cursor: `(received_at_ms, request_id)` of the last row of the
    /// previous page.
    pub cursor: Option<(i64, String)>,
    /// Which rows the page covers by source: observed only, by default.
    pub source: SourceFilter,
}

/// One caller's day-window totals read back from the `requests` table: the
/// count of requests the proxy admitted for the caller (served copies,
/// requests answered before admission and reported rows excluded) and the
/// exact decimal sum of their `cost_total`. What startup seeding
/// (`MemoryAdmissionBackend::seed_day`) feeds so a restart cannot reset a
/// day budget or an rpd counter.
#[derive(Debug, Serialize)]
pub struct CallerDaySpend {
    /// Authenticated caller identity; `None` for rows written without one.
    pub caller: Option<String>,
    /// Admitted request rows in the window; rows with a NULL cost count
    /// here too.
    pub requests: i64,
    /// Exact sum of `cost_total` over the window's admitted rows.
    pub spend: rust_decimal::Decimal,
}

/// Per-caller day-window spend over `requests` rows from `since_unix_ms`
/// (00:00 UTC of the day being seeded), over the requests the proxy
/// admitted, as every budget window is rebuilt. Costs are summed in Rust as
/// exact decimals, never a SQL float; a cache hit is neither a paid request
/// nor spend. A failed row contributes the cost its settlement charged, so
/// a request that failed after the provider billed it still spends against
/// the budget after a restart. Rows without a caller group under `None`.
///
/// # Errors
///
/// [`UsageQueryError`] when the ledger cannot be read or a stored cost is
/// not a valid decimal.
pub fn spend_since(
    path: &Path,
    since_unix_ms: i64,
) -> Result<Vec<CallerDaySpend>, UsageQueryError> {
    let conn = UsageReader::open(path)?;
    let (admitted, params) = admitted_since(since_unix_ms);
    let mut stmt = conn.prepare(&format!(
        "SELECT caller, COUNT(*) \
         FROM requests \
         WHERE {admitted} \
         GROUP BY caller",
    ))?;
    let mut rows: Vec<CallerDaySpend> = Vec::new();
    let mapped = stmt.query_map(rusqlite::params_from_iter(params.iter()), |row| {
        Ok(CallerDaySpend {
            caller: row.get(0)?,
            requests: row.get::<_, Option<i64>>(1)?.unwrap_or(0),
            spend: rust_decimal::Decimal::ZERO,
        })
    })?;
    for row in mapped {
        rows.push(row?);
    }
    // Exact decimal sums happen in Rust over the stored strings (the same
    // discipline as `sum_costs_by_group`).
    let mut stmt = conn.prepare(&format!(
        "SELECT caller, cost_total, request_id FROM requests \
         WHERE {admitted} AND cost_total IS NOT NULL",
    ))?;
    let mut spends: HashMap<Option<String>, rust_decimal::Decimal> = HashMap::new();
    let mapped = stmt.query_map(rusqlite::params_from_iter(params.iter()), |row| {
        Ok((
            row.get::<_, Option<String>>(0)?,
            row.get::<_, Option<String>>(1)?,
            row.get::<_, Option<String>>(2)?,
        ))
    })?;
    for row in mapped {
        let (caller, cost_total, request_id) = row?;
        let entry = spends.entry(caller).or_insert(rust_decimal::Decimal::ZERO);
        *entry += parse_cost(cost_total, request_id.as_deref())?;
    }
    for row in &mut rows {
        if let Some(total) = spends.get(&row.caller) {
            row.spend = *total;
        }
    }
    Ok(rows)
}

/// Read-only query interface over the SQLite usage ledger.
#[derive(Debug, Clone)]
pub struct UsageReader {
    path: PathBuf,
}

fn offset_to_unix_millis(ts: OffsetDateTime) -> i64 {
    ts.unix_timestamp()
        .saturating_mul(1000)
        .saturating_add(i64::from(ts.millisecond()))
}

/// The current UNIX-epoch time in milliseconds.
pub fn now_unix_millis() -> i64 {
    offset_to_unix_millis(OffsetDateTime::now_utc())
}

impl UsageReader {
    /// Open the reader over the ledger at `path` (read-only).
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    /// Path of the backing database file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Aggregated usage grouped by `group` since `since_ms`, over the rows
    /// `source` covers.
    ///
    /// # Errors
    ///
    /// [`UsageQueryError`] when the ledger cannot be read.
    pub async fn summary(
        &self,
        since_ms: i64,
        group: GroupBy,
        source: SourceFilter,
    ) -> Result<Vec<SummaryGroup>, UsageQueryError> {
        let path = self.path.clone();
        run_blocking(move || summary_sync(&path, since_ms, group, source)).await
    }

    /// One page of the request rows matching `filter`.
    ///
    /// # Errors
    ///
    /// [`UsageQueryError`] when the ledger cannot be read.
    pub async fn requests(&self, filter: RequestFilter) -> Result<RequestsPage, UsageQueryError> {
        let path = self.path.clone();
        run_blocking(move || requests_sync(&path, &filter)).await
    }

    /// Per-caller totals over the rows the proxy wrote: a reported caller
    /// is a label an app chose, not a key.
    ///
    /// # Errors
    ///
    /// [`UsageQueryError`] when the ledger cannot be read.
    pub async fn callers(&self) -> Result<Vec<CallerSummary>, UsageQueryError> {
        let path = self.path.clone();
        run_blocking(move || callers_sync(&path)).await
    }

    /// What each caller's requests for each requested model came to since
    /// `since_ms` (UNIX-epoch milliseconds): how many were admitted, the
    /// tokens they reported and what they were charged. Served copies and
    /// requests answered before admission are left out, as they are from
    /// every admission window.
    ///
    /// # Errors
    ///
    /// [`UsageQueryError`] when the ledger cannot be read.
    pub async fn spend_since(
        &self,
        since_ms: i64,
    ) -> Result<Vec<CallerModelUsage>, UsageQueryError> {
        let path = self.path.clone();
        run_blocking(move || spend_since_sync(&path, since_ms)).await
    }

    fn open(path: &Path) -> Result<Connection, UsageQueryError> {
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        conn.busy_timeout(SQLITE_BUSY_TIMEOUT)?;
        Ok(conn)
    }
}

async fn run_blocking<T, F>(f: F) -> Result<T, UsageQueryError>
where
    F: FnOnce() -> Result<T, UsageQueryError> + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|error| UsageQueryError::Task(error.to_string()))?
}

/// Parses one stored cost value. A malformed value names its row
/// (`request_id`, when the row had one) so the operator can repair that
/// row instead of hunting the ledger for a bad decimal.
fn parse_cost(
    value: Option<String>,
    request_id: Option<&str>,
) -> Result<rust_decimal::Decimal, UsageQueryError> {
    match value {
        None => Ok(rust_decimal::Decimal::ZERO),
        Some(text) => rust_decimal::Decimal::from_str_exact(&text).map_err(|_parse_error| {
            UsageQueryError::Cost(match request_id {
                Some(request_id) => format!("request {request_id} cost {text:?}"),
                None => text.clone(),
            })
        }),
    }
}

fn summary_sync(
    path: &Path,
    since_ms: i64,
    group: GroupBy,
    source: SourceFilter,
) -> Result<Vec<SummaryGroup>, UsageQueryError> {
    let conn = UsageReader::open(path)?;
    let key = group.column();
    let scope = scope_sql(source);
    // Served copies (`cache_hit = 1`) count as requests and hits but never
    // as consumed tokens, cost or unpriced completions: their one upstream
    // call's usage and cost live on the row of the request that made it
    // (plan 05 step 6 — cache hits charge nothing). The 1-hour share is
    // summed the same way, and a group where no row reported it has none.
    let sql = format!(
        "SELECT {key} AS k, COUNT(*), \
         SUM(CASE WHEN error_kind IS NOT NULL THEN 1 ELSE 0 END), \
         COALESCE(SUM(CASE WHEN COALESCE(cache_hit, 0) = 0 \
                THEN COALESCE(input_tokens, 0) ELSE 0 END), 0), \
         COALESCE(SUM(CASE WHEN COALESCE(cache_hit, 0) = 0 \
                THEN COALESCE(output_tokens, 0) ELSE 0 END), 0), \
         COALESCE(SUM(CASE WHEN COALESCE(cache_hit, 0) = 0 \
                THEN COALESCE(reasoning_tokens, 0) ELSE 0 END), 0), \
         COALESCE(SUM(CASE WHEN COALESCE(cache_hit, 0) = 0 \
                THEN COALESCE(cache_read_tokens, 0) ELSE 0 END), 0), \
         COALESCE(SUM(CASE WHEN COALESCE(cache_hit, 0) = 0 \
                THEN COALESCE(cache_creation_tokens, 0) ELSE 0 END), 0), \
         COALESCE(SUM(CASE WHEN error_kind IS NULL AND input_tokens IS NOT NULL \
                AND cost_total IS NULL AND COALESCE(cache_hit, 0) = 0 THEN 1 ELSE 0 END), 0), \
         COALESCE(SUM(CASE WHEN COALESCE(cache_hit, 0) = 1 THEN 1 ELSE 0 END), 0), \
         CASE WHEN COUNT(CASE WHEN COALESCE(cache_hit, 0) = 0 \
                THEN cache_creation_1h_tokens END) = 0 THEN NULL \
              ELSE SUM(CASE WHEN COALESCE(cache_hit, 0) = 0 \
                THEN cache_creation_1h_tokens END) END \
         FROM requests \
         WHERE COALESCE(received_at, completed_at) >= ?1{scope} \
         GROUP BY {key} ORDER BY 2 DESC"
    );
    let mut groups: Vec<SummaryGroup> = Vec::new();
    {
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map([since_ms], |row| {
            Ok(SummaryGroup {
                key: row.get(0)?,
                requests: row.get(1)?,
                errors: row.get::<_, Option<i64>>(2)?.unwrap_or(0),
                tokens: TokenCounts {
                    input: row.get(3)?,
                    output: row.get(4)?,
                    reasoning: row.get(5)?,
                    cache_read: row.get(6)?,
                    cache_creation: row.get(7)?,
                    cache_creation_1h: row.get(10)?,
                },
                cost: None,
                unpriced: row.get(8)?,
                cost_partial: false,
                cache_hits: row.get(9)?,
            })
        })?;
        for row in rows {
            groups.push(row?);
        }
    }
    // Only groups with at least one priced row get cost totals; a group of
    // unpriced rows keeps `cost: None` instead of a fabricated $0.
    let costs = sum_costs_by_group(&conn, key, since_ms, source)?;
    for (group_key, total) in costs {
        if let Some(group_row) = groups.iter_mut().find(|g| g.key == group_key) {
            group_row.cost = Some(cost_totals_from(total));
        }
    }
    // A priced sum sitting next to unpriced completions is incomplete: flag
    // it so a partial total is never presented as the full cost.
    for group in &mut groups {
        group.cost_partial = group.cost.is_some() && group.unpriced > 0;
    }
    Ok(groups)
}

fn sum_costs_by_group(
    conn: &Connection,
    key: &str,
    since_ms: i64,
    source: SourceFilter,
) -> Result<HashMap<Option<String>, [rust_decimal::Decimal; 6]>, UsageQueryError> {
    let scope = scope_sql(source);
    let sql = format!(
        "SELECT {key} AS k, cost_input, cost_output, cost_cache_read, \
         cost_cache_creation, cost_reasoning, cost_total, request_id \
         FROM requests \
         WHERE COALESCE(received_at, completed_at) >= ?1{scope} AND cost_total IS NOT NULL"
    );
    let mut sums: HashMap<Option<String>, [rust_decimal::Decimal; 6]> = HashMap::new();
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map([since_ms], |row| {
        Ok((
            row.get::<_, Option<String>>(0)?,
            row.get::<_, Option<String>>(1)?,
            row.get::<_, Option<String>>(2)?,
            row.get::<_, Option<String>>(3)?,
            row.get::<_, Option<String>>(4)?,
            row.get::<_, Option<String>>(5)?,
            row.get::<_, Option<String>>(6)?,
            row.get::<_, Option<String>>(7)?,
        ))
    })?;
    for row in rows {
        let (key, input, output, cache_read, cache_creation, reasoning, total, request_id) = row?;
        let entry = sums.entry(key).or_insert([rust_decimal::Decimal::ZERO; 6]);
        let parts = [
            parse_cost(input, request_id.as_deref())?,
            parse_cost(output, request_id.as_deref())?,
            parse_cost(cache_read, request_id.as_deref())?,
            parse_cost(cache_creation, request_id.as_deref())?,
            parse_cost(reasoning, request_id.as_deref())?,
            parse_cost(total, request_id.as_deref())?,
        ];
        for (slot, part) in entry.iter_mut().zip(parts) {
            *slot += part;
        }
    }
    Ok(sums)
}

fn cost_totals_from(sums: [rust_decimal::Decimal; 6]) -> CostTotals {
    let show = |d: rust_decimal::Decimal| d.normalize().to_string();
    let [input, output, cache_read, cache_creation, reasoning, total] = sums;
    CostTotals {
        input: show(input),
        output: show(output),
        cache_read: show(cache_read),
        cache_creation: show(cache_creation),
        reasoning: show(reasoning),
        total: show(total),
    }
}

fn map_request_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<(RequestRow, i64)> {
    let input: Option<i64> = row.get(10)?;
    let output: Option<i64> = row.get(11)?;
    let reasoning: Option<i64> = row.get(12)?;
    let cache_read: Option<i64> = row.get(13)?;
    let cache_creation: Option<i64> = row.get(14)?;
    let cost_input: Option<String> = row.get(16)?;
    let cost_output: Option<String> = row.get(17)?;
    let cost_cache_creation: Option<String> = row.get(18)?;
    let cost_cache_read: Option<String> = row.get(19)?;
    let cost_reasoning: Option<String> = row.get(20)?;
    let cost_total: Option<String> = row.get(21)?;
    let streaming: Option<i64> = row.get(7)?;
    let ttft_ms: Option<i64> = row.get(31)?;
    let cache_creation_1h: Option<i64> = row.get(32)?;
    let source: Option<String> = row.get(33)?;
    let tokens = input.map(|input| TokenCounts {
        input,
        output: output.unwrap_or(0),
        reasoning: reasoning.unwrap_or(0),
        cache_read: cache_read.unwrap_or(0),
        cache_creation: cache_creation.unwrap_or(0),
        cache_creation_1h,
    });
    let cost = cost_total.map(|total| CostTotals {
        input: cost_input.unwrap_or_else(|| "0".to_owned()),
        output: cost_output.unwrap_or_else(|| "0".to_owned()),
        cache_read: cost_cache_read.unwrap_or_else(|| "0".to_owned()),
        cache_creation: cost_cache_creation.unwrap_or_else(|| "0".to_owned()),
        reasoning: cost_reasoning.unwrap_or_else(|| "0".to_owned()),
        total,
    });
    // Lifecycle state (plan 07 step 8): computed in SQL from the same row so
    // the state and the timestamps it rests on cannot drift apart. Elapsed
    // time for in-flight rows is measured at query time (?1).
    let state: String = row.get(29)?;
    let row_out = RequestRow {
        request_id: row.get(0)?,
        received_at_ms: row.get(1)?,
        completed_at_ms: row.get(2)?,
        caller: row.get(3)?,
        provider: row.get(4)?,
        route_kind: row.get(5)?,
        client_protocol: row.get(6)?,
        streaming: streaming.map(|flag| flag != 0),
        model_requested: row.get(8)?,
        model_upstream: row.get(9)?,
        tokens,
        usage_provenance: row.get(15)?,
        cost,
        stop_reason: row.get(22)?,
        error_kind: row.get(23)?,
        http_status: row.get(24)?,
        latency_ms: row.get(25)?,
        ttft_ms,
        body_hash: row.get(26)?,
        cache_hit: row.get::<_, Option<i64>>(27)?.map(|flag| flag != 0),
        state,
        elapsed_ms: row.get(30)?,
        source: RowSource::of_column(source.as_deref()),
    };
    let ts: Option<i64> = row.get(28)?;
    Ok((row_out, ts.unwrap_or(i64::MIN)))
}

/// One request row by id, through the same columns [`requests_sync`] reads.
pub(crate) fn request_by_id(
    conn: &Connection,
    request_id: &str,
) -> rusqlite::Result<Option<RequestRow>> {
    let sql = format!(
        "SELECT {} FROM requests WHERE request_id = ?1",
        columns_at(now_unix_millis())
    );
    let found = conn
        .query_row(&sql, [request_id], map_request_row)
        .optional()?;
    Ok(found.map(|(row, _ts)| row))
}

/// [`REQUEST_COLUMNS`] with the query time filled in.
fn columns_at(now_ms: i64) -> String {
    REQUEST_COLUMNS.replace("{now_ms}", &now_ms.to_string())
}

fn requests_sync(path: &Path, filter: &RequestFilter) -> Result<RequestsPage, UsageQueryError> {
    let conn = UsageReader::open(path)?;
    // In-flight elapsed time is measured once per query, at query time (an
    // integer literal, so it cannot perturb the bound-parameter order).
    let now_ms = now_unix_millis();
    let mut clauses: Vec<&'static str> = Vec::new();
    let mut params: Vec<SqlValue> = Vec::new();
    if let Some(since) = filter.since_ms {
        clauses.push("COALESCE(received_at, completed_at) >= ?");
        params.push(SqlValue::Integer(since));
    }
    if let Some(until) = filter.until_ms {
        clauses.push("COALESCE(received_at, completed_at) < ?");
        params.push(SqlValue::Integer(until));
    }
    if let Some(provider) = &filter.provider {
        clauses.push("provider = ?");
        params.push(SqlValue::Text(provider.clone()));
    }
    if let Some(keeps) = filter.source.predicate() {
        clauses.push(keeps);
    }
    if let Some((cursor_ts, cursor_id)) = &filter.cursor {
        clauses.push(
            "(COALESCE(received_at, completed_at) < ? \
              OR (COALESCE(received_at, completed_at) = ? AND request_id < ?))",
        );
        params.push(SqlValue::Integer(*cursor_ts));
        params.push(SqlValue::Integer(*cursor_ts));
        params.push(SqlValue::Text(cursor_id.clone()));
    }
    let where_sql = if clauses.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", clauses.join(" AND "))
    };
    let columns = columns_at(now_ms);
    let sql = format!(
        "SELECT {columns} \
         FROM requests {where_sql} \
         ORDER BY ts DESC, request_id DESC \
         LIMIT ?"
    );
    params.push(SqlValue::Integer(filter.limit + 1));
    let mut fetched: Vec<(RequestRow, i64)> = Vec::new();
    {
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(params), map_request_row)?;
        for row in rows {
            fetched.push(row?);
        }
    }
    let has_more = fetched.len() > usize::try_from(filter.limit).unwrap_or(0);
    if has_more {
        fetched.truncate(usize::try_from(filter.limit).unwrap_or(0));
    }
    let next_cursor = if has_more {
        fetched
            .last()
            .map(|(row, ts)| format!("{ts}:{}", row.request_id))
    } else {
        None
    };
    Ok(RequestsPage {
        rows: fetched.into_iter().map(|(row, _ts)| row).collect(),
        next_cursor,
    })
}

/// The rows an admission window counts since an instant: SQL over `requests`
/// with `?1` the instant and, bound after it, every kind in
/// [`REFUSED_BEFORE_ADMISSION`]. The proxy's own rows of the requests it
/// admitted: a served copy, a request answered before admission reserved
/// anything and a reported row never counted against a window, so none
/// rebuilds one.
fn admitted_since(since_ms: i64) -> (String, Vec<SqlValue>) {
    let refused = REFUSED_BEFORE_ADMISSION
        .iter()
        .enumerate()
        .map(|(index, _)| format!("?{}", index + 2))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "COALESCE(received_at, completed_at) >= ?1 AND COALESCE(cache_hit, 0) = 0 \
         AND (error_kind IS NULL OR error_kind NOT IN ({refused})) AND {OBSERVED_ROWS}"
    );
    let mut params = vec![SqlValue::Integer(since_ms)];
    params.extend(
        REFUSED_BEFORE_ADMISSION
            .iter()
            .map(|kind| SqlValue::Text((*kind).to_owned())),
    );
    (sql, params)
}

fn spend_since_sync(path: &Path, since_ms: i64) -> Result<Vec<CallerModelUsage>, UsageQueryError> {
    let conn = UsageReader::open(path)?;
    let (admitted, params) = admitted_since(since_ms);
    let mut usage: HashMap<(String, Option<String>), CallerModelUsage> = HashMap::new();
    {
        let sql = format!(
            "SELECT caller, model_requested, COUNT(*), \
             COALESCE(SUM(COALESCE(input_tokens, 0) + COALESCE(output_tokens, 0) \
                 + COALESCE(cache_read_tokens, 0) \
                 + COALESCE(cache_creation_tokens, 0)), 0) \
             FROM requests WHERE {admitted} GROUP BY caller, model_requested"
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(params.iter()), |row| {
            Ok((
                row.get::<_, Option<String>>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, i64>(3)?,
            ))
        })?;
        for row in rows {
            let (caller, model, requests, tokens) = row?;
            // A row with no caller (written by an embedder that set none)
            // cannot be attributed to a key, so it rebuilds nothing.
            let Some(caller) = caller else {
                continue;
            };
            usage.insert(
                (caller.clone(), model.clone()),
                CallerModelUsage {
                    caller,
                    model,
                    requests: u64::try_from(requests.max(0)).unwrap_or(0),
                    tokens: u64::try_from(tokens.max(0)).unwrap_or(0),
                    cost: rust_decimal::Decimal::ZERO,
                },
            );
        }
    }
    // Costs are summed as exact decimals in Rust, never as SQL floats.
    {
        let sql = format!(
            "SELECT caller, model_requested, cost_total, request_id FROM requests \
             WHERE {admitted} AND cost_total IS NOT NULL"
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(params.iter()), |row| {
            Ok((
                row.get::<_, Option<String>>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
            ))
        })?;
        for row in rows {
            let (caller, model, cost, request_id) = row?;
            if let Some(usage) = caller.and_then(|caller| usage.get_mut(&(caller, model))) {
                usage.cost += parse_cost(cost, request_id.as_deref())?;
            }
        }
    }
    let mut usage: Vec<CallerModelUsage> = usage.into_values().collect();
    usage.sort_by(|a, b| (&a.caller, &a.model).cmp(&(&b.caller, &b.model)));
    Ok(usage)
}

fn callers_sync(path: &Path) -> Result<Vec<CallerSummary>, UsageQueryError> {
    let conn = UsageReader::open(path)?;
    let mut stmt = conn.prepare(&format!(
        "SELECT caller, COUNT(*), \
         SUM(CASE WHEN error_kind IS NOT NULL THEN 1 ELSE 0 END), \
         MAX(COALESCE(received_at, completed_at)) \
         FROM requests WHERE {OBSERVED_ROWS} GROUP BY caller ORDER BY 4 DESC NULLS LAST",
    ))?;
    let rows = stmt.query_map([], |row| {
        Ok(CallerSummary {
            caller: row.get(0)?,
            requests: row.get(1)?,
            errors: row.get::<_, Option<i64>>(2)?.unwrap_or(0),
            last_seen_ms: row.get(3)?,
        })
    })?;
    let mut callers = Vec::new();
    for row in rows {
        callers.push(row?);
    }
    Ok(callers)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        EventBus, ProxyEvent, RequestReceived, ResponseCompleted, ResponseFailed, RetentionPolicy,
        SqliteEventBus,
    };
    use llm_proxy_protocol::core::{Cost, ModelRef, StopReason, Usage, UsageProvenance};
    use rust_decimal::Decimal;

    fn seed_day_row(
        bus: &crate::SqliteEventBus,
        id: &str,
        caller: &str,
        cost_total: Option<Decimal>,
        cache_hit: bool,
    ) {
        let now = OffsetDateTime::now_utc();
        bus.emit(&ProxyEvent::RequestReceived(RequestReceived {
            request_id: id.to_owned(),
            timestamp: now,
            caller: caller.to_owned(),
            provider: "prov-a".to_owned(),
            route_kind: "messages".to_owned(),
            client_protocol: "anthropic".to_owned(),
            model: ModelRef {
                requested: "claude-3".to_owned(),
                upstream: None,
            },
            streaming: false,
            body_hash: "digest".to_owned(),
            session_id: None,
        }));
        bus.emit(&ProxyEvent::ResponseCompleted(ResponseCompleted {
            request_id: id.to_owned(),
            timestamp: now,
            provider: "prov-a".to_owned(),
            upstream_message_id: None,
            model: ModelRef {
                requested: "claude-3".to_owned(),
                upstream: None,
            },
            usage: Usage {
                input_tokens: 100,
                output_tokens: 10,
                provenance: UsageProvenance::ProviderReported,
                ..Usage::default()
            },
            cost: cost_total.map(|total| Cost {
                input: Decimal::ZERO,
                output: Decimal::ZERO,
                cache_creation: Decimal::ZERO,
                cache_read: Decimal::ZERO,
                reasoning: Decimal::ZERO,
                total,
            }),
            stop_reason: StopReason::EndTurn,
            latency_ms: 12,
            ttft_ms: None,
            credential_id: None,
            cache_hit,
        }));
    }

    #[tokio::test]
    async fn spend_since_sums_exact_decimals_and_skips_cache_hits() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("usage.db");
        let bus = SqliteEventBus::open(
            &db,
            RetentionPolicy {
                max_age: None,
                max_rows: None,
                prune_every: std::time::Duration::from_secs(3600),
            },
        )
        .expect("open ledger");
        let priced = Decimal::from_str_exact("0.000123456789012345678901234").expect("decimal");
        seed_day_row(&bus, "r1", "key-a", Some(priced), false);
        // A NULL cost contributes zero spend but still counts as a request.
        seed_day_row(&bus, "r2", "key-a", None, false);
        // A served copy charges nothing and is not a request the key paid for.
        seed_day_row(
            &bus,
            "r3",
            "key-a",
            Some(Decimal::from_str_exact("5").expect("decimal")),
            true,
        );
        tokio::task::spawn_blocking(move || EventBus::close(&bus))
            .await
            .expect("flush the ledger");

        let since = OffsetDateTime::now_utc()
            .replace_time(time::Time::MIDNIGHT)
            .unix_timestamp()
            .saturating_mul(1000);
        let rows = spend_since(&db, since).expect("day-window spend query");

        assert_eq!(rows.len(), 1, "one caller group");
        assert_eq!(rows[0].caller.as_deref(), Some("key-a"));
        assert_eq!(
            rows[0].requests, 2,
            "the cache hit is not a request the key paid for; the NULL cost still counts"
        );
        assert_eq!(
            rows[0].spend, priced,
            "the cost sum must keep full decimal precision and exclude the cache hit"
        );
    }

    /// A malformed stored cost poisons the whole sum, so the error must
    /// name the offending row (its request id) for the operator to repair.
    #[tokio::test]
    async fn a_malformed_cost_error_names_the_offending_request_id() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("usage.db");
        let bus = SqliteEventBus::open(
            &db,
            RetentionPolicy {
                max_age: None,
                max_rows: None,
                prune_every: std::time::Duration::from_secs(3600),
            },
        )
        .expect("open ledger");
        seed_day_row(
            &bus,
            "bad-row-1",
            "key-a",
            Some(Decimal::from_str_exact("1.00").expect("decimal")),
            false,
        );
        tokio::task::spawn_blocking(move || EventBus::close(&bus))
            .await
            .expect("flush the ledger");
        Connection::open(&db)
            .expect("reopen ledger")
            .execute(
                "UPDATE requests SET cost_total = 'garbage' WHERE request_id = 'bad-row-1'",
                [],
            )
            .expect("corrupt the stored cost");

        let day_error = spend_since(&db, 0).expect_err("a malformed cost fails the day sum");
        assert!(
            day_error.to_string().contains("bad-row-1"),
            "the error names the offending request: {day_error}"
        );
        let window_error = UsageReader::new(&db)
            .spend_since(0)
            .await
            .expect_err("a malformed cost fails the window rebuild");
        assert!(
            window_error.to_string().contains("bad-row-1"),
            "the window error names the offending request: {window_error}"
        );
    }

    #[test]
    fn read_only_connections_refuse_writes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("usage.db");
        {
            let writer = Connection::open(&db).expect("create db");
            writer
                .execute_batch("CREATE TABLE t (a INTEGER);")
                .expect("seed table");
        }
        let reader = UsageReader::open(&db).expect("open read-only");
        let attempt = reader.execute("INSERT INTO t (a) VALUES (1)", []);
        assert!(
            attempt.is_err(),
            "SQLITE_OPEN_READ_ONLY must refuse writes at the connection level"
        );
        let count: i64 = reader
            .query_row("SELECT COUNT(*) FROM t", [], |row| row.get(0))
            .expect("read on the read-only connection");
        assert_eq!(count, 0);
    }

    #[test]
    fn group_by_parses_known_values_and_rejects_unknown() {
        assert_eq!(GroupBy::parse("provider"), Some(GroupBy::Provider));
        assert_eq!(GroupBy::parse("model"), Some(GroupBy::Model));
        assert_eq!(GroupBy::parse("caller"), Some(GroupBy::Caller));
        assert_eq!(GroupBy::parse("team"), None);
        assert_eq!(GroupBy::Provider.as_str(), "provider");
        assert_eq!(GroupBy::Model.as_str(), "model");
        assert_eq!(GroupBy::Caller.as_str(), "caller");
    }

    const BASE_MS: i64 = 1_790_000_000_000;

    enum RowEnd<'a> {
        Completed { tokens: i32, cost: Option<&'a str> },
        ServedCopy,
        Failed(&'static str),
    }

    fn at_ms(ms: i64) -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000).expect("instant")
    }

    /// A ledger row written the way the engine writes one: a received row
    /// at `received_ms`, then its terminal row four seconds later.
    fn write_row(
        bus: &crate::SqliteEventBus,
        request_id: &str,
        caller: &str,
        model: &str,
        received_ms: i64,
        end: &RowEnd<'_>,
    ) {
        let model = ModelRef {
            requested: model.to_owned(),
            upstream: None,
        };
        bus.emit(&ProxyEvent::RequestReceived(RequestReceived {
            request_id: request_id.to_owned(),
            timestamp: at_ms(received_ms),
            caller: caller.to_owned(),
            provider: "p".to_owned(),
            route_kind: "messages".to_owned(),
            client_protocol: "anthropic".to_owned(),
            model: model.clone(),
            streaming: false,
            body_hash: "h".to_owned(),
            session_id: None,
        }));
        let terminal = match end {
            RowEnd::Completed { tokens, cost } => {
                ProxyEvent::ResponseCompleted(ResponseCompleted {
                    request_id: request_id.to_owned(),
                    timestamp: at_ms(received_ms + 4_000),
                    provider: "p".to_owned(),
                    upstream_message_id: None,
                    model,
                    usage: Usage {
                        input_tokens: tokens / 2,
                        output_tokens: tokens - tokens / 2,
                        ..Usage::default()
                    },
                    cost: cost.map(|total| Cost {
                        total: total.parse().expect("decimal"),
                        ..Cost::default()
                    }),
                    stop_reason: StopReason::EndTurn,
                    latency_ms: 4,
                    ttft_ms: None,
                    credential_id: None,
                    cache_hit: false,
                })
            }
            RowEnd::ServedCopy => ProxyEvent::ResponseCompleted(ResponseCompleted {
                request_id: request_id.to_owned(),
                timestamp: at_ms(received_ms + 4_000),
                provider: "p".to_owned(),
                upstream_message_id: None,
                model,
                usage: Usage::default(),
                cost: None,
                stop_reason: StopReason::EndTurn,
                latency_ms: 1,
                ttft_ms: None,
                credential_id: None,
                cache_hit: true,
            }),
            RowEnd::Failed(kind) => ProxyEvent::ResponseFailed(ResponseFailed {
                request_id: request_id.to_owned(),
                timestamp: at_ms(received_ms + 4_000),
                provider: Some("p".to_owned()),
                model: Some(model),
                error_kind: (*kind).to_owned(),
                message: "x".to_owned(),
                http_status: 500,
                latency_ms: 4,
                usage: None,
                cost: None,
            }),
        };
        bus.emit(&terminal);
    }

    /// A ledger with one row of every kind a window has to tell apart.
    fn seed_ledger(bus: &crate::SqliteEventBus) {
        use RowEnd::{Completed, Failed, ServedCopy};
        let row = |id: &str, at: i64, end: &RowEnd<'_>| {
            write_row(bus, id, "laptop", "claude-sonnet", BASE_MS + at, end)
        };
        // Priced: 0.1 + 0.2 USD, then one with no price.
        row(
            "a1",
            1_000,
            &Completed {
                tokens: 100,
                cost: Some("0.1"),
            },
        );
        row(
            "a2",
            2_000,
            &Completed {
                tokens: 300,
                cost: Some("0.2"),
            },
        );
        row(
            "a3",
            3_000,
            &Completed {
                tokens: 20,
                cost: None,
            },
        );
        // Admitted, then refused by a guard: a request, with no usage.
        row("g1", 13_000, &Failed("InvalidRequest"));
        // Another model of the same caller: one admitted and failed
        // upstream with nothing billed, and one with a sub-micro-dollar
        // cost. gpt has no window here, so it only shows the grouping.
        write_row(
            bus,
            "b1",
            "laptop",
            "gpt-4o",
            BASE_MS + 4_000,
            &Failed("Upstream"),
        );
        write_row(
            bus,
            "b2",
            "laptop",
            "gpt-4o",
            BASE_MS + 5_000,
            &Completed {
                tokens: 40,
                cost: Some("0.0000005"),
            },
        );
        // Answered before admission reserved anything: never a request.
        for (id, at, kind) in [
            ("r1", 6_000, "RateLimited"),
            ("r2", 7_000, "BudgetExhausted"),
            ("r3", 8_000, "Overloaded"),
            ("r4", 9_000, "Forbidden"),
            ("r5", 10_000, "UnknownProvider"),
            ("r6", 14_000, "IdempotencyInFlight"),
        ] {
            row(id, at, &Failed(kind));
        }
        // A served copy, and one from before the cutoff.
        row("c1", 11_000, &ServedCopy);
        row(
            "o1",
            -60_000,
            &Completed {
                tokens: 9_999,
                cost: Some("9"),
            },
        );
        // Another caller's.
        write_row(
            bus,
            "z1",
            "phone",
            "claude-sonnet",
            BASE_MS + 12_000,
            &Completed {
                tokens: 7,
                cost: Some("0.3"),
            },
        );
    }

    #[tokio::test]
    async fn spend_since_counts_admitted_requests_their_tokens_and_exact_cost() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("usage.db");
        let bus = crate::SqliteEventBus::open(
            &path,
            crate::RetentionPolicy {
                max_age: None,
                max_rows: None,
                prune_every: Duration::from_secs(3600),
            },
        )
        .expect("ledger");
        seed_ledger(&bus);
        tokio::task::spawn_blocking(move || bus.close())
            .await
            .expect("close task");

        let usage = UsageReader::new(&path)
            .spend_since(BASE_MS)
            .await
            .expect("ledger reads");
        assert_eq!(
            usage,
            vec![
                CallerModelUsage {
                    caller: "laptop".to_owned(),
                    model: Some("claude-sonnet".to_owned()),
                    requests: 4,
                    tokens: 420,
                    cost: rust_decimal::Decimal::new(3, 1),
                },
                CallerModelUsage {
                    caller: "laptop".to_owned(),
                    model: Some("gpt-4o".to_owned()),
                    requests: 2,
                    tokens: 40,
                    cost: rust_decimal::Decimal::new(5, 7),
                },
                CallerModelUsage {
                    caller: "phone".to_owned(),
                    model: Some("claude-sonnet".to_owned()),
                    requests: 1,
                    tokens: 7,
                    cost: rust_decimal::Decimal::new(3, 1),
                },
            ]
        );
    }

    /// The day window is rebuilt from what admission counted, as every other
    /// window is: of the seeded ledger, the admitted rows alone, and a
    /// report under a key's own name adds nothing to it.
    #[tokio::test]
    async fn day_spend_since_counts_what_admission_counted() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("usage.db");
        let bus = crate::SqliteEventBus::open(
            &path,
            crate::RetentionPolicy {
                max_age: None,
                max_rows: None,
                prune_every: Duration::from_secs(3600),
            },
        )
        .expect("ledger");
        seed_ledger(&bus);
        tokio::task::spawn_blocking(move || bus.close())
            .await
            .expect("close task");
        let instant = |ms: i64| {
            at_ms(ms)
                .format(&time::format_description::well_known::Rfc3339)
                .expect("RFC 3339")
        };
        let post = serde_json::json!({
            "records": [{
                "request_id": "rep-1",
                "provider": "anthropic",
                "model": "claude-sonnet",
                "caller": "laptop",
                "received_at": instant(BASE_MS + 15_000),
                "completed_at": instant(BASE_MS + 15_004),
                "tokens": { "input_tokens": 9, "output_tokens": 1 },
                "cost": { "input": "5", "total": "5" },
            }]
        });
        let records =
            crate::ReportedUsage::parse_batch(post.to_string().as_bytes(), at_ms(BASE_MS + 60_000))
                .expect("a valid post");
        crate::UsageIngest::new(&path)
            .ingest(&records)
            .await
            .expect("the report is stored");

        let rows = spend_since(&path, BASE_MS).expect("day-window spend query");
        let day = |caller: &str| {
            rows.iter()
                .find(|row| row.caller.as_deref() == Some(caller))
                .expect("the caller is listed")
        };
        assert_eq!(rows.len(), 2, "one group per key: {rows:?}");
        // a1, a2, a3 and g1 on claude-sonnet, b1 and b2 on gpt-4o; the
        // refused r1 to r6, the served copy c1 and the report are left out.
        assert_eq!(day("laptop").requests, 6);
        assert_eq!(day("laptop").spend, Decimal::new(3_000_005, 7));
        assert_eq!(day("phone").requests, 1);
        assert_eq!(day("phone").spend, Decimal::new(3, 1));
    }

    #[tokio::test]
    async fn spend_since_does_not_add_reasoning_tokens_to_the_output_total() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("usage.db");
        let bus = crate::SqliteEventBus::open(
            &path,
            crate::RetentionPolicy {
                max_age: None,
                max_rows: None,
                prune_every: Duration::from_secs(3600),
            },
        )
        .expect("ledger");
        let now = OffsetDateTime::now_utc();
        bus.emit(&ProxyEvent::RequestReceived(RequestReceived {
            request_id: "reasoning-1".to_owned(),
            timestamp: now,
            caller: "laptop".to_owned(),
            provider: "prov-a".to_owned(),
            route_kind: "messages".to_owned(),
            client_protocol: "anthropic".to_owned(),
            model: ModelRef {
                requested: "claude-3".to_owned(),
                upstream: None,
            },
            streaming: false,
            body_hash: "digest".to_owned(),
            session_id: None,
        }));
        bus.emit(&ProxyEvent::ResponseCompleted(ResponseCompleted {
            request_id: "reasoning-1".to_owned(),
            timestamp: now,
            provider: "prov-a".to_owned(),
            upstream_message_id: None,
            model: ModelRef {
                requested: "claude-3".to_owned(),
                upstream: None,
            },
            usage: Usage {
                input_tokens: 100,
                output_tokens: 1000,
                reasoning_tokens: Some(800),
                provenance: UsageProvenance::ProviderReported,
                ..Usage::default()
            },
            cost: None,
            stop_reason: StopReason::EndTurn,
            latency_ms: 12,
            ttft_ms: None,
            credential_id: None,
            cache_hit: false,
        }));
        tokio::task::spawn_blocking(move || bus.close())
            .await
            .expect("close task");
        let since = now
            .replace_time(time::Time::MIDNIGHT)
            .unix_timestamp()
            .saturating_mul(1000)
            .saturating_sub(1);
        let rows = UsageReader::new(&path)
            .spend_since(since)
            .await
            .expect("window rebuild query");
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].tokens, 1100);
    }
}
