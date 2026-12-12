use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use llm_proxy_protocol::core::{StopReason, UsageProvenance};
use rusqlite::Connection;
use std::sync::mpsc;
use time::OffsetDateTime;
use tokio::sync::watch;

use crate::{EventBus, ProxyEvent};

const DEFAULT_CHANNEL_CAPACITY: usize = 1024;
const WRITE_BATCH_MAX: usize = 256;
const CLOSE_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);
const SQLITE_BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const WAL_SWITCH_RETRY: Duration = Duration::from_millis(20);

/// Errors from the SQLite usage ledger.
#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    /// Failed to create the ledger file's parent directory.
    #[error("creating usage-ledger parent directory {path}: {source}")]
    CreateDir {
        /// Parent directory that could not be created.
        path: String,
        /// Underlying I/O error.
        source: std::io::Error,
    },
    /// Failed to open or initialize the SQLite database.
    #[error("opening usage ledger at {path}: {source}")]
    Open {
        /// Database path.
        path: String,
        /// Underlying rusqlite error.
        source: rusqlite::Error,
    },
    /// A write or retention operation on an open ledger failed.
    #[error("usage ledger operation failed: {0}")]
    Sqlite(#[from] rusqlite::Error),
    /// The blocking task that writes reported usage failed to join.
    #[error("usage ledger write task failed: {0}")]
    Task(String),
}

/// Retention bounds applied to the ledger on a timer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionPolicy {
    /// Delete rows older than this age. `None` keeps rows forever.
    pub max_age: Option<Duration>,
    /// Keep at most this many rows; when the cap is exceeded, reported rows
    /// go first and the oldest of the rest after them. `None` is unlimited.
    pub max_rows: Option<u64>,
    /// How often the pruning pass runs; must be at least 1 second (a zero
    /// period is rejected by the pruning timer).
    pub prune_every: Duration,
}

impl RetentionPolicy {
    fn is_bounded(&self) -> bool {
        self.max_age.is_some() || self.max_rows.is_some()
    }
}

/// Run one retention pass, deleting rows past `policy`'s bounds; returns the
/// number of rows deleted. Age pruning covers failure-only rows (no
/// `received_at`) via `COALESCE(received_at, completed_at)`. Under the row
/// cap, reported rows go first, so usage an app posted never pushes out a
/// row a budget window is rebuilt from. Attempt rows are pruned with their
/// requests: by the same age cutoff, and by request id when the row cap
/// evicts requests.
pub fn run_retention_pass(
    conn: &mut Connection,
    policy: &RetentionPolicy,
) -> Result<u64, StorageError> {
    if !policy.is_bounded() {
        return Ok(0);
    }
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let mut deleted: u64 = 0;
    if let Some(max_age) = policy.max_age {
        let cutoff = unix_millis(OffsetDateTime::now_utc())
            .saturating_sub(i64::try_from(max_age.as_millis()).unwrap_or(i64::MAX));
        let n = tx.execute(
            "DELETE FROM requests WHERE COALESCE(received_at, completed_at) < ?1",
            rusqlite::params![cutoff],
        )?;
        deleted += u64::try_from(n).unwrap_or(u64::MAX);
        let n = tx.execute(
            "DELETE FROM attempts WHERE created_at < ?1",
            rusqlite::params![cutoff],
        )?;
        deleted += u64::try_from(n).unwrap_or(u64::MAX);
    }
    if let Some(max_rows) = policy.max_rows {
        let mut excess = rows_over(&tx, max_rows)?;
        if excess > 0 {
            let (requests, attempts) = prune_oldest(&tx, "WHERE source = 'reported'", excess)?;
            deleted += requests + attempts;
            excess = excess.saturating_sub(requests);
            if excess > 0 {
                let (requests, attempts) = prune_oldest(&tx, "", excess)?;
                deleted += requests + attempts;
            }
        }
    }
    tx.commit()?;
    Ok(deleted)
}

/// How many rows the ledger holds past `max_rows`.
fn rows_over(conn: &Connection, max_rows: u64) -> Result<u64, StorageError> {
    let count: i64 = conn.query_row("SELECT COUNT(*) FROM requests", [], |row| row.get(0))?;
    Ok(u64::try_from(count)
        .unwrap_or(u64::MAX)
        .saturating_sub(max_rows))
}

/// Deletes up to `count` of the oldest request rows that `which` keeps,
/// with their attempt rows, and returns how many of each went. `which` is
/// constant text: a WHERE clause, or empty for every row.
fn prune_oldest(
    conn: &Connection,
    which: &'static str,
    count: u64,
) -> Result<(u64, u64), StorageError> {
    let oldest = format!(
        "(SELECT request_id FROM requests {which}
          ORDER BY COALESCE(received_at, completed_at) ASC
          LIMIT ?1)"
    );
    let limit = i64::try_from(count).unwrap_or(i64::MAX);
    let attempts = conn.execute(
        &format!("DELETE FROM attempts WHERE request_id IN {oldest}"),
        rusqlite::params![limit],
    )?;
    let requests = conn.execute(
        &format!("DELETE FROM requests WHERE request_id IN {oldest}"),
        rusqlite::params![limit],
    )?;
    Ok((
        u64::try_from(requests).unwrap_or(u64::MAX),
        u64::try_from(attempts).unwrap_or(u64::MAX),
    ))
}

const SCHEMA_SQL: &str = "\
CREATE TABLE IF NOT EXISTS requests (
    request_id            TEXT PRIMARY KEY,
    received_at           INTEGER,
    completed_at          INTEGER,
    caller                TEXT,
    provider              TEXT,
    route_kind            TEXT,
    client_protocol       TEXT,
    streaming             INTEGER,
    model_requested       TEXT,
    model_upstream        TEXT,
    input_tokens          INTEGER,
    output_tokens         INTEGER,
    reasoning_tokens      INTEGER,
    cache_read_tokens     INTEGER,
    cache_creation_tokens INTEGER,
    usage_provenance      TEXT,
    cost_input            TEXT,
    cost_output           TEXT,
    cost_cache_creation   TEXT,
    cost_cache_read       TEXT,
    cost_reasoning        TEXT,
    cost_total            TEXT,
    stop_reason           TEXT,
    error_kind            TEXT,
    http_status           INTEGER,
    latency_ms            INTEGER,
    body_hash             TEXT,
    session_id            TEXT,
    credential_id         TEXT,
    cache_hit             INTEGER,
    ttft_ms               INTEGER,
    cache_creation_1h_tokens INTEGER,
    source                TEXT
);
CREATE INDEX IF NOT EXISTS idx_requests_timestamp
    ON requests (received_at);
CREATE INDEX IF NOT EXISTS idx_requests_provider_timestamp
    ON requests (provider, received_at);
CREATE INDEX IF NOT EXISTS idx_requests_caller_timestamp
    ON requests (caller, received_at);
CREATE TABLE IF NOT EXISTS attempts (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id    TEXT NOT NULL,
    created_at    INTEGER NOT NULL,
    attempt_seq   INTEGER NOT NULL,
    route         TEXT,
    provider      TEXT NOT NULL,
    model         TEXT,
    credential_id TEXT,
    outcome       TEXT NOT NULL,
    error_kind    TEXT,
    http_status   INTEGER,
    message       TEXT,
    latency_ms    INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_attempts_request
    ON attempts (request_id);
CREATE INDEX IF NOT EXISTS idx_attempts_created
    ON attempts (created_at);
";

/// Columns appended to `requests` after its first release, as `(name, type)`.
/// `CREATE TABLE IF NOT EXISTS` leaves an existing table's columns alone, so
/// a ledger created by an earlier build gets them from [`migrate_schema`].
const REQUESTS_COLUMNS_ADDED: &[(&str, &str)] = &[
    ("session_id", "TEXT"),
    ("credential_id", "TEXT"),
    ("cache_hit", "INTEGER"),
    ("ttft_ms", "INTEGER"),
    ("cache_creation_1h_tokens", "INTEGER"),
    ("source", "TEXT"),
];

/// Creates the ledger's parent directory, as every writer does before it
/// opens the file.
pub(crate) fn ensure_parent_dir(path: &Path) -> Result<(), StorageError> {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => {
            std::fs::create_dir_all(parent).map_err(|source| StorageError::CreateDir {
                path: parent.display().to_string(),
                source,
            })
        }
        _ => Ok(()),
    }
}

/// Opens the ledger read-write, creating it and bringing an older file up to
/// the current schema. [`migrate_schema`] takes an immediate transaction, so
/// writers that share one file add a column once between them.
pub(crate) fn open_connection(path: &Path) -> Result<Connection, StorageError> {
    let open_err = |source: rusqlite::Error| StorageError::Open {
        path: path.display().to_string(),
        source,
    };
    let mut conn = Connection::open(path).map_err(open_err)?;
    conn.busy_timeout(SQLITE_BUSY_TIMEOUT).map_err(open_err)?;
    enter_wal_mode(&conn).map_err(open_err)?;
    conn.pragma_update(None, "synchronous", "NORMAL")
        .map_err(open_err)?;
    conn.execute_batch(SCHEMA_SQL).map_err(open_err)?;
    migrate_schema(&mut conn).map_err(open_err)?;
    Ok(conn)
}

/// Puts the ledger in WAL mode. A writer that finds the file already in WAL
/// mode changes nothing. Otherwise the switch starts by taking a RESERVED
/// lock, and SQLite takes that one without the busy timeout, so writers
/// that open one new file together retry until one of them has switched it.
fn enter_wal_mode(conn: &Connection) -> rusqlite::Result<()> {
    let mode: String = conn.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
    if mode.eq_ignore_ascii_case("wal") {
        return Ok(());
    }
    let give_up = Instant::now() + SQLITE_BUSY_TIMEOUT;
    loop {
        match conn.pragma_update(None, "journal_mode", "WAL") {
            Ok(()) => return Ok(()),
            Err(error)
                if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy)
                    && Instant::now() < give_up =>
            {
                std::thread::sleep(WAL_SWITCH_RETRY);
            }
            Err(error) => return Err(error),
        }
    }
}

/// Brings a ledger created by an earlier build up to the current schema by
/// adding the `requests` columns it lacks. Runs under an immediate
/// transaction so two processes opening one file cannot both add a column.
fn migrate_schema(conn: &mut Connection) -> Result<(), rusqlite::Error> {
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let existing: HashSet<String> = {
        let mut stmt = tx.prepare("SELECT name FROM pragma_table_info('requests')")?;
        let names = stmt.query_map([], |row| row.get::<_, String>(0))?;
        names.collect::<Result<_, _>>()?
    };
    for (name, column_type) in REQUESTS_COLUMNS_ADDED {
        if !existing.contains(*name) {
            tx.execute_batch(&format!(
                "ALTER TABLE requests ADD COLUMN {name} {column_type}"
            ))?;
        }
    }
    tx.commit()
}

pub(crate) fn unix_millis(ts: OffsetDateTime) -> i64 {
    ts.unix_timestamp()
        .saturating_mul(1000)
        .saturating_add(i64::from(ts.millisecond()))
}

fn stop_reason_label(reason: &StopReason) -> String {
    match reason {
        StopReason::EndTurn => "end_turn".to_owned(),
        StopReason::MaxTokens => "max_tokens".to_owned(),
        StopReason::ToolUse => "tool_use".to_owned(),
        StopReason::StopSequence => "stop_sequence".to_owned(),
        StopReason::Refusal => "refusal".to_owned(),
        StopReason::Error => "error".to_owned(),
        StopReason::Unknown(inner) => format!("unknown:{inner}"),
        _ => "other".to_owned(),
    }
}

fn provenance_label(provenance: &UsageProvenance) -> &'static str {
    match provenance {
        UsageProvenance::ProviderReported => "provider_reported",
        UsageProvenance::SyntheticZero => "synthetic_zero",
        UsageProvenance::Unknown => "unknown",
        _ => "other",
    }
}

fn write_event<'e>(
    conn: &Connection,
    event: &'e ProxyEvent,
) -> Result<Option<&'e str>, StorageError> {
    match event {
        ProxyEvent::RequestReceived(e) => insert_request_received(conn, e),
        ProxyEvent::ResponseCompleted(e) => upsert_response_completed(conn, e),
        ProxyEvent::ResponseFailed(e) => upsert_response_failed(conn, e),
        ProxyEvent::AttemptCompleted(e) => insert_attempt(conn, e).map(|()| None),
    }
}

fn insert_attempt(conn: &Connection, e: &crate::AttemptCompleted) -> Result<(), StorageError> {
    conn.execute(
        "INSERT INTO attempts (
                     request_id, created_at, attempt_seq, route, provider, model,
                     credential_id, outcome, error_kind, http_status, message,
                     latency_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
        rusqlite::params![
            e.request_id,
            unix_millis(e.timestamp),
            i64::from(e.attempt),
            e.route,
            e.provider,
            e.model,
            e.credential_id,
            match e.outcome {
                crate::AttemptOutcome::Succeeded => "succeeded",
                crate::AttemptOutcome::Failed => "failed",
                crate::AttemptOutcome::Streaming => "streaming",
            },
            e.error_kind,
            e.http_status.map(i64::from),
            e.message,
            i64::try_from(e.latency_ms).unwrap_or(i64::MAX),
        ],
    )?;
    Ok(())
}

/// The proxy's own row wins on its own request id, whole: a reported row
/// holding it goes before the proxy's event is written over it, so none of
/// the report (its caller label, its time of receipt, its usage) survives
/// under a row the default views count. Answers with the id when a report
/// gave way, so that the loss is logged once the write has committed.
fn claim_request_id<'a>(
    conn: &Connection,
    request_id: &'a str,
) -> Result<Option<&'a str>, StorageError> {
    let displaced = conn.execute(
        "DELETE FROM requests WHERE request_id = ?1 AND source = 'reported'",
        [request_id],
    )?;
    Ok((displaced > 0).then_some(request_id))
}

fn insert_request_received<'e>(
    conn: &Connection,
    e: &'e crate::RequestReceived,
) -> Result<Option<&'e str>, StorageError> {
    let displaced = claim_request_id(conn, &e.request_id)?;
    conn.execute(
        "INSERT OR IGNORE INTO requests (
                     request_id, received_at, caller, provider, route_kind,
                     client_protocol, streaming, model_requested, model_upstream,
                     body_hash, session_id
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        rusqlite::params![
            e.request_id,
            unix_millis(e.timestamp),
            e.caller,
            e.provider,
            e.route_kind,
            e.client_protocol,
            e.streaming,
            e.model.requested,
            e.model.upstream,
            e.body_hash,
            e.session_id,
        ],
    )?;
    Ok(displaced)
}

fn upsert_response_completed<'e>(
    conn: &Connection,
    e: &'e crate::ResponseCompleted,
) -> Result<Option<&'e str>, StorageError> {
    let displaced = claim_request_id(conn, &e.request_id)?;
    // A completion makes its row observed whatever wrote the row before,
    // a build before `source` included.
    conn.execute(
        "INSERT INTO requests (
                     request_id, completed_at, provider, model_requested,
                     model_upstream, input_tokens, output_tokens, reasoning_tokens,
                     cache_read_tokens, cache_creation_tokens, usage_provenance,
                     cost_input, cost_output, cost_cache_creation, cost_cache_read,
                     cost_reasoning, cost_total, stop_reason, latency_ms,
                     credential_id, cache_hit, ttft_ms, cache_creation_1h_tokens, source
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12,
                           ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24)
                 ON CONFLICT(request_id) DO UPDATE SET
                     completed_at = excluded.completed_at,
                     provider = excluded.provider,
                     model_requested = excluded.model_requested,
                     model_upstream = excluded.model_upstream,
                     input_tokens = excluded.input_tokens,
                     output_tokens = excluded.output_tokens,
                     reasoning_tokens = excluded.reasoning_tokens,
                     cache_read_tokens = excluded.cache_read_tokens,
                     cache_creation_tokens = excluded.cache_creation_tokens,
                     usage_provenance = excluded.usage_provenance,
                     cost_input = excluded.cost_input,
                     cost_output = excluded.cost_output,
                     cost_cache_creation = excluded.cost_cache_creation,
                     cost_cache_read = excluded.cost_cache_read,
                     cost_reasoning = excluded.cost_reasoning,
                     cost_total = excluded.cost_total,
                     stop_reason = excluded.stop_reason,
                     latency_ms = excluded.latency_ms,
                     credential_id = excluded.credential_id,
                     cache_hit = excluded.cache_hit,
                     ttft_ms = excluded.ttft_ms,
                     cache_creation_1h_tokens = excluded.cache_creation_1h_tokens,
                     source = excluded.source",
        rusqlite::params![
            e.request_id,
            unix_millis(e.timestamp),
            e.provider,
            e.model.requested,
            e.model.upstream,
            e.usage.input_tokens,
            e.usage.output_tokens,
            e.usage.reasoning_tokens,
            e.usage.cache_read_input_tokens,
            e.usage.cache_creation_input_tokens,
            provenance_label(&e.usage.provenance),
            e.cost.as_ref().map(|c| c.input.to_string()),
            e.cost.as_ref().map(|c| c.output.to_string()),
            e.cost.as_ref().map(|c| c.cache_creation.to_string()),
            e.cost.as_ref().map(|c| c.cache_read.to_string()),
            e.cost.as_ref().map(|c| c.reasoning.to_string()),
            e.cost.as_ref().map(|c| c.total.to_string()),
            stop_reason_label(&e.stop_reason),
            i64::try_from(e.latency_ms).unwrap_or(i64::MAX),
            e.credential_id,
            i64::from(e.cache_hit),
            e.ttft_ms.map(|ms| i64::try_from(ms).unwrap_or(i64::MAX)),
            e.usage.cache_creation_1h_input_tokens.map(i64::from),
            crate::RowSource::Observed.as_str(),
        ],
    )?;
    Ok(displaced)
}

/// Usage and cost columns take what the failure reports and keep what the
/// row already holds otherwise, so an unbilled failure row never erases a
/// billed pair on the row.
fn upsert_response_failed<'e>(
    conn: &Connection,
    e: &'e crate::ResponseFailed,
) -> Result<Option<&'e str>, StorageError> {
    let displaced = claim_request_id(conn, &e.request_id)?;
    conn.execute(
        "INSERT INTO requests (
                     request_id, completed_at, provider, model_requested,
                     model_upstream, input_tokens, output_tokens, reasoning_tokens,
                     cache_read_tokens, cache_creation_tokens, usage_provenance,
                     cost_input, cost_output, cost_cache_creation, cost_cache_read,
                     cost_reasoning, cost_total, error_kind, http_status, latency_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12,
                           ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20)
                 ON CONFLICT(request_id) DO UPDATE SET
                     completed_at = excluded.completed_at,
                     provider = COALESCE(excluded.provider, requests.provider),
                     model_requested = COALESCE(
                         excluded.model_requested, requests.model_requested),
                     model_upstream = COALESCE(
                         excluded.model_upstream, requests.model_upstream),
                     input_tokens = COALESCE(
                         excluded.input_tokens, requests.input_tokens),
                     output_tokens = COALESCE(
                         excluded.output_tokens, requests.output_tokens),
                     reasoning_tokens = COALESCE(
                         excluded.reasoning_tokens, requests.reasoning_tokens),
                     cache_read_tokens = COALESCE(
                         excluded.cache_read_tokens, requests.cache_read_tokens),
                     cache_creation_tokens = COALESCE(
                         excluded.cache_creation_tokens, requests.cache_creation_tokens),
                     usage_provenance = COALESCE(
                         excluded.usage_provenance, requests.usage_provenance),
                     cost_input = COALESCE(excluded.cost_input, requests.cost_input),
                     cost_output = COALESCE(excluded.cost_output, requests.cost_output),
                     cost_cache_creation = COALESCE(
                         excluded.cost_cache_creation, requests.cost_cache_creation),
                     cost_cache_read = COALESCE(
                         excluded.cost_cache_read, requests.cost_cache_read),
                     cost_reasoning = COALESCE(
                         excluded.cost_reasoning, requests.cost_reasoning),
                     cost_total = COALESCE(excluded.cost_total, requests.cost_total),
                     error_kind = excluded.error_kind,
                     http_status = excluded.http_status,
                     latency_ms = excluded.latency_ms",
        rusqlite::params![
            e.request_id,
            unix_millis(e.timestamp),
            e.provider,
            e.model.as_ref().map(|m| m.requested.clone()),
            e.model.as_ref().and_then(|m| m.upstream.clone()),
            e.usage.as_ref().map(|usage| usage.input_tokens),
            e.usage.as_ref().map(|usage| usage.output_tokens),
            e.usage.as_ref().and_then(|usage| usage.reasoning_tokens),
            e.usage
                .as_ref()
                .and_then(|usage| usage.cache_read_input_tokens),
            e.usage
                .as_ref()
                .and_then(|usage| usage.cache_creation_input_tokens),
            e.usage
                .as_ref()
                .map(|usage| provenance_label(&usage.provenance)),
            e.cost.as_ref().map(|c| c.input.to_string()),
            e.cost.as_ref().map(|c| c.output.to_string()),
            e.cost.as_ref().map(|c| c.cache_creation.to_string()),
            e.cost.as_ref().map(|c| c.cache_read.to_string()),
            e.cost.as_ref().map(|c| c.reasoning.to_string()),
            e.cost.as_ref().map(|c| c.total.to_string()),
            e.error_kind,
            i64::from(e.http_status),
            i64::try_from(e.latency_ms).unwrap_or(i64::MAX),
        ],
    )?;
    Ok(displaced)
}

enum WriterOp {
    Write { events: Vec<ProxyEvent> },
    Prune { policy: RetentionPolicy },
}

fn run_op(conn: &mut Connection, op: WriterOp) -> Result<u64, StorageError> {
    match op {
        WriterOp::Write { events } => {
            let tx = conn.transaction()?;
            let mut displaced = Vec::new();
            for event in &events {
                if let Some(request_id) = write_event(&tx, event)? {
                    displaced.push(request_id.to_owned());
                }
            }
            tx.commit()?;
            // Logged once the row is really gone: the report for that id is
            // lost, and nothing else says so.
            for request_id in &displaced {
                tracing::warn!(
                    request_id,
                    "a reported usage row gave way to the proxy's own request"
                );
            }
            Ok(u64::try_from(events.len()).unwrap_or(u64::MAX))
        }
        WriterOp::Prune { policy } => run_retention_pass(conn, &policy),
    }
}

/// Test seam for the writer-panic tests: when armed for a ledger
/// path, writer operations on that path panic inside the caught
/// region exactly like a real `run_op` panic, and (when so armed) the
/// reopen after the panic fails so the writer stops. Armed per path
/// (several tests may arm at once, in parallel) so tests on other
/// ledgers never see it and one test disarming cannot clear another
/// test's arm.
#[cfg(test)]
static TEST_WRITER_FAILURES: Mutex<Vec<(PathBuf, bool)>> = Mutex::new(Vec::new());

#[cfg(test)]
fn arm_test_writer_failure(path: &Path, fail_reopen: bool) {
    let mut armed = TEST_WRITER_FAILURES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    armed.retain(|(armed_path, _)| armed_path.as_path() != path);
    armed.push((path.to_path_buf(), fail_reopen));
}

#[cfg(test)]
fn disarm_test_writer_failure(path: &Path) {
    TEST_WRITER_FAILURES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .retain(|(armed_path, _)| armed_path.as_path() != path);
}

#[cfg(test)]
fn test_writer_must_panic(path: &Path) -> bool {
    TEST_WRITER_FAILURES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .iter()
        .any(|(armed_path, _)| armed_path.as_path() == path)
}

#[cfg(not(test))]
fn maybe_inject_writer_panic(_path: &Path) {}

#[cfg(test)]
fn maybe_inject_writer_panic(path: &Path) {
    if test_writer_must_panic(path) {
        panic!("injected writer panic (test seam)");
    }
}

#[cfg(not(test))]
fn test_reopen_must_fail(_path: &Path) -> bool {
    false
}

#[cfg(test)]
fn test_reopen_must_fail(path: &Path) -> bool {
    TEST_WRITER_FAILURES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .iter()
        .any(|(armed_path, fail_reopen)| armed_path.as_path() == path && *fail_reopen)
}
/// Runs one writer operation on the writer thread's connection. A panic
/// in the operation abandons that connection and reopens the ledger, the
/// same recovery the previous spawn_blocking writer had when its task
/// panicked. The reopened connection comes back with an `Err` (never a
/// fake success) so the caller counts the batch the panic held as
/// dropped; a reopen that fails returns `None` and the caller likewise
/// counts what it held before the writer stops.
fn exec_on_conn(
    path: &Path,
    mut conn: Connection,
    op: WriterOp,
) -> Option<(Connection, Result<u64, StorageError>)> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        maybe_inject_writer_panic(path);
        run_op(&mut conn, op)
    })) {
        Ok(result) => Some((conn, result)),
        Err(_panic) => {
            tracing::error!(
                path = %path.display(),
                "usage-ledger writer panicked; reopening the database"
            );
            if test_reopen_must_fail(path) {
                tracing::error!(
                    path = %path.display(),
                    "reopening the usage ledger failed (test seam); writer stopping"
                );
                None
            } else {
                match open_connection(path) {
                    Ok(conn) => Some((
                        conn,
                        Err(StorageError::Task(
                            "usage-ledger writer panicked; the batch it held was lost".to_owned(),
                        )),
                    )),
                    Err(error) => {
                        tracing::error!(
                            error = %error,
                            path = %path.display(),
                            "failed to reopen usage ledger; writer stopping"
                        );
                        None
                    }
                }
            }
        }
    }
}
type DoneFlag = Arc<(Mutex<bool>, Condvar, Arc<tokio::sync::Notify>)>;

fn new_done_flag() -> DoneFlag {
    Arc::new((
        Mutex::new(false),
        Condvar::new(),
        Arc::new(tokio::sync::Notify::new()),
    ))
}

fn signal_done(done: &DoneFlag) {
    let mut guard = done.0.lock().unwrap_or_else(|e| e.into_inner());
    *guard = true;
    drop(guard);
    done.1.notify_all();
    done.2.notify_waiters();
}

fn done_is_set(done: &DoneFlag) -> bool {
    *done.0.lock().unwrap_or_else(|e| e.into_inner())
}

/// Shared writer-side state handed to [`writer_task`].
struct WriterState {
    dropped: Arc<AtomicU64>,
    done: DoneFlag,
}

/// Adds `events` to the dropped counter and returns the new total.
fn count_dropped(dropped: &AtomicU64, events: usize) -> u64 {
    let count = u64::try_from(events).unwrap_or(u64::MAX);
    dropped.fetch_add(count, Ordering::Relaxed) + count
}

/// Writes one batch on the writer thread's connection, counting a failed
/// batch as dropped. Returns the connection for the next operation, or
/// nothing when the ledger could not be reopened (the writer stops).
fn write_batch(
    path: &Path,
    conn: Connection,
    batch: Vec<ProxyEvent>,
    dropped: &AtomicU64,
    failure: &str,
) -> Option<Connection> {
    let batch_len = batch.len();
    match exec_on_conn(path, conn, WriterOp::Write { events: batch }) {
        Some((conn, Ok(_))) => Some(conn),
        Some((conn, Err(error))) => {
            let lost = count_dropped(dropped, batch_len);
            tracing::error!(
                error = %error,
                events = batch_len,
                dropped_total = lost,
                "{failure}"
            );
            Some(conn)
        }
        None => {
            let lost = count_dropped(dropped, batch_len);
            tracing::error!(
                events = batch_len,
                dropped_total = lost,
                "{failure}; the writer stopped"
            );
            None
        }
    }
}

/// One retention pass on the writer thread's connection.
fn prune_once(path: &Path, conn: Connection, retention: &RetentionPolicy) -> Option<Connection> {
    match exec_on_conn(path, conn, WriterOp::Prune { policy: *retention }) {
        Some((conn, Ok(rows))) => {
            if rows > 0 {
                tracing::info!(rows, "pruned usage-ledger rows past retention bounds");
            }
            Some(conn)
        }
        Some((conn, Err(error))) => {
            tracing::error!(error = %error, "usage-ledger retention pass failed");
            Some(conn)
        }
        None => None,
    }
}

/// Tops a batch up to the write-batch cap from whatever is already queued.
fn fill_batch(rx: &mpsc::Receiver<ProxyEvent>, batch: &mut Vec<ProxyEvent>) {
    while batch.len() < WRITE_BATCH_MAX {
        match rx.try_recv() {
            Ok(event) => batch.push(event),
            Err(_) => break,
        }
    }
}

/// The ledger writer, on its own OS thread: batches events off the
/// channel and writes them with blocking SQLite calls. A dedicated thread
/// (rather than a Tokio task) is what makes the synchronous close safe on
/// any calling thread — including a current-thread runtime thread, which
/// could never run a task writer to completion. The loop wakes at least
/// every 100ms to notice the shutdown signal and the prune deadline.
fn writer_task(
    path: &Path,
    conn: Connection,
    rx: &mpsc::Receiver<ProxyEvent>,
    mut shutdown: watch::Receiver<bool>,
    retention: RetentionPolicy,
    state: WriterState,
) {
    let WriterState { dropped, done } = state;
    let pruning = retention.is_bounded();
    let prune_interval = retention.prune_every.max(Duration::from_secs(1));
    // The first pass runs on the first iteration: a restart prunes whatever
    // accumulated past retention instead of waiting out `prune_every`.
    let mut next_prune = Instant::now();
    let mut conn_slot = Some(conn);

    'main: loop {
        if *shutdown.borrow_and_update() {
            break;
        }
        // Check the prune deadline on EVERY iteration, not only when the
        // channel goes idle: steady traffic (an event landing well inside
        // every recv timeout) must not starve retention.
        if pruning && Instant::now() >= next_prune {
            next_prune = Instant::now() + prune_interval;
            if let Some(conn) = conn_slot.take() {
                match prune_once(path, conn, &retention) {
                    Some(c) => conn_slot = Some(c),
                    None => break 'main,
                }
            }
        }
        let wait = if pruning {
            next_prune
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(100))
        } else {
            Duration::from_millis(100)
        };
        match rx.recv_timeout(wait) {
            Ok(first) => {
                let mut batch = Vec::with_capacity(WRITE_BATCH_MAX);
                batch.push(first);
                fill_batch(rx, &mut batch);
                let Some(conn) = conn_slot.take() else {
                    let lost = count_dropped(&dropped, batch.len());
                    tracing::error!(
                        events = batch.len(),
                        dropped_total = lost,
                        "usage-ledger writer lost its connection; batch events lost"
                    );
                    break 'main;
                };
                match write_batch(
                    path,
                    conn,
                    batch,
                    &dropped,
                    "usage-ledger batch write failed; batch events lost",
                ) {
                    Some(c) => conn_slot = Some(c),
                    None => break 'main,
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }

    while let Some(conn) = conn_slot.take() {
        let mut batch = Vec::with_capacity(WRITE_BATCH_MAX);
        fill_batch(rx, &mut batch);
        if batch.is_empty() {
            break;
        }
        match write_batch(
            path,
            conn,
            batch,
            &dropped,
            "usage-ledger final drain failed; batch events lost",
        ) {
            Some(c) => conn_slot = Some(c),
            None => break,
        }
    }

    // Anything still queued when the writer stops without a usable
    // connection (a reopen failure above) never reached the ledger:
    // count it as dropped instead of letting the receiver drop it
    // silently when this thread returns.
    let mut stranded = 0_usize;
    while rx.try_recv().is_ok() {
        stranded += 1;
    }
    if stranded > 0 {
        let lost = count_dropped(&dropped, stranded);
        tracing::error!(
            events = stranded,
            dropped_total = lost,
            "usage-ledger writer stopped with events still queued; queued events lost"
        );
    }
    signal_done(&done);
}

/// SQLite-backed [`EventBus`]: persists every event to one `requests` ledger.
/// `emit` never blocks — a full channel drops the event and increments
/// [`SqliteEventBus::dropped_events`]. The writer runs on a dedicated
/// thread, so no Tokio runtime is needed to open the bus, and the
/// synchronous `close` is safe to call from any thread; async callers
/// should prefer [`SqliteEventBus::close_async`].
#[derive(Debug)]
pub struct SqliteEventBus {
    tx: mpsc::SyncSender<ProxyEvent>,
    shutdown_tx: Mutex<watch::Sender<bool>>,
    done: DoneFlag,
    /// Events lost before reaching the ledger: dropped by a full channel in
    /// `emit`, or by a failed batch in the writer task. Shared with the
    /// writer so both loss paths feed [`SqliteEventBus::dropped_events`].
    dropped: Arc<AtomicU64>,
    path: PathBuf,
}

impl SqliteEventBus {
    /// Open (or create) the ledger at `path` and start its writer thread
    /// (parent directories, WAL mode, and schema created as needed).
    /// Blocking filesystem work: call at startup, not on the hot path.
    pub fn open(path: impl AsRef<Path>, retention: RetentionPolicy) -> Result<Self, StorageError> {
        Self::open_with_capacity(path, retention, DEFAULT_CHANNEL_CAPACITY)
    }

    fn open_with_capacity(
        path: impl AsRef<Path>,
        retention: RetentionPolicy,
        capacity: usize,
    ) -> Result<Self, StorageError> {
        let path = path.as_ref();
        ensure_parent_dir(path)?;
        let conn = open_connection(path)?;
        let (tx, rx) = mpsc::sync_channel(capacity.max(1));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let done = new_done_flag();
        let dropped = Arc::new(AtomicU64::new(0));
        // Detached on purpose: completion is signalled through `done`,
        // which `close`/`close_async` wait on; nobody joins this thread.
        let writer_path = path.to_path_buf();
        let writer_dropped = Arc::clone(&dropped);
        let writer_done = Arc::clone(&done);
        std::thread::Builder::new()
            .name("llm-proxy-ledger-writer".to_owned())
            .spawn(move || {
                writer_task(
                    &writer_path,
                    conn,
                    &rx,
                    shutdown_rx,
                    retention,
                    WriterState {
                        dropped: writer_dropped,
                        done: writer_done,
                    },
                )
            })
            .map_err(|source| {
                StorageError::Task(format!("spawning the usage-ledger writer thread: {source}"))
            })?;
        Ok(Self {
            tx,
            shutdown_tx: Mutex::new(shutdown_tx),
            done,
            dropped,
            path: path.to_path_buf(),
        })
    }

    #[cfg(test)]
    fn unconnected(capacity: usize) -> Self {
        let (tx, rx) = mpsc::sync_channel(capacity.max(1));
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        Box::leak(Box::new(rx));
        Self {
            tx,
            shutdown_tx: Mutex::new(shutdown_tx),
            done: new_done_flag(),
            dropped: Arc::new(AtomicU64::new(0)),
            path: PathBuf::new(),
        }
    }

    /// Number of events dropped so far (channel full, or writer gone).
    #[must_use]
    pub fn dropped_events(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// Path of the backing database file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Signals the writer to drain and exit. A poisoned lock still guards
    /// a usable sender, and this is the only path that signals the writer:
    /// skipping it on poison would leave the writer running until the
    /// drain wait times out.
    fn signal_shutdown(&self) {
        let shutdown_tx = self.shutdown_tx.lock().unwrap_or_else(|e| e.into_inner());
        if shutdown_tx.send(true).is_err() {
            tracing::debug!("usage-ledger writer had already exited");
        }
    }

    /// Signals the writer and awaits its exit without blocking the
    /// calling thread, bounded by the same drain timeout as the
    /// synchronous `close` (10s) and with the same semantics: everything
    /// queued is flushed before this returns, a bus whose writer already
    /// exited returns at once, and a timeout warns that queued events
    /// may not be flushed. The async counterpart of `close` — prefer it
    /// from async code.
    pub async fn close_async(&self) {
        self.signal_shutdown();
        let done = Arc::clone(&self.done);
        let waited = tokio::time::timeout(CLOSE_DRAIN_TIMEOUT, async move {
            loop {
                if done_is_set(&done) {
                    return;
                }
                let notified = done.2.notified();
                tokio::pin!(notified);
                // Registered now: a signal landing before the re-check
                // below is either seen there or wakes the notified future.
                notified.as_mut().enable();
                if done_is_set(&done) {
                    return;
                }
                notified.await;
            }
        })
        .await;
        if waited.is_err() {
            tracing::warn!(
                timeout_secs = CLOSE_DRAIN_TIMEOUT.as_secs(),
                "usage-ledger close timed out; queued events may not be flushed"
            );
        }
    }
}

impl EventBus for SqliteEventBus {
    fn emit(&self, event: &ProxyEvent) {
        match self.tx.try_send(event.clone()) {
            Ok(()) => {}
            Err(mpsc::TrySendError::Full(_)) => {
                let dropped = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
                tracing::warn!(
                    dropped,
                    "usage-ledger channel full; event dropped (never backpressure a response)"
                );
            }
            Err(mpsc::TrySendError::Disconnected(_)) => {
                let dropped = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
                tracing::warn!(dropped, "usage-ledger writer is gone; event dropped");
            }
        }
    }

    fn close(&self) {
        // The writer runs on its own thread, so blocking here is safe on
        // any calling thread — a Tokio worker or a current-thread runtime
        // thread alike: the writer never waits on this thread to progress.
        // Async callers should still prefer `close_async`, which parks no
        // thread at all.
        self.signal_shutdown();
        let deadline = Instant::now() + CLOSE_DRAIN_TIMEOUT;
        let mut guard = self.done.0.lock().unwrap_or_else(|e| e.into_inner());
        while !*guard {
            let now = Instant::now();
            if now >= deadline {
                tracing::warn!(
                    timeout_secs = CLOSE_DRAIN_TIMEOUT.as_secs(),
                    "usage-ledger close timed out; queued events may not be flushed"
                );
                return;
            }
            let (next, timeout) = self
                .done
                .1
                .wait_timeout(guard, deadline - now)
                .unwrap_or_else(|e| e.into_inner());
            guard = next;
            if timeout.timed_out() {
                continue;
            }
        }
    }

    fn close_async<'a>(
        &'a self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(self.close_async())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{RequestReceived, ResponseCompleted, ResponseFailed};
    use llm_proxy_protocol::core::{Cost, ModelRef, Usage};
    use rust_decimal::Decimal;

    const RECEIVED_MS: i64 = 1_700_000_000_000;
    const COMPLETED_MS: i64 = 1_700_000_004_000;

    async fn tick_forever(ticks: Arc<AtomicU64>) {
        loop {
            ticks.fetch_add(1, Ordering::Relaxed);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    fn unbounded() -> RetentionPolicy {
        RetentionPolicy {
            max_age: None,
            max_rows: None,
            prune_every: Duration::from_secs(3600),
        }
    }

    fn received_event(id: &str, caller: &str) -> ProxyEvent {
        ProxyEvent::RequestReceived(RequestReceived {
            request_id: id.to_owned(),
            timestamp: OffsetDateTime::from_unix_timestamp(RECEIVED_MS / 1000)
                .expect("valid unix timestamp"),
            caller: caller.to_owned(),
            provider: "prov-a".to_owned(),
            route_kind: "messages".to_owned(),
            client_protocol: "anthropic".to_owned(),
            model: ModelRef {
                requested: "claude-3".to_owned(),
                upstream: Some("claude-3-upstream".to_owned()),
            },
            streaming: true,
            body_hash: "sha256-digest-only".to_owned(),
            session_id: None,
        })
    }

    fn completed_event(id: &str) -> ProxyEvent {
        ProxyEvent::ResponseCompleted(ResponseCompleted {
            request_id: id.to_owned(),
            timestamp: OffsetDateTime::from_unix_timestamp(COMPLETED_MS / 1000)
                .expect("valid unix timestamp"),
            provider: "prov-a".to_owned(),
            upstream_message_id: Some("msg_7".to_owned()),
            model: ModelRef {
                requested: "claude-3".to_owned(),
                upstream: None,
            },
            usage: Usage {
                input_tokens: 100,
                output_tokens: 50,
                reasoning_tokens: Some(7),
                cache_creation_input_tokens: Some(30),
                cache_creation_1h_input_tokens: Some(12),
                cache_read_input_tokens: Some(200),
                provenance: UsageProvenance::ProviderReported,
            },
            cost: Some(Cost {
                input: Decimal::from_str_exact("0.000123456789012345678901234")
                    .expect("decimal fits"),
                output: Decimal::from_str_exact("2.25").expect("decimal fits"),
                cache_creation: Decimal::ZERO,
                cache_read: Decimal::from_str_exact("0.0000005").expect("decimal fits"),
                reasoning: Decimal::ZERO,
                total: Decimal::from_str_exact("2.250123956789012345678901234")
                    .expect("decimal fits"),
            }),
            stop_reason: StopReason::Unknown("weird-finish".to_owned()),
            latency_ms: 4321,
            ttft_ms: Some(240),
            credential_id: None,
            cache_hit: false,
        })
    }

    fn failed_event(id: &str, provider: Option<&str>) -> ProxyEvent {
        ProxyEvent::ResponseFailed(ResponseFailed {
            request_id: id.to_owned(),
            timestamp: OffsetDateTime::from_unix_timestamp(COMPLETED_MS / 1000)
                .expect("valid unix timestamp"),
            provider: provider.map(str::to_owned),
            model: None,
            error_kind: "UpstreamError".to_owned(),
            message: "sanitized failure text".to_owned(),
            http_status: 502,
            latency_ms: 99,
            usage: None,
            cost: None,
        })
    }

    async fn wait_until(description: &str, mut cond: impl FnMut() -> bool) {
        for _ in 0..200 {
            if cond() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("condition not met within 2s: {description}");
    }

    fn reader(path: &Path) -> Connection {
        Connection::open(path).expect("open ledger for assertions")
    }

    fn scalar(conn: &Connection, sql: &str) -> i64 {
        conn.query_row(sql, [], |row| row.get(0))
            .expect("scalar query")
    }

    fn text_column(conn: &Connection, sql: &str) -> Option<String> {
        conn.query_row(sql, [], |row| row.get::<_, Option<String>>(0))
            .expect("text query")
    }

    #[tokio::test]
    async fn attempt_rows_persist_one_per_upstream_attempt_with_the_credential() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        let bus = SqliteEventBus::open(&db, unbounded()).expect("open ledger");
        let bus = Arc::new(bus);
        for attempt in [
            crate::AttemptCompleted {
                request_id: "req-pool".to_owned(),
                timestamp: OffsetDateTime::from_unix_timestamp(RECEIVED_MS / 1000)
                    .expect("valid unix timestamp"),
                attempt: 0,
                route: "team".to_owned(),
                provider: "limited".to_owned(),
                model: "claude-sonnet-4-6".to_owned(),
                credential_id: Some("key-0".to_owned()),
                outcome: crate::AttemptOutcome::Failed,
                error_kind: Some("Upstream".to_owned()),
                http_status: Some(429),
                message: Some("rate limited".to_owned()),
                latency_ms: 12,
            },
            crate::AttemptCompleted {
                request_id: "req-pool".to_owned(),
                timestamp: OffsetDateTime::from_unix_timestamp(RECEIVED_MS / 1000)
                    .expect("valid unix timestamp"),
                attempt: 1,
                route: "team".to_owned(),
                provider: "healthy".to_owned(),
                model: "claude-sonnet-4-6".to_owned(),
                credential_id: None,
                outcome: crate::AttemptOutcome::Succeeded,
                error_kind: None,
                http_status: None,
                message: None,
                latency_ms: 40,
            },
        ] {
            bus.emit(&ProxyEvent::AttemptCompleted(attempt));
        }
        let closer = Arc::clone(&bus);
        tokio::task::spawn_blocking(move || closer.close())
            .await
            .expect("close");

        let conn = reader(&db);
        let rows: Vec<(i64, String, String, Option<String>, Option<String>)> = {
            let mut stmt = conn
                .prepare(
                    "SELECT attempt_seq, provider, outcome, credential_id, error_kind
                     FROM attempts WHERE request_id = ?1 ORDER BY attempt_seq",
                )
                .expect("prepare attempt query");
            let mapped = stmt
                .query_map(["req-pool"], |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                })
                .expect("query attempts");
            let mut rows = Vec::new();
            for row in mapped {
                rows.push(row.expect("attempt row"));
            }
            rows
        };
        assert_eq!(rows.len(), 2, "one row per upstream attempt");
        assert_eq!(
            rows[0],
            (
                0,
                "limited".to_owned(),
                "failed".to_owned(),
                Some("key-0".to_owned()),
                Some("Upstream".to_owned())
            )
        );
        assert_eq!(
            rows[1],
            (1, "healthy".to_owned(), "succeeded".to_owned(), None, None)
        );
    }

    /// The `requests` table exactly as the build before plan 04 created it:
    /// no `session_id`, no `credential_id`, and no `attempts` table at all.
    const PRE_PLAN04_SCHEMA_SQL: &str = "\
CREATE TABLE IF NOT EXISTS requests (
    request_id            TEXT PRIMARY KEY,
    received_at           INTEGER,
    completed_at          INTEGER,
    caller                TEXT,
    provider              TEXT,
    route_kind            TEXT,
    client_protocol       TEXT,
    streaming             INTEGER,
    model_requested       TEXT,
    model_upstream        TEXT,
    input_tokens          INTEGER,
    output_tokens         INTEGER,
    reasoning_tokens      INTEGER,
    cache_read_tokens     INTEGER,
    cache_creation_tokens INTEGER,
    usage_provenance      TEXT,
    cost_input            TEXT,
    cost_output           TEXT,
    cost_cache_creation   TEXT,
    cost_cache_read       TEXT,
    cost_reasoning        TEXT,
    cost_total            TEXT,
    stop_reason           TEXT,
    error_kind            TEXT,
    http_status           INTEGER,
    latency_ms            INTEGER,
    body_hash             TEXT
);
CREATE INDEX IF NOT EXISTS idx_requests_timestamp
    ON requests (received_at);
CREATE INDEX IF NOT EXISTS idx_requests_provider_timestamp
    ON requests (provider, received_at);
CREATE INDEX IF NOT EXISTS idx_requests_caller_timestamp
    ON requests (caller, received_at);
";

    #[tokio::test]
    async fn opening_a_pre_plan04_ledger_migrates_it_and_keeps_recording_usage() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        {
            let legacy = Connection::open(&db).expect("create legacy ledger");
            legacy
                .execute_batch(PRE_PLAN04_SCHEMA_SQL)
                .expect("legacy schema");
            legacy
                .execute(
                    "INSERT INTO requests (request_id, received_at, caller, body_hash)
                     VALUES ('req-legacy', ?1, 'laptop', 'legacy-hash')",
                    rusqlite::params![RECEIVED_MS],
                )
                .expect("legacy row");
        }

        let bus = Arc::new(SqliteEventBus::open(&db, unbounded()).expect("open legacy ledger"));
        let received = match received_event("req-new", "laptop") {
            ProxyEvent::RequestReceived(mut event) => {
                event.session_id = Some("sess-9".to_owned());
                ProxyEvent::RequestReceived(event)
            }
            other => other,
        };
        bus.emit(&received);
        bus.emit(&ProxyEvent::AttemptCompleted(crate::AttemptCompleted {
            request_id: "req-new".to_owned(),
            timestamp: OffsetDateTime::from_unix_timestamp(RECEIVED_MS / 1000)
                .expect("valid unix timestamp"),
            attempt: 0,
            route: "team".to_owned(),
            provider: "prov-a".to_owned(),
            model: "claude-3".to_owned(),
            credential_id: Some("key-2".to_owned()),
            outcome: crate::AttemptOutcome::Succeeded,
            error_kind: None,
            http_status: None,
            message: None,
            latency_ms: 40,
        }));
        let completed = match completed_event("req-new") {
            ProxyEvent::ResponseCompleted(mut event) => {
                event.credential_id = Some("key-2".to_owned());
                ProxyEvent::ResponseCompleted(event)
            }
            other => other,
        };
        bus.emit(&completed);
        let closer = Arc::clone(&bus);
        tokio::task::spawn_blocking(move || closer.close())
            .await
            .expect("close");

        assert_eq!(
            bus.dropped_events(),
            0,
            "no batch may be lost to the legacy schema"
        );
        let conn = reader(&db);
        assert_eq!(
            text_column(
                &conn,
                "SELECT body_hash FROM requests WHERE request_id = 'req-legacy'"
            ),
            Some("legacy-hash".to_owned()),
            "rows written before the upgrade survive it"
        );
        assert_eq!(
            text_column(
                &conn,
                "SELECT session_id FROM requests WHERE request_id = 'req-new'"
            ),
            Some("sess-9".to_owned())
        );
        assert_eq!(
            text_column(
                &conn,
                "SELECT credential_id FROM requests WHERE request_id = 'req-new'"
            ),
            Some("key-2".to_owned())
        );
        assert_eq!(
            scalar(
                &conn,
                "SELECT COUNT(*) FROM attempts WHERE request_id = 'req-new'"
            ),
            1
        );
    }

    /// The `requests` table as the build before `ttft_ms` and the 1-hour
    /// cache share created it. That build's indexes and `attempts` table are
    /// today's, and `SCHEMA_SQL` creates them on open.
    const PRE_L4_SCHEMA_SQL: &str = "\
CREATE TABLE IF NOT EXISTS requests (
    request_id            TEXT PRIMARY KEY,
    received_at           INTEGER,
    completed_at          INTEGER,
    caller                TEXT,
    provider              TEXT,
    route_kind            TEXT,
    client_protocol       TEXT,
    streaming             INTEGER,
    model_requested       TEXT,
    model_upstream        TEXT,
    input_tokens          INTEGER,
    output_tokens         INTEGER,
    reasoning_tokens      INTEGER,
    cache_read_tokens     INTEGER,
    cache_creation_tokens INTEGER,
    usage_provenance      TEXT,
    cost_input            TEXT,
    cost_output           TEXT,
    cost_cache_creation   TEXT,
    cost_cache_read       TEXT,
    cost_reasoning        TEXT,
    cost_total            TEXT,
    stop_reason           TEXT,
    error_kind            TEXT,
    http_status           INTEGER,
    latency_ms            INTEGER,
    body_hash             TEXT,
    session_id            TEXT,
    credential_id         TEXT,
    cache_hit             INTEGER
);
";

    fn readdress(event: ProxyEvent, provider: &str) -> ProxyEvent {
        match event {
            ProxyEvent::RequestReceived(mut received) => {
                received.provider = provider.to_owned();
                ProxyEvent::RequestReceived(received)
            }
            ProxyEvent::ResponseCompleted(mut done) => {
                done.provider = provider.to_owned();
                ProxyEvent::ResponseCompleted(done)
            }
            other => other,
        }
    }

    /// `completed_event` with no 1-hour share in its usage.
    fn completed_without_a_share(id: &str) -> ProxyEvent {
        let ProxyEvent::ResponseCompleted(mut done) = completed_event(id) else {
            panic!("completed_event builds a ResponseCompleted");
        };
        done.usage.cache_creation_1h_input_tokens = None;
        ProxyEvent::ResponseCompleted(done)
    }

    /// A served copy whose stored usage claims a 1-hour share.
    fn served_copy_claiming_a_share(id: &str) -> ProxyEvent {
        let ProxyEvent::ResponseCompleted(mut done) = completed_event(id) else {
            panic!("completed_event builds a ResponseCompleted");
        };
        done.cache_hit = true;
        done.usage.cache_creation_1h_input_tokens = Some(99);
        ProxyEvent::ResponseCompleted(done)
    }

    /// Three rows through a writer on `db`: for `prov-a`, one that reports a
    /// ttft and a 1-hour share and one that reports no share; for `prov-b`, a
    /// served copy that claims a share. Closes the writer and returns it, for
    /// its drop count.
    async fn record_rows_around_the_split(db: &Path) -> Arc<SqliteEventBus> {
        let bus = Arc::new(SqliteEventBus::open(db, unbounded()).expect("open ledger"));
        bus.emit(&received_event("req-new", "laptop"));
        bus.emit(&completed_event("req-new"));
        bus.emit(&received_event("req-plain", "laptop"));
        bus.emit(&completed_without_a_share("req-plain"));
        bus.emit(&readdress(received_event("req-copy", "laptop"), "prov-b"));
        bus.emit(&readdress(
            served_copy_claiming_a_share("req-copy"),
            "prov-b",
        ));
        let closer = Arc::clone(&bus);
        tokio::task::spawn_blocking(move || closer.close())
            .await
            .expect("close");
        bus
    }

    /// One row's ttft and its cache writes (total, 1-hour share).
    fn ttft_and_cache_writes(
        rows: &[crate::RequestRow],
        id: &str,
    ) -> (Option<i64>, Option<(i64, Option<i64>)>) {
        rows.iter()
            .find(|row| row.request_id == id)
            .map(|row| {
                (
                    row.ttft_ms,
                    row.tokens
                        .as_ref()
                        .map(|tokens| (tokens.cache_creation, tokens.cache_creation_1h)),
                )
            })
            .unwrap_or_else(|| panic!("{id} missing: {rows:?}"))
    }

    #[tokio::test]
    async fn opening_a_ledger_from_before_ttft_and_the_cache_split_keeps_its_rows_readable() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        {
            let legacy = Connection::open(&db).expect("create legacy ledger");
            legacy
                .execute_batch(PRE_L4_SCHEMA_SQL)
                .expect("legacy schema");
            legacy
                .execute(
                    "INSERT INTO requests (request_id, received_at, completed_at, provider,
                                            input_tokens, cache_creation_tokens)
                     VALUES ('req-legacy', ?1, ?2, 'prov-a', 100, 30)",
                    rusqlite::params![RECEIVED_MS, COMPLETED_MS],
                )
                .expect("legacy completed row");
        }

        let bus = record_rows_around_the_split(&db).await;
        assert_eq!(
            bus.dropped_events(),
            0,
            "no batch may be lost to the legacy schema"
        );
        assert_eq!(
            scalar(
                &reader(&db),
                "SELECT COUNT(*) FROM requests WHERE request_id = 'req-legacy'
                  AND ttft_ms IS NULL AND cache_creation_1h_tokens IS NULL"
            ),
            1,
            "the old row is kept as it was, with nothing backfilled"
        );

        let rows = crate::UsageReader::new(&db)
            .requests(crate::RequestFilter {
                limit: 50,
                ..Default::default()
            })
            .await
            .expect("rows read")
            .rows;
        assert_eq!(rows.len(), 4, "one row per request: {rows:?}");
        assert_eq!(
            ttft_and_cache_writes(&rows, "req-legacy"),
            (None, Some((30, None))),
            "a row written before either existed reads with neither"
        );
        assert_eq!(
            ttft_and_cache_writes(&rows, "req-new"),
            (Some(240), Some((30, Some(12)))),
            "the total keeps the whole split, and the share sits beside it"
        );
        assert_eq!(
            ttft_and_cache_writes(&rows, "req-plain"),
            (Some(240), Some((30, None)))
        );
        assert_eq!(
            ttft_and_cache_writes(&rows, "req-copy"),
            (Some(240), Some((30, Some(99)))),
            "a row shows what it carries; the summary is what leaves a copy out"
        );
    }

    #[tokio::test]
    async fn the_first_reported_post_upgrades_a_ledger_from_before_the_source_column() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        {
            let legacy = Connection::open(&db).expect("create legacy ledger");
            legacy
                .execute_batch(PRE_L4_SCHEMA_SQL)
                .expect("legacy schema");
            legacy
                .execute(
                    "INSERT INTO requests (request_id, received_at, completed_at, provider,
                                            input_tokens)
                     VALUES ('req-legacy', ?1, ?2, 'prov-a', 100)",
                    rusqlite::params![RECEIVED_MS, COMPLETED_MS],
                )
                .expect("legacy completed row");
        }

        let body = br#"{"records":[{"request_id":"r-1","provider":"anthropic","model":"claude-3",
            "received_at":"2026-11-01T10:00:00Z","completed_at":"2026-11-01T10:00:01Z",
            "tokens":{"input_tokens":10,"output_tokens":2}}]}"#;
        let records = crate::ReportedUsage::parse_batch(body, OffsetDateTime::now_utc())
            .expect("a valid batch");
        let outcomes = crate::UsageIngest::new(&db)
            .ingest(&records)
            .await
            .expect("the first post opens and upgrades the ledger");
        assert!(
            matches!(outcomes.as_slice(), [crate::IngestOutcome::Stored { .. }]),
            "{outcomes:?}"
        );

        let conn = reader(&db);
        assert_eq!(
            scalar(
                &conn,
                "SELECT COUNT(*) FROM pragma_table_info('requests')
                 WHERE name IN ('ttft_ms', 'cache_creation_1h_tokens', 'source')"
            ),
            3,
            "every column this build adds is there, once"
        );
        assert_eq!(
            text_column(
                &conn,
                "SELECT source FROM requests WHERE request_id = 'req-legacy'"
            ),
            None,
            "nothing is backfilled"
        );

        let rows = crate::UsageReader::new(&db)
            .requests(crate::RequestFilter {
                limit: 10,
                ..Default::default()
            })
            .await
            .expect("rows read")
            .rows;
        assert_eq!(
            rows.len(),
            1,
            "the default view lists the row the proxy wrote, and only it"
        );
        assert_eq!(
            (rows[0].request_id.as_str(), rows[0].source),
            ("req-legacy", crate::RowSource::Observed),
            "a row from before the column reads as observed"
        );
        assert_eq!(
            rows[0].tokens.as_ref().map(|tokens| tokens.input),
            Some(100)
        );
    }

    #[tokio::test]
    async fn the_summary_sums_the_1h_share_over_the_rows_that_reported_one() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        record_rows_around_the_split(&db).await;

        let groups = crate::UsageReader::new(&db)
            .summary(0, crate::GroupBy::Provider, crate::SourceFilter::All)
            .await
            .expect("summary read");
        let totals = |key: &str| {
            groups
                .iter()
                .find(|group| group.key.as_deref() == Some(key))
                .map(|group| {
                    (
                        group.requests,
                        group.tokens.cache_creation,
                        group.tokens.cache_creation_1h,
                    )
                })
                .unwrap_or_else(|| panic!("group {key} missing: {groups:?}"))
        };
        assert_eq!(
            totals("prov-a"),
            (2, 60, Some(12)),
            "both totals count, and only the row that reported a share adds to it"
        );
        assert_eq!(
            totals("prov-b"),
            (1, 0, None),
            "a served copy's tokens are not its own, so its share counts for nothing"
        );
    }

    #[tokio::test]
    async fn reopening_a_current_ledger_leaves_its_schema_alone() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        for _ in 0..2 {
            let bus = Arc::new(SqliteEventBus::open(&db, unbounded()).expect("open ledger"));
            let closer = Arc::clone(&bus);
            tokio::task::spawn_blocking(move || closer.close())
                .await
                .expect("close");
        }
        let conn = reader(&db);
        assert_eq!(
            scalar(
                &conn,
                "SELECT COUNT(*) FROM pragma_table_info('requests')
                 WHERE name IN ('session_id', 'credential_id', 'ttft_ms',
                                'cache_creation_1h_tokens', 'source')"
            ),
            5,
            "each added column exists exactly once after a second open"
        );
    }

    /// A writer that holds a ledger still in rollback mode, with a write
    /// transaction open, keeps another from switching it to WAL: the switch
    /// starts with a RESERVED lock, and that one is taken without waiting
    /// on the busy timeout. The opener retries until the writer lets go.
    /// `claim_request_id` names the id when a reported row gives way, and
    /// at no other time: that is what the writer logs, once per id.
    #[test]
    fn claiming_an_id_names_it_only_when_a_report_gave_way() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        let conn = open_connection(&db).expect("the ledger opens");
        conn.execute(
            "INSERT INTO requests (request_id, source) VALUES ('rep', 'reported'), ('obs', 'observed')",
            [],
        )
        .expect("one reported row and one of the proxy's");

        assert_eq!(
            claim_request_id(&conn, "rep").expect("claim"),
            Some("rep"),
            "the report gives way"
        );
        assert_eq!(
            claim_request_id(&conn, "rep").expect("claim again"),
            None,
            "and is gone"
        );
        assert_eq!(
            claim_request_id(&conn, "obs").expect("claim"),
            None,
            "the proxy's own row is not a report"
        );
        assert_eq!(
            claim_request_id(&conn, "absent").expect("claim"),
            None,
            "nor is a row that was never there"
        );
        assert_eq!(
            scalar(
                &conn,
                "SELECT COUNT(*) FROM requests WHERE request_id = 'obs'"
            ),
            1
        );
    }

    #[test]
    fn a_writer_waits_for_the_reserved_lock_a_new_ledger_is_held_with() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        let holder = Connection::open(&db).expect("create the ledger");
        holder
            .busy_timeout(SQLITE_BUSY_TIMEOUT)
            .expect("busy timeout");
        // BEGIN IMMEDIATE holds the RESERVED lock until the commit, which
        // lets the opener read the file and blocks only its switch.
        holder
            .execute_batch("BEGIN IMMEDIATE; CREATE TABLE hold (a);")
            .expect("hold the new ledger in a write transaction");
        assert!(
            !holder.is_autocommit(),
            "the holder keeps its write transaction open"
        );

        let path = db.clone();
        let opener = std::thread::spawn(move || {
            open_connection(&path).map(|conn| conn.path().map(PathBuf::from))
        });
        std::thread::sleep(Duration::from_millis(200));
        assert!(
            !opener.is_finished(),
            "the opener waits for the holder instead of failing"
        );
        holder.execute_batch("COMMIT").expect("release the ledger");

        let opened = opener
            .join()
            .expect("the opener thread ends")
            .expect("the opener gets the ledger once the holder lets go");
        assert_eq!(opened, Some(db));
    }

    #[tokio::test]
    async fn retention_prunes_attempt_rows_with_their_requests() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        {
            let bus = SqliteEventBus::open(&db, unbounded()).expect("open ledger");
            let bus = Arc::new(bus);
            bus.emit(&received_event("req-old", "laptop"));
            bus.emit(&ProxyEvent::AttemptCompleted(crate::AttemptCompleted {
                request_id: "req-old".to_owned(),
                timestamp: OffsetDateTime::from_unix_timestamp(RECEIVED_MS / 1000)
                    .expect("valid unix timestamp"),
                attempt: 0,
                route: "team".to_owned(),
                provider: "limited".to_owned(),
                model: "m".to_owned(),
                credential_id: None,
                outcome: crate::AttemptOutcome::Failed,
                error_kind: None,
                http_status: Some(500),
                message: None,
                latency_ms: 5,
            }));
            let closer = Arc::clone(&bus);
            tokio::task::spawn_blocking(move || closer.close())
                .await
                .expect("close");
        }
        let mut conn = reader(&db);
        // The row predates the cutoff, so an age pass removes it with its
        // attempt rows.
        let policy = RetentionPolicy {
            max_age: Some(Duration::from_secs(1)),
            max_rows: None,
            prune_every: Duration::from_secs(3600),
        };
        let deleted = run_retention_pass(&mut conn, &policy).expect("retention pass");
        assert!(deleted >= 2, "the request and its attempt row are pruned");
        assert_eq!(
            scalar(&conn, "SELECT COUNT(*) FROM attempts"),
            0,
            "no orphaned attempt rows survive their request"
        );
    }

    #[tokio::test]
    async fn open_enables_wal_and_creates_schema_and_indexes() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        let bus = SqliteEventBus::open(&db, unbounded()).expect("open ledger");
        let bus = Arc::new(bus);
        let closer = Arc::clone(&bus);
        tokio::task::spawn_blocking(move || closer.close())
            .await
            .expect("close");

        let conn = reader(&db);
        let mode: String = conn
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .expect("journal mode");
        assert_eq!(mode, "wal", "ledger must run in WAL mode");

        let indexes: Vec<String> = {
            let mut stmt = conn
                .prepare("SELECT name FROM sqlite_master WHERE type = 'index'")
                .expect("prepare index query");
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .expect("query indexes");
            let mut names = Vec::new();
            for row in rows {
                names.push(row.expect("index row"));
            }
            names
        };
        for expected in [
            "idx_requests_timestamp",
            "idx_requests_provider_timestamp",
            "idx_requests_caller_timestamp",
        ] {
            assert!(
                indexes.contains(&expected.to_owned()),
                "missing index {expected}; got {indexes:?}"
            );
        }
        assert_eq!(
            scalar(&conn, "SELECT COUNT(*) FROM requests"),
            0,
            "a fresh ledger starts empty"
        );
    }

    #[tokio::test]
    async fn request_received_persists_row_with_caller_and_body_hash() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        let bus = SqliteEventBus::open(&db, unbounded()).expect("open ledger");
        bus.emit(&received_event("req-1", "laptop"));
        let conn = reader(&db);
        wait_until("request row appears", || {
            scalar(
                &conn,
                "SELECT COUNT(*) FROM requests WHERE request_id = 'req-1'",
            ) == 1
        })
        .await;

        let row = conn
            .query_row(
                "SELECT received_at, caller, provider, route_kind, client_protocol, \
                 streaming, model_requested, model_upstream, body_hash \
                 FROM requests WHERE request_id = 'req-1'",
                [],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, i64>(5)?,
                        row.get::<_, String>(6)?,
                        row.get::<_, Option<String>>(7)?,
                        row.get::<_, String>(8)?,
                    ))
                },
            )
            .expect("fetch row");
        assert_eq!(row.0, RECEIVED_MS);
        assert_eq!(row.1, "laptop", "caller (PRX-01 key id) must persist");
        assert_eq!(row.2, "prov-a");
        assert_eq!(row.3, "messages");
        assert_eq!(row.4, "anthropic");
        assert_eq!(row.5, 1, "streaming flag stored as 1");
        assert_eq!(row.6, "claude-3");
        assert_eq!(row.7.as_deref(), Some("claude-3-upstream"));
        assert_eq!(row.8, "sha256-digest-only");
        let has_body_column: i64 = scalar(
            &conn,
            "SELECT COUNT(*) FROM pragma_table_info('requests') WHERE name = 'body'",
        );
        assert_eq!(has_body_column, 0, "no request-body column may exist");

        let closer = Arc::new(bus);
        tokio::task::spawn_blocking(move || closer.close())
            .await
            .expect("close");
    }

    #[tokio::test]
    async fn completed_event_fills_the_same_row_with_usage() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        let bus = SqliteEventBus::open(&db, unbounded()).expect("open ledger");
        bus.emit(&received_event("req-2", "laptop"));
        bus.emit(&completed_event("req-2"));
        let conn = reader(&db);
        wait_until("completed row is filled", || {
            scalar(
                &conn,
                "SELECT COUNT(*) FROM requests \
                 WHERE request_id = 'req-2' AND completed_at IS NOT NULL",
            ) == 1
        })
        .await;

        assert_eq!(
            scalar(&conn, "SELECT COUNT(*) FROM requests"),
            1,
            "one request, one row: the terminal event updates in place"
        );
        assert_eq!(
            scalar(
                &conn,
                "SELECT input_tokens FROM requests WHERE request_id = 'req-2'"
            ),
            100
        );
        assert_eq!(
            scalar(
                &conn,
                "SELECT output_tokens FROM requests WHERE request_id = 'req-2'"
            ),
            50
        );
        assert_eq!(
            scalar(
                &conn,
                "SELECT reasoning_tokens FROM requests WHERE request_id = 'req-2'"
            ),
            7
        );
        assert_eq!(
            scalar(
                &conn,
                "SELECT cache_read_tokens FROM requests WHERE request_id = 'req-2'"
            ),
            200
        );
        assert_eq!(
            scalar(
                &conn,
                "SELECT cache_creation_tokens FROM requests WHERE request_id = 'req-2'"
            ),
            30
        );
        let (ttft_ms, one_hour): (Option<i64>, Option<i64>) = conn
            .query_row(
                "SELECT ttft_ms, cache_creation_1h_tokens FROM requests
                 WHERE request_id = 'req-2'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("ttft and the 1-hour share");
        assert_eq!(
            ttft_ms,
            Some(240),
            "the time to first token lands on the row"
        );
        assert_eq!(
            one_hour,
            Some(12),
            "the 1-hour share lands beside its total"
        );
        assert_eq!(
            text_column(
                &conn,
                "SELECT usage_provenance FROM requests WHERE request_id = 'req-2'"
            )
            .as_deref(),
            Some("provider_reported")
        );
        assert_eq!(
            scalar(
                &conn,
                "SELECT received_at FROM requests WHERE request_id = 'req-2'"
            ),
            RECEIVED_MS,
            "the terminal event must not clobber received_at"
        );
        assert_eq!(
            scalar(
                &conn,
                "SELECT completed_at FROM requests WHERE request_id = 'req-2'"
            ),
            COMPLETED_MS
        );

        let closer = Arc::new(bus);
        tokio::task::spawn_blocking(move || closer.close())
            .await
            .expect("close");
    }

    #[tokio::test]
    async fn completed_event_persists_exact_cost_and_stop_reason() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        let bus = SqliteEventBus::open(&db, unbounded()).expect("open ledger");
        bus.emit(&received_event("req-cost", "laptop"));
        bus.emit(&completed_event("req-cost"));
        let conn = reader(&db);
        wait_until("completed row carries its cost", || {
            scalar(
                &conn,
                "SELECT COUNT(*) FROM requests \
                 WHERE request_id = 'req-cost' AND cost_total IS NOT NULL",
            ) == 1
        })
        .await;

        let cost_input_text = text_column(
            &conn,
            "SELECT cost_input FROM requests WHERE request_id = 'req-cost'",
        )
        .expect("cost_input stored");
        assert_eq!(
            Decimal::from_str_exact(&cost_input_text).expect("cost parses back"),
            Decimal::from_str_exact("0.000123456789012345678901234").expect("original"),
            "cost must round-trip exactly through its stored text"
        );
        assert_eq!(
            text_column(
                &conn,
                "SELECT cost_total FROM requests WHERE request_id = 'req-cost'"
            )
            .as_deref(),
            Some("2.250123956789012345678901234")
        );
        assert_eq!(
            text_column(
                &conn,
                "SELECT stop_reason FROM requests WHERE request_id = 'req-cost'"
            )
            .as_deref(),
            Some("unknown:weird-finish"),
            "unknown stop reasons keep their provider value"
        );
        assert_eq!(
            scalar(
                &conn,
                "SELECT latency_ms FROM requests WHERE request_id = 'req-cost'"
            ),
            4321
        );

        let closer = Arc::new(bus);
        tokio::task::spawn_blocking(move || closer.close())
            .await
            .expect("close");
    }

    #[tokio::test]
    async fn failed_event_upserts_and_preserves_known_fields() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        let bus = SqliteEventBus::open(&db, unbounded()).expect("open ledger");

        bus.emit(&received_event("req-3", "laptop"));
        bus.emit(&failed_event("req-3", None));
        bus.emit(&failed_event("orphan-1", Some("prov-b")));

        let conn = reader(&db);
        wait_until("both failure rows exist", || {
            scalar(
                &conn,
                "SELECT COUNT(*) FROM requests \
                 WHERE request_id IN ('req-3', 'orphan-1') AND error_kind IS NOT NULL",
            ) == 2
        })
        .await;

        assert_eq!(
            text_column(
                &conn,
                "SELECT provider FROM requests WHERE request_id = 'req-3'"
            )
            .as_deref(),
            Some("prov-a"),
            "a None provider on failure must not NULL out the stored provider"
        );
        assert_eq!(
            text_column(
                &conn,
                "SELECT error_kind FROM requests WHERE request_id = 'req-3'"
            )
            .as_deref(),
            Some("UpstreamError")
        );
        assert_eq!(
            scalar(
                &conn,
                "SELECT http_status FROM requests WHERE request_id = 'req-3'"
            ),
            502
        );

        let orphan_received: Option<i64> = conn
            .query_row(
                "SELECT received_at FROM requests WHERE request_id = 'orphan-1'",
                [],
                |row| row.get(0),
            )
            .expect("orphan row");
        assert_eq!(
            orphan_received, None,
            "a failure-only row has no received timestamp to report"
        );
        assert_eq!(
            scalar(
                &conn,
                "SELECT completed_at FROM requests WHERE request_id = 'orphan-1'"
            ),
            COMPLETED_MS
        );
        assert_eq!(
            text_column(
                &conn,
                "SELECT provider FROM requests WHERE request_id = 'orphan-1'"
            )
            .as_deref(),
            Some("prov-b")
        );
        let has_message_column: i64 = scalar(
            &conn,
            "SELECT COUNT(*) FROM pragma_table_info('requests') WHERE name = 'message'",
        );
        assert_eq!(has_message_column, 0);

        let closer = Arc::new(bus);
        tokio::task::spawn_blocking(move || closer.close())
            .await
            .expect("close");
    }

    #[test]
    fn emit_counts_drops_when_channel_is_full_and_never_blocks() {
        let bus = SqliteEventBus::unconnected(8);
        for i in 0..20 {
            bus.emit(&received_event(&format!("req-{i}"), "laptop"));
        }
        assert_eq!(bus.dropped_events(), 12, "20 emits into capacity 8 drop 12");
    }

    #[tokio::test]
    async fn every_emitted_event_is_persisted_or_counted_never_lost() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        let bus = Arc::new(
            SqliteEventBus::open_with_capacity(&db, unbounded(), 32).expect("open ledger"),
        );
        for i in 0..300 {
            bus.emit(&received_event(&format!("r{i}"), "laptop"));
        }
        let closer = Arc::clone(&bus);
        tokio::task::spawn_blocking(move || closer.close())
            .await
            .expect("close");

        let conn = reader(&db);
        let persisted = scalar(&conn, "SELECT COUNT(*) FROM requests");
        assert_eq!(
            persisted + i64::try_from(bus.dropped_events()).expect("u64 fits i64"),
            300,
            "every event is either persisted or counted as dropped — never lost silently"
        );
    }

    #[tokio::test]
    async fn close_flushes_everything_queued_before_returning() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        let bus = Arc::new(SqliteEventBus::open(&db, unbounded()).expect("open ledger"));
        for i in 0..25 {
            bus.emit(&received_event(&format!("f{i}"), "laptop"));
        }
        let closer = Arc::clone(&bus);
        tokio::task::spawn_blocking(move || closer.close())
            .await
            .expect("close");

        let conn = reader(&db);
        assert_eq!(
            scalar(&conn, "SELECT COUNT(*) FROM requests"),
            25,
            "close() returns only after the queue is fully drained"
        );
        assert_eq!(bus.dropped_events(), 0);
    }

    /// `close()` called directly on a current-thread runtime thread must
    /// flush promptly: the writer must not depend on the caller's thread
    /// (the old task writer starved here for the full drain timeout and
    /// lost the queued events).
    #[tokio::test(flavor = "current_thread")]
    async fn close_called_directly_on_a_current_thread_runtime_flushes_promptly() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        let bus = SqliteEventBus::open(&db, unbounded()).expect("open ledger");
        for i in 0..25 {
            bus.emit(&received_event(&format!("ct{i}"), "laptop"));
        }
        let started = Instant::now();
        bus.close();
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(2),
            "close on a current-thread runtime must not burn the drain timeout, took {elapsed:?}"
        );
        let conn = reader(&db);
        assert_eq!(
            scalar(&conn, "SELECT COUNT(*) FROM requests"),
            25,
            "close flushed everything queued even on a current-thread runtime"
        );
        assert_eq!(bus.dropped_events(), 0);
    }

    /// `close_async().await` flushes everything queued and returns well
    /// before the drain timeout on a current-thread runtime.
    #[tokio::test(flavor = "current_thread")]
    async fn close_async_flushes_everything_queued() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        let bus = SqliteEventBus::open(&db, unbounded()).expect("open ledger");
        for i in 0..25 {
            bus.emit(&received_event(&format!("ca{i}"), "laptop"));
        }
        let started = Instant::now();
        bus.close_async().await;
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "close_async must not burn the drain timeout"
        );
        let conn = reader(&db);
        assert_eq!(
            scalar(&conn, "SELECT COUNT(*) FROM requests"),
            25,
            "close_async flushed everything queued"
        );
        assert_eq!(bus.dropped_events(), 0);
        // A second close (either form) returns at once: the writer is gone.
        bus.close();
        bus.close_async().await;
    }

    /// On a multi-thread runtime, a synchronous `close()` parks at most
    /// the calling worker: a concurrent trivial task keeps making
    /// progress while the drain runs.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn close_on_a_multi_thread_runtime_lets_other_tasks_progress() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        let bus = SqliteEventBus::open_with_capacity(&db, unbounded(), 8192).expect("open ledger");
        for i in 0..4000 {
            bus.emit(&received_event(&format!("mt{i}"), "laptop"));
        }
        let ticks = Arc::new(AtomicU64::new(0));
        let ticker = tokio::spawn(tick_forever(Arc::clone(&ticks)));
        bus.close();
        ticker.abort();
        assert!(
            ticks.load(Ordering::Relaxed) > 0,
            "a concurrent task progressed while close() drained"
        );
        let conn = reader(&db);
        assert_eq!(
            scalar(&conn, "SELECT COUNT(*) FROM requests"),
            4000,
            "close flushed the whole queue"
        );
        assert_eq!(bus.dropped_events(), 0);
    }

    /// `close` is the only path that signals the writer, so a poisoned
    /// shutdown lock must not skip the signal: the sender behind the
    /// poisoned lock is still usable, and close flushes as usual.
    #[tokio::test]
    async fn close_recovers_from_a_poisoned_shutdown_lock_and_flushes() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        let bus = Arc::new(SqliteEventBus::open(&db, unbounded()).expect("open ledger"));
        for i in 0..7 {
            bus.emit(&received_event(&format!("p{i}"), "laptop"));
        }

        // Poison the shutdown lock: a thread panics while holding it.
        let poisoner = Arc::clone(&bus);
        let handle = std::thread::spawn(move || {
            let _guard = poisoner
                .shutdown_tx
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            panic!("poison the shutdown lock on purpose");
        });
        assert!(handle.join().is_err(), "the poisoning thread panicked");
        assert!(
            bus.shutdown_tx.is_poisoned(),
            "the shutdown lock really is poisoned before close"
        );

        let closer = Arc::clone(&bus);
        let closed = tokio::task::spawn_blocking(move || closer.close()).await;
        closed.expect("close recovers from the poisoned lock without panicking");

        let conn = reader(&db);
        assert_eq!(
            scalar(&conn, "SELECT COUNT(*) FROM requests"),
            7,
            "close flushed everything queued despite the poisoned lock"
        );
        assert_eq!(bus.dropped_events(), 0);
    }

    #[tokio::test]
    async fn retention_pass_prunes_by_age_then_row_cap() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        let bus = SqliteEventBus::open(&db, unbounded()).expect("open ledger");
        for i in 0..5 {
            bus.emit(&received_event(&format!("p{i}"), "laptop"));
        }
        let closer = Arc::new(bus);
        tokio::task::spawn_blocking(move || closer.close())
            .await
            .expect("close");

        let mut conn = Connection::open(&db).expect("open ledger");
        wait_until("all five rows visible", || {
            scalar(&conn, "SELECT COUNT(*) FROM requests") == 5
        })
        .await;
        let now_ms = unix_millis(OffsetDateTime::now_utc());
        for (id, ts) in [
            ("p0", 1000_i64),
            ("p1", 2000),
            ("p2", now_ms - 60_000),
            ("p3", now_ms - 50_000),
            ("p4", now_ms - 40_000),
        ] {
            conn.execute(
                "UPDATE requests SET received_at = ?1 WHERE request_id = ?2",
                rusqlite::params![ts, id],
            )
            .expect("backdate row");
        }

        let deleted = run_retention_pass(
            &mut conn,
            &RetentionPolicy {
                max_age: Some(Duration::from_secs(3600)),
                max_rows: None,
                prune_every: Duration::from_secs(3600),
            },
        )
        .expect("age pass");
        assert_eq!(deleted, 2, "the two ancient rows are pruned by age");
        assert_eq!(scalar(&conn, "SELECT COUNT(*) FROM requests"), 3);

        let deleted = run_retention_pass(
            &mut conn,
            &RetentionPolicy {
                max_age: None,
                max_rows: Some(1),
                prune_every: Duration::from_secs(3600),
            },
        )
        .expect("row-cap pass");
        assert_eq!(deleted, 2, "the two oldest of the remaining rows go");
        assert_eq!(
            text_column(&conn, "SELECT request_id FROM requests"),
            Some("p4".to_owned()),
            "the newest row survives the cap"
        );

        let deleted = run_retention_pass(&mut conn, &unbounded()).expect("no-op pass");
        assert_eq!(deleted, 0);
    }

    /// A post of `count` reported records a second apart, dated long after
    /// the fixtures' own rows.
    fn reported_post(count: usize) -> Vec<u8> {
        let records = (0..count)
            .map(|index| {
                format!(
                    r#"{{"request_id":"rep-{index}","provider":"anthropic","model":"m","received_at":"2026-11-01T10:00:{index:02}Z","completed_at":"2026-11-01T10:00:{index:02}Z","tokens":{{"input_tokens":1,"output_tokens":1}}}}"#
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        format!(r#"{{"records":[{records}]}}"#).into_bytes()
    }

    /// A ledger with `observed` rows the proxy wrote, each a `laptop`
    /// request to `prov-a`, and `reported` ones an app posted after them.
    async fn ledger_with(observed: usize, reported: usize) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        let bus = SqliteEventBus::open(&db, unbounded()).expect("open ledger");
        for index in 0..observed {
            let id = format!("obs-{index}");
            bus.emit(&received_event(&id, "laptop"));
            bus.emit(&completed_event(&id));
        }
        let closer = Arc::new(bus);
        tokio::task::spawn_blocking(move || closer.close())
            .await
            .expect("close");
        if reported > 0 {
            let records = crate::ReportedUsage::parse_batch(
                &reported_post(reported),
                OffsetDateTime::now_utc(),
            )
            .expect("a valid batch");
            crate::UsageIngest::new(&db)
                .ingest(&records)
                .await
                .expect("the reported rows are stored");
        }
        (dir, db)
    }

    fn capped_at(rows: u64) -> RetentionPolicy {
        RetentionPolicy {
            max_age: None,
            max_rows: Some(rows),
            prune_every: Duration::from_secs(3600),
        }
    }

    #[tokio::test]
    async fn the_row_cap_takes_reported_rows_before_the_proxys_own() {
        let (_dir, db) = ledger_with(5, 20).await;
        let mut conn = reader(&db);
        run_retention_pass(&mut conn, &capped_at(5)).expect("row-cap pass");
        assert_eq!(scalar(&conn, "SELECT COUNT(*) FROM requests"), 5);
        assert_eq!(
            scalar(
                &conn,
                "SELECT COUNT(*) FROM requests WHERE source = 'reported'"
            ),
            0,
            "the twenty newer reported rows go, not the five older ones"
        );
        let spend = crate::UsageReader::new(&db)
            .spend_since(0)
            .await
            .expect("spend is read");
        assert_eq!(
            spend
                .iter()
                .map(|usage| (usage.caller.as_str(), usage.requests, usage.tokens))
                .collect::<Vec<_>>(),
            // Five of the fixture's rows: 100 input + 50 output (its 7
            // reasoning tokens are already inside that 50) + 30 cache
            // creation + 200 cache reads each.
            [("laptop", 5, 1_900)],
            "every row a window is rebuilt from is still there"
        );
    }

    #[tokio::test]
    async fn the_row_cap_still_holds_when_reported_rows_alone_exceed_it() {
        let (_dir, db) = ledger_with(0, 7).await;
        let mut conn = reader(&db);
        run_retention_pass(&mut conn, &capped_at(5)).expect("row-cap pass");
        assert_eq!(scalar(&conn, "SELECT COUNT(*) FROM requests"), 5);
        assert_eq!(
            scalar(
                &conn,
                "SELECT COUNT(*) FROM requests WHERE request_id IN ('rep-0', 'rep-1')"
            ),
            0,
            "the oldest reported rows are the ones that go"
        );
    }

    #[tokio::test]
    async fn the_row_cap_falls_back_to_the_proxys_oldest_only_after_the_reported_rows() {
        let (_dir, db) = ledger_with(5, 2).await;
        let mut conn = reader(&db);
        run_retention_pass(&mut conn, &capped_at(3)).expect("row-cap pass");
        assert_eq!(scalar(&conn, "SELECT COUNT(*) FROM requests"), 3);
        assert_eq!(
            scalar(
                &conn,
                "SELECT COUNT(*) FROM requests WHERE source = 'reported'"
            ),
            0
        );
        assert_eq!(
            scalar(
                &conn,
                "SELECT COUNT(*) FROM requests WHERE request_id IN ('obs-0', 'obs-1')"
            ),
            0,
            "then, the cap still unmet, the oldest of the proxy's own"
        );
    }

    #[tokio::test]
    async fn failed_batch_write_counts_its_lost_events() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        let bus = Arc::new(
            SqliteEventBus::open_with_capacity(&db, unbounded(), 1024).expect("open ledger"),
        );
        // Wait for the schema to be committed, then drop the table so the
        // writer's batch INSERT fails.
        wait_until("schema exists", || {
            let conn = reader(&db);
            scalar(
                &conn,
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='requests'",
            ) > 0
        })
        .await;
        {
            let conn = reader(&db);
            conn.execute("DROP TABLE requests", []).expect("drop table");
        }

        bus.emit(&received_event("lost-1", "laptop"));
        bus.emit(&completed_event("lost-1"));
        wait_until("batch failure is counted", || bus.dropped_events() >= 2).await;

        let closer = Arc::clone(&bus);
        tokio::task::spawn_blocking(move || closer.close())
            .await
            .expect("close");
        assert!(
            bus.dropped_events() >= 2,
            "a failed batch must count every event it lost: {}",
            bus.dropped_events()
        );
    }

    #[tokio::test]
    async fn retention_timer_prunes_old_rows_without_manual_invocation() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        let _bus = SqliteEventBus::open(
            &db,
            RetentionPolicy {
                max_age: Some(Duration::from_secs(3600)),
                max_rows: None,
                prune_every: Duration::from_secs(1),
            },
        )
        .expect("open ledger");
        let ProxyEvent::RequestReceived(mut fresh) = received_event("stale", "laptop") else {
            panic!("builder returns RequestReceived");
        };
        fresh.timestamp = OffsetDateTime::now_utc();
        _bus.emit(&ProxyEvent::RequestReceived(fresh));

        let conn = reader(&db);
        wait_until("row appears", || {
            scalar(
                &conn,
                "SELECT COUNT(*) FROM requests WHERE request_id = 'stale'",
            ) == 1
        })
        .await;
        conn.execute(
            "UPDATE requests SET received_at = 1000 WHERE request_id = 'stale'",
            [],
        )
        .expect("backdate row");
        wait_until("timer prunes the stale row", || {
            scalar(
                &conn,
                "SELECT COUNT(*) FROM requests WHERE request_id = 'stale'",
            ) == 0
        })
        .await;
    }

    /// Retention runs under steady traffic: an event every 25ms keeps the
    /// writer waking on the recv arm, never on its 100ms timeout, so a
    /// prune check confined to the timeout arm would never fire. The
    /// backdated row must still be pruned (at the one-second deadline)
    /// while the trickle is flowing, and the fresh trickle rows survive.
    #[tokio::test]
    async fn retention_prunes_under_a_steady_trickle_of_events() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        let bus = SqliteEventBus::open(
            &db,
            RetentionPolicy {
                max_age: Some(Duration::from_secs(3600)),
                max_rows: None,
                prune_every: Duration::from_secs(1),
            },
        )
        .expect("open ledger");
        let ProxyEvent::RequestReceived(mut stale) = received_event("stale", "laptop") else {
            panic!("builder returns RequestReceived");
        };
        stale.timestamp = OffsetDateTime::now_utc();
        bus.emit(&ProxyEvent::RequestReceived(stale));
        let conn = reader(&db);
        wait_until("stale row appears", || {
            scalar(
                &conn,
                "SELECT COUNT(*) FROM requests WHERE request_id = 'stale'",
            ) == 1
        })
        .await;
        conn.execute(
            "UPDATE requests SET received_at = 1000 WHERE request_id = 'stale'",
            [],
        )
        .expect("backdate the stale row");
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut trickle = 0_u64;
        loop {
            trickle += 1;
            let mut event = received_event(&format!("trickle-{trickle}"), "laptop");
            if let ProxyEvent::RequestReceived(received) = &mut event {
                received.timestamp = OffsetDateTime::now_utc();
            }
            bus.emit(&event);
            if scalar(
                &conn,
                "SELECT COUNT(*) FROM requests WHERE request_id = 'stale'",
            ) == 0
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the stale row was not pruned while events kept trickling in"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        bus.close_async().await;
        assert!(trickle > 0, "the trickle actually flowed");
        assert!(
            scalar(
                &conn,
                "SELECT COUNT(*) FROM requests WHERE request_id LIKE 'trickle-%'",
            ) > 0,
            "fresh trickle rows survive the retention pass"
        );
        assert_eq!(bus.dropped_events(), 0);
    }

    /// A writer panic counts the batch it held as dropped (never as a
    /// fake successful zero-row write), and the writer recovers on the
    /// reopened connection: later events persist and the drop total
    /// stays exact.
    #[tokio::test]
    async fn a_panicked_batch_counts_as_dropped_and_the_writer_recovers() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        let bus = SqliteEventBus::open(&db, unbounded()).expect("open ledger");
        arm_test_writer_failure(&db, false);
        for i in 0..3 {
            bus.emit(&received_event(&format!("panic-{i}"), "laptop"));
        }
        wait_until("the panicked batch is counted dropped", || {
            bus.dropped_events() == 3
        })
        .await;
        disarm_test_writer_failure(&db);
        for i in 0..2 {
            bus.emit(&received_event(&format!("after-panic-{i}"), "laptop"));
        }
        bus.close_async().await;
        let conn = reader(&db);
        assert_eq!(
            scalar(
                &conn,
                "SELECT COUNT(*) FROM requests WHERE request_id LIKE 'panic-%'",
            ),
            0,
            "the panicked batch never landed"
        );
        assert_eq!(
            scalar(
                &conn,
                "SELECT COUNT(*) FROM requests WHERE request_id LIKE 'after-panic-%'",
            ),
            2,
            "the recovered writer persisted later events"
        );
        assert_eq!(bus.dropped_events(), 3);
    }

    /// When the writer dies (a panic whose reopen must fail), the batch
    /// it held counts as dropped and so does everything emitted to the
    /// dead writer afterwards: nothing vanishes from the accounting
    /// silently, and `close()` returns on the already-signalled done
    /// flag instead of waiting out the drain timeout.
    #[tokio::test]
    async fn queued_events_count_as_dropped_when_the_writer_dies() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("usage.db");
        let bus = SqliteEventBus::open(&db, unbounded()).expect("open ledger");
        arm_test_writer_failure(&db, true);
        bus.emit(&received_event("dead-0", "laptop"));
        wait_until("the panicked batch is counted dropped", || {
            bus.dropped_events() == 1
        })
        .await;
        for i in 1..=4 {
            bus.emit(&received_event(&format!("dead-{i}"), "laptop"));
        }
        wait_until("events queued on the dead writer are counted", || {
            bus.dropped_events() == 5
        })
        .await;
        disarm_test_writer_failure(&db);
        bus.close();
        assert_eq!(bus.dropped_events(), 5);
        let conn = reader(&db);
        assert_eq!(
            scalar(
                &conn,
                "SELECT COUNT(*) FROM requests WHERE request_id LIKE 'dead-%'",
            ),
            0,
            "nothing reached the ledger through the dead writer"
        );
    }
}
