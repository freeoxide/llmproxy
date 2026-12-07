//! Usage an app reports for calls it made straight to a vendor: the
//! records `POST /usage/requests` takes, checked field by field, and the
//! write that puts them in the ledger beside the proxy's own rows.

use std::fmt;
use std::path::{Path, PathBuf};

use llm_proxy_protocol::core::Cost;
use rusqlite::{Transaction, TransactionBehavior};
use rust_decimal::Decimal;
use serde::Serialize;
use serde_json::{Map, Value};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::sqlite::{ensure_parent_dir, open_connection, unix_millis};
use crate::usage_query::request_by_id;
use crate::{RequestRow, RowSource, StorageError};

/// The most records one post of reported usage carries.
pub const MAX_REPORTED_RECORDS: usize = 500;
/// The most bytes the body of one post may take.
pub const MAX_REPORTED_BODY_BYTES: usize = 1024 * 1024;

const MAX_ID_BYTES: usize = 128;
const MAX_NAME_CHARS: usize = 256;
const MAX_CALLER_CHARS: usize = 128;
/// The largest count a provider's wire format carries: an `i32` at its most.
const MAX_COUNT: i64 = 2_147_483_647;
/// How far ahead of the proxy's clock a reported timestamp may sit.
const FUTURE_SLACK_MS: i64 = 5 * 60 * 1000;
/// The places at which a reported cost's parts must add up to its total.
const COST_PLACES: u32 = 6;
/// The most digits a cost part may have before its point. No call costs a
/// trillion dollars, and a summary's sum of rows stays far from what a
/// `Decimal` overflows at.
const MAX_COST_WHOLE_DIGITS: usize = 12;
/// The places a `Decimal` holds after its point.
const DECIMAL_PLACES: usize = 28;
/// The most bytes a cost part may be written in: its whole digits, the
/// point, and its places.
const MAX_COST_TEXT_BYTES: usize = MAX_COST_WHOLE_DIGITS + 1 + DECIMAL_PLACES;

const RECORD_FIELDS: &[&str] = &[
    "request_id",
    "provider",
    "model",
    "model_upstream",
    "caller",
    "streaming",
    "received_at",
    "completed_at",
    "tokens",
    "cost",
];
const TOKEN_FIELDS: &[&str] = &[
    "input_tokens",
    "output_tokens",
    "reasoning_tokens",
    "cache_read_tokens",
    "cache_creation_tokens",
    "cache_creation_1h_tokens",
];
const COST_FIELDS: &[&str] = &[
    "input",
    "output",
    "cache_read",
    "cache_creation",
    "reasoning",
    "total",
];

/// What is wrong with one value of a post.
#[derive(Debug, Clone, Copy)]
enum Fault {
    NotJson,
    NotAnObject,
    NotAnArray,
    NoRecords,
    TooManyRecords,
    UnknownField,
    Required,
    NotAString,
    NotAnId,
    NotAName,
    NotACaller,
    NotWholeNumber,
    OverCount,
    NotADecimal,
    NotATimestamp,
    BeforeEpoch,
    InFuture,
    BeforeReceived,
    NotASum,
    ShareOverTotal,
    NotABoolean,
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotJson => f.write_str("is not JSON"),
            Self::NotAnObject => f.write_str("is not an object"),
            Self::NotAnArray => f.write_str("is not an array"),
            Self::NoRecords => f.write_str("has no records"),
            Self::TooManyRecords => {
                write!(f, "has more than {MAX_REPORTED_RECORDS} records")
            }
            Self::UnknownField => f.write_str("has a key that is not one of its fields"),
            Self::Required => f.write_str("is required"),
            Self::NotAString => f.write_str("must be a string"),
            Self::NotAnId => write!(
                f,
                "must be 1 to {MAX_ID_BYTES} printable ASCII characters without spaces"
            ),
            Self::NotAName => write!(
                f,
                "must be 1 to {MAX_NAME_CHARS} characters without control characters"
            ),
            Self::NotACaller => write!(
                f,
                "must be 1 to {MAX_CALLER_CHARS} characters without control characters"
            ),
            Self::NotWholeNumber => f.write_str("must be a whole number from 0, written as one"),
            Self::OverCount => write!(f, "must be at most {MAX_COUNT}"),
            Self::NotADecimal => write!(
                f,
                "must be a non-negative decimal string with at most \
                 {MAX_COST_WHOLE_DIGITS} digits before the point, like \"0.0123\""
            ),
            Self::NotATimestamp => {
                f.write_str("must be an RFC 3339 timestamp like 2026-01-02T03:04:05Z")
            }
            Self::BeforeEpoch => f.write_str("is before 1970-01-01T00:00:00Z"),
            Self::InFuture => f.write_str("is more than five minutes in the future"),
            Self::BeforeReceived => f.write_str("is before received_at"),
            Self::NotASum => {
                f.write_str("must equal the sum of the cost's parts at six decimal places")
            }
            Self::ShareOverTotal => {
                f.write_str("is more than cache_creation_tokens, which counts it")
            }
            Self::NotABoolean => f.write_str("must be true or false"),
        }
    }
}

/// Why a post of reported usage was refused. It names the record by its
/// position and the field by name, and repeats nothing else from the body:
/// a value can be a prompt, and an unknown key can be anything.
#[derive(Debug, Clone, Copy)]
pub struct IngestInvalid {
    index: Option<usize>,
    object: &'static str,
    field: &'static str,
    fault: Fault,
}

impl IngestInvalid {
    const fn at(
        index: Option<usize>,
        object: &'static str,
        field: &'static str,
        fault: Fault,
    ) -> Self {
        Self {
            index,
            object,
            field,
            fault,
        }
    }
}

impl fmt::Display for IngestInvalid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut location = match self.index {
            Some(index) => format!("records[{index}]"),
            None => String::new(),
        };
        for part in [self.object, self.field] {
            if !part.is_empty() {
                if !location.is_empty() {
                    location.push('.');
                }
                location.push_str(part);
            }
        }
        if location.is_empty() {
            location.push_str("body");
        }
        write!(f, "{location}: {}", self.fault)
    }
}

impl std::error::Error for IngestInvalid {}

/// Where a value sits in a post: the record it belongs to and, for a value
/// inside `tokens` or `cost`, which of the two.
#[derive(Debug, Clone, Copy)]
struct Place {
    index: usize,
    object: &'static str,
}

impl Place {
    const fn inside(self, object: &'static str) -> Self {
        Self {
            index: self.index,
            object,
        }
    }

    const fn refuse(self, field: &'static str, fault: Fault) -> IngestInvalid {
        IngestInvalid::at(Some(self.index), self.object, field, fault)
    }
}

/// The token counts of one reported call. A count the app did not send is
/// `None`, and is stored as NULL.
#[derive(Debug, Clone, Copy)]
struct Counts {
    input: Option<i64>,
    output: Option<i64>,
    reasoning: Option<i64>,
    cache_read: Option<i64>,
    cache_creation: Option<i64>,
    cache_creation_1h: Option<i64>,
}

/// One call an app reported, checked. Only [`ReportedUsage::parse_batch`]
/// makes one, so the ledger is never handed a record it would refuse.
#[derive(Debug, Clone)]
pub struct ReportedUsage {
    request_id: String,
    provider: String,
    model_requested: String,
    model_upstream: Option<String>,
    caller: Option<String>,
    streaming: Option<bool>,
    received_at_ms: i64,
    completed_at_ms: i64,
    tokens: Counts,
    cost: Option<Cost>,
}

/// What one reported record's write came to. The ledger holds one row per
/// request id, so a record whose id is already there changes nothing.
#[derive(Debug, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum IngestOutcome {
    /// The record is in the ledger now.
    Stored {
        /// The record's request id.
        request_id: String,
    },
    /// A reported row already held the id. This is it, as it was stored.
    Duplicate {
        /// The record's request id.
        request_id: String,
        /// The row the ledger already holds.
        existing: RequestRow,
    },
    /// The id belongs to a row the proxy wrote: a collision, not a replay.
    /// Nothing is written and the row stays as it is. This is it, since the
    /// proxy owns its request ids.
    Conflict {
        /// The record's request id.
        request_id: String,
        /// The row the ledger already holds.
        existing: RequestRow,
    },
}

/// The value of `field`, or `None` when it is absent or `null`.
fn present<'a>(object: &'a Map<String, Value>, field: &str) -> Option<&'a Value> {
    object.get(field).filter(|value| !value.is_null())
}

/// Whether every key of `object` is one of `fields`.
fn known_keys_only(object: &Map<String, Value>, fields: &[&str]) -> bool {
    object.keys().all(|key| fields.contains(&key.as_str()))
}

fn text<'a>(object: &'a Map<String, Value>, field: &str) -> Result<Option<&'a str>, Fault> {
    present(object, field)
        .map(|value| value.as_str().ok_or(Fault::NotAString))
        .transpose()
}

fn required_text<'a>(
    object: &'a Map<String, Value>,
    at: Place,
    field: &'static str,
    rule: fn(&str) -> bool,
    fault: Fault,
) -> Result<&'a str, IngestInvalid> {
    let value = text(object, field)
        .map_err(|fault| at.refuse(field, fault))?
        .ok_or_else(|| at.refuse(field, Fault::Required))?;
    rule(value)
        .then_some(value)
        .ok_or_else(|| at.refuse(field, fault))
}

fn optional_text<'a>(
    object: &'a Map<String, Value>,
    at: Place,
    field: &'static str,
    rule: fn(&str) -> bool,
    fault: Fault,
) -> Result<Option<&'a str>, IngestInvalid> {
    text(object, field)
        .map_err(|fault| at.refuse(field, fault))?
        .map(|value| {
            rule(value)
                .then_some(value)
                .ok_or_else(|| at.refuse(field, fault))
        })
        .transpose()
}

fn is_id(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= MAX_ID_BYTES
        && text.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
}

fn is_name(text: &str) -> bool {
    !text.is_empty()
        && text.chars().count() <= MAX_NAME_CHARS
        && !text.chars().any(char::is_control)
}

fn is_caller(text: &str) -> bool {
    is_name(text) && text.chars().count() <= MAX_CALLER_CHARS
}

fn count(
    object: &Map<String, Value>,
    at: Place,
    field: &'static str,
) -> Result<Option<i64>, IngestInvalid> {
    let Some(value) = present(object, field) else {
        return Ok(None);
    };
    match value.as_i64() {
        Some(count) if (0..=MAX_COUNT).contains(&count) => Ok(Some(count)),
        Some(count) if count > 0 => Err(at.refuse(field, Fault::OverCount)),
        _ => Err(at.refuse(field, Fault::NotWholeNumber)),
    }
}

fn required_count(
    object: &Map<String, Value>,
    at: Place,
    field: &'static str,
) -> Result<i64, IngestInvalid> {
    count(object, at, field)?.ok_or_else(|| at.refuse(field, Fault::Required))
}

/// A decimal written as digits with at most one point: no sign, no
/// exponent, and nothing a float's formatter would print, no longer than
/// [`MAX_COST_TEXT_BYTES`] and below [`cost_part_over_bound`]. The length
/// is checked first: `Decimal`'s parser recurses once per byte, so a cost
/// as long as the body would take the stack down with it.
fn decimal_text(text: &str) -> Option<Decimal> {
    let plain = text.len() <= MAX_COST_TEXT_BYTES
        && text
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte == b'.')
        && text.bytes().filter(|byte| *byte == b'.').count() <= 1
        && text.bytes().any(|byte| byte.is_ascii_digit());
    if !plain {
        return None;
    }
    let value = Decimal::from_str_exact(text).ok()?;
    (value < cost_part_over_bound()).then_some(value)
}

/// The first value over the bound on a cost part: a one followed by
/// [`MAX_COST_WHOLE_DIGITS`] zeros.
fn cost_part_over_bound() -> Decimal {
    Decimal::from(1_000_000_000_000_i64)
}

fn required_decimal(
    object: &Map<String, Value>,
    at: Place,
    field: &'static str,
) -> Result<Decimal, IngestInvalid> {
    let value = present(object, field).ok_or_else(|| at.refuse(field, Fault::Required))?;
    value
        .as_str()
        .and_then(decimal_text)
        .ok_or_else(|| at.refuse(field, Fault::NotADecimal))
}

fn optional_decimal(
    object: &Map<String, Value>,
    at: Place,
    field: &'static str,
) -> Result<Decimal, IngestInvalid> {
    match present(object, field) {
        None => Ok(Decimal::ZERO),
        Some(_) => required_decimal(object, at, field),
    }
}

fn required_instant(
    object: &Map<String, Value>,
    at: Place,
    field: &'static str,
) -> Result<i64, IngestInvalid> {
    let value = text(object, field)
        .map_err(|fault| at.refuse(field, fault))?
        .ok_or_else(|| at.refuse(field, Fault::Required))?;
    let parsed = OffsetDateTime::parse(value, &Rfc3339)
        .map_err(|_parse_error| at.refuse(field, Fault::NotATimestamp))?;
    if parsed.unix_timestamp_nanos() < 0 {
        return Err(at.refuse(field, Fault::BeforeEpoch));
    }
    Ok(unix_millis(parsed))
}

/// The object a record holds at `field`, when it holds one there.
fn nested_object<'a>(
    record: &'a Map<String, Value>,
    at: Place,
    field: &'static str,
) -> Result<Option<&'a Map<String, Value>>, IngestInvalid> {
    match present(record, field) {
        None => Ok(None),
        Some(Value::Object(inner)) => Ok(Some(inner)),
        Some(_) => Err(at.refuse(field, Fault::NotAnObject)),
    }
}

fn read_tokens(tokens: &Map<String, Value>, at: Place) -> Result<Counts, IngestInvalid> {
    if !known_keys_only(tokens, TOKEN_FIELDS) {
        return Err(at.inside("tokens").refuse("", Fault::UnknownField));
    }
    let at = at.inside("tokens");
    let input = required_count(tokens, at, "input_tokens")?;
    let output = required_count(tokens, at, "output_tokens")?;
    let reasoning = count(tokens, at, "reasoning_tokens")?;
    let cache_read = count(tokens, at, "cache_read_tokens")?;
    let cache_creation = count(tokens, at, "cache_creation_tokens")?;
    let cache_creation_1h = count(tokens, at, "cache_creation_1h_tokens")?;
    if cache_creation_1h.is_some_and(|share| share > cache_creation.unwrap_or(0)) {
        return Err(at.refuse("cache_creation_1h_tokens", Fault::ShareOverTotal));
    }
    Ok(Counts {
        input: Some(input),
        output: Some(output),
        reasoning,
        cache_read,
        cache_creation,
        cache_creation_1h,
    })
}

fn read_cost(cost: &Map<String, Value>, at: Place) -> Result<Cost, IngestInvalid> {
    if !known_keys_only(cost, COST_FIELDS) {
        return Err(at.inside("cost").refuse("", Fault::UnknownField));
    }
    let at = at.inside("cost");
    let input = optional_decimal(cost, at, "input")?;
    let output = optional_decimal(cost, at, "output")?;
    let cache_read = optional_decimal(cost, at, "cache_read")?;
    let cache_creation = optional_decimal(cost, at, "cache_creation")?;
    let reasoning = optional_decimal(cost, at, "reasoning")?;
    let total = required_decimal(cost, at, "total")?;
    let sum = input
        .checked_add(output)
        .and_then(|sum| sum.checked_add(cache_read))
        .and_then(|sum| sum.checked_add(cache_creation))
        .and_then(|sum| sum.checked_add(reasoning));
    let adds_up = sum.is_some_and(|sum| sum.round_dp(COST_PLACES) == total.round_dp(COST_PLACES));
    if !adds_up {
        return Err(at.refuse("total", Fault::NotASum));
    }
    Ok(Cost {
        input,
        output,
        cache_creation,
        cache_read,
        reasoning,
        total,
    })
}

impl ReportedUsage {
    /// Reads the body of a post into its records, checking every field. A
    /// timestamp may sit at most five minutes ahead of `now`. One bad
    /// record refuses the whole body, and the refusal names that record and
    /// its field.
    ///
    /// # Errors
    ///
    /// [`IngestInvalid`] unless the body is a JSON object whose only key,
    /// `records`, holds 1 to [`MAX_REPORTED_RECORDS`] records that each
    /// pass every check.
    pub fn parse_batch(body: &[u8], now: OffsetDateTime) -> Result<Vec<Self>, IngestInvalid> {
        // serde's error text quotes the body it failed on, so it is dropped
        // here and never reaches a log or an answer.
        let value: Value = serde_json::from_slice(body)
            .map_err(|_parse_error| Self::refuse_body("", Fault::NotJson))?;
        let Value::Object(top) = &value else {
            return Err(Self::refuse_body("", Fault::NotAnObject));
        };
        if !known_keys_only(top, &["records"]) {
            return Err(Self::refuse_body("", Fault::UnknownField));
        }
        let records = match top.get("records") {
            None => return Err(Self::refuse_body("records", Fault::Required)),
            Some(Value::Array(records)) => records,
            Some(_) => return Err(Self::refuse_body("records", Fault::NotAnArray)),
        };
        if records.is_empty() {
            return Err(Self::refuse_body("records", Fault::NoRecords));
        }
        if records.len() > MAX_REPORTED_RECORDS {
            return Err(Self::refuse_body("records", Fault::TooManyRecords));
        }
        records
            .iter()
            .enumerate()
            .map(|(index, value)| Self::read(index, value, now))
            .collect()
    }

    const fn refuse_body(field: &'static str, fault: Fault) -> IngestInvalid {
        IngestInvalid::at(None, "", field, fault)
    }

    fn read(index: usize, value: &Value, now: OffsetDateTime) -> Result<Self, IngestInvalid> {
        let Value::Object(record) = value else {
            return Err(IngestInvalid::at(Some(index), "", "", Fault::NotAnObject));
        };
        let at = Place { index, object: "" };
        if !known_keys_only(record, RECORD_FIELDS) {
            return Err(at.refuse("", Fault::UnknownField));
        }
        let request_id = required_text(record, at, "request_id", is_id, Fault::NotAnId)?;
        let provider = required_text(record, at, "provider", is_name, Fault::NotAName)?;
        let model_requested = required_text(record, at, "model", is_name, Fault::NotAName)?;
        let model_upstream = optional_text(record, at, "model_upstream", is_name, Fault::NotAName)?;
        let caller = optional_text(record, at, "caller", is_caller, Fault::NotACaller)?;
        let streaming = match present(record, "streaming") {
            None => None,
            Some(value) => Some(
                value
                    .as_bool()
                    .ok_or_else(|| at.refuse("streaming", Fault::NotABoolean))?,
            ),
        };
        let received_at_ms = required_instant(record, at, "received_at")?;
        let completed_at_ms = required_instant(record, at, "completed_at")?;
        let latest = unix_millis(now).saturating_add(FUTURE_SLACK_MS);
        if received_at_ms > latest {
            return Err(at.refuse("received_at", Fault::InFuture));
        }
        if completed_at_ms > latest {
            return Err(at.refuse("completed_at", Fault::InFuture));
        }
        if completed_at_ms < received_at_ms {
            return Err(at.refuse("completed_at", Fault::BeforeReceived));
        }
        let tokens = nested_object(record, at, "tokens")?
            .ok_or_else(|| at.refuse("tokens", Fault::Required))?;
        let cost = match nested_object(record, at, "cost")? {
            None => None,
            Some(cost) => Some(read_cost(cost, at)?),
        };
        Ok(Self {
            request_id: request_id.to_owned(),
            provider: provider.to_owned(),
            model_requested: model_requested.to_owned(),
            model_upstream: model_upstream.map(str::to_owned),
            caller: caller.map(str::to_owned),
            streaming,
            received_at_ms,
            completed_at_ms,
            tokens: read_tokens(tokens, at)?,
            cost,
        })
    }
}

/// Writes reported usage into the ledger at one path.
#[derive(Debug, Clone)]
pub struct UsageIngest {
    path: PathBuf,
}

impl UsageIngest {
    /// Ingest into the ledger at `path`.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    /// Writes `records` in one transaction and says, for each, what its
    /// write came to, in the order they were given. A record whose id the
    /// ledger already holds changes nothing, and answers with the row that
    /// holds it. Reported rows reach the ledger and nothing else: no budget,
    /// cooldown, cache or replica stream sees them.
    ///
    /// # Errors
    ///
    /// [`StorageError`] when the ledger cannot be opened or written; then
    /// no record of the batch is stored.
    pub async fn ingest(
        &self,
        records: &[ReportedUsage],
    ) -> Result<Vec<IngestOutcome>, StorageError> {
        let path = self.path.clone();
        let records = records.to_vec();
        tokio::task::spawn_blocking(move || ingest_sync(&path, &records))
            .await
            .map_err(|error| StorageError::Task(error.to_string()))?
    }
}

const INSERT_REPORTED: &str = "INSERT INTO requests (
             request_id, received_at, completed_at, caller, provider, route_kind,
             streaming, model_requested, model_upstream, input_tokens, output_tokens,
             reasoning_tokens, cache_read_tokens, cache_creation_tokens,
             cache_creation_1h_tokens, cost_input, cost_output, cost_cache_creation,
             cost_cache_read, cost_reasoning, cost_total, latency_ms, cache_hit, source
         ) VALUES (?1, ?2, ?3, ?4, ?5, 'reported', ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13,
                   ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, 0, 'reported')
         ON CONFLICT(request_id) DO NOTHING";

fn ingest_sync(path: &Path, records: &[ReportedUsage]) -> Result<Vec<IngestOutcome>, StorageError> {
    ensure_parent_dir(path)?;
    let mut conn = open_connection(path)?;
    // IMMEDIATE takes the write lock before the first insert, so two posts of
    // one new id cannot both find it new.
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut outcomes = Vec::with_capacity(records.len());
    for record in records {
        outcomes.push(store(&tx, record)?);
    }
    tx.commit()?;
    Ok(outcomes)
}

fn store(tx: &Transaction<'_>, record: &ReportedUsage) -> Result<IngestOutcome, StorageError> {
    let cost_text =
        |part: fn(&Cost) -> Decimal| record.cost.as_ref().map(|cost| part(cost).to_string());
    let stored = tx.execute(
        INSERT_REPORTED,
        rusqlite::params![
            record.request_id,
            record.received_at_ms,
            record.completed_at_ms,
            record.caller,
            record.provider,
            record.streaming,
            record.model_requested,
            record.model_upstream,
            record.tokens.input,
            record.tokens.output,
            record.tokens.reasoning,
            record.tokens.cache_read,
            record.tokens.cache_creation,
            record.tokens.cache_creation_1h,
            cost_text(|cost| cost.input),
            cost_text(|cost| cost.output),
            cost_text(|cost| cost.cache_creation),
            cost_text(|cost| cost.cache_read),
            cost_text(|cost| cost.reasoning),
            cost_text(|cost| cost.total),
            record.completed_at_ms - record.received_at_ms,
        ],
    )? == 1;
    if stored {
        return Ok(IngestOutcome::Stored {
            request_id: record.request_id.clone(),
        });
    }
    let existing =
        request_by_id(tx, &record.request_id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    let request_id = record.request_id.clone();
    Ok(if existing.source == RowSource::Reported {
        IngestOutcome::Duplicate {
            request_id,
            existing,
        }
    } else {
        IngestOutcome::Conflict {
            request_id,
            existing,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        EventBus, GroupBy, RequestFilter, RequestReceived, ResponseCompleted, RetentionPolicy,
        SourceFilter, SqliteEventBus, UsageReader,
    };
    use llm_proxy_protocol::core::{ModelRef, StopReason, Usage, UsageProvenance};
    use serde_json::json;
    use std::sync::Arc;
    use std::time::Duration;

    /// Text a post must never have repeated back, in a value or a key.
    const SENTINEL: &str = "xX-sentinel-prompt-text-Xx";
    const RECEIVED: &str = "2026-11-01T10:00:00Z";
    const COMPLETED: &str = "2026-11-01T10:00:04Z";
    const ID_RULE: &str = "must be 1 to 128 printable ASCII characters without spaces";
    const NAME_RULE: &str = "must be 1 to 256 characters without control characters";
    const CALLER_RULE: &str = "must be 1 to 128 characters without control characters";
    const DECIMAL_RULE: &str = "must be a non-negative decimal string with at most 12 digits before the point, like \
         \"0.0123\"";
    const WHOLE_RULE: &str = "must be a whole number from 0, written as one";
    const UNKNOWN_KEY: &str = "has a key that is not one of its fields";
    const NOT_A_SUM: &str = "must equal the sum of the cost's parts at six decimal places";

    /// A clock after every timestamp the fixtures use.
    fn now() -> OffsetDateTime {
        OffsetDateTime::parse("2026-11-29T12:00:00Z", &Rfc3339).expect("a fixed clock")
    }

    fn millis(text: &str) -> i64 {
        unix_millis(OffsetDateTime::parse(text, &Rfc3339).expect("a timestamp"))
    }

    /// A row's token counts in a comparable shape: input, output, reasoning,
    /// cache read, cache creation, and the 1-hour share.
    fn counted(row: &RequestRow) -> Option<(i64, i64, i64, i64, i64, Option<i64>)> {
        row.tokens.as_ref().map(|tokens| {
            (
                tokens.input,
                tokens.output,
                tokens.reasoning,
                tokens.cache_read,
                tokens.cache_creation,
                tokens.cache_creation_1h,
            )
        })
    }

    /// One valid record for `id`, from `my-app` to `anthropic`, every field
    /// set, costing 0.0106 in all.
    fn record(id: &str) -> Value {
        json!({
            "request_id": id,
            "provider": "anthropic",
            "model": "claude-sonnet-4-6",
            "model_upstream": "claude-sonnet-4-6-20250514",
            "caller": "my-app",
            "streaming": true,
            "received_at": RECEIVED,
            "completed_at": COMPLETED,
            "tokens": {
                "input_tokens": 1200,
                "output_tokens": 300,
                "reasoning_tokens": 50,
                "cache_read_tokens": 1000,
                "cache_creation_tokens": 200,
                "cache_creation_1h_tokens": 60,
            },
            "cost": {
                "input": "0.003",
                "output": "0.0045",
                "cache_read": "0.0001",
                "cache_creation": "0.003",
                "reasoning": "0",
                "total": "0.0106",
            },
        })
    }

    /// A post carrying `records`.
    fn body(records: &[Value]) -> Vec<u8> {
        serde_json::to_vec(&json!({ "records": records })).expect("serializes")
    }

    fn parsed(records: &[Value]) -> Vec<ReportedUsage> {
        ReportedUsage::parse_batch(&body(records), now()).expect("a valid batch")
    }

    /// What a post of `records` is answered, as the wire carries it.
    async fn posted(db: &Path, records: &[Value]) -> Vec<Value> {
        let outcomes = UsageIngest::new(db)
            .ingest(&parsed(records))
            .await
            .expect("the ledger is written");
        outcomes
            .iter()
            .map(|outcome| serde_json::to_value(outcome).expect("serializes"))
            .collect()
    }

    fn statuses(outcomes: &[Value]) -> Vec<&str> {
        outcomes
            .iter()
            .map(|outcome| outcome["status"].as_str().unwrap_or(""))
            .collect()
    }

    async fn rows(db: &Path, source: SourceFilter) -> Vec<RequestRow> {
        UsageReader::new(db)
            .requests(RequestFilter {
                limit: 50,
                source,
                ..Default::default()
            })
            .await
            .expect("rows are read")
            .rows
    }

    fn ids_of(rows: &[RequestRow]) -> Vec<&str> {
        rows.iter().map(|row| row.request_id.as_str()).collect()
    }

    fn unbounded() -> RetentionPolicy {
        RetentionPolicy {
            max_age: None,
            max_rows: None,
            prune_every: Duration::from_secs(3600),
        }
    }

    fn received(id: &str, caller: &str, provider: &str) -> RequestReceived {
        RequestReceived {
            request_id: id.to_owned(),
            timestamp: OffsetDateTime::now_utc(),
            caller: caller.to_owned(),
            provider: provider.to_owned(),
            route_kind: "messages".to_owned(),
            client_protocol: "anthropic".to_owned(),
            model: ModelRef {
                requested: "claude-3".to_owned(),
                upstream: None,
            },
            streaming: false,
            body_hash: "sha256-digest-only".to_owned(),
            session_id: None,
        }
    }

    fn completed(id: &str, provider: &str) -> ResponseCompleted {
        ResponseCompleted {
            request_id: id.to_owned(),
            timestamp: OffsetDateTime::now_utc(),
            provider: provider.to_owned(),
            upstream_message_id: None,
            model: ModelRef {
                requested: "claude-3".to_owned(),
                upstream: None,
            },
            usage: Usage {
                input_tokens: 100,
                output_tokens: 50,
                provenance: UsageProvenance::ProviderReported,
                ..Usage::default()
            },
            cost: Some(Cost {
                total: Decimal::new(5, 1),
                ..Cost::default()
            }),
            stop_reason: StopReason::EndTurn,
            latency_ms: 4_000,
            ttft_ms: None,
            credential_id: None,
            cache_hit: false,
        }
    }

    /// Writes rows the way the proxy does and closes the writer: each of
    /// `ids` is a completed request by `caller` to `prov-a`, and each of
    /// `in_flight` is one that was only received.
    async fn observed(db: &Path, caller: &str, ids: &[&str], in_flight: &[&str]) {
        let bus = SqliteEventBus::open(db, unbounded()).expect("the ledger opens");
        for id in in_flight {
            bus.emit(&crate::ProxyEvent::RequestReceived(received(
                id, caller, "prov-a",
            )));
        }
        for id in ids {
            bus.emit(&crate::ProxyEvent::RequestReceived(received(
                id, caller, "prov-a",
            )));
            bus.emit(&crate::ProxyEvent::ResponseCompleted(completed(
                id, "prov-a",
            )));
        }
        tokio::task::spawn_blocking(move || bus.close())
            .await
            .expect("the writer closes");
    }

    /// The refusal a post of `value` gets.
    fn refusal(value: &Value) -> String {
        refused_by(&serde_json::to_vec(value).expect("serializes"))
    }

    /// The refusal a post of `body` gets.
    fn refused_by(body: &[u8]) -> String {
        ReportedUsage::parse_batch(body, now())
            .expect_err("the post is refused")
            .to_string()
    }

    fn with(key: &str, value: Value) -> Value {
        let mut record = record("r-1");
        record[key] = value;
        record
    }

    /// `record("r-1")` with `key` of its `object` set to `value`.
    fn within(object: &str, key: &str, value: Value) -> Value {
        let mut record = record("r-1");
        record[object][key] = value;
        record
    }

    #[tokio::test]
    async fn a_batch_is_stored_as_reported_rows_that_carry_nothing_but_their_fields() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("ledger").join("usage.db");
        let first = posted(&db, &[record("r-1"), record("r-2")]).await;
        assert_eq!(
            statuses(&first),
            ["stored", "stored"],
            "the ledger's directory is created, and each record is stored"
        );

        let rows = rows(&db, SourceFilter::All).await;
        assert_eq!(ids_of(&rows), ["r-2", "r-1"], "one row each, newest first");
        let row = &rows[1];
        assert_eq!(row.source, RowSource::Reported);
        assert_eq!(row.route_kind.as_deref(), Some("reported"));
        assert_eq!(row.provider.as_deref(), Some("anthropic"));
        assert_eq!(row.caller.as_deref(), Some("my-app"));
        assert_eq!(row.model_requested.as_deref(), Some("claude-sonnet-4-6"));
        assert_eq!(
            row.model_upstream.as_deref(),
            Some("claude-sonnet-4-6-20250514")
        );
        assert_eq!(row.streaming, Some(true));
        assert_eq!(row.received_at_ms, Some(millis(RECEIVED)));
        assert_eq!(row.completed_at_ms, Some(millis(COMPLETED)));
        assert_eq!(row.latency_ms, Some(4_000), "taken from the timestamps");
        assert_eq!(
            counted(row),
            Some((1200, 300, 50, 1000, 200, Some(60))),
            "every count the app sent, with the 1-hour share beside its total"
        );
        assert_eq!(
            row.cost.as_ref().map(|cost| cost.total.as_str()),
            Some("0.0106")
        );
        assert_eq!(
            (row.state.as_str(), row.cache_hit),
            ("completed", Some(false))
        );
        let text = [
            &row.client_protocol,
            &row.usage_provenance,
            &row.body_hash,
            &row.stop_reason,
            &row.error_kind,
        ];
        assert!(
            text.iter().all(|value| value.is_none()),
            "a reported row carries no protocol, provenance, digest or outcome"
        );
        let numbers = [&row.http_status, &row.ttft_ms, &row.elapsed_ms];
        assert!(numbers.iter().all(|value| value.is_none()));
    }

    #[tokio::test]
    async fn a_replay_answers_duplicate_with_the_stored_row_and_adds_no_row() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("usage.db");
        posted(&db, &[record("r-1"), record("r-2")]).await;

        let replay = posted(&db, &[record("r-1"), record("r-2")]).await;
        assert_eq!(statuses(&replay), ["duplicate", "duplicate"]);
        for (outcome, id) in replay.iter().zip(["r-1", "r-2"]) {
            assert_eq!(outcome["request_id"], id);
            assert_eq!(outcome["existing"]["request_id"], id);
            assert_eq!(outcome["existing"]["source"], "reported");
            assert_eq!(outcome["existing"]["tokens"]["input"], 1200);
            assert_eq!(outcome["existing"]["cost"]["total"], "0.0106");
        }
        assert_eq!(
            ids_of(&rows(&db, SourceFilter::All).await),
            ["r-2", "r-1"],
            "a replay adds no row"
        );
    }

    #[tokio::test]
    async fn the_same_id_twice_in_one_batch_is_stored_then_a_duplicate() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("usage.db");
        let outcomes = posted(
            &db,
            &[record("r-1"), within("tokens", "input_tokens", json!(9))],
        )
        .await;
        assert_eq!(statuses(&outcomes), ["stored", "duplicate"]);
        assert_eq!(
            outcomes[1]["existing"]["tokens"]["input"], 1200,
            "the duplicate answers with the row the first record stored"
        );
        assert_eq!(ids_of(&rows(&db, SourceFilter::All).await), ["r-1"]);
    }

    /// The ledger's rows as the read API serves them, without the two
    /// fields measured at query time.
    async fn served_rows(db: &Path) -> Vec<Value> {
        let page = rows(db, SourceFilter::All).await;
        page.iter()
            .map(|row| {
                let mut row = serde_json::to_value(row).expect("the row serializes");
                let object = row.as_object_mut().expect("an object");
                object.remove("elapsed_ms");
                row
            })
            .collect()
    }

    /// A post for an id that belongs to a row the proxy wrote is a
    /// collision, not a replay: that record answers `conflict` with the
    /// observed row, nothing is written to the row, and the rest of the
    /// batch is stored.
    #[tokio::test]
    async fn an_id_the_proxy_wrote_answers_conflict_and_leaves_its_row_alone() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("usage.db");
        observed(&db, "laptop", &["obs-1", "obs-2"], &[]).await;
        let before = served_rows(&db).await;

        let outcomes = posted(&db, &[record("obs-1"), record("new-1")]).await;
        assert_eq!(
            statuses(&outcomes),
            ["conflict", "stored"],
            "one record collides, the other is stored: the collision is not a replay, and refuses its record alone"
        );
        let collision = &outcomes[0];
        assert_eq!(collision["request_id"], "obs-1");
        assert_eq!(
            (
                collision["existing"]["source"].clone(),
                collision["existing"]["provider"].clone()
            ),
            (json!("observed"), json!("prov-a"))
        );
        assert_eq!(
            (
                collision["existing"]["tokens"]["input"].clone(),
                collision["existing"]["cost"]["total"].clone()
            ),
            (json!(100), json!("0.5")),
            "it carries the proxy's usage, not a report's"
        );

        let mut after = served_rows(&db).await;
        let new = after.pop().expect("the new row");
        assert_eq!(
            new["request_id"], "new-1",
            "reported, and the oldest: {after:?}"
        );
        assert_eq!(new["source"], "reported");
        assert_eq!(
            after, before,
            "the observed rows are exactly what they were, column for column"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn posts_of_one_new_id_at_the_same_time_store_it_once() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("usage.db");
        let ingest = Arc::new(UsageIngest::new(&db));
        let mut posts = Vec::new();
        for _ in 0..8 {
            let ingest = Arc::clone(&ingest);
            let records = parsed(&[record("shared"), record("also-shared")]);
            posts.push(tokio::spawn(async move {
                ingest
                    .ingest(&records)
                    .await
                    .expect("the ledger is written")
            }));
        }
        let mut stored = 0;
        let mut duplicated = 0;
        for post in posts {
            for outcome in post.await.expect("the post finishes") {
                match outcome {
                    IngestOutcome::Stored { .. } => stored += 1,
                    IngestOutcome::Duplicate { .. } => duplicated += 1,
                    IngestOutcome::Conflict { .. } => panic!("no observed row holds the id"),
                }
            }
        }
        assert_eq!(
            (stored, duplicated),
            (2, 14),
            "each id is stored by exactly one post; the rest answer duplicate"
        );
        assert_eq!(
            ids_of(&rows(&db, SourceFilter::All).await),
            ["shared", "also-shared"]
        );
    }

    /// The id every takeover fixture reports, then takes over.
    const TAKEN: &str = "taken";

    /// The failure the proxy writes for a request it never took a receipt
    /// for.
    fn failed(id: &str) -> crate::ResponseFailed {
        crate::ResponseFailed {
            request_id: id.to_owned(),
            timestamp: OffsetDateTime::now_utc(),
            provider: Some("prov-a".to_owned()),
            model: None,
            error_kind: "UpstreamError".to_owned(),
            message: "sanitized failure text".to_owned(),
            http_status: 502,
            latency_ms: 9,
            usage: None,
            cost: None,
        }
    }

    /// The ledger row the proxy's `events` for [`TAKEN`] leave behind, as
    /// the read API serves it, with a report for that id posted first when
    /// `over_a_report` is. The caller builds `events` once, so that two
    /// ledgers get the same timestamps.
    async fn row_after(events: &[crate::ProxyEvent], over_a_report: bool) -> Value {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("usage.db");
        if over_a_report {
            posted(&db, &[record(TAKEN)]).await;
        }
        let bus = SqliteEventBus::open(&db, unbounded()).expect("the ledger opens");
        for event in events {
            bus.emit(event);
        }
        tokio::task::spawn_blocking(move || bus.close())
            .await
            .expect("the writer closes");
        assert!(
            rows(&db, SourceFilter::Reported).await.is_empty(),
            "no reported row is left"
        );
        let rows = rows(&db, SourceFilter::All).await;
        let mut row = serde_json::to_value(&rows[0]).expect("the row serializes");
        // Measured at query time, so not the same from one ledger to the next.
        row.as_object_mut().expect("an object").remove("elapsed_ms");
        row
    }

    /// The row the proxy's `events` leave over a report for [`TAKEN`],
    /// after checking that it is the proxy's own, whole: equal to what the
    /// same events leave on a ledger that never held a report, and carrying
    /// none of the report's caller, route, streaming flag or time.
    async fn row_wholly_the_proxys(events: &[crate::ProxyEvent]) -> Value {
        let events = events.to_vec();
        let over = row_after(&events, true).await;
        assert_eq!(
            over,
            row_after(&events, false).await,
            "nothing of the report is left under the row"
        );
        assert_eq!(over["source"], "observed");
        assert_ne!(over["received_at_ms"], millis(RECEIVED));
        assert_ne!(over["caller"], "my-app");
        assert_ne!(over["route_kind"], "reported");
        over
    }

    fn receipt_fields(row: &Value) -> (Value, Value, Value) {
        (
            row["caller"].clone(),
            row["route_kind"].clone(),
            row["streaming"].clone(),
        )
    }

    /// While the request still runs, its row is already the proxy's own.
    #[tokio::test]
    async fn a_reported_row_gives_way_as_soon_as_the_proxy_receives_the_id() {
        let events = [crate::ProxyEvent::RequestReceived(received(
            TAKEN, "laptop", "prov-a",
        ))];
        let over = row_wholly_the_proxys(&events).await;
        assert_eq!(
            receipt_fields(&over),
            (json!("laptop"), json!("messages"), json!(false))
        );
        assert_eq!(over["state"], "in_flight");
        assert_eq!(
            (over["tokens"].clone(), over["cost"].clone()),
            (Value::Null, Value::Null),
            "the reported usage is gone before the request completes"
        );
    }

    /// Receipt, then completion: the usage on the row is the proxy's.
    #[tokio::test]
    async fn the_proxys_own_request_takes_its_row_back_from_a_report_all_of_it() {
        let events = [
            crate::ProxyEvent::RequestReceived(received(TAKEN, "laptop", "prov-a")),
            crate::ProxyEvent::ResponseCompleted(completed(TAKEN, "prov-a")),
        ];
        let over = row_wholly_the_proxys(&events).await;
        assert_eq!(
            receipt_fields(&over),
            (json!("laptop"), json!("messages"), json!(false))
        );
        assert_eq!(
            (
                over["state"].clone(),
                over["tokens"]["input"].clone(),
                over["cost"]["total"].clone(),
                over["latency_ms"].clone(),
            ),
            (json!("completed"), json!(100), json!("0.5"), json!(4_000))
        );
    }

    /// A failure, or a completion, that the proxy writes with no receipt
    /// before it: the report's caller, route, streaming flag and time of
    /// receipt go with it, and only the proxy's own usage is left, if it
    /// wrote any.
    #[tokio::test]
    async fn a_terminal_event_written_before_any_receipt_takes_its_row_back_too() {
        for (event, state, has_usage) in [
            (
                crate::ProxyEvent::ResponseFailed(failed(TAKEN)),
                "failed",
                false,
            ),
            (
                crate::ProxyEvent::ResponseCompleted(completed(TAKEN, "prov-a")),
                "completed",
                true,
            ),
        ] {
            let over = row_wholly_the_proxys(&[event]).await;
            assert_eq!(
                (receipt_fields(&over), over["received_at_ms"].clone(),),
                ((Value::Null, Value::Null, Value::Null), Value::Null),
                "{state}: the proxy wrote no receipt, so nothing of the report's stays"
            );
            assert_eq!(over["state"], state);
            assert_eq!(
                !over["tokens"].is_null(),
                has_usage,
                "{state}: the proxy's own usage, if it wrote one"
            );
        }
    }

    /// Each provider group's name, requests, input tokens and total cost.
    async fn group_totals(db: &Path, source: SourceFilter) -> Vec<(String, i64, i64, String)> {
        UsageReader::new(db)
            .summary(0, GroupBy::Provider, source)
            .await
            .expect("the summary is read")
            .into_iter()
            .map(|group| {
                (
                    group.key.unwrap_or_default(),
                    group.requests,
                    group.tokens.input,
                    group
                        .cost
                        .map_or_else(|| "unpriced".to_owned(), |cost| cost.total),
                )
            })
            .collect()
    }

    #[tokio::test]
    async fn reported_rows_stay_out_of_the_default_views_and_the_budget_rebuild() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("usage.db");
        // The reported rows carry the same caller label as the proxy's key.
        observed(&db, "laptop", &["obs-1", "obs-2"], &[]).await;
        let mut reported = with("caller", json!("laptop"));
        reported["request_id"] = json!("rep-1");
        let mut second = reported.clone();
        second["request_id"] = json!("rep-2");
        posted(&db, &[reported, second]).await;

        let default = rows(&db, SourceFilter::default()).await;
        assert_eq!(ids_of(&default), ["obs-2", "obs-1"]);
        assert_eq!(
            ids_of(&rows(&db, SourceFilter::Reported).await),
            ["rep-2", "rep-1"]
        );
        let every = rows(&db, SourceFilter::All).await;
        assert_eq!(
            every.iter().map(|row| row.source).collect::<Vec<_>>(),
            [
                RowSource::Observed,
                RowSource::Observed,
                RowSource::Reported,
                RowSource::Reported,
            ]
        );

        assert_eq!(
            group_totals(&db, SourceFilter::Observed).await,
            [("prov-a".to_owned(), 2, 200, "1".to_owned())]
        );
        assert_eq!(
            group_totals(&db, SourceFilter::Reported).await,
            [("anthropic".to_owned(), 2, 2400, "0.0212".to_owned())]
        );
        assert_eq!(group_totals(&db, SourceFilter::All).await.len(), 2);

        let callers = UsageReader::new(&db)
            .callers()
            .await
            .expect("callers are read");
        assert_eq!(
            callers
                .iter()
                .map(|caller| (caller.caller.as_deref(), caller.requests))
                .collect::<Vec<_>>(),
            [(Some("laptop"), 2)],
            "a reported caller label is not a key"
        );
        let spend = UsageReader::new(&db)
            .spend_since(0)
            .await
            .expect("spend is read");
        assert_eq!(
            spend
                .iter()
                .map(|usage| (
                    usage.requests,
                    usage.tokens,
                    usage.cost.normalize().to_string()
                ))
                .collect::<Vec<_>>(),
            [(2, 300, "1".to_owned())],
            "a window is rebuilt from what the proxy admitted, never from a report"
        );
    }

    #[tokio::test]
    async fn the_bounds_are_inclusive_and_what_an_app_leaves_out_is_stored_empty() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("full.db");
        assert_eq!(
            statuses(&posted(&db, &full_post()).await).len(),
            MAX_REPORTED_RECORDS,
            "a post of 500 records is taken whole"
        );

        // Its own ledger: dated at the epoch, the edge record would sort
        // behind every record of the full post.
        let db = dir.path().join("edge.db");
        let mut edge = record(&"x".repeat(128));
        edge["provider"] = json!("p".repeat(256));
        for key in ["caller", "model_upstream", "streaming"] {
            edge[key] = Value::Null;
        }
        edge["received_at"] = json!("1970-01-01T00:00:00Z");
        edge["completed_at"] = json!("2026-11-29T12:05:00Z");
        edge["tokens"] = json!({ "input_tokens": 2_147_483_647_i64, "output_tokens": 0 });
        edge["cost"] = json!({ "input": "0.0000004", "output": "0.0000004", "total": "0.000001" });
        assert_eq!(statuses(&posted(&db, &[edge]).await), ["stored"]);

        let rows = rows(&db, SourceFilter::Reported).await;
        let edge = rows
            .iter()
            .find(|row| row.request_id.len() == 128)
            .expect("the edge record is stored");
        assert_eq!(edge.received_at_ms, Some(0), "the epoch itself is allowed");
        assert_eq!(edge.completed_at_ms, Some(millis("2026-11-29T12:05:00Z")));
        assert_eq!(edge.latency_ms, Some(millis("2026-11-29T12:05:00Z")));
        assert_eq!(
            counted(edge),
            Some((2_147_483_647, 0, 0, 0, 0, None)),
            "a count left out reads as none, like the proxy's own rows"
        );
        assert_eq!(
            edge.cost.as_ref().map(|cost| cost.total.as_str()),
            Some("0.000001"),
            "parts that round to the total at six places add up"
        );
        assert!(
            edge.caller.is_none() && edge.model_upstream.is_none() && edge.streaming.is_none(),
            "a value left out, or null, is stored empty"
        );
    }

    /// A cost part is taken up to a trillion and not one whole digit more,
    /// and a summary over a row at the bound adds up without trouble.
    #[tokio::test]
    async fn a_cost_part_is_taken_up_to_a_trillion_and_no_digit_further() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("usage.db");
        let at_bound = "999999999999.99999999";
        let (first, over) = (
            {
                let mut at = record("at-bound");
                at["cost"] = json!({ "input": at_bound, "total": at_bound });
                at
            },
            costing(&[("input", "1000000000000")], "1000000000000"),
        );
        assert_eq!(statuses(&posted(&db, &[first]).await), ["stored"]);
        assert_eq!(
            refusal(&json!({ "records": [over] })),
            format!("records[0].cost.input: {DECIMAL_RULE}")
        );
        assert_eq!(
            group_totals(&db, SourceFilter::Reported).await,
            [("anthropic".to_owned(), 1, 1200, at_bound.to_owned())]
        );
    }

    /// `record("r-1")` whose cost has `parts` and `total`.
    fn costing(parts: &[(&str, &str)], total: &str) -> Value {
        let mut record = record("r-1");
        let cost: serde_json::Map<String, Value> = parts
            .iter()
            .map(|(part, text)| ((*part).to_owned(), json!(text)))
            .collect();
        record["cost"] = Value::Object(cost);
        record["cost"]["total"] = json!(total);
        record
    }

    #[test]
    fn the_body_itself_is_refused_by_a_fixed_message() {
        let bodies = [
            (b"{not json".to_vec(), "body: is not JSON".to_owned()),
            (
                format!("\"{SENTINEL}\"").into_bytes(),
                "body: is not an object".to_owned(),
            ),
            (b"[]".to_vec(), "body: is not an object".to_owned()),
            (b"{}".to_vec(), "records: is required".to_owned()),
            (
                serde_json::to_vec(&json!({ "records": {} })).expect("serializes"),
                "records: is not an array".to_owned(),
            ),
            (
                serde_json::to_vec(&json!({ "records": [] })).expect("serializes"),
                "records: has no records".to_owned(),
            ),
            (
                serde_json::to_vec(&json!({ "records": [record("r-1")], "prompt": SENTINEL }))
                    .expect("serializes"),
                format!("body: {UNKNOWN_KEY}"),
            ),
            (
                serde_json::to_vec(
                    &json!({ "records": vec![record("r"); MAX_REPORTED_RECORDS + 1] }),
                )
                .expect("serializes"),
                "records: has more than 500 records".to_owned(),
            ),
        ];
        for (body, expected) in bodies {
            let message = refused_by(&body);
            assert_eq!(message, expected, "{}", String::from_utf8_lossy(&body));
            assert!(!message.contains(SENTINEL));
        }
    }

    /// A full post: as many records as one post may carry.
    fn full_post() -> Vec<Value> {
        (0..MAX_REPORTED_RECORDS)
            .map(|index| record(&format!("r-{index}")))
            .collect()
    }

    /// Posts `[record("ok"), bad]` and checks the refusal: it is `expected`,
    /// so it names the second record, and repeats nothing the fixture holds.
    fn assert_refused(bad: &Value, expected: &str) {
        let message = refusal(&json!({ "records": [record("ok"), bad] }));
        assert_eq!(message, expected);
        for text in [SENTINEL, "anthropic", "claude", "my-app", "r-1"] {
            assert!(!message.contains(text), "{message} repeats {text}");
        }
    }

    #[test]
    fn a_bad_record_is_refused_by_its_position_and_field_and_takes_the_post_with_it() {
        let mut without_id = record("r-1");
        without_id
            .as_object_mut()
            .expect("an object")
            .remove("request_id");
        let cases = [
            (json!(SENTINEL), "records[1]: is not an object".to_owned()),
            (
                with("messages", json!(SENTINEL)),
                format!("records[1]: {UNKNOWN_KEY}"),
            ),
            (
                within("tokens", "prompt", json!(SENTINEL)),
                format!("records[1].tokens: {UNKNOWN_KEY}"),
            ),
            (
                within("cost", "prompt", json!(SENTINEL)),
                format!("records[1].cost: {UNKNOWN_KEY}"),
            ),
            (without_id, "records[1].request_id: is required".to_owned()),
            (
                with("request_id", json!("has space")),
                format!("records[1].request_id: {ID_RULE}"),
            ),
            (
                with("request_id", json!("id\u{e9}")),
                format!("records[1].request_id: {ID_RULE}"),
            ),
            (
                with("request_id", json!("a".repeat(129))),
                format!("records[1].request_id: {ID_RULE}"),
            ),
            (
                with("provider", json!(7)),
                "records[1].provider: must be a string".to_owned(),
            ),
            (
                with("provider", json!("open\nai")),
                format!("records[1].provider: {NAME_RULE}"),
            ),
            (
                with("model", json!("m".repeat(257))),
                format!("records[1].model: {NAME_RULE}"),
            ),
            (
                with("caller", json!("c".repeat(129))),
                format!("records[1].caller: {CALLER_RULE}"),
            ),
            (
                with("streaming", json!("yes")),
                "records[1].streaming: must be true or false".to_owned(),
            ),
            (
                with("received_at", json!("yesterday")),
                "records[1].received_at: must be an RFC 3339 timestamp like \
                 2026-01-02T03:04:05Z"
                    .to_owned(),
            ),
            (
                with("received_at", json!("1969-12-31T23:59:59Z")),
                "records[1].received_at: is before 1970-01-01T00:00:00Z".to_owned(),
            ),
            (
                with("completed_at", json!("2026-11-29T12:06:00Z")),
                "records[1].completed_at: is more than five minutes in the future".to_owned(),
            ),
            (
                with("completed_at", json!("2026-11-01T09:59:59Z")),
                "records[1].completed_at: is before received_at".to_owned(),
            ),
        ];
        for (bad, expected) in cases {
            assert_refused(&bad, &expected);
        }
    }

    #[test]
    fn counts_and_costs_are_refused_by_their_field() {
        let mut without_input = record("r-1");
        without_input["tokens"]
            .as_object_mut()
            .expect("an object")
            .remove("input_tokens");
        let mut without_total = record("r-1");
        without_total["cost"]
            .as_object_mut()
            .expect("an object")
            .remove("total");
        let cases = [
            (
                with("tokens", json!(SENTINEL)),
                "records[1].tokens: is not an object".to_owned(),
            ),
            (
                without_input,
                "records[1].tokens.input_tokens: is required".to_owned(),
            ),
            (
                within("tokens", "input_tokens", json!(SENTINEL)),
                format!("records[1].tokens.input_tokens: {WHOLE_RULE}"),
            ),
            (
                within("tokens", "input_tokens", json!(1.5)),
                format!("records[1].tokens.input_tokens: {WHOLE_RULE}"),
            ),
            (
                within("tokens", "output_tokens", json!(-1)),
                format!("records[1].tokens.output_tokens: {WHOLE_RULE}"),
            ),
            (
                within("tokens", "output_tokens", json!(2_147_483_648_i64)),
                "records[1].tokens.output_tokens: must be at most 2147483647".to_owned(),
            ),
            (
                within("tokens", "cache_creation_1h_tokens", json!(201)),
                "records[1].tokens.cache_creation_1h_tokens: is more than \
                 cache_creation_tokens, which counts it"
                    .to_owned(),
            ),
            (
                with("cost", json!(SENTINEL)),
                "records[1].cost: is not an object".to_owned(),
            ),
            (
                without_total,
                "records[1].cost.total: is required".to_owned(),
            ),
            (
                within("cost", "total", json!(0.0106)),
                format!("records[1].cost.total: {DECIMAL_RULE}"),
            ),
            (
                within("cost", "total", json!("-1")),
                format!("records[1].cost.total: {DECIMAL_RULE}"),
            ),
            (
                within("cost", "total", json!("1e-2")),
                format!("records[1].cost.total: {DECIMAL_RULE}"),
            ),
            (
                within("cost", "total", json!("0.5")),
                format!("records[1].cost.total: {NOT_A_SUM}"),
            ),
            (
                costing(&[("input", "0.0000003"), ("output", "0.0000003")], "0"),
                format!("records[1].cost.total: {NOT_A_SUM}"),
            ),
            // Long enough to overflow a 2 MiB stack one frame per byte.
            (
                within("cost", "input", json!("0".repeat(200_000))),
                format!("records[1].cost.input: {DECIMAL_RULE}"),
            ),
            (
                within("cost", "input", json!("0".repeat(42))),
                format!("records[1].cost.input: {DECIMAL_RULE}"),
            ),
            (
                costing(&[("input", "1000000000000")], "1000000000000"),
                format!("records[1].cost.input: {DECIMAL_RULE}"),
            ),
            (
                costing(
                    &[("input", "999999999999"), ("output", "999999999999")],
                    "1999999999998",
                ),
                format!("records[1].cost.total: {DECIMAL_RULE}"),
            ),
        ];
        for (bad, expected) in cases {
            assert_refused(&bad, &expected);
        }
    }
}
