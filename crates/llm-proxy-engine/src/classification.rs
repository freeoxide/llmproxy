//! Error classification for the retry ladder (plan 04 step 2, backlog 1):
//! the one place that sorts transient from terminal upstream errors and
//! honours `Retry-After`. Retries wrap the send itself — 429s, 5xx
//! responses and connect errors all return before any stream exists — and
//! the same classification covers failures inside the streaming pre-commit
//! window, where nothing has been sent to the client yet.
//!
//! A 429 whose body says when its quota is back carries that reset as advice
//! too ([`quota_reset`]), and the longer of header and body wins.

use std::time::Duration;

use serde_json::Value;
use time::{Date, Month, OffsetDateTime, Time, UtcOffset};

use crate::error::{EngineError, SANITIZE_SUFFIX};

/// What the ladder should do with an attempt failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErrorClass {
    /// The failure may clear on another attempt or member: rate limits,
    /// upstream 5xx, timeouts and connect errors.
    Transient {
        /// A server-advised wait, when the upstream sent one (`Retry-After`,
        /// a rate-limit reset header, or a reset its error body named).
        retry_after: Option<Duration>,
    },
    /// The failure is deterministic for this request: a 4xx the client (or
    /// the operator's config) must fix. Retrying or failing over would
    /// produce the same answer or leak a different upstream's behaviour.
    Terminal,
}

/// Upstream statuses that justify another attempt. Everything else in the
/// 4xx range is the request's or the credential's fault; 5xx and 408/425/429
/// are the upstream's.
fn status_is_transient(status: u16) -> bool {
    matches!(status, 408 | 425 | 429 | 500..=599)
}

/// Classifies one attempt failure.
///
/// - [`EngineError::Upstream`] with a transient status is `Transient`,
///   carrying the upstream-advised `Retry-After` when it parsed, or the
///   longer reset its body named.
/// - [`EngineError::UpstreamTimeout`] is `Transient`: a per-attempt
///   time-to-first-byte expiry may clear on another member.
/// - Decode errors are `Transient` for the ladder (an upstream that answers
///   200 with garbage is unhealthy), but surface unchanged to the client
///   when the ladder is exhausted or absent.
/// - Everything the client or operator controls — bad request, unknown
///   provider, auth, model policy, admission — is `Terminal`.
#[must_use]
pub fn classify(error: &EngineError) -> ErrorClass {
    match error {
        EngineError::Upstream {
            status,
            retry_after,
            quota_reset,
            ..
        } => {
            if status_is_transient(*status) {
                ErrorClass::Transient {
                    retry_after: longest_advised(*retry_after, *quota_reset),
                }
            } else {
                ErrorClass::Terminal
            }
        }
        EngineError::UpstreamTimeout(_) => ErrorClass::Transient { retry_after: None },
        EngineError::ProviderDecode(_) => ErrorClass::Transient { retry_after: None },
        EngineError::Internal(_)
        | EngineError::InvalidProviderName(_)
        | EngineError::UnknownProvider(_)
        | EngineError::UnsupportedRoute(_)
        | EngineError::ModelNotAllowed(_)
        | EngineError::Unauthorized
        | EngineError::RateLimited { .. }
        | EngineError::BudgetExhausted { .. }
        | EngineError::Overloaded { .. }
        | EngineError::IdempotencyInFlight
        | EngineError::Forbidden(_)
        | EngineError::InvalidRequest(_) => ErrorClass::Terminal,
        EngineError::RetryExhausted { .. }
        | EngineError::AffinityRefused { .. }
        | EngineError::FailoverRefused { .. } => ErrorClass::Terminal,
    }
}

/// Ceiling on any upstream-advertised wait, so a hostile or broken upstream
/// cannot park the ladder for days. One hour also covers real token-window
/// resets.
pub const MAX_ADVERTISED_RETRY_AFTER_SECS: u64 = 3600;

/// Parses one `Retry-After` value: delay-seconds (an integer, per RFC 9110)
/// or an HTTP-date (the absolute reset moment, converted to a remaining
/// delay). Returns `None` for anything else rather than guessing.
#[must_use]
pub fn parse_retry_after(value: &str) -> Option<Duration> {
    let value = value.trim();
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(Duration::from_secs(
            seconds.min(MAX_ADVERTISED_RETRY_AFTER_SECS),
        ));
    }
    // HTTP dates ("Sun, 06 Nov 1994 08:49:37 GMT") are RFC 2822 dates with a
    // fixed zone; time's Rfc2822 parses them.
    let parsed =
        time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc2822).ok()?;
    let now = time::OffsetDateTime::now_utc();
    if parsed <= now {
        return Some(Duration::ZERO);
    }
    let delta = parsed - now;
    let delta = delta.unsigned_abs();
    let secs = delta.as_secs().min(MAX_ADVERTISED_RETRY_AFTER_SECS);
    let wait = Duration::new(secs, delta.subsec_nanos());
    clamp_advised(wait)
}

fn clamp_advised(wait: Duration) -> Option<Duration> {
    Some(wait.min(Duration::from_secs(MAX_ADVERTISED_RETRY_AFTER_SECS)))
}

/// Extracts the best reset signal from an error response's headers
/// (lowercased names). A header only counts when its name is `retry-after`,
/// or contains both `ratelimit` and `reset` — the names the rate-limit
/// dialects in the wild use:
///
/// - plain `retry-after` (seconds or HTTP-date);
/// - Anthropic resets as RFC 3339 timestamps (`anthropic-ratelimit-*-reset`:
///   `2026-01-01T00:01:30Z`) or Go-style durations (`x-ratelimit-*-reset`:
///   `21s`, `1m20s`);
/// - OpenAI/OpenRouter-style resets (`x-ratelimit-reset-requests`,
///   `x-ratelimit-reset`, `x-ratelimit-reset-tokens`: `1ms`, `6m0s`,
///   `0.403s`).
///
/// Any other header is ignored, so an unrelated value like `x-trace-id: 5s`
/// cannot extend a cooldown. The longest advertised reset wins: the tokens
/// window usually renews later than the requests window, and honouring the
/// shorter one would send the next attempt into the same wall.
#[must_use]
pub fn rate_limit_reset(headers: &[(String, String)]) -> Option<Duration> {
    rate_limit_reset_at(headers, time::OffsetDateTime::now_utc())
}

/// [`rate_limit_reset`] with the clock injected: a pure function for callers
/// that already hold the response time.
#[must_use]
pub fn rate_limit_reset_at(
    headers: &[(String, String)],
    now: time::OffsetDateTime,
) -> Option<Duration> {
    let mut best: Option<Duration> = None;
    for (name, value) in headers {
        let name = name.to_ascii_lowercase();
        let reset = if name == "retry-after" {
            parse_retry_after(value)
        } else if name.contains("ratelimit") && name.contains("reset") {
            parse_duration_suffix(value).or_else(|| rfc3339_reset_after(value, now))
        } else {
            None
        };
        let wins_over_current = match best {
            Some(current) => reset.is_some_and(|reset| reset > current),
            None => reset.is_some(),
        };
        if wins_over_current {
            best = reset;
        }
    }
    best
}

/// Converts one RFC 3339 reset timestamp into the remaining wait from `now`.
/// A timestamp that already passed is `Some(ZERO)` (the window is open);
/// anything unparseable is `None` rather than a guess.
fn rfc3339_reset_after(value: &str, now: time::OffsetDateTime) -> Option<Duration> {
    let reset =
        time::OffsetDateTime::parse(value.trim(), &time::format_description::well_known::Rfc3339)
            .ok()?;
    if reset <= now {
        return Some(Duration::ZERO);
    }
    clamp_advised((reset - now).unsigned_abs())
}

/// One Go `time.Duration` unit in nanoseconds. Longest first, so a two-byte
/// unit (`ms`) wins over its one-byte prefix (`m`) and `5ms` is not read as
/// five minutes plus an orphan `s`.
const DURATION_UNITS: [(&str, f64); 7] = [
    ("ns", 1.0),
    ("us", 1e3),
    ("µs", 1e3),
    ("ms", 1e6),
    ("s", 1e9),
    ("m", 6e10),
    ("h", 3.6e12),
];

/// Splits `s` at the first non-digit character into `(digit run, remainder)`.
fn split_digits(s: &str) -> (&str, &str) {
    match s.find(|c: char| !c.is_ascii_digit()) {
        Some(end) => (s.get(..end).unwrap_or(""), s.get(end..).unwrap_or("")),
        None => (s, ""),
    }
}

/// Consumes one `(number)(unit)` pair from the start of `rest`: digits with
/// an optional fractional part (`0.403`), then one of [`DURATION_UNITS`] —
/// the multi-byte `µs` included, matched on `str` prefixes.
fn parse_duration_pair(rest: &str) -> Option<(f64, f64, &str)> {
    let (whole, rest) = split_digits(rest);
    if whole.is_empty() {
        return None;
    }
    let mut number: f64 = whole.parse().ok()?;
    let rest = match rest.strip_prefix('.') {
        Some(after_dot) => {
            let (fraction, rest) = split_digits(after_dot);
            if fraction.is_empty() {
                return None;
            }
            let places = i32::try_from(fraction.len()).ok()?;
            number += fraction.parse::<f64>().ok()? / 10f64.powi(places);
            rest
        }
        None => rest,
    };
    for (unit, multiplier) in DURATION_UNITS {
        if let Some(remainder) = rest.strip_prefix(unit) {
            return Some((number, multiplier, remainder));
        }
    }
    None
}

/// Parses one Go-style `time.Duration` value (`21s`, `1m20s`, `6m0s`, `2ms`,
/// `0.403s`, `1h`) — the shape both Anthropic and OpenAI emit in their
/// rate-limit reset headers. Compound values are consumed left to right as
/// number/unit pairs. Zero parses to `Some(ZERO)` (a window that already
/// passed); a bare number without a unit or any other shape yields `None`.
#[must_use]
pub fn parse_duration_suffix(value: &str) -> Option<Duration> {
    let value = value.trim();
    if value.is_empty() {
        return None;
    }
    let mut total_ns: f64 = 0.0;
    let mut rest = value;
    while !rest.is_empty() {
        let (number, multiplier, remainder) = parse_duration_pair(rest)?;
        total_ns += number * multiplier;
        rest = remainder;
    }
    let secs = total_ns / 1e9;
    if !secs.is_finite() || secs < 0.0 {
        return None;
    }
    Duration::try_from_secs_f64(secs)
        .ok()
        .and_then(clamp_advised)
}

/// The longer of two advised waits; `None` when the upstream gave none.
pub(crate) fn longest_advised(
    first: Option<Duration>,
    second: Option<Duration>,
) -> Option<Duration> {
    match (first, second) {
        (Some(first), Some(second)) => Some(first.max(second)),
        (advised, None) | (None, advised) => advised,
    }
}

/// The wait from `now` to the reset an upstream error body names, held to
/// one hour: `None` when it names none, or one that has passed, is garbled
/// or runs into the excerpt's `...[truncated]` cut.
///
/// The raw excerpt is read first, then its strings decoded from JSON (an
/// encoder that escapes non-ASCII as `\uXXXX` hides the Chinese phrases
/// from the raw read); the first hit wins.
pub(crate) fn quota_reset(body: &str, now: OffsetDateTime) -> Option<Duration> {
    let json = serde_json::from_str::<Value>(body).ok();
    let mut texts = Vec::new();
    if let Some(json) = json.as_ref() {
        push_strings(json, &mut texts);
    }
    let found = structured_reset(json.as_ref(), now)
        .or_else(|| prose_reset(body, now))
        .or_else(|| texts.into_iter().find_map(|text| prose_reset(text, now)));
    // Under a second is no wait: a per-minute throttle that says "try again
    // in 6ms" has not spent its quota.
    found
        .filter(|wait| *wait >= Duration::from_secs(1))
        .and_then(clamp_advised)
}

/// Every string value of `json`, in key order.
fn push_strings<'text>(json: &'text Value, texts: &mut Vec<&'text str>) {
    match json {
        Value::String(text) => texts.push(text),
        Value::Array(items) => items.iter().for_each(|item| push_strings(item, texts)),
        Value::Object(map) => map.values().for_each(|value| push_strings(value, texts)),
        _ => {}
    }
}

/// `error.resets_at` (unix seconds) while it is still ahead, else
/// `error.resets_in_seconds`.
fn structured_reset(json: Option<&Value>, now: OffsetDateTime) -> Option<Duration> {
    let error = json?.get("error")?;
    if let Some(reset) = unix_field(error, "resets_at")
        && reset > now
    {
        return wait_until(reset, now);
    }
    let secs = error
        .get("resets_in_seconds")
        .and_then(Value::as_i64)
        .filter(|secs| *secs > 0)?;
    clamp_advised(Duration::from_secs(
        u64::try_from(secs)
            .ok()?
            .min(MAX_ADVERTISED_RETRY_AFTER_SECS),
    ))
}

fn unix_field(error: &Value, field: &str) -> Option<OffsetDateTime> {
    OffsetDateTime::from_unix_timestamp(error.get(field)?.as_i64()?).ok()
}

/// The reset a piece of text names, in priority order: an epoch beside
/// Claude Code's `limit reached|`, a wall-clock time with its offset, a
/// Zhipu time without one, then a span in words.
fn prose_reset(text: &str, now: OffsetDateTime) -> Option<Duration> {
    epoch_reset(text, now)
        .or_else(|| wall_clock_reset(text, now))
        .or_else(|| zhipu_reset(text, now))
        .or_else(|| relative_reset(text))
}

fn epoch_reset(text: &str, now: OffsetDateTime) -> Option<Duration> {
    after_phrase(text, "limit reached|").find_map(|after| {
        let (secs, rest) = take_digits_exact(after, 10)?;
        whole(
            wait_until(
                OffsetDateTime::from_unix_timestamp(i64::try_from(secs).ok()?).ok()?,
                now,
            )?,
            rest,
        )
    })
}

/// A `YYYY-MM-DD HH:MM[:SS]` time written right after a reset phrase, read
/// in the offset written after it.
fn wall_clock_reset(text: &str, now: OffsetDateTime) -> Option<Duration> {
    ["reset at", "resets at", "将在", "将于"]
        .into_iter()
        .find_map(|phrase| {
            after_phrase(text, phrase).find_map(|after| {
                let (date, time, rest) = take_wall_clock(skip_space(after))?;
                let (offset, rest) = take_offset(skip_space(rest))?;
                whole(
                    wait_until(date.with_time(time).assume_offset(offset), now)?,
                    rest,
                )
            })
        })
}

/// Zhipu's reset time: it is written with no zone and means Beijing's. A
/// zone written after it is not this form.
fn zhipu_reset(text: &str, now: OffsetDateTime) -> Option<Duration> {
    ["your limit will reset at", "您的限额将在"]
        .into_iter()
        .find_map(|phrase| {
            after_phrase(text, phrase).find_map(|after| {
                let (date, time, rest) = take_wall_clock(skip_space(after))?;
                if zone_follows(rest) {
                    return None;
                }
                let beijing = UtcOffset::from_hms(8, 0, 0).unwrap_or(UtcOffset::UTC);
                whole(
                    wait_until(date.with_time(time).assume_offset(beijing), now)?,
                    rest,
                )
            })
        })
}

/// A digit, a colon or a zone right after a wall-clock time.
fn zone_follows(text: &str) -> bool {
    let text = skip_space(text);
    text.starts_with(|c: char| c.is_ascii_digit() || matches!(c, ':' | '+' | '-' | 'Z'))
        || strip_ci(text, "UTC")
            .or_else(|| strip_ci(text, "GMT"))
            .is_some()
}

/// `wait` as the reset the text named, unless what follows it is the
/// excerpt's `...[truncated]` cut or a digit it did not read: the upstream's
/// seconds, minutes or zone may be missing there.
fn whole(wait: Duration, rest: &str) -> Option<Duration> {
    let rest = skip_space(rest);
    (!rest.starts_with(SANITIZE_SUFFIX) && !rest.starts_with(|c: char| c.is_ascii_digit()))
        .then_some(wait)
}

/// A span in words after a phrase that says when to come back, or the
/// Chinese `N秒后` / `N分钟后`.
fn relative_reset(text: &str) -> Option<Duration> {
    [
        "resets in",
        "reset in",
        "resets after",
        "reset after",
        "try again in",
        "retry after",
    ]
    .into_iter()
    .find_map(|phrase| {
        after_phrase(text, phrase)
            .find_map(|after| take_span(skip_space(after)))
            .and_then(|(span, rest)| whole(span, rest))
    })
    .or_else(|| chinese_soon(text))
}

/// Units of a span in words, largest first; each is read at most once.
const SPAN_UNITS: [(u64, &[&str]); 4] = [
    (86_400, &["days", "day", "d"]),
    (3_600, &["hours", "hour", "hrs", "hr", "h"]),
    (60, &["minutes", "minute", "mins", "min", "m"]),
    (1, &["seconds", "second", "secs", "sec", "s"]),
];

/// The span at the start of `text`, in words (`0h 19min`, `23h 59m`,
/// `30 seconds`) or as Go prints it (`3h19m30s`), and what follows it.
fn take_span(text: &str) -> Option<(Duration, &str)> {
    take_word_span(text)
        .or_else(|| take_go_span(text))
        .filter(|(span, _)| !span.is_zero())
}

fn take_word_span(text: &str) -> Option<(Duration, &str)> {
    let mut rest = text;
    let mut secs = 0u64;
    let mut found = false;
    for (unit, names) in SPAN_UNITS {
        let start = if found { skip_space(rest) } else { rest };
        let Some((value, after)) = take_digits(start, 6) else {
            continue;
        };
        let Some(after) = names
            .iter()
            .find_map(|name| strip_ci(skip_space(after), name))
        else {
            continue;
        };
        if after.starts_with(char::is_alphanumeric) {
            continue;
        }
        secs += value * unit;
        rest = after;
        found = true;
    }
    found.then(|| (Duration::from_secs(secs), rest))
}

fn take_go_span(text: &str) -> Option<(Duration, &str)> {
    let end = text
        .bytes()
        .position(|byte| !byte.is_ascii_digit() && !matches!(byte, b'.' | b'h' | b'm' | b's'))
        .unwrap_or(text.len());
    if text
        .get(end..)
        .is_some_and(|rest| rest.starts_with(char::is_alphanumeric))
    {
        return None;
    }
    // A duration ends in its unit; a full stop or a bracket after it is the sentence's.
    let last_unit = text
        .get(..end)?
        .bytes()
        .rposition(|byte| matches!(byte, b'h' | b'm' | b's'))?;
    let span = parse_duration_suffix(text.get(..=last_unit)?)?;
    Some((span, text.get(last_unit + 1..)?))
}

/// `请 1 分钟后重试`, `30秒后再试`: a number of seconds or minutes, then `后`.
fn chinese_soon(text: &str) -> Option<Duration> {
    text.char_indices().find_map(|(at, first)| {
        if !first.is_ascii_digit()
            || text
                .get(..at)
                .is_some_and(|before| before.ends_with(|c: char| c.is_ascii_digit()))
        {
            return None;
        }
        let (value, rest) = take_digits(text.get(at..)?, 6)?;
        let rest = skip_space(rest);
        let (unit, rest) = match rest.strip_prefix("分钟") {
            Some(rest) => (60, rest),
            None => (1, rest.strip_prefix("秒")?),
        };
        let rest = rest.strip_prefix('钟').unwrap_or(rest);
        let rest = rest.strip_prefix('之').unwrap_or(rest);
        let rest = rest.strip_prefix('后')?;
        whole(Duration::from_secs(value * unit), rest)
    })
}

/// The offset written after a wall-clock time: `UTC+8`, `UTC+08:00`,
/// `UTC-5`, the same in round brackets, or Go's `+0800 CST`.
fn take_offset(text: &str) -> Option<(UtcOffset, &str)> {
    if let Some(inner) = text.strip_prefix('(').or_else(|| text.strip_prefix('（')) {
        let (offset, rest) = take_utc_offset(inner)?;
        let rest = rest.strip_prefix(')').or_else(|| rest.strip_prefix('）'))?;
        return Some((offset, rest));
    }
    take_utc_offset(text).or_else(|| take_go_offset(text))
}

/// `UTC`, a sign and its digits: `8`, `08:00`, `0800` or `08`. A digit or a
/// colon after them is a number cut short or longer than an offset, so none
/// is read.
fn take_utc_offset(text: &str) -> Option<(UtcOffset, &str)> {
    let rest = strip_ci(text, "UTC")?;
    let (negative, rest) = signed(rest)?;
    let (digits, rest) = take_digits(rest, 4)?;
    let (hours, minutes, rest) = offset_parts(digits, rest)?;
    if rest.starts_with(|c: char| c.is_ascii_digit() || c == ':') {
        return None;
    }
    Some((utc_offset(negative, hours, minutes)?, rest))
}

/// The hours and minutes in an offset's `digits`: one or two are hours, and
/// the minutes that follow are `:MM` or the last two of three or four.
fn offset_parts(digits: u64, rest: &str) -> Option<(u64, u64, &str)> {
    if digits >= 100 {
        return Some((digits / 100, digits % 100, rest));
    }
    match rest.strip_prefix(':') {
        Some(after) => {
            let (minutes, rest) = take_digits_exact(after, 2)?;
            Some((digits, minutes, rest))
        }
        None => Some((digits, 0, rest)),
    }
}

/// Go's form, `+0800 CST`: four digits, a space and the zone's name, which
/// is not read (CST is more than one zone).
fn take_go_offset(text: &str) -> Option<(UtcOffset, &str)> {
    let (negative, rest) = signed(text)?;
    let (digits, rest) = take_digits_exact(rest, 4)?;
    let rest = rest.strip_prefix(' ')?;
    let zone_len = rest
        .bytes()
        .position(|byte| !byte.is_ascii_uppercase())
        .unwrap_or(rest.len());
    if !(2..=5).contains(&zone_len) {
        return None;
    }
    Some((
        utc_offset(negative, digits / 100, digits % 100)?,
        rest.get(zone_len..)?,
    ))
}

fn signed(text: &str) -> Option<(bool, &str)> {
    match text.strip_prefix('+') {
        Some(rest) => Some((false, rest)),
        None => Some((true, text.strip_prefix('-')?)),
    }
}

/// `hours` and `minutes` west (`negative`) or east of UTC. Real zones run
/// to ±14:59; `time` alone would take 25.
fn utc_offset(negative: bool, hours: u64, minutes: u64) -> Option<UtcOffset> {
    if hours > 14 || minutes > 59 {
        return None;
    }
    let (hours, minutes) = (i8::try_from(hours).ok()?, i8::try_from(minutes).ok()?);
    let (hours, minutes) = if negative {
        (-hours, -minutes)
    } else {
        (hours, minutes)
    };
    UtcOffset::from_hms(hours, minutes, 0).ok()
}

/// `YYYY-MM-DD HH:MM[:SS]` at the start of `text`, and what follows it.
fn take_wall_clock(text: &str) -> Option<(Date, Time, &str)> {
    let (year, rest) = take_digits_exact(text, 4)?;
    let rest = rest.strip_prefix('-')?;
    let (month, rest) = take_digits(rest, 2)?;
    let rest = rest.strip_prefix('-')?;
    let (day, rest) = take_digits(rest, 2)?;
    let rest = rest.strip_prefix(' ')?;
    let (hour, rest) = take_digits(rest, 2)?;
    let rest = rest.strip_prefix(':')?;
    let (minute, mut rest) = take_digits_exact(rest, 2)?;
    let second = match rest.strip_prefix(':') {
        Some(after) => {
            let (second, tail) = take_digits_exact(after, 2)?;
            rest = tail;
            second
        }
        None => 0,
    };
    let date = Date::from_calendar_date(
        i32::try_from(year).ok()?,
        Month::try_from(u8::try_from(month).ok()?).ok()?,
        u8::try_from(day).ok()?,
    )
    .ok()?;
    let time = Time::from_hms(
        u8::try_from(hour).ok()?,
        u8::try_from(minute).ok()?,
        u8::try_from(second).ok()?,
    )
    .ok()?;
    Some((date, time, rest))
}

/// The wait from `now` to `instant` while it is still ahead, held to one
/// hour.
fn wait_until(instant: OffsetDateTime, now: OffsetDateTime) -> Option<Duration> {
    (instant > now)
        .then(|| (instant - now).unsigned_abs())
        .and_then(clamp_advised)
}

/// The run of one to `max` ASCII digits at the start of `text`, and what
/// follows it.
fn take_digits(text: &str, max: usize) -> Option<(u64, &str)> {
    let end = text
        .bytes()
        .position(|byte| !byte.is_ascii_digit())
        .unwrap_or(text.len());
    if end == 0 || end > max {
        return None;
    }
    let value = text.get(..end)?.parse().ok()?;
    Some((value, text.get(end..)?))
}

fn take_digits_exact(text: &str, count: usize) -> Option<(u64, &str)> {
    let (value, rest) = take_digits(text, count)?;
    (text.len() - rest.len() == count).then_some((value, rest))
}

/// One space or tab, when `text` starts with one: more than that between a
/// phrase and its time means the time is not the phrase's.
fn skip_space(text: &str) -> &str {
    text.strip_prefix(' ')
        .or_else(|| text.strip_prefix('\t'))
        .unwrap_or(text)
}

/// `text` without its leading `tag`, ASCII letter case ignored.
fn strip_ci<'text>(text: &'text str, tag: &str) -> Option<&'text str> {
    text.get(..tag.len())
        .filter(|head| head.eq_ignore_ascii_case(tag))?;
    text.get(tag.len()..)
}

/// Where `needle` next occurs in `text` from byte `from`, ASCII letter case
/// ignored.
fn find_ci(text: &str, needle: &str, from: usize) -> Option<usize> {
    let tail = text.get(from..)?;
    tail.as_bytes()
        .windows(needle.len())
        .position(|window| window.eq_ignore_ascii_case(needle.as_bytes()))
        .map(|at| from + at)
}

/// What follows each occurrence of `phrase` that starts a word, in order.
fn after_phrase<'text, 'phrase>(
    text: &'text str,
    phrase: &'phrase str,
) -> impl Iterator<Item = &'text str> + use<'text, 'phrase> {
    let mut from = 0;
    std::iter::from_fn(move || {
        loop {
            let at = find_ci(text, phrase, from)?;
            from = at + phrase.len();
            let inside_word = phrase.starts_with(|c: char| c.is_ascii_alphanumeric())
                && text
                    .get(..at)
                    .is_some_and(|before| before.ends_with(|c: char| c.is_ascii_alphanumeric()));
            if !inside_word {
                return text.get(from..);
            }
        }
    })
}

/// Computes the wait to apply before the next attempt: the upstream-advised
/// wait when present, else the configured backoff, clamped to the ladder's
/// remaining time.
#[must_use]
pub fn next_wait(
    advised: Option<Duration>,
    backoff: Duration,
    remaining: Option<Duration>,
) -> Duration {
    let base = advised.filter(|wait| !wait.is_zero()).unwrap_or(backoff);
    match remaining {
        Some(remaining) => base.min(remaining),
        None => base,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::AuthOwner;

    fn upstream(status: u16) -> EngineError {
        EngineError::Upstream {
            status,
            body: String::new(),
            auth_owner: AuthOwner::Operator,
            retry_after: None,
            quota_reset: None,
        }
    }

    #[test]
    fn rate_limits_timeouts_and_5xx_are_transient() {
        let cases: &[EngineError] = &[
            upstream(429),
            upstream(500),
            upstream(503),
            upstream(529),
            EngineError::UpstreamTimeout("first byte".to_owned()),
            EngineError::ProviderDecode("garbage frame".to_owned()),
        ];
        for error in cases {
            assert!(
                matches!(classify(error), ErrorClass::Transient { .. }),
                "{error:?} must be transient"
            );
        }
    }

    #[test]
    fn transient_classification_carries_the_advertised_wait() {
        let error = EngineError::Upstream {
            status: 429,
            body: String::new(),
            auth_owner: AuthOwner::Operator,
            retry_after: Some(Duration::from_secs(17)),
            quota_reset: None,
        };
        assert_eq!(
            classify(&error),
            ErrorClass::Transient {
                retry_after: Some(Duration::from_secs(17))
            }
        );
    }

    #[test]
    fn client_faults_and_auth_are_terminal() {
        let cases: &[EngineError] = &[
            upstream(400),
            upstream(401),
            upstream(404),
            upstream(413),
            upstream(422),
            EngineError::InvalidRequest("nope".to_owned()),
            EngineError::ModelNotAllowed("m".to_owned()),
        ];
        for error in cases {
            assert!(
                matches!(classify(error), ErrorClass::Terminal),
                "{error:?} must be terminal"
            );
        }
    }

    #[test]
    fn retry_after_seconds_and_dates_parse() {
        assert_eq!(parse_retry_after("30"), Some(Duration::from_secs(30)));
        assert_eq!(parse_retry_after(" 7 "), Some(Duration::from_secs(7)));
        // An HTTP date in the past means "now".
        assert_eq!(
            parse_retry_after("Mon, 01 Jan 1990 00:00:00 GMT"),
            Some(Duration::ZERO)
        );
        // A date an hour ahead parses to roughly an hour.
        let future = time::OffsetDateTime::now_utc() + time::Duration::hours(1);
        let formatted = future
            .format(&time::format_description::well_known::Rfc2822)
            .unwrap_or_default();
        let parsed = parse_retry_after(&formatted).unwrap_or(Duration::ZERO);
        assert!(
            parsed >= Duration::from_secs(59 * 60) && parsed <= Duration::from_secs(61 * 60),
            "one hour ahead parsed to {parsed:?}"
        );
        assert_eq!(parse_retry_after("soon"), None);
        // Absurd advertised waits are clamped.
        assert_eq!(
            parse_retry_after("999999"),
            Some(Duration::from_secs(MAX_ADVERTISED_RETRY_AFTER_SECS))
        );
    }

    #[test]
    fn duration_suffixes_parse_across_dialects() {
        assert_eq!(parse_duration_suffix("21s"), Some(Duration::from_secs(21)));
        assert_eq!(
            parse_duration_suffix("1m20s"),
            Some(Duration::from_secs(80))
        );
        assert_eq!(
            parse_duration_suffix("6m0s"),
            Some(Duration::from_secs(360))
        );
        assert_eq!(parse_duration_suffix("2ms"), Some(Duration::from_millis(2)));
        assert_eq!(parse_duration_suffix("1h"), Some(Duration::from_secs(3600)));
        assert_eq!(
            parse_duration_suffix("1ms2µs"),
            Some(Duration::from_micros(1002)),
            "a compound value continues past the multi-byte µs unit"
        );
        let frac = parse_duration_suffix("0.403s").unwrap_or(Duration::ZERO);
        assert!(
            (frac.as_millis() as i64 - 403).abs() <= 1,
            "0.403s parsed to {frac:?}"
        );
        assert_eq!(parse_duration_suffix(""), None);
        assert_eq!(parse_duration_suffix("soon"), None);
        assert_eq!(
            parse_duration_suffix("10"),
            None,
            "bare numbers are ambiguous"
        );
    }

    #[test]
    fn rate_limit_reset_takes_the_longest_advertised_window() {
        let headers = vec![
            ("retry-after".to_owned(), "2".to_owned()),
            ("x-ratelimit-reset-requests".to_owned(), "6m0s".to_owned()),
            ("x-ratelimit-requests-reset".to_owned(), "1s".to_owned()),
            ("content-type".to_owned(), "application/json".to_owned()),
        ];
        assert_eq!(rate_limit_reset(&headers), Some(Duration::from_secs(360)));
    }

    fn test_now() -> time::OffsetDateTime {
        time::OffsetDateTime::from_unix_timestamp(1_760_000_000).unwrap()
    }

    fn rfc3339_reset_in(now: time::OffsetDateTime, seconds: i64) -> String {
        (now + time::Duration::seconds(seconds))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap_or_default()
    }

    #[test]
    fn an_rfc3339_reset_header_becomes_the_remaining_duration() {
        let now = test_now();
        let headers = vec![(
            "anthropic-ratelimit-requests-reset".to_owned(),
            rfc3339_reset_in(now, 90),
        )];
        let reset = rate_limit_reset_at(&headers, now).unwrap_or_default();
        assert!(
            reset >= Duration::from_secs(89) && reset <= Duration::from_secs(91),
            "a reset 90s ahead parsed to {reset:?}"
        );
    }

    #[test]
    fn a_past_rfc3339_reset_is_zero() {
        let now = test_now();
        let headers = vec![(
            "anthropic-ratelimit-tokens-reset".to_owned(),
            rfc3339_reset_in(now, -60),
        )];
        assert_eq!(rate_limit_reset_at(&headers, now), Some(Duration::ZERO));
    }

    #[test]
    fn unrelated_headers_never_extend_a_cooldown() {
        let headers = vec![
            ("x-trace-id".to_owned(), "5s".to_owned()),
            ("x-ratelimit-remaining".to_owned(), "5s".to_owned()),
            ("content-type".to_owned(), "application/json".to_owned()),
        ];
        assert_eq!(rate_limit_reset_at(&headers, test_now()), None);
    }

    #[test]
    fn the_longest_ratelimit_reset_still_wins() {
        let now = test_now();
        let headers = vec![
            (
                "anthropic-ratelimit-requests-reset".to_owned(),
                rfc3339_reset_in(now, 120),
            ),
            ("x-ratelimit-reset-tokens".to_owned(), "1m20s".to_owned()),
        ];
        assert_eq!(
            rate_limit_reset_at(&headers, now),
            Some(Duration::from_secs(120))
        );
    }

    #[test]
    fn next_wait_prefers_advice_and_honours_the_deadline() {
        assert_eq!(
            next_wait(
                Some(Duration::from_secs(9)),
                Duration::from_millis(100),
                None
            ),
            Duration::from_secs(9)
        );
        assert_eq!(
            next_wait(None, Duration::from_millis(100), None),
            Duration::from_millis(100)
        );
        assert_eq!(
            next_wait(
                Some(Duration::from_secs(9)),
                Duration::from_millis(100),
                Some(Duration::from_secs(2))
            ),
            Duration::from_secs(2),
            "the ladder never waits past its own deadline"
        );
    }

    fn at(rfc3339: &str) -> time::OffsetDateTime {
        time::OffsetDateTime::parse(rfc3339, &time::format_description::well_known::Rfc3339)
            .expect("a fixed instant")
    }

    fn secs(secs: u64) -> Duration {
        Duration::from_secs(secs)
    }

    /// `message` as a vendor's JSON error whose encoder writes non-ASCII as
    /// `\uXXXX`, the way Python's `json.dumps` does by default.
    fn escaped(message: &str) -> String {
        let mut body = r#"{"error":{"code":"6004","message":""#.to_owned();
        for c in message.chars() {
            match c {
                '"' => body.push_str(r#"\""#),
                '\\' => body.push_str(r#"\\"#),
                _ if c.is_ascii() => body.push(c),
                _ => body.push_str(&format!("\\u{:04x}", u32::from(c))),
            }
        }
        body.push_str(r#""}}"#);
        body
    }

    /// Two vendors' real 429 bodies, as their users quoted them: WorkBuddy's
    /// in each of its builds, and Volcengine Ark's monthly one.
    const WORKBUDDY_ZH: &str = "WorkBuddy：您的使用量已超出频率限制，将在 2026-10-11 20:16:02 UTC+8重置，您也可以切换其他模型继续使用。";
    const WORKBUDDY_EN: &str = "WorkBuddy AI: usage exceeds frequency limit, but don't worry, your usage will reset at 2026-10-11 12:37:53 UTC+8, alternatively, you can switch to the other models to continue using it.";
    const ARK: &str = r#"{"error":{"code":"AccountQuotaExceeded","type":"TooManyRequests","message":"You have exceeded the monthly usage quota. It will reset at 2026-10-25 23:59:59 +0800 CST."}}"#;

    fn json(message: &str) -> String {
        format!(r#"{{"error":{{"code":"6004","message":"{message}"}}}}"#)
    }

    fn quota_cases() -> Vec<(&'static str, String, time::OffsetDateTime, Option<Duration>)> {
        let zh_now = at("2026-10-11T20:06:00+08:00");
        let en_now = at("2026-10-11T12:27:52+08:00");
        let unix_now = time::OffsetDateTime::from_unix_timestamp(1_790_000_000).expect("unix");
        let bracketed = "WorkBuddy: 您的使用量已超出频率限制，将在 2026-11-06 17:13:04 (UTC+8) 重置，您也可以切换其他模型继续使用。";
        vec![
            ("WorkBuddy zh", json(WORKBUDDY_ZH), zh_now, Some(secs(602))),
            ("WorkBuddy en", json(WORKBUDDY_EN), en_now, Some(secs(601))),
            ("zh, non-ASCII escaped", escaped(WORKBUDDY_ZH), zh_now, Some(secs(602))),
            ("en, UTC+0", json(&WORKBUDDY_EN.replace("12:37:53 UTC+8", "04:37:53 UTC+0")), en_now, Some(secs(601))),
            ("en, UTC+08:00", json(&WORKBUDDY_EN.replace("UTC+8", "UTC+08:00")), en_now, Some(secs(601))),
            ("en, UTC+0800", json(&WORKBUDDY_EN.replace("UTC+8", "UTC+0800")), en_now, Some(secs(601))),
            ("en, UTC-5", json(&WORKBUDDY_EN.replace("2026-10-11 12:37:53 UTC+8", "2026-10-10 23:37:53 UTC-5")), en_now, Some(secs(601))),
            ("en, (UTC+8)", json(&WORKBUDDY_EN.replace("UTC+8,", "(UTC+8),")), en_now, Some(secs(601))),
            ("zh, (UTC+8)", json(bracketed), at("2026-11-06T17:03:03+08:00"), Some(secs(601))),
            ("zh, （UTC+8）", json(&bracketed.replace("(UTC+8)", "（UTC+8）")), at("2026-11-06T17:03:03+08:00"), Some(secs(601))),
            ("zh, (UTC+8), non-ASCII escaped", escaped(bracketed), at("2026-11-06T17:03:03+08:00"), Some(secs(601))),
            ("Ark, three days off, held to the hour", ARK.to_owned(), at("2026-10-22T16:52:00+08:00"), Some(secs(3_600))),
            ("Ark, read to the second", ARK.to_owned(), at("2026-10-25T23:00:00+08:00"), Some(secs(3_599))),
            ("Zhipu en, no zone, to the minute", r#"{"error":{"code":"1308","message":"Usage limit reached for 5 hour. Your limit will reset at 2026-10-15 20:12"}}"#.to_owned(), at("2026-10-15T20:07:00+08:00"), Some(secs(300))),
            ("Zhipu en, no zone", r#"{"error":{"code":"1308","message":"Usage limit reached for 5 hour. Your limit will reset at 2026-09-22 01:18:11"}}"#.to_owned(), at("2026-09-21T17:17:32Z"), Some(secs(39))),
            ("Zhipu zh, no zone", r#"{"error":{"code":"1308","message":"已达到 5 小时的使用上限。您的限额将在 2026-10-15 20:12:13 重置"}}"#.to_owned(), at("2026-10-15T20:11:34+08:00"), Some(secs(39))),
            ("Zhipu zh, no zone, non-ASCII escaped", escaped("已达到 5 小时的使用上限。您的限额将在 2026-10-15 20:12:13 重置"), at("2026-10-15T20:11:34+08:00"), Some(secs(39))),
            ("Zhipu monthly", r#"{"error":{"code":"1310","message":"Weekly/Monthly Limit Exhausted. Your limit will reset at 2026-10-10 21:00:06"}}"#.to_owned(), at("2026-10-10T20:59:06+08:00"), Some(secs(60))),
            ("Factory resets in", r#"{"error":{"message":"You've reached your weekly standard usage limit (resets in 0h 19min)"}}"#.to_owned(), unix_now, Some(secs(1_140))),
            ("Antigravity reset after, held to the hour", r#"{"error":{"code":429,"message":"You have exhausted your capacity on this model. Your quota will reset after 3h19m30s.","status":"RESOURCE_EXHAUSTED"}}"#.to_owned(), unix_now, Some(secs(3_600))),
            ("reset after, read to the second", r#"{"error":{"message":"Your quota will reset after 19m30s."}}"#.to_owned(), unix_now, Some(secs(1_170))),
            ("agy Resets in, held to the hour", "Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 1h18m40s.".to_owned(), unix_now, Some(secs(3_600))),
            ("Cline try again in", r#"{"error":{"message":"Daily free limit reached on model deepseek/deepseek-v4-flash. Try again in 23h 59m"}}"#.to_owned(), unix_now, Some(secs(3_600))),
            ("ChatGPT resets_at ahead", r#"{"error":{"type":"usage_limit_reached","message":"The usage limit has been reached","plan_type":"plus","resets_at":1790000090,"resets_in_seconds":7200}}"#.to_owned(), unix_now, Some(secs(90))),
            ("ChatGPT resets_at passed, resets_in_seconds read", r#"{"error":{"type":"usage_limit_reached","message":"The usage limit has been reached","plan_type":"plus","resets_at":1789999940,"resets_in_seconds":90}}"#.to_owned(), unix_now, Some(secs(90))),
            ("ChatGPT resets_in_seconds", r#"{"error":{"type":"rate_limit_exceeded","message":"Rate limit exceeded, slow down","resets_in_seconds":90}}"#.to_owned(), unix_now, Some(secs(90))),
            ("Claude Code epoch", r#"{"type":"error","error":{"type":"rate_limit_error","message":"Claude AI usage limit reached|1790000090"}}"#.to_owned(), unix_now, Some(secs(90))),
            ("the error object's fields beat its message", r#"{"type":"error","error":{"type":"rate_limit_error","message":"Claude AI usage limit reached|1790000090","resets_in_seconds":5}}"#.to_owned(), unix_now, Some(secs(5))),
            ("Chinese minutes", r#"{"error":{"message":"用量超出频率限制，请 1 分钟后重试"}}"#.to_owned(), unix_now, Some(secs(60))),
            ("Chinese seconds", r#"{"error":{"message":"额度已用完，30秒后再试"}}"#.to_owned(), unix_now, Some(secs(30))),
            ("seconds in words", "Too many requests, try again in 30 seconds.".to_owned(), unix_now, Some(secs(30))),
            ("retry after", "Rate limit exceeded, retry after 20s.".to_owned(), unix_now, Some(secs(20))),
            ("uppercase phrase", "YOUR USAGE WILL RESET AT 2026-10-11 12:37:53 UTC+8".to_owned(), en_now, Some(secs(601))),
        ]
    }

    #[test]
    fn quota_reset_reads_the_reset_an_error_body_names() {
        for (name, body, now, want) in quota_cases() {
            assert_eq!(quota_reset(&body, now), want, "{name}: {body}");
        }
    }

    #[test]
    fn quota_reset_is_held_to_the_advertised_hour() {
        for (name, body, now, _) in quota_cases() {
            let wait = quota_reset(&body, now).expect("a positive case");
            assert!(wait <= secs(3_600), "{name}: {wait:?} is past the hour cap");
        }
    }

    #[test]
    fn quota_reset_ignores_what_is_not_a_reset() {
        let zh_now = at("2026-10-11T20:06:00+08:00");
        let en_now = at("2026-10-11T12:27:52+08:00");
        let unix_now = time::OffsetDateTime::from_unix_timestamp(1_790_000_000).expect("unix");
        let ark_message =
            "You have exceeded the monthly usage quota. It will reset at 2026-10-25 23:59:59";
        let cases: Vec<(&str, String, time::OffsetDateTime)> = vec![
            ("empty body", String::new(), zh_now),
            ("cut in the time", r#"{"error":{"code":"6004","message":"WorkBuddy：您的使用量已超出频率限制，将在 2026-10-11 20:16:...[truncated]"#.to_owned(), zh_now),
            ("cut before the offset", r#"{"error":{"code":"6004","message":"WorkBuddy：您的使用量已超出频率限制，将在 2026-10-11 20:16:02...[truncated]"#.to_owned(), zh_now),
            ("cut after UTC", r#"{"error":{"code":"6004","message":"WorkBuddy：您的使用量已超出频率限制，将在 2026-10-11 20:16:02 UTC...[truncated]"#.to_owned(), zh_now),
            ("cut after the sign", r#"{"error":{"code":"6004","message":"WorkBuddy：您的使用量已超出频率限制，将在 2026-10-11 20:16:02 UTC+...[truncated]"#.to_owned(), zh_now),
            ("cut in the offset's minutes", r#"{"error":{"code":"6004","message":"WorkBuddy：您的使用量已超出频率限制，将在 2026-10-11 20:16:02 UTC+08:...[truncated]"#.to_owned(), zh_now),
            ("cut in the offset's colon", r#"{"error":{"code":"6004","message":"WorkBuddy：您的使用量已超出频率限制，将在 2026-10-11 20:16:02 UTC+8:...[truncated]"#.to_owned(), zh_now),
            ("cut inside the brackets", r#"{"error":{"code":"6004","message":"WorkBuddy: 您的使用量已超出频率限制，将在 2026-11-06 17:13:04 (UTC+8...[truncated]"#.to_owned(), zh_now),
            ("cut in Ark's offset", format!(r#"{{"error":{{"message":"{ark_message} +08...[truncated]"}}"#), zh_now),
            ("cut after Ark's offset", format!(r#"{{"error":{{"message":"{ark_message} +0800...[truncated]"}}"#), zh_now),
            ("Ark's zone cut to one letter", format!(r#"{{"error":{{"message":"{ark_message} +0800 C...[truncated]"}}"#), zh_now),
            ("Ark without its zone", format!(r#"{{"error":{{"message":"{ark_message} +0800."}}"#), zh_now),
            ("Ark without the space before its zone", format!(r#"{{"error":{{"message":"{ark_message} +0800CST."}}"#), zh_now),
            ("month 13", json(&WORKBUDDY_ZH.replace("2026-10-11", "2026-13-11")), zh_now),
            ("day 45", json(&WORKBUDDY_EN.replace("2026-10-11", "2026-10-45")), en_now),
            ("30 February", json(&WORKBUDDY_EN.replace("2026-10-11", "2026-02-30")), en_now),
            ("hour 25", json(&WORKBUDDY_ZH.replace("20:16:02", "25:16:02")), zh_now),
            ("minute 61", json(&WORKBUDDY_ZH.replace("20:16:02", "20:61:02")), zh_now),
            ("second 61", json(&WORKBUDDY_ZH.replace("20:16:02", "20:16:61")), zh_now),
            ("a minute written with one digit", json(&WORKBUDDY_ZH.replace("20:16:02", "20:1:02")), at("2026-10-11T19:00:00+08:00")),
            ("offset hours 15", json(&WORKBUDDY_EN.replace("UTC+8", "UTC+15")), at("2026-10-10T18:00:00Z")),
            ("offset hours -15", json(&WORKBUDDY_EN.replace("UTC+8", "UTC-15")), at("2026-10-10T18:00:00Z")),
            ("offset hours 99", json(&WORKBUDDY_EN.replace("UTC+8", "UTC+99")), at("2026-10-10T18:00:00Z")),
            ("offset minutes 99", json(&WORKBUDDY_EN.replace("UTC+8", "UTC+8:99")), at("2026-10-11T04:00:00Z")),
            ("offset minutes longer than two digits", json(&WORKBUDDY_EN.replace("UTC+8", "UTC+8:123")), at("2026-10-11T04:00:00Z")),
            ("an offset of five digits", json(&WORKBUDDY_EN.replace("UTC+8", "UTC+08123")), at("2026-10-11T04:00:00Z")),
            ("an offset with seconds after it", json(&WORKBUDDY_EN.replace("UTC+8", "UTC+08:00:30")), at("2026-10-11T04:00:00Z")),
            ("Ark offset +9900", ARK.replace("+0800", "+9900"), zh_now),
            ("no offset", json(&WORKBUDDY_ZH.replace(" UTC+8", "")), zh_now),
            ("Zhipu's zone it does not write is not guessed for others", "Your usage will reset at 2026-10-11 20:16:02".to_owned(), zh_now),
            ("a zone Zhipu's form leaves unread", "Usage limit reached for 5 hour. Your limit will reset at 2026-10-11 20:16:02 UTC+99".to_owned(), zh_now),
            ("passed", json(WORKBUDDY_ZH), at("2026-10-11T20:30:00+08:00")),
            ("another vendor's date in passing", "This model will be deprecated on 2026-10-12 00:00:00 UTC+8, please switch to the other models.".to_owned(), en_now),
            ("retry after a date", "Too many requests, retry after 2026-10-11 12:37:53 UTC+8.".to_owned(), en_now),
            ("retry after a date, Ark's form", "Too many requests, retry after 2026-10-11 12:37:53 +0800 CST.".to_owned(), en_now),
            ("words between the phrase and the time", "Your usage will reset at some point after 2026-10-11 12:37:53 UTC+8.".to_owned(), en_now),
            ("two spaces after the phrase", "Your usage will reset at  2026-10-11 12:37:53 UTC+8.".to_owned(), en_now),
            ("the phrase inside a word", "Your usage will preset at 2026-10-11 12:37:53 UTC+8.".to_owned(), en_now),
            ("spent words with no time", r#"{"error":{"type":"usage_limit_reached","message":"You've hit your usage limit. Upgrade to Pro, or try again at 9:34 PM.","plan_type":"plus"}}"#.to_owned(), unix_now),
            ("plain rate limit", r#"{"error":{"message":"Rate limit reached for requests","type":"rate_limit_error"}}"#.to_owned(), unix_now),
            ("no match", "slow down".to_owned(), unix_now),
            ("resets_at passed", r#"{"error":{"resets_at":1789999940}}"#.to_owned(), unix_now),
            ("resets_in_seconds zero", r#"{"error":{"resets_in_seconds":0}}"#.to_owned(), unix_now),
            ("resets_in_seconds negative", r#"{"error":{"resets_in_seconds":-5}}"#.to_owned(), unix_now),
            ("resets_at not a number", r#"{"error":{"resets_at":"soon"}}"#.to_owned(), unix_now),
            ("a span of nothing", "Your quota resets in 0h 0min.".to_owned(), unix_now),
            ("under a second", "Rate limit reached for gpt-6.1-sol. Please try again in 6ms.".to_owned(), unix_now),
            ("a number with no unit", "Your quota resets in 19.".to_owned(), unix_now),
            ("a number whose next word is not a unit", "Too many requests, try again in 5 models.".to_owned(), unix_now),
            ("an epoch that is not ten digits", r#"{"error":{"message":"Claude AI usage limit reached|179000009"}}"#.to_owned(), unix_now),
            ("an epoch with eleven digits", r#"{"error":{"message":"Claude AI usage limit reached|17900000900"}}"#.to_owned(), unix_now),
            ("an epoch that passed", r#"{"error":{"message":"Claude AI usage limit reached|1790000000"}}"#.to_owned(), unix_now),
        ];
        for (name, body, now) in cases {
            assert_eq!(quota_reset(&body, now), None, "{name}: {body}");
        }
    }

    /// A reset that ends at the excerpt's `...[truncated]` cut: the seconds,
    /// the minutes or the zone the upstream wrote after it are missing, so
    /// each clock is set where reading it whole would give a wait.
    #[test]
    fn quota_reset_does_not_read_a_reset_that_runs_into_the_cut() {
        let zh_now = at("2026-10-11T20:06:00+08:00");
        let zhipu_now = at("2026-10-15T20:11:34+08:00");
        let unix_now = time::OffsetDateTime::from_unix_timestamp(1_790_000_000).expect("unix");
        let ark_message =
            "You have exceeded the monthly usage quota. It will reset at 2026-10-25 23:59:59";
        let cases: Vec<(&str, String, time::OffsetDateTime)> = vec![
            ("a time and its offset ending at the cut", r#"{"error":{"code":"6004","message":"WorkBuddy：您的使用量已超出频率限制，将在 2026-10-11 20:16:02 UTC+8...[truncated]"#.to_owned(), zh_now),
            ("Ark's form ending at the cut", format!(r#"{{"error":{{"message":"{ark_message} +0800 CST...[truncated]"}}"#), at("2026-10-25T23:00:00+08:00")),
            ("Zhipu's time cut after its minutes", r#"{"error":{"code":"1308","message":"已达到 5 小时的使用上限。您的限额将在 2026-10-15 20:12...[truncated]"#.to_owned(), zhipu_now),
            ("Zhipu's English time cut after its minutes", "Usage limit reached for 5 hour. Your limit will reset at 2026-10-15 20:12...[truncated]".to_owned(), zhipu_now),
            ("Zhipu's whole time ending at the cut", r#"{"error":{"code":"1308","message":"已达到 5 小时的使用上限。您的限额将在 2026-10-15 20:12:13...[truncated]"#.to_owned(), zhipu_now),
            ("an epoch ending at the cut", "Claude AI usage limit reached|1790000090...[truncated]".to_owned(), unix_now),
            ("a Go span cut inside its seconds", "Your quota will reset after 3h19m3...[truncated]".to_owned(), unix_now),
            ("a Go span ending at the cut", "Your quota will reset after 19m30s...[truncated]".to_owned(), unix_now),
            ("a span in words cut inside its minutes", "resets in 2h 3...[truncated]".to_owned(), unix_now),
            ("a span in words ending at the cut", "resets in 0h 19min...[truncated]".to_owned(), unix_now),
            ("Chinese cut before its 后", "请 30秒...[truncated]".to_owned(), unix_now),
            ("Chinese ending at the cut", "请 1 分钟后...[truncated]".to_owned(), unix_now),
        ];
        for (name, body, now) in cases {
            assert_eq!(quota_reset(&body, now), None, "{name}: {body}");
        }
    }

    #[test]
    fn classification_takes_the_longer_of_a_header_advice_and_a_body_reset() {
        let upstream = |retry_after, quota_reset| EngineError::Upstream {
            status: 429,
            body: String::new(),
            auth_owner: AuthOwner::Operator,
            retry_after,
            quota_reset,
        };
        assert_eq!(
            classify(&upstream(Some(secs(20)), Some(secs(90)))),
            ErrorClass::Transient {
                retry_after: Some(secs(90))
            }
        );
        assert_eq!(
            classify(&upstream(Some(secs(120)), Some(secs(30)))),
            ErrorClass::Transient {
                retry_after: Some(secs(120))
            }
        );
    }
}
