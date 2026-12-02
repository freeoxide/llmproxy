//! The engine's error type: transport- and HTTP-free, mapped by the server
//! crate into client-facing status codes and bodies.

use std::time::Duration;

use llm_proxy_adapters::ProviderError;
use llm_proxy_core::ProviderRouteResolutionError;

use time::OffsetDateTime;

use crate::classification::{longest_advised, quota_reset, rate_limit_reset};
use crate::error_policy::{policy_for, should_retry as policy_should_retry};

/// Who owns the credential an upstream auth failure implicates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthOwner {
    /// The client's token (passthrough auth): the client can fix it.
    Client,
    /// The operator's configured upstream key: only the operator can fix it.
    Operator,
}

/// Failures produced while running a request through the engine. Statuses
/// are plain `u16`s; the HTTP layer decides how to render them.
#[derive(Debug, Clone, thiserror::Error)]
#[non_exhaustive]
pub enum EngineError {
    /// The provider name in the URL is malformed.
    #[error("{0}")]
    InvalidProviderName(String),
    /// No provider is configured under this name.
    #[error("unknown provider \"{0}\"")]
    UnknownProvider(String),
    /// The provider does not serve this endpoint family.
    #[error("{0}")]
    UnsupportedRoute(String),
    /// Catalog enforcement rejected the resolved model.
    #[error("model \"{0}\" is not allowed for this provider")]
    ModelNotAllowed(String),
    /// Passthrough auth requires a client credential and none arrived.
    #[error("unauthorized")]
    Unauthorized,
    /// A rate window (RPM, TPM or RPD) refused the request: 429 with the
    /// window reset, when known (plan 05 step 5).
    #[error("rate limit exceeded: {message}")]
    RateLimited {
        /// Which window refused, in the admission step's words.
        message: String,
        /// The window reset, when the admission step knows it.
        retry_after: Option<std::time::Duration>,
    },
    /// The caller's spend budget refused the request: 402 (plan 05 step 4).
    /// Also covers the "cost cannot be estimated and the key's policy
    /// rejects unestimatable requests" refusal.
    #[error("budget exhausted: {message}")]
    BudgetExhausted {
        /// Which budget refused, in the admission step's words.
        message: String,
        /// The budget window reset, when the admission step knows it.
        retry_after: Option<std::time::Duration>,
    },
    /// A concurrency cap is saturated (plan 05 step 7): 503, never 429 —
    /// capacity shedding misread as rate limiting arms hour-long client
    /// backoff ladders.
    #[error("at capacity: {message}")]
    Overloaded {
        /// Which cap saturated, in the admission step's words.
        message: String,
        /// A short wait after which a slot may be free.
        retry_after: Option<std::time::Duration>,
    },
    /// The caller's key may not reach this provider or model (plan 05 step
    /// 3, backlog 18): 403.
    #[error("{0}")]
    Forbidden(String),
    /// Another request from this caller holds the same `Idempotency-Key`
    /// and is still in flight (plan 06 step 3, backlog 24): 409 only while
    /// it runs. A retry after it completes replays the stored response.
    #[error("a request with this Idempotency-Key is already in flight")]
    IdempotencyInFlight,
    /// The client request is not representable (bad body or cross-format
    /// field rejection naming the fields).
    #[error("{0}")]
    InvalidRequest(String),
    /// The upstream response could not be decoded.
    #[error("{0}")]
    ProviderDecode(String),
    /// The upstream returned an error status. `body` is already sanitized.
    #[error("upstream error {status}")]
    Upstream {
        /// Upstream HTTP status.
        status: u16,
        /// Sanitized upstream body excerpt.
        body: String,
        /// Whose credential an auth failure implicates.
        auth_owner: AuthOwner,
        /// The upstream-advised wait parsed from `Retry-After` or a
        /// rate-limit reset header, when the error response carried one.
        retry_after: Option<Duration>,
        /// The reset of a spent quota or balance, when a 429's body named
        /// one: the member has nothing to serve until then.
        quota_reset: Option<Duration>,
    },
    /// The upstream timed out.
    #[error("upstream request timed out: {0}")]
    UpstreamTimeout(String),
    /// The retry/failover ladder ran out of attempts (plan 04 step 12,
    /// backlog 38): the proxy already tried, so the client must not stack
    /// its own retry loop on top. Status and message delegate to the last
    /// underlying error.
    #[error("retries exhausted after {attempts} attempts: {last}")]
    RetryExhausted {
        /// Attempts the ladder made, including the failed last one.
        attempts: u32,
        /// The error the final attempt produced.
        last: Box<EngineError>,
        /// The wait after which another request might succeed: the
        /// upstream-advised or cooldown-derived reset, when known.
        retry_after: Option<Duration>,
    },
    /// The route's affinity policy refused a failover (plan 04 step 10,
    /// conflict 6): the session is pinned to a member and switching would
    /// carry state bound to another account.
    #[error("session is pinned to provider \"{pinned}\" and the failover policy refuses to switch")]
    AffinityRefused {
        /// The member the session is pinned to.
        pinned: String,
        /// The session id.
        session: String,
    },
    /// The failover strip refused the switch (plan 04 step 10, fix brief
    /// 04-1): the request carries provider-bound state the next member can
    /// neither honour nor strip — a provider file reference, or signed
    /// thinking in an open tool loop — so no remaining member can serve it.
    #[error("the request cannot fail over: {reason}")]
    FailoverRefused {
        /// Why the switch is impossible, naming the state that cannot move.
        reason: String,
    },
    /// An internal invariant broke.
    #[error("internal error: {0}")]
    Internal(String),
}

impl EngineError {
    /// Builds from a route-resolution failure.
    #[must_use]
    pub fn from_route_error(error: ProviderRouteResolutionError) -> Self {
        match error {
            ProviderRouteResolutionError::UnknownProvider { provider } => {
                Self::UnknownProvider(provider)
            }
            error @ ProviderRouteResolutionError::UnsupportedRoute { .. } => {
                Self::UnsupportedRoute(error.to_string())
            }
            error => Self::Internal(error.to_string()),
        }
    }

    /// The `error_kind` string recorded on usage rows.
    #[must_use]
    pub fn kind_name(&self) -> &'static str {
        match self {
            Self::InvalidProviderName(_) => "InvalidProviderName",
            Self::UnknownProvider(_) => "UnknownProvider",
            Self::UnsupportedRoute(_) => "UnsupportedRoute",
            Self::ModelNotAllowed(_) => "ModelNotAllowed",
            Self::Unauthorized => "Unauthorized",
            Self::RateLimited { .. } => "RateLimited",
            Self::BudgetExhausted { .. } => "BudgetExhausted",
            Self::Overloaded { .. } => "Overloaded",
            Self::Forbidden(_) => "Forbidden",
            Self::IdempotencyInFlight => "IdempotencyInFlight",
            Self::InvalidRequest(_) => "InvalidRequest",
            Self::ProviderDecode(_) => "ProviderDecode",
            Self::Upstream { .. } => "Upstream",
            Self::UpstreamTimeout(_) => "UpstreamTimeout",
            Self::RetryExhausted { .. } => "RetryExhausted",
            Self::AffinityRefused { .. } => "AffinityRefused",
            Self::FailoverRefused { .. } => "FailoverRefused",
            Self::Internal(_) => "Internal",
        }
    }

    /// The HTTP status the server maps this to.
    #[must_use]
    pub fn status_code(&self) -> u16 {
        match self {
            Self::Upstream {
                status, auth_owner, ..
            } => map_upstream_status(*status, *auth_owner),
            Self::InvalidProviderName(_) => 400,
            Self::UnknownProvider(_) => 404,
            Self::UnsupportedRoute(_) => 404,
            Self::ModelNotAllowed(_) => 400,
            Self::Unauthorized => 401,
            Self::RateLimited { .. } => 429,
            Self::BudgetExhausted { .. } => 402,
            Self::Overloaded { .. } => 503,
            Self::Forbidden(_) => 403,
            Self::IdempotencyInFlight => 409,
            Self::InvalidRequest(_) => 400,
            Self::ProviderDecode(_) => 502,
            Self::UpstreamTimeout(_) => 504,
            Self::RetryExhausted { last, .. } => last.status_code(),
            Self::AffinityRefused { .. } => 503,
            Self::FailoverRefused { .. } => 400,
            Self::Internal(_) => 500,
        }
    }

    /// The upstream-advised or ladder-computed wait, when this error carries
    /// one (the value the server renders as `Retry-After`). For an upstream
    /// error it is the longer of the header's advice and the body's reset.
    #[must_use]
    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::Upstream {
                retry_after,
                quota_reset,
                ..
            } => longest_advised(*retry_after, *quota_reset),
            Self::RateLimited { retry_after, .. }
            | Self::BudgetExhausted { retry_after, .. }
            | Self::Overloaded { retry_after, .. }
            | Self::RetryExhausted { retry_after, .. } => *retry_after,
            _ => None,
        }
    }

    /// Whether the proxy wants the client to retry this request itself:
    /// the one policy table's row for this status, except that an exhausted
    /// ladder always says `false` (the proxy already retried; backlog 38).
    /// The server renders this as `x-should-retry`.
    #[must_use]
    pub fn should_retry(&self) -> bool {
        policy_should_retry(self)
    }

    /// The policy row governing this error's status, or `None` when the
    /// status is not one the proxy produces (a programming error; tests on
    /// both sides of the engine/server boundary enforce coverage).
    #[must_use]
    pub fn status_policy(&self) -> Option<&'static crate::error_policy::StatusCodePolicy> {
        policy_for(self.status_code())
    }

    /// Sanitized client-facing message.
    #[must_use]
    pub fn client_message(&self) -> String {
        match self {
            Self::Upstream { body, .. } => body.clone(),
            other => other.to_string(),
        }
    }
}

/// The one upstream-status policy (audit conflict 14): what the proxy maps
/// each upstream status to. `400`/`413`/`429` pass through (the client can
/// fix them), `401`/`403` pass through only when the client's own credential
/// is at stake, everything else collapses to `502` so the upstream's own
/// error schema never reaches the client.
#[must_use]
pub fn map_upstream_status(upstream: u16, auth_owner: AuthOwner) -> u16 {
    match upstream {
        400 | 413 | 429 => upstream,
        401 | 403 if matches!(auth_owner, AuthOwner::Client) => upstream,
        _ => 502,
    }
}

/// Maps an adapter/transport error to an engine error, given who owns the
/// credential. `Api` errors keep their response headers' reset advice as
/// `retry_after`, and a 429's body reset as `quota_reset`.
#[must_use]
pub fn map_provider_error(error: &ProviderError, passthrough_auth: bool) -> EngineError {
    let auth_owner = if passthrough_auth {
        AuthOwner::Client
    } else {
        AuthOwner::Operator
    };
    match error {
        ProviderError::Api {
            status,
            body,
            headers,
        } => EngineError::Upstream {
            status: *status,
            body: body.clone(),
            auth_owner,
            retry_after: retry_after_from_headers(headers),
            // Only a 429 fails over; a 402 or 403 that names a reset is
            // still terminal, so its reset is not read as a cooldown.
            quota_reset: if *status == 429 {
                quota_reset(body, OffsetDateTime::now_utc())
            } else {
                None
            },
        },
        other => {
            if other.is_timeout() {
                EngineError::UpstreamTimeout(fully_sanitize(other))
            } else {
                EngineError::Upstream {
                    status: 502,
                    body: fully_sanitize(other),
                    auth_owner,
                    retry_after: None,
                    quota_reset: None,
                }
            }
        }
    }
}

/// The wait advised by an error response's headers (lowercased names):
/// `Retry-After` and the rate-limit reset dialects, longest window wins.
#[must_use]
pub fn retry_after_from_headers(headers: &[(String, String)]) -> Option<std::time::Duration> {
    rate_limit_reset(headers)
}

const MAX_SANITIZE_LEN: usize = 512;
pub(crate) const SANITIZE_SUFFIX: &str = "...[truncated]";
const URL_REDACTED: &str = "[url-redacted]";

/// Redacts every URL in `msg`: each `http://` or `https://` and the run of
/// non-whitespace after it becomes [`URL_REDACTED`]. Scans with
/// [`str::split_once`] and [`str::strip_prefix`], so there is no byte-index
/// slicing and no regex.
fn redact_urls(msg: &str) -> String {
    let mut redacted = String::with_capacity(msg.len());
    let mut rest = msg;
    while let Some((head, after)) = rest.split_once("http") {
        redacted.push_str(head);
        let url_body = after
            .strip_prefix("s://")
            .or_else(|| after.strip_prefix("://"));
        let Some(url_body) = url_body else {
            // An "http" that does not start a URL: keep it verbatim.
            redacted.push_str("http");
            rest = after;
            continue;
        };
        redacted.push_str(URL_REDACTED);
        // The URL ends at the next whitespace; keep that separator and
        // continue scanning after it. A URL with no whitespace after it
        // runs to the end of the message.
        let mut chars = url_body.chars();
        for c in chars.by_ref() {
            if c.is_whitespace() {
                redacted.push(c);
                break;
            }
        }
        rest = chars.as_str();
    }
    redacted.push_str(rest);
    redacted
}

fn sanitize_with_len_limit(msg: &str) -> String {
    let truncated =
        llm_proxy_protocol::util::truncate_with_suffix(msg, MAX_SANITIZE_LEN, SANITIZE_SUFFIX);
    redact_urls(&truncated)
}

/// Truncates and redacts URLs from an upstream error message.
#[must_use]
pub fn sanitize_upstream_error_body(msg: &str) -> String {
    sanitize_with_len_limit(msg)
}

/// Truncates, redacts URLs, and strips key-shaped tokens from an upstream
/// error message, by routing it through the adapter error sanitizer.
#[must_use]
pub fn fully_sanitize_upstream_error(msg: &str) -> String {
    match ProviderError::api(0, msg.to_owned()) {
        ProviderError::Api { body, .. } => sanitize_with_len_limit(&body),
        _ => sanitize_with_len_limit(msg),
    }
}

fn fully_sanitize(error: &ProviderError) -> String {
    fully_sanitize_upstream_error(&error.to_string())
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;

    /// A ChatGPT-shaped 429 body: `resets_at` names a reset `secs` off,
    /// `in_seconds` says it in words instead.
    fn spent_body(resets_at: Option<u64>, in_seconds: Option<u64>) -> String {
        let resets_at = resets_at.map_or("null".to_owned(), |secs| {
            (OffsetDateTime::now_utc().unix_timestamp()
                + i64::try_from(secs).expect("a small number of seconds"))
            .to_string()
        });
        let in_seconds = in_seconds.map_or("null".to_owned(), |secs| secs.to_string());
        format!(
            r#"{{"error":{{"type":"usage_limit_reached","message":"The usage limit has been reached","resets_at":{resets_at},"resets_in_seconds":{in_seconds}}}}}"#
        )
    }

    #[test]
    fn a_429_body_reset_reaches_the_client_advice() {
        let started = Instant::now();
        let error =
            map_provider_error(&ProviderError::api(429, spent_body(Some(120), None)), false);
        let elapsed = started.elapsed();
        let EngineError::Upstream {
            quota_reset: Some(reset),
            ..
        } = &error
        else {
            panic!("the body's reset is kept, got {error:?}");
        };
        // `resets_at` is a whole second, so the wait falls up to a second
        // short of 120s.
        assert!(
            *reset <= Duration::from_secs(120) && *reset + elapsed > Duration::from_secs(119),
            "a reset 120s off read as {reset:?} over {elapsed:?}"
        );
        assert_eq!(error.retry_after(), Some(*reset));
    }

    #[test]
    fn a_reset_the_body_excerpt_cuts_short_is_not_read() {
        // A long Zhipu body: the excerpt's cut falls right after the time's
        // minutes, so the seconds are missing. Read as HH:MM:00 it would
        // still be two hours off, so it would pass for a reset.
        let beijing = time::UtcOffset::from_hms(8, 0, 0).expect("a real zone");
        let reset = (OffsetDateTime::now_utc() + time::Duration::hours(2)).to_offset(beijing);
        let up_to_the_minutes = format!(
            "已达到 5 小时的使用上限。您的限额将在 {:04}-{:02}-{:02} {:02}:{:02}",
            reset.year(),
            u8::from(reset.month()),
            reset.day(),
            reset.hour(),
            reset.minute()
        );
        let head = r#"{"error":{"code":"1308","message":""#;
        let kept = MAX_SANITIZE_LEN - SANITIZE_SUFFIX.len();
        let padding = "x".repeat(kept - head.len() - up_to_the_minutes.len());
        let tail = ":37 重置，您的额度将在窗口结束后恢复，请耐心等待。\"}}";
        let body = format!("{head}{padding}{up_to_the_minutes}{tail}");
        let error = map_provider_error(&ProviderError::api(429, body), false);
        let EngineError::Upstream {
            body, quota_reset, ..
        } = &error
        else {
            panic!("an upstream error, got {error:?}");
        };
        assert!(
            body.ends_with(&format!("{up_to_the_minutes}{SANITIZE_SUFFIX}")),
            "the excerpt is cut right after the minutes: {body}"
        );
        assert_eq!(
            quota_reset, &None,
            "a time cut short of its seconds is no reset"
        );
    }

    #[test]
    fn the_longer_of_a_header_advice_and_a_body_reset_reaches_the_client() {
        let advised = |body: &str, retry_after: &str| {
            map_provider_error(
                &ProviderError::api_with_headers(
                    429,
                    body.to_owned(),
                    vec![("retry-after".to_owned(), retry_after.to_owned())],
                ),
                false,
            )
            .retry_after()
        };
        assert_eq!(
            advised(&spent_body(None, Some(90)), "20"),
            Some(Duration::from_secs(90)),
            "the body's longer reset wins"
        );
        assert_eq!(
            advised(&spent_body(None, Some(30)), "60"),
            Some(Duration::from_secs(60)),
            "the header's longer advice wins"
        );
    }

    #[test]
    fn a_reset_in_the_body_of_another_status_is_not_kept() {
        for status in [400, 401, 402, 403, 500, 503] {
            let error = map_provider_error(
                &ProviderError::api(status, spent_body(Some(120), Some(120))),
                false,
            );
            assert!(
                matches!(
                    error,
                    EngineError::Upstream {
                        quota_reset: None,
                        retry_after: None,
                        ..
                    }
                ),
                "a {status} is not a throttle: {error:?}"
            );
        }
    }

    #[test]
    fn two_urls_in_one_message_are_both_redacted() {
        let sanitized = sanitize_upstream_error_body(
            "upstream at https://one.example.com/v1 and http://two.example.com/v2 refused",
        );
        assert_eq!(
            sanitized, "upstream at [url-redacted] and [url-redacted] refused",
            "every URL in the message must be redacted, not just the first"
        );
    }

    #[test]
    fn a_url_at_the_very_end_is_redacted() {
        let sanitized = sanitize_upstream_error_body("failed calling https://end.example.com/v1");
        assert_eq!(
            sanitized, "failed calling [url-redacted]",
            "a URL with no whitespace after it must still be redacted"
        );
    }
}
