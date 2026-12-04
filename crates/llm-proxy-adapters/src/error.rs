//! Provider error types shared across adapters, transport, and the engine.
//! This crate has no networking: HTTP client failures are reported by the
//! transport crate through [`ProviderError::Http`] without a reqwest
//! dependency here.

/// Errors produced by provider adapter and transport operations; the enum is
/// non-exhaustive, so downstream match arms must include a catch-all.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ProviderError {
    /// Failed to serialize or deserialize JSON.
    #[error("failed to marshal request: {0}")]
    Serialize(#[from] serde_json::Error),

    /// The HTTP request failed at the transport level; the message is stored
    /// without the request URL so query credentials cannot leak through logs.
    #[error("request failed: {message}")]
    Http {
        /// URL-free transport error text.
        message: String,
        /// Whether the transport classified the failure as a timeout.
        timeout: bool,
        /// Whether the transport classified the failure as a redirect-policy
        /// violation; deterministic, so it must not be retried.
        redirect: bool,
    },

    /// The upstream API returned an error status code; `body` is truncated and
    /// stripped of API-key patterns so `Display` output never leaks key material.
    /// `headers` carries the error response's headers (lowercased names) so
    /// callers can honour `Retry-After` and rate-limit reset information.
    #[error("API error {status}: {body}")]
    Api {
        /// HTTP status code.
        status: u16,
        /// Response body text (truncated and sanitized).
        body: String,
        /// Error-response headers, names lowercased; empty when unknown.
        headers: Vec<(String, String)>,
    },

    /// Invalid UTF-8 encountered in streamed bytes.
    #[error("invalid UTF-8 in stream: {0}")]
    Utf8(#[from] std::str::Utf8Error),

    /// SSE framing error (malformed frame structure, unexpected stream
    /// termination), constructed by [`SseFramer`](crate::SseFramer).
    #[error("SSE framing error: {0}")]
    SseFraming(String),

    /// The upstream provider returned an empty response (no choices, no candidates).
    #[error("empty response from upstream: {0}")]
    EmptyResponse(String),

    /// Invalid configuration or input (e.g. unsafe model name for URL interpolation).
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),

    /// The client request cannot be represented on the target provider's wire
    /// format (cross-format field policy rejection); the message names the
    /// fields and must surface to the client as a 400, not a 502.
    #[error("request not representable for this provider: {0}")]
    InvalidRequest(String),
}

pub(crate) const MAX_API_ERROR_BODY_LEN: usize = 512;

const TRUNCATED_SUFFIX: &str = "...[truncated]";

fn truncate_with_suffix(s: &str, max_len: usize, suffix: &str) -> String {
    llm_proxy_protocol::util::truncate_with_suffix(s, max_len, suffix)
}

/// What a matched secret is replaced with.
const REDACTED: &str = "***";

/// One secret shape stripped from upstream error bodies: the literal
/// `prefix` followed by at least `min_run` credential characters is
/// replaced as a whole; a prefix followed by fewer of them is left alone.
/// A case-insensitive `prefix` is written in ASCII lower case.
struct RedactionRule {
    prefix: &'static str,
    min_run: usize,
    case_insensitive: bool,
}

/// Every secret shape, applied in this order. The marker holds no prefix
/// and no credential character, so what one rule writes never matches a
/// later one.
static REDACTION_PATTERNS: [RedactionRule; 14] = [
    RedactionRule {
        prefix: "sk-proj-",
        min_run: 10,
        case_insensitive: false,
    },
    RedactionRule {
        prefix: "sk-ant-api03-",
        min_run: 10,
        case_insensitive: false,
    },
    RedactionRule {
        prefix: "sk-ant-",
        min_run: 10,
        case_insensitive: false,
    },
    RedactionRule {
        prefix: "sk-live-",
        min_run: 10,
        case_insensitive: false,
    },
    RedactionRule {
        prefix: "sk-test-",
        min_run: 10,
        case_insensitive: false,
    },
    RedactionRule {
        prefix: "sk_live_",
        min_run: 10,
        case_insensitive: false,
    },
    RedactionRule {
        prefix: "sk_test_",
        min_run: 10,
        case_insensitive: false,
    },
    RedactionRule {
        prefix: "sk-",
        min_run: 20,
        case_insensitive: false,
    },
    RedactionRule {
        prefix: "AIza",
        min_run: 30,
        case_insensitive: false,
    },
    RedactionRule {
        prefix: "key-",
        min_run: 20,
        case_insensitive: false,
    },
    RedactionRule {
        prefix: "Bearer eyJ",
        min_run: 10,
        case_insensitive: false,
    },
    RedactionRule {
        prefix: "Bearer ",
        min_run: 20,
        case_insensitive: false,
    },
    RedactionRule {
        prefix: "key=",
        min_run: 20,
        case_insensitive: true,
    },
    RedactionRule {
        prefix: "token=",
        min_run: 20,
        case_insensitive: true,
    },
];

/// The characters a credential is built from.
fn is_credential_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-' | '/' | '+' | '=')
}

/// The lower-case form a case-insensitive rule compares with: ASCII case,
/// plus the two code points whose Unicode case folding is an ASCII letter
/// (the Kelvin sign folds to `k`, the long s to `s`).
fn folded(c: char) -> char {
    match c {
        '\u{212A}' => 'k',
        '\u{017F}' => 's',
        other => other.to_ascii_lowercase(),
    }
}

/// Whether `c` continues the credential run that follows `rule`'s prefix.
fn continues_credential(c: char, rule: &RedactionRule) -> bool {
    if rule.case_insensitive {
        is_credential_char(folded(c))
    } else {
        is_credential_char(c)
    }
}

/// Whether `found` is `expected` as `rule` spells it.
fn same_char(found: char, expected: char, case_insensitive: bool) -> bool {
    if case_insensitive {
        folded(found) == expected
    } else {
        found == expected
    }
}

/// `text` without `rule`'s prefix in front; `None` when it does not start
/// with that prefix.
fn strip_rule_prefix<'a>(text: &'a str, rule: &RedactionRule) -> Option<&'a str> {
    let mut chars = text.char_indices();
    let mut end = 0;
    let matched = rule.prefix.chars().all(|expected| match chars.next() {
        Some((offset, found)) if same_char(found, expected, rule.case_insensitive) => {
            end = offset + found.len_utf8();
            true
        }
        _ => false,
    });
    if !matched {
        return None;
    }
    text.get(end..)
}

/// The first match of `rule` in `body`, as the text before it and the text
/// after it: the prefix and the whole credential run that follows it.
fn split_at_match<'a>(body: &'a str, rule: &RedactionRule) -> Option<(&'a str, &'a str)> {
    body.char_indices().find_map(|(start, _)| {
        let after_prefix = strip_rule_prefix(body.get(start..)?, rule)?;
        let run = after_prefix
            .chars()
            .take_while(|&c| continues_credential(c, rule))
            .count();
        if run < rule.min_run {
            return None;
        }
        let after_run = after_prefix
            .char_indices()
            .nth(run)
            .and_then(|(end, _)| after_prefix.get(end..))
            .unwrap_or("");
        Some((body.get(..start)?, after_run))
    })
}

/// `body` with every match of `rule` — its prefix and the credential run
/// after it — replaced by [`REDACTED`].
fn redact(body: &str, rule: &RedactionRule) -> String {
    let mut out = String::with_capacity(body.len());
    let mut rest = body;
    while let Some((before, after)) = split_at_match(rest, rule) {
        out.push_str(before);
        out.push_str(REDACTED);
        rest = after;
    }
    out.push_str(rest);
    out
}

pub(crate) fn sanitize_api_error_body(mut body: String) -> String {
    for rule in REDACTION_PATTERNS.iter() {
        body = redact(&body, rule);
    }

    if body.len() > MAX_API_ERROR_BODY_LEN {
        body = truncate_with_suffix(&body, MAX_API_ERROR_BODY_LEN, TRUNCATED_SUFFIX);
    }
    body
}

impl ProviderError {
    /// Return whether this is an HTTP timeout.
    #[must_use]
    pub fn is_timeout(&self) -> bool {
        matches!(self, Self::Http { timeout: true, .. })
    }

    /// Construct a [`ProviderError::Api`] with automatic body sanitization.
    pub fn api(status: u16, body_text: String) -> Self {
        Self::Api {
            status,
            body: sanitize_api_error_body(body_text),
            headers: Vec::new(),
        }
    }

    /// Construct a [`ProviderError::Api`] with automatic body sanitization,
    /// preserving the error response's headers (names should be lowercased by
    /// the caller) so retry and rate-limit policy can honour them.
    pub fn api_with_headers(
        status: u16,
        body_text: String,
        headers: Vec<(String, String)>,
    ) -> Self {
        Self::Api {
            status,
            body: sanitize_api_error_body(body_text),
            headers,
        }
    }

    /// Classify the HTTP status of a [`ProviderError::Api`] into a
    /// [`llm_proxy_protocol::core::CoreStreamErrorKind`]; `None` for non-`Api`.
    pub fn api_error_kind(&self) -> Option<llm_proxy_protocol::core::CoreStreamErrorKind> {
        match self {
            Self::Api { status, .. } => Some(match *status {
                400 => llm_proxy_protocol::core::CoreStreamErrorKind::InvalidRequest,
                401 => llm_proxy_protocol::core::CoreStreamErrorKind::Authentication,
                403 => llm_proxy_protocol::core::CoreStreamErrorKind::Permission,
                429 => llm_proxy_protocol::core::CoreStreamErrorKind::RateLimit,
                500 | 502 | 503 => llm_proxy_protocol::core::CoreStreamErrorKind::Upstream,
                _ => llm_proxy_protocol::core::CoreStreamErrorKind::Upstream,
            }),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_body_under_limit_is_unchanged() {
        let body = "simple error message".to_owned();
        assert_eq!(sanitize_api_error_body(body.clone()), body);
    }

    #[test]
    fn sanitize_body_over_limit_is_truncated() {
        let body = "x".repeat(600);
        let result = sanitize_api_error_body(body);
        assert!(result.ends_with("...[truncated]"));
        assert!(result.len() <= MAX_API_ERROR_BODY_LEN);
    }

    #[test]
    fn sanitize_body_truncation_exact_length() {
        let body = "a".repeat(MAX_API_ERROR_BODY_LEN);
        let result = sanitize_api_error_body(body.clone());
        assert_eq!(result, body);

        let body = "a".repeat(MAX_API_ERROR_BODY_LEN + 1);
        let result = sanitize_api_error_body(body);
        assert!(result.ends_with("...[truncated]"));
        assert!(result.len() <= MAX_API_ERROR_BODY_LEN);
    }

    #[test]
    fn sanitize_body_multibyte_char_at_boundary_does_not_panic() {
        let body = "あ".repeat(200);
        let result = sanitize_api_error_body(body);
        assert!(result.len() <= MAX_API_ERROR_BODY_LEN);
        assert!(result.ends_with("...[truncated]"));
    }

    #[test]
    fn sanitize_redacts_openai_sk_live_underscore() {
        let body = r#"error: key=sk_live_abc123def456ghi789jkl012mno"#.to_owned();
        let result = sanitize_api_error_body(body);
        assert!(!result.contains("sk_live_"));
        assert!(result.contains("***"));
    }

    #[test]
    fn sanitize_redacts_openai_sk_test_underscore() {
        let body = r#"error: key=sk_test_abc123def456ghi789jkl012mno"#.to_owned();
        let result = sanitize_api_error_body(body);
        assert!(!result.contains("sk_test_"));
        assert!(result.contains("***"));
    }

    #[test]
    fn sanitize_redacts_openai_sk_live_hyphen() {
        let body = r#"error: key=sk-live-abc123def456ghi789jkl012mno"#.to_owned();
        let result = sanitize_api_error_body(body);
        assert!(!result.contains("sk-live-"));
        assert!(result.contains("***"));
    }

    #[test]
    fn sanitize_redacts_openai_sk_test_hyphen() {
        let body = r#"error: key=sk-test-abc123def456ghi789jkl012mno"#.to_owned();
        let result = sanitize_api_error_body(body);
        assert!(!result.contains("sk-test-"));
        assert!(result.contains("***"));
    }

    #[test]
    fn sanitize_redacts_anthropic_sk_ant_api03() {
        let body = r#"error: key=sk-ant-api03-abc123def456ghi789jkl012"#.to_owned();
        let result = sanitize_api_error_body(body);
        assert!(!result.contains("sk-ant-api03-"));
        assert!(result.contains("***"));
    }

    #[test]
    fn sanitize_redacts_anthropic_sk_ant() {
        let body = r#"error: key=sk-ant-abc123def456ghi789jkl012mno345"#.to_owned();
        let result = sanitize_api_error_body(body);
        assert!(!result.contains("sk-ant-"));
        assert!(result.contains("***"));
    }

    #[test]
    fn sanitize_redacts_google_aiza() {
        let body = r#"error: key=AIzaSyD-abc123def456ghi789jkl012mno345pqr"#.to_owned();
        let result = sanitize_api_error_body(body);
        assert!(!result.contains("AIzaSyD-abc"));
        assert!(result.contains("***"));
    }

    #[test]
    fn sanitize_redacts_generic_key_prefix() {
        let body = r#"error: key=key-abc123def456ghi789jkl012mno345pqr"#.to_owned();
        let result = sanitize_api_error_body(body);
        assert!(!result.contains("key-abc123def456ghi789"));
        assert!(result.contains("***"));
    }

    #[test]
    fn sanitize_does_not_redact_short_sk_substring() {
        let body = "the desk-area is reserved".to_owned();
        let result = sanitize_api_error_body(body.clone());
        assert_eq!(result, body);
    }

    #[test]
    fn sanitize_does_not_redact_short_key_substring() {
        let body = "key-value store".to_owned();
        let result = sanitize_api_error_body(body.clone());
        assert_eq!(result, body);
    }

    #[test]
    fn sanitize_does_not_redact_short_aiza_substring() {
        let body = "The area is at AIza Lane".to_owned();
        let result = sanitize_api_error_body(body.clone());
        assert_eq!(result, body);
    }

    #[test]
    fn sanitize_redacts_bearer_token_in_error_body() {
        let body = r#"error: invalid key Bearer sk-ant-api03-abc123def456ghi789jkl012"#.to_owned();
        let result = sanitize_api_error_body(body);
        assert!(
            !result.contains("sk-ant-api03-abc123def456ghi789"),
            "Bearer token must be redacted: {}",
            result
        );
        assert!(
            result.contains("***"),
            "Must contain redaction marker: {}",
            result
        );
    }

    #[test]
    fn sanitize_redacts_generic_key_assignment() {
        let body = r#"error: key=sk_live_abc123def456ghi789jkl012mno345"#.to_owned();
        let result = sanitize_api_error_body(body);
        assert!(
            !result.contains("sk_live_abc123def456ghi789"),
            "key= assignment must be redacted: {}",
            result
        );
        assert!(result.contains("***"));
    }

    #[test]
    fn sanitize_redacts_generic_token_assignment() {
        let body = r#"error: token=abc123def456ghi789jkl012mno345pqr"#.to_owned();
        let result = sanitize_api_error_body(body);
        assert!(
            !result.contains("abc123def456ghi789jkl012"),
            "token= assignment must be redacted: {}",
            result
        );
        assert!(result.contains("***"));
    }

    #[test]
    fn sanitize_redacts_key_assignment_case_insensitive() {
        let body = r#"error: KEY=abc123def456ghi789jkl012mno345pqr"#.to_owned();
        let result = sanitize_api_error_body(body);
        assert!(
            !result.contains("abc123def456ghi789jkl012"),
            "KEY= (uppercase) must be redacted: {}",
            result
        );
        assert!(result.contains("***"));
    }

    #[test]
    fn sanitize_does_not_redact_short_key_assignment() {
        let body = "error: key=shortvalue".to_owned();
        let result = sanitize_api_error_body(body.clone());
        assert_eq!(result, body);
    }

    #[test]
    fn redaction_patterns_all_compile_successfully() {
        let _ = &REDACTION_PATTERNS;
    }

    #[test]
    fn sanitize_redacts_dotted_openai_proj_key_with_no_suffix_leak() {
        let body = "invalid key: sk-proj-AbCdEfGh1234567890.T3BlbkFJabc123def456".to_owned();
        let result = sanitize_api_error_body(body);
        assert!(
            !result.contains("T3BlbkFJ") && !result.contains("AbCdEfGh"),
            "dotted key suffix must not leak: {result}"
        );
        assert!(result.contains("***"));
    }

    #[test]
    fn sanitize_redacts_jwt_bearer_token_with_no_suffix_leak() {
        let jwt = concat!(
            "Bearer eyJhbGciOiJIUzI1NiJ9.",
            "eyJzdWIiOiIxMjM0NTY3ODkwIn0.",
            "SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c",
        );
        let result = sanitize_api_error_body(jwt.to_owned());
        assert_eq!(
            result, "***",
            "the entire JWT (payload + signature) must redact, got: {result}"
        );
    }

    #[test]
    fn sanitize_redacts_legacy_dotted_key_with_no_suffix_leak() {
        let body = "error: key=abCdEf.1234567890abcdefghij.KLuMnO".to_owned();
        let result = sanitize_api_error_body(body);
        assert!(
            !result.contains("KLuMnO") && !result.contains("1234567890abcdefghij"),
            "dotted key= value must redact whole: {result}"
        );
        assert!(result.contains("***"));
    }

    #[test]
    fn sanitize_does_not_consume_trailing_delimiter_after_token() {
        let body = r#"{"error":"key sk-ant-abc123def456ghi789jkl012mno345pqr"}"#.to_owned();
        let result = sanitize_api_error_body(body);
        assert!(
            !result.contains("abc123def456ghi789"),
            "token body must be redacted: {result}"
        );
        assert!(
            result.contains("\"}"),
            "trailing quote/brace must be preserved, got: {result}"
        );
    }
}
