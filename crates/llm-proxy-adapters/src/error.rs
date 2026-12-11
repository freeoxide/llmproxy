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
    for rule in &REDACTION_PATTERNS {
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

    /// The fourteen reference regular expressions the scanner replaced,
    /// verbatim and in application order (each replaces every match with
    /// "***"). Kept here only so the equivalence test below can compile
    /// them and compare outputs.
    fn reference_patterns() -> Vec<regex::Regex> {
        const C: &str = r"A-Za-z0-9_.\-/+=";
        [
            format!(r"sk-proj-[{C}]{{10,}}"),
            format!(r"sk-ant-api03-[{C}]{{10,}}"),
            format!(r"sk-ant-[{C}]{{10,}}"),
            format!(r"sk-live-[{C}]{{10,}}"),
            format!(r"sk-test-[{C}]{{10,}}"),
            format!(r"sk_live_[{C}]{{10,}}"),
            format!(r"sk_test_[{C}]{{10,}}"),
            format!(r"sk-[{C}]{{20,}}"),
            format!(r"AIza[{C}]{{30,}}"),
            format!(r"key-[{C}]{{20,}}"),
            format!(r"Bearer eyJ[{C}]{{10,}}"),
            format!(r"Bearer [{C}]{{20,}}"),
            format!(r"(?i)key=[{C}]{{20,}}"),
            format!(r"(?i)token=[{C}]{{20,}}"),
        ]
        .iter()
        .map(|pattern| regex::Regex::new(pattern).expect("reference pattern compiles"))
        .collect()
    }

    fn reference_redact(patterns: &[regex::Regex], body: &str) -> String {
        let mut out = body.to_owned();
        for re in patterns {
            out = re.replace_all(&out, "***").into_owned();
        }
        out
    }

    /// Boundary cases: empty and short strings, plus every prefix below,
    /// at, and past its minimum run — bare, embedded, with varied and
    /// all-special credential runs, each terminated by a delimiter, and
    /// each run broken by a non-credential character at min_run - 1.
    fn redaction_boundary_cases() -> Vec<String> {
        let mut cases: Vec<String> = vec![
            String::new(),
            "a".to_owned(),
            " ".to_owned(),
            "sk".to_owned(),
            "sk-".to_owned(),
            "key=".to_owned(),
            "Bearer".to_owned(),
            "Bearer ".to_owned(),
            "AIza".to_owned(),
            "é".to_owned(),
            "\u{1F511}".to_owned(),
            "the desk-area is reserved".to_owned(),
            "key-value store".to_owned(),
        ];
        let prefixes: [(&str, usize); 14] = [
            ("sk-proj-", 10),
            ("sk-ant-api03-", 10),
            ("sk-ant-", 10),
            ("sk-live-", 10),
            ("sk-test-", 10),
            ("sk_live_", 10),
            ("sk_test_", 10),
            ("sk-", 20),
            ("AIza", 30),
            ("key-", 20),
            ("Bearer eyJ", 10),
            ("Bearer ", 20),
            ("key=", 20),
            ("token=", 20),
        ];
        let terminators = [
            " ",
            "\"",
            "'",
            "<",
            ">",
            ":",
            ";",
            ",",
            "\n",
            "*",
            "é",
            "\u{1F511}",
            "!",
            "?",
            "(",
            ")",
        ];
        for (prefix, min_run) in prefixes {
            for run_len in [0, 1, min_run - 1, min_run, min_run + 1, min_run + 5] {
                let run = "a".repeat(run_len);
                cases.push(format!("{prefix}{run}"));
                cases.push(format!("error: {prefix}{run} end"));
                let varied: String = "Ab3._-/+=zZ09".chars().cycle().take(run_len).collect();
                cases.push(format!("x {prefix}{varied} y"));
                let specials: String = "._-/+=Aa09".chars().cycle().take(run_len).collect();
                cases.push(format!("{prefix}{specials}"));
                for terminator in terminators {
                    cases.push(format!("{prefix}{run}{terminator}tail"));
                }
            }
            cases.push(format!(
                "{prefix}{}\u{00E9}{}",
                "a".repeat(min_run - 1),
                "b".repeat(25)
            ));
            cases.push(format!(
                "{prefix}{}\n{}",
                "a".repeat(min_run - 1),
                "b".repeat(25)
            ));
        }
        cases
    }

    /// Case-folding cases (case-insensitive key=/token= variants including
    /// the Unicode folds of k and s, and wrong-case case-sensitive
    /// prefixes), dotted/base64 runs, overlapping and adjacent prefixes,
    /// non-ASCII boundaries, and several secrets in one body.
    fn redaction_folding_overlap_cases() -> Vec<String> {
        let mut cases: Vec<String> = Vec::new();
        for prefix in [
            "key=", "KEY=", "Key=", "kEy=", "keY=", "token=", "TOKEN=", "Token=", "tOkEn=",
        ] {
            for run_len in [19, 20, 21] {
                cases.push(format!("err {prefix}{}", "a".repeat(run_len)));
            }
        }
        // Unicode simple case folding: the Kelvin sign folds to k, the long
        // s folds to s. They count inside a case-insensitive prefix and
        // credential run, and not inside a case-sensitive one.
        cases.push(format!("\u{212A}ey={}", "a".repeat(20)));
        cases.push(format!("to\u{212A}en={}", "a".repeat(20)));
        cases.push(format!("key={}\u{212A}", "a".repeat(19)));
        cases.push(format!("key={}\u{017F}", "a".repeat(19)));
        cases.push(format!("token={}\u{212A}{}", "a".repeat(10), "b".repeat(9)));
        cases.push(format!("TOKEN={}\u{017F}{}", "a".repeat(10), "b".repeat(9)));
        cases.push(format!("sk-{}\u{212A}", "a".repeat(19)));
        cases.push(format!("sk-{}\u{017F}", "a".repeat(19)));
        cases.push(format!("sk-proj-{}\u{212A}", "a".repeat(9)));
        for prefix in [
            "SK-PROJ-", "Sk-Proj-", "SK-", "KEY-", "bearer ", "BEARER ", "aiza",
        ] {
            cases.push(format!("{prefix}{}", "a".repeat(35)));
        }
        cases.push(
            "Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c"
                .to_owned(),
        );
        cases.push(format!(
            "sk-proj-{}.{}",
            "AbCdEfGh1234567890", "T3BlbkFJabc123def456"
        ));
        cases.push(format!(
            "key={}.{}",
            "abCdEf1234567890", "KLuMnO1234567890abcd"
        ));
        for overlapping in [
            "sk-ant-api03-aaaaaaaaaa".to_owned(),
            format!("sk-ant-api03-{}", "a".repeat(9)),
            format!("sk-sk-{}", "a".repeat(20)),
            format!("sk-proj-sk-live-{}", "a".repeat(20)),
            format!("key=key={}", "a".repeat(25)),
            format!("key=token={}", "a".repeat(25)),
            format!("token=key={}", "a".repeat(25)),
            format!("Bearer Bearer {}", "a".repeat(24)),
            format!("Bearer eyJeyJ{}", "a".repeat(10)),
            format!("sk-aaa!sk-{}", "a".repeat(25)),
            format!("key=short!token={}", "a".repeat(25)),
            format!("xsk-proj-{}", "a".repeat(14)),
            "sk-proj-aaaaaaaaaa sk-ant-bbbbbbbbbb".to_owned(),
            "sk-proj-aaaaaaaaaa,sk-live-bbbbbbbbbb".to_owned(),
            format!("AIzaAIza{}", "a".repeat(32)),
            format!("ssk-proj-{}", "a".repeat(12)),
            format!("key-key-{}", "a".repeat(25)),
        ] {
            cases.push(overlapping);
        }
        cases.push(format!("éé sk-proj-{} é", "a".repeat(12)));
        cases.push(format!("あ\u{1F511}key={}\u{1F511}", "a".repeat(24)));
        cases.push(format!("cafékey={}", "a".repeat(25)));
        cases.push(format!("\u{1F511}token={}téil", "a".repeat(25)));
        cases.push(format!(
            "err1 sk-proj-{} err2 key={} err3 Bearer {} end",
            "a".repeat(12),
            "B".repeat(25),
            "c".repeat(25),
        ));
        cases.push(format!(
            "sk-live-{} and AIza{} and token={}",
            "a".repeat(10),
            "d".repeat(35),
            "e".repeat(21),
        ));
        cases.push(format!("key={} key={}", "a".repeat(20), "b".repeat(20)));
        cases.push(format!("key=short token={}", "a".repeat(25)));
        cases
    }

    /// A deterministic pseudo-random sweep over prefix fragments,
    /// credential characters, delimiters, and foldable letters.
    fn redaction_random_cases() -> Vec<String> {
        let tokens = [
            "sk-",
            "sk-proj-",
            "sk-ant-",
            "sk-ant-api03-",
            "sk_live_",
            "AIza",
            "key-",
            "Bearer ",
            "Bearer eyJ",
            "key=",
            "KEY=",
            "token=",
            "Token=",
            "a",
            "A",
            "9",
            "_",
            ".",
            "-",
            "/",
            "+",
            "=",
            " ",
            "\"",
            ":",
            "!",
            "\n",
            "é",
            "\u{212A}",
            "\u{017F}",
            "eyJ",
            "api03-",
            "bearer ",
            "SK-",
            "x",
        ];
        let mut state: u64 = 0x853c_49e6_748f_ea9b;
        let mut next = move || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as usize
        };
        let mut cases = Vec::new();
        for _ in 0..3000 {
            let mut generated = String::new();
            for _ in 0..next() % 28 {
                generated.push_str(tokens[next() % tokens.len()]);
            }
            cases.push(generated);
        }
        cases
    }

    /// The scanner must produce exactly what the fourteen reference regexes
    /// produce, in order, on every boundary, folding, overlap, and random
    /// case. Every case is kept under the scanner's truncation length so
    /// the comparison is purely about redaction.
    #[test]
    fn redaction_scanner_matches_the_fourteen_reference_regexes() {
        let patterns = reference_patterns();
        let mut cases = redaction_boundary_cases();
        cases.extend(redaction_folding_overlap_cases());
        cases.extend(redaction_random_cases());
        for case in &cases {
            assert!(
                case.len() <= MAX_API_ERROR_BODY_LEN,
                "case must stay under the truncation length: {case:?}"
            );
            let expected = reference_redact(&patterns, case);
            let actual = sanitize_api_error_body(case.clone());
            assert_eq!(
                actual, expected,
                "scanner diverges from the 14 reference regexes on: {case:?}"
            );
        }
    }
}
