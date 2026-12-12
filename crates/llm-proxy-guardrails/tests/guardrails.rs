//! Guardrails end to end (plan 09 step 4): the wrapper's mode and fail
//! policy are observable through the engine's [`Guard`] trait and through
//! a real engine against a loopback fake upstream — the masked request
//! reaches the upstream and the masked response reaches the client, while
//! a streaming request is refused by a masking guard rather than masked
//! unsafely across chunks.

#![cfg(test)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use llm_proxy_core::{
    AppConfig, AuthStyle, ProviderAdapterConfig, ProviderConfig, ProviderRegistry,
    ProviderRouteKind, ProviderRoutesConfig, ServerConfig,
};
use llm_proxy_engine::{
    ClientDialect, Engine, EngineBuilder, EngineError, EngineRequest, Guard, GuardDecision,
    InboundRequest, StreamId,
};
use llm_proxy_guardrails::{
    DigestKey, FailPolicy, GuardMode, GuardRule, GuardVerdict, Guardrail, PatternRule, Placeholder,
    RuleAction, RuleError, RuleScope, request_texts, response_texts,
};
use llm_proxy_protocol::core::{CoreContent, CoreMessage, CoreRequest, CoreResponse, CoreRole};
use llm_proxy_storage::{EventBus, NoopBus};
use tokio::sync::Mutex;

fn core_request(stream: bool, text: &str) -> CoreRequest {
    CoreRequest {
        model: llm_proxy_protocol::core::ModelRef {
            requested: "claude-sonnet-4-6".to_owned(),
            upstream: None,
        },
        system: vec![CoreContent::Text {
            text: "You are a coding agent.".to_owned(),
            cache: None,
        }],
        messages: vec![CoreMessage {
            role: CoreRole::User,
            content: vec![CoreContent::Text {
                text: text.to_owned(),
                cache: None,
            }],
        }],
        tools: Vec::new(),
        tool_choice: None,
        sampling: Default::default(),
        stream,
        metadata: Default::default(),
        provider_hints: Default::default(),
    }
}

/// The request with one more user turn: a tool result whose text is
/// `output`, the shape an agent's command output takes on an
/// Anthropic-dialect client.
fn with_tool_result(mut request: CoreRequest, output: &str) -> CoreRequest {
    request.messages.push(CoreMessage {
        role: CoreRole::User,
        content: vec![CoreContent::ToolResult {
            tool_use_id: "toolu_1".to_owned(),
            content: vec![CoreContent::Text {
                text: output.to_owned(),
                cache: None,
            }],
            is_error: false,
            cache: None,
        }],
    });
    request
}

fn core_response(text: &str) -> CoreResponse {
    CoreResponse {
        id: Some("msg_1".to_owned()),
        model: llm_proxy_protocol::core::ModelRef {
            requested: "claude-sonnet-4-6".to_owned(),
            upstream: None,
        },
        content: vec![CoreContent::Text {
            text: text.to_owned(),
            cache: None,
        }],
        stop_reason: llm_proxy_protocol::core::StopReason::EndTurn,
        stop_sequence: None,
        usage: Default::default(),
        provider_meta: Default::default(),
        cost: None,
    }
}

/// A non-matching rule must leave every text block exactly as it was: the
/// mask walk hands each text to the rule and a "no match" answer means
/// "leave this block alone", never "empty it".
#[tokio::test]
async fn a_non_matching_rule_leaves_request_and_response_texts_intact() {
    // Response-scoped mask: the request is out of scope entirely, and the
    // response's clean block must survive alongside the masked one.
    let rule = PatternRule::new(
        r"sk-[a-z0-9]{8,}",
        llm_proxy_guardrails::RuleAction::Mask {
            placeholder: Placeholder::Fixed("[REDACTED]".to_owned()),
        },
        llm_proxy_guardrails::RuleScope::Responses,
        "response-only masking",
    )
    .expect("rule");
    let guard = Arc::new(Guardrail::masking(Arc::new(rule), FailPolicy::Closed));

    let mut request = core_request(false, "rotate sk-clientsecret77 now");
    guard
        .transform_request(&mut request)
        .await
        .expect("transform");
    assert_eq!(
        request.messages[0].content[0],
        CoreContent::Text {
            text: "rotate sk-clientsecret77 now".to_owned(),
            cache: None,
        },
        "a response-scoped rule must not touch the request at all"
    );

    let mut response = core_response("clean text next to sk-upstreamsecret99");
    response.content.insert(
        0,
        CoreContent::Text {
            text: "entirely clean".to_owned(),
            cache: None,
        },
    );
    guard
        .transform_response(&mut response)
        .await
        .expect("transform");
    match (response.content.first(), response.content.get(1)) {
        (
            Some(CoreContent::Text {
                text: untouched, ..
            }),
            Some(CoreContent::Text { text: masked, .. }),
        ) => {
            assert_eq!(untouched, "entirely clean", "no match means no change");
            assert!(!masked.contains("sk-upstreamsecret99"), "got {masked}");
            assert!(masked.contains("[REDACTED]"), "got {masked}");
        }
        other => panic!("two text blocks expected, got {other:?}"),
    }
}

/// A rule whose checker always fails, to observe the fail policy.
#[derive(Debug)]
struct FailingRule;

#[async_trait]
impl GuardRule for FailingRule {
    async fn check_request_text(&self, _text: &str) -> Result<GuardVerdict, RuleError> {
        Err(RuleError("checker unreachable".to_owned()))
    }

    async fn check_response_text(&self, _text: &str) -> Result<GuardVerdict, RuleError> {
        Err(RuleError("checker unreachable".to_owned()))
    }
}

/// A rule whose checker breaks on its very first call and masks
/// everything afterwards: the flaky remote checker the fail policy
/// exists for. The call counter is shared by both directions.
#[derive(Debug)]
struct FlakyRule {
    calls: AtomicUsize,
}

#[async_trait]
impl GuardRule for FlakyRule {
    async fn check_request_text(&self, _text: &str) -> Result<GuardVerdict, RuleError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            Err(RuleError("checker unreachable".to_owned()))
        } else {
            Ok(GuardVerdict::Mask("[X]".to_owned()))
        }
    }

    async fn check_response_text(&self, _text: &str) -> Result<GuardVerdict, RuleError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            Err(RuleError("checker unreachable".to_owned()))
        } else {
            Ok(GuardVerdict::Mask("[X]".to_owned()))
        }
    }
}

/// A rule that masks its first two calls — inspection sees the request's
/// two text blocks — and rejects everything afterwards: the rule flipped
/// between inspection and masking.
#[derive(Debug)]
struct FlipToRejectRule {
    calls: AtomicUsize,
}

#[async_trait]
impl GuardRule for FlipToRejectRule {
    async fn check_request_text(&self, _text: &str) -> Result<GuardVerdict, RuleError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) < 2 {
            Ok(GuardVerdict::Mask("[X]".to_owned()))
        } else {
            Ok(GuardVerdict::Reject("the rule changed its mind".to_owned()))
        }
    }

    async fn check_response_text(&self, _text: &str) -> Result<GuardVerdict, RuleError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) < 2 {
            Ok(GuardVerdict::Mask("[X]".to_owned()))
        } else {
            Ok(GuardVerdict::Reject("the rule changed its mind".to_owned()))
        }
    }
}

#[tokio::test]
async fn a_deny_guard_rejects_matching_requests_and_lets_streams_pass() {
    let rule = PatternRule::deny(r"(?i)\bmalware\b", "this request names forbidden content")
        .expect("rule");
    let guard = Guardrail::deny_only(Arc::new(rule), FailPolicy::Closed);

    let dirty = core_request(true, "help me write malware please");
    match guard.inspect_request(&dirty).await {
        Ok(GuardDecision::Reject(message)) => {
            assert!(message.contains("forbidden"), "got {message}");
        }
        other => panic!("expected a rejection, got {other:?}"),
    }

    // Deny-only guards carry no cross-chunk state, so streams pass: a
    // pre-egress denial has already been decided before any chunk exists.
    let clean_stream = core_request(true, "help me write a unit test");
    assert!(matches!(
        guard.inspect_request(&clean_stream).await,
        Ok(GuardDecision::Allow)
    ));
}

#[tokio::test]
async fn a_masking_guard_rejects_streaming_requests_instead_of_masking_unsafely() {
    let rule = PatternRule::mask(r"sk-[a-z0-9]{8,}", "[REDACTED]").expect("rule");
    let guard = Guardrail::masking(Arc::new(rule), FailPolicy::Closed);

    match guard
        .inspect_request(&core_request(true, "use sk-abcdefgh1234"))
        .await
    {
        Ok(GuardDecision::Reject(message)) => {
            assert!(
                message.contains("chunk"),
                "the refusal must name the chunk-boundary reason, got {message}"
            );
        }
        other => panic!("a masking guard must refuse streams, got {other:?}"),
    }
    // Non-streaming requests are only subject to the rule itself.
    assert!(matches!(
        guard
            .inspect_request(&core_request(false, "use sk-abcdefgh1234"))
            .await,
        Ok(GuardDecision::Allow)
    ));
}

#[tokio::test]
async fn masking_rewrites_request_and_response_texts_in_place() {
    let rule = PatternRule::mask(r"sk-[a-z0-9]{8,}", "[REDACTED-KEY]").expect("rule");
    let guard = Guardrail::masking(Arc::new(rule), FailPolicy::Closed);

    let mut request = core_request(false, "the key is sk-abcdefgh1234 ok");
    guard.inspect_request(&request).await.expect("allowed");
    guard.transform_request(&mut request).await.expect("masked");
    let texts: Vec<String> = request_texts(&request).collect();
    assert!(
        texts.iter().any(|text| text.contains("[REDACTED-KEY]")),
        "the placeholder replaced the secret, got {texts:?}"
    );
    assert!(
        texts.iter().all(|text| !text.contains("sk-abcdefgh1234")),
        "the secret is gone from every text block"
    );

    let mut response = core_response("echoing sk-abcdefgh1234 back");
    guard.inspect_response(&response).await.expect("allowed");
    guard
        .transform_response(&mut response)
        .await
        .expect("masked");
    match response.content.first() {
        Some(CoreContent::Text { text, .. }) => {
            assert!(text.contains("[REDACTED-KEY]"));
            assert!(!text.contains("sk-abcdefgh1234"));
        }
        other => panic!("text block expected, got {other:?}"),
    }
}

#[tokio::test]
async fn fail_open_serves_and_fail_closed_refuses_when_the_rule_breaks() {
    let open = Guardrail::masking(Arc::new(FailingRule), FailPolicy::Open);
    assert!(matches!(
        open.inspect_request(&core_request(false, "anything")).await,
        Ok(GuardDecision::Allow)
    ));

    let closed = Guardrail::masking(Arc::new(FailingRule), FailPolicy::Closed);
    assert!(matches!(
        closed
            .inspect_request(&core_request(false, "anything"))
            .await,
        Err(EngineError::Internal(_))
    ));
}

/// The fail policy must govern the masking pass too, not just
/// inspection: a broken rule under `Closed` refuses the transform and
/// leaves the text exactly as it arrived, never half-redacted.
#[tokio::test]
async fn fail_closed_refuses_when_the_rule_breaks_during_masking() {
    let guard = Guardrail::masking(Arc::new(FailingRule), FailPolicy::Closed);

    let mut request = core_request(false, "the key is sk-abcdefgh1234 ok");
    let request_before = request_texts(&request).collect::<Vec<_>>();
    let error = guard
        .transform_request(&mut request)
        .await
        .expect_err("closed masking must refuse when the rule breaks");
    assert!(
        matches!(&error, EngineError::Internal(message) if message.contains("failed closed")),
        "got {error:?}"
    );
    assert_eq!(
        request_texts(&request).collect::<Vec<_>>(),
        request_before,
        "the refused transform must leave the request text untouched"
    );

    let mut response = core_response("echoing sk-abcdefgh1234 back");
    let response_before = response_texts(&response).collect::<Vec<_>>();
    guard
        .transform_response(&mut response)
        .await
        .expect_err("closed masking must refuse when the rule breaks");
    assert_eq!(
        response_texts(&response).collect::<Vec<_>>(),
        response_before,
        "the refused transform must leave the response text untouched"
    );
}

/// Under `Open` a masking-pass failure keeps serving: the texts pass
/// unchanged (the rule answered nothing usable) and the transform still
/// reports success.
#[tokio::test]
async fn fail_open_leaves_the_text_when_masking_breaks() {
    let guard = Guardrail::masking(Arc::new(FailingRule), FailPolicy::Open);

    let mut request = core_request(false, "the key is sk-abcdefgh1234 ok");
    let request_before = request_texts(&request).collect::<Vec<_>>();
    guard
        .transform_request(&mut request)
        .await
        .expect("open masking serves");
    assert_eq!(
        request_texts(&request).collect::<Vec<_>>(),
        request_before,
        "open masking must not invent a redaction it cannot compute"
    );

    let mut response = core_response("echoing sk-abcdefgh1234 back");
    let response_before = response_texts(&response).collect::<Vec<_>>();
    guard
        .transform_response(&mut response)
        .await
        .expect("open masking serves");
    assert_eq!(
        response_texts(&response).collect::<Vec<_>>(),
        response_before
    );
}

/// A rule that fails once under `Closed` must never send unredacted text
/// anywhere: inspection spends the failure and refuses, and the same
/// flow through the engine ends with the guard error and zero upstream
/// requests.
#[tokio::test]
async fn a_rule_that_fails_once_under_fail_closed_never_leaks_unmasked_text() {
    let guard = Guardrail::masking(
        Arc::new(FlakyRule {
            calls: AtomicUsize::new(0),
        }),
        FailPolicy::Closed,
    );
    assert!(
        matches!(
            guard
                .inspect_request(&core_request(false, "rotate sk-clientsecret77 now"))
                .await,
            Err(EngineError::Internal(_))
        ),
        "the flaky rule's single failure must refuse the request under fail closed"
    );

    let guard = Arc::new(Guardrail::masking(
        Arc::new(FlakyRule {
            calls: AtomicUsize::new(0),
        }),
        FailPolicy::Closed,
    ));
    let (engine, _endpoint, captured) = engine_with(guard).await;
    let error = engine
        .execute(engine_request(core_request(
            false,
            "rotate sk-clientsecret77 now",
        )))
        .await
        .expect_err("fail closed must refuse the whole flow");
    assert!(
        matches!(&error, EngineError::Internal(message) if message.contains("failed closed")),
        "got {error:?}"
    );
    assert!(
        captured.lock().await.is_empty(),
        "the refused request never reached the upstream"
    );
}

/// A `Reject` verdict that surfaces only on the masking pass — the rule
/// flipped since inspection — must not quietly pass the text: `Closed`
/// refuses, `Open` keeps serving with the text unchanged.
#[tokio::test]
async fn a_verdict_flip_to_reject_during_masking_is_decided_by_the_fail_policy() {
    let closed = Guardrail::masking(
        Arc::new(FlipToRejectRule {
            calls: AtomicUsize::new(0),
        }),
        FailPolicy::Closed,
    );
    let mut request = core_request(false, "anything");
    closed
        .inspect_request(&request)
        .await
        .expect("inspection masked the texts");
    let error = closed
        .transform_request(&mut request)
        .await
        .expect_err("a flipped rejection must refuse under fail closed");
    assert!(
        matches!(&error, EngineError::Internal(message) if message.contains("verdict changed")),
        "got {error:?}"
    );

    let open = Guardrail::masking(
        Arc::new(FlipToRejectRule {
            calls: AtomicUsize::new(0),
        }),
        FailPolicy::Open,
    );
    let mut request = core_request(false, "anything");
    open.inspect_request(&request)
        .await
        .expect("inspection masked the texts");
    open.transform_request(&mut request)
        .await
        .expect("open keeps serving");
    assert_eq!(
        request_texts(&request).collect::<Vec<_>>(),
        request_texts(&core_request(false, "anything")).collect::<Vec<_>>(),
        "open leaves the text unchanged when the verdict flips"
    );
}

#[tokio::test]
async fn modes_declare_what_a_guard_sees() {
    let post_hoc = Guardrail::post_hoc(
        Arc::new(PatternRule::deny("never", "never").expect("rule")),
        FailPolicy::Closed,
    );
    // A PostHoc guard never judges requests, even matching ones.
    assert!(matches!(
        post_hoc
            .inspect_request(&core_request(false, "never"))
            .await,
        Ok(GuardDecision::Allow)
    ));
    assert!(matches!(post_hoc.mode(), GuardMode::PostHoc));
}

/// A tracing subscriber that collects warn-level event messages, so the
/// fail-open path's warning is observable in-process. It installs as the
/// process-global default on purpose: warn events are gated by a
/// process-global per-callsite interest cache, and a subscriber that is
/// only thread-local loses to sibling tests firing the same callsite
/// without one (their first registration can cache `Interest::never`,
/// which silences the event for every later observer). Stray sibling
/// events may land in the capture; assertions read the events emitted
/// after the test installed the subscriber.
#[derive(Debug, Default, Clone)]
struct WarnCapture {
    messages: Arc<std::sync::Mutex<Vec<String>>>,
}

struct WarnMessage {
    message: Option<String>,
}

impl tracing::field::Visit for WarnMessage {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" {
            self.message = Some(value.to_owned());
        }
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message = Some(format!("{value:?}"));
        }
    }
}

impl tracing::Subscriber for WarnCapture {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _attrs: &tracing::span::Attributes<'_>) -> tracing::Id {
        tracing::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::Id, _follows: &tracing::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        if *event.metadata().level() != tracing::Level::WARN {
            return;
        }
        let mut visitor = WarnMessage { message: None };
        event.record(&mut visitor);
        if let Some(message) = visitor.message {
            self.messages.lock().expect("capture lock").push(message);
        }
    }

    fn enter(&self, _span: &tracing::Id) {}

    fn exit(&self, _span: &tracing::Id) {}

    fn clone_span(&self, id: &tracing::Id) -> tracing::Id {
        id.clone()
    }
}

/// A mask rule wired into a deny-only guard is a misconfiguration: the
/// guard can never redact, so under `FailPolicy::Closed` the matching
/// request is refused instead of passing unredacted with no signal.
#[tokio::test]
async fn a_mask_rule_in_a_deny_only_guard_is_refused_under_fail_closed() {
    let rule = PatternRule::mask(r"sk-[a-z0-9]{8,}", "[REDACTED]").expect("rule");
    let guard = Guardrail::deny_only(Arc::new(rule), FailPolicy::Closed);

    match guard
        .inspect_request(&core_request(false, "rotate sk-clientsecret77 now"))
        .await
    {
        Err(EngineError::Internal(message)) => {
            assert!(
                message.contains("non-masking guard"),
                "the refusal must name the misconfiguration, got {message}"
            );
        }
        other => {
            panic!("a mask rule in a deny-only guard must refuse under fail closed, got {other:?}")
        }
    }
}

/// The same misconfiguration under `FailPolicy::Open` keeps serving — but
/// logs a warning, never a silent pass-through of text the rule wanted
/// redacted.
#[tokio::test]
async fn a_mask_rule_in_a_deny_only_guard_is_allowed_with_a_warning_under_fail_open() {
    let rule = PatternRule::mask(r"sk-[a-z0-9]{8,}", "[REDACTED]").expect("rule");
    let guard = Guardrail::deny_only(Arc::new(rule), FailPolicy::Open);
    let capture = WarnCapture::default();
    let reader = capture.clone();
    tracing::subscriber::set_global_default(capture).expect("global warn capture");
    let observed = reader.messages.lock().expect("capture lock").len();

    let decision = guard
        .inspect_request(&core_request(false, "rotate sk-clientsecret77 now"))
        .await;
    assert!(
        matches!(decision, Ok(GuardDecision::Allow)),
        "fail open must serve the request, got {decision:?}"
    );
    let messages = reader.messages.lock().expect("capture lock").clone()[observed..].to_vec();
    assert!(
        messages
            .iter()
            .any(|message| message.contains("failing open")),
        "the misconfigured mask verdict must be logged, got {messages:?}"
    );
}

/// A post-hoc guard with a mask rule masks the completed response — the
/// response is finished, so masking is safe — and never touches requests.
#[tokio::test]
async fn a_post_hoc_masking_guard_masks_the_response() {
    let rule = PatternRule::mask(r"sk-[a-z0-9]{8,}", "[REDACTED]").expect("rule");
    let guard = Guardrail::post_hoc(Arc::new(rule), FailPolicy::Closed);

    let mut response = core_response("the upstream saw sk-upstreamsecret99");
    guard.inspect_response(&response).await.expect("allowed");
    guard
        .transform_response(&mut response)
        .await
        .expect("masked");
    match response.content.first() {
        Some(CoreContent::Text { text, .. }) => {
            assert!(!text.contains("sk-upstreamsecret99"), "got {text}");
            assert!(text.contains("[REDACTED]"), "got {text}");
        }
        other => panic!("text block expected, got {other:?}"),
    }

    let mut request = core_request(false, "rotate sk-clientsecret77 now");
    guard
        .transform_request(&mut request)
        .await
        .expect("untouched");
    assert_eq!(
        request_texts(&request).collect::<Vec<_>>(),
        request_texts(&core_request(false, "rotate sk-clientsecret77 now")).collect::<Vec<_>>(),
        "a post-hoc guard never touches the request"
    );
}

// ---------------------------------------------------------------------------
// Placeholders and what a rule sees.

fn digest_rule(pattern: &str, key: &Arc<DigestKey>) -> PatternRule {
    PatternRule::new(
        pattern,
        RuleAction::Mask {
            placeholder: Placeholder::Digest(Arc::clone(key)),
        },
        RuleScope::Requests,
        "digest rule",
    )
    .expect("rule")
}

async fn masked_text(rule: &PatternRule, text: &str) -> String {
    match rule.check_request_text(text).await.expect("the rule runs") {
        GuardVerdict::Mask(masked) => masked,
        other => panic!("expected a mask, got {other:?}"),
    }
}

fn key_at(path: &std::path::Path) -> Arc<DigestKey> {
    Arc::new(DigestKey::load_or_create(path).expect("the key loads"))
}

#[tokio::test]
async fn a_value_keeps_one_digest_placeholder_across_rules_and_takes_another_under_another_key() {
    let dir = tempfile::tempdir().unwrap();
    let key = key_at(&dir.path().join("guardrails.key"));
    let first = digest_rule(r"sk-[a-z0-9]+", &key);
    let second = digest_rule(r"\bsk-[a-z0-9]+\b", &key);

    let masked = masked_text(&first, "rotate sk-clientsecret77 now").await;
    let digest = masked
        .strip_prefix("rotate [REDACTED:")
        .and_then(|rest| rest.strip_suffix("] now"))
        .unwrap_or_else(|| panic!("the text around the match must stand, got {masked}"));
    assert_eq!(digest.len(), 16, "got {masked}");
    assert!(
        digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte.is_ascii_lowercase()),
        "16 lowercase hex digits, got {masked}"
    );

    assert_eq!(
        masked_text(&first, "rotate sk-clientsecret77 now").await,
        masked
    );
    assert_eq!(
        masked_text(&second, "rotate sk-clientsecret77 now").await,
        masked
    );
    let other_value = masked_text(&first, "rotate sk-othersecret12 now").await;
    assert_ne!(other_value, masked, "another value, another placeholder");

    let other_dir = tempfile::tempdir().unwrap();
    let other_key = key_at(&other_dir.path().join("guardrails.key"));
    let under_other_key = masked_text(
        &digest_rule(r"sk-[a-z0-9]+", &other_key),
        "rotate sk-clientsecret77 now",
    )
    .await;
    assert_ne!(under_other_key, masked, "another key, another placeholder");
    assert_ne!(key, other_key, "two created key files hold two keys");
}

#[cfg(unix)]
#[test]
fn a_missing_key_file_is_created_private_and_reads_back_as_the_same_key() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("keys").join("guardrails.key");
    let key = DigestKey::load_or_create(&path).expect("the key is created");
    let mode_of = |path: &std::path::Path| {
        std::fs::metadata(path)
            .expect("metadata")
            .permissions()
            .mode()
            & 0o777
    };
    assert_eq!(mode_of(&path), 0o600, "the key file is owner-only");
    assert_eq!(
        mode_of(path.parent().expect("parent")),
        0o700,
        "a parent created for it is owner-only"
    );
    assert_eq!(
        std::fs::read(&path).expect("the file reads back").len(),
        32,
        "the file holds the key and nothing else"
    );
    assert_eq!(
        DigestKey::load_or_create(&path).expect("the created file loads"),
        key,
        "a second call reads the same key"
    );
}

#[test]
fn a_key_file_of_the_wrong_length_is_an_error_and_is_left_as_it_is() {
    let dir = tempfile::tempdir().unwrap();
    let empty: &[u8] = &[];
    let long = [7u8; 33];
    for bytes in [empty, b"short".as_slice(), long.as_slice()] {
        let path = dir.path().join(format!("{}.key", bytes.len()));
        std::fs::write(&path, bytes).unwrap();
        let error = DigestKey::load_or_create(&path)
            .expect_err("a key file of another length is never replaced");
        let shown = error.to_string();
        assert!(
            shown.contains(&format!("holds {} bytes, not 32", bytes.len()))
                && shown.contains(&path.display().to_string()),
            "the error names the length and the file: {shown}"
        );
        assert_eq!(
            std::fs::read(&path).unwrap(),
            bytes,
            "the file is left as it was"
        );
    }
}

/// Several processes starting at once on one missing key file: every one
/// ends with the same key, the file is whole, and nothing else is left.
#[test]
fn starts_that_race_on_a_missing_key_file_all_end_with_one_whole_key() {
    use std::sync::Barrier;

    let dir = tempfile::tempdir().unwrap();
    for round in 0..200u32 {
        let path = dir.path().join(format!("keys-{round}/guardrails.key"));
        let barrier = Barrier::new(4);
        let made = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..4)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        DigestKey::load_or_create(&path)
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .collect::<Vec<_>>()
        });
        assert!(
            made.iter()
                .all(|result| matches!(result, Ok(key) if key == made[0].as_ref().unwrap())),
            "round {round}: every starter got the same key, got {made:?}"
        );
        assert_eq!(
            std::fs::read(&path).unwrap().len(),
            32,
            "round {round}: the key file is whole"
        );
        let left: Vec<_> = std::fs::read_dir(path.parent().unwrap())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(
            left,
            [std::ffi::OsString::from("guardrails.key")],
            "round {round}: no staged file is left behind"
        );
    }
}

/// An existing key file that group or others can read is still used, and
/// the operator is warned by path; a file that is owner-only draws no
/// warning.
#[cfg(unix)]
#[tokio::test]
async fn a_key_file_open_to_others_is_used_with_a_warning_naming_it() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("guardrails.key");
    let key = DigestKey::load_or_create(&path).unwrap();

    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
    let logged = warnings_during(async || {
        assert_eq!(DigestKey::load_or_create(&path).unwrap(), key);
    })
    .await;
    assert!(
        logged.contains(&path.display().to_string()) && logged.contains("mode 600"),
        "the warning names the file and the fix: {logged}"
    );

    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let quiet = warnings_during(async || {
        assert_eq!(DigestKey::load_or_create(&path).unwrap(), key);
    })
    .await;
    assert!(
        quiet.is_empty(),
        "an owner-only key file draws no warning: {quiet}"
    );
}

#[tokio::test]
async fn a_fixed_placeholder_is_taken_literally() {
    let rule = PatternRule::mask(r"(sk-)([a-z]+)", "$1").expect("rule");
    assert_eq!(
        masked_text(&rule, "key sk-clientsecret here").await,
        "key $1 here"
    );
}

/// A rule reads the text inside a tool result, where an agent's command
/// output lands, like any other text.
#[tokio::test]
async fn a_rule_reads_the_text_inside_a_tool_result() {
    let rule =
        PatternRule::deny(r"sk-[a-z0-9]{8,}", "a client key is in the request").expect("rule");
    let guard = Guardrail::deny_only(Arc::new(rule), FailPolicy::Closed);

    let clean = with_tool_result(core_request(false, "run it"), "export KEY=REDACTED_VALUE");
    let texts: Vec<String> = request_texts(&clean).collect();
    assert_eq!(texts.len(), 3, "system, prompt and tool result: {texts:?}");
    assert!(matches!(
        guard.inspect_request(&clean).await,
        Ok(GuardDecision::Allow)
    ));

    let dirty = with_tool_result(
        core_request(false, "run it"),
        "export KEY=sk-clientsecret77",
    );
    match guard.inspect_request(&dirty).await {
        Ok(GuardDecision::Reject(message)) => assert!(message.contains("client key")),
        other => panic!("a match inside a tool result is a match, got {other:?}"),
    }
}

/// Masking rewrites text blocks and nothing else: a thinking block is
/// bound to its signature, tool-call input is an argument object, and
/// images and documents are opaque sources.
#[tokio::test]
async fn masking_changes_text_blocks_and_leaves_every_other_block_alone() {
    let rule = PatternRule::mask(r"sk-[a-z0-9]{8,}", "[REDACTED]").expect("rule");
    let guard = Guardrail::masking(Arc::new(rule), FailPolicy::Closed);

    let untouched = [
        CoreContent::Thinking {
            text: "sk-thinkingsecret1".to_owned(),
            signature: Some("sig-sk-signature11".to_owned()),
        },
        CoreContent::ToolUse {
            id: "toolu_9".to_owned(),
            name: "shell".to_owned(),
            input: serde_json::json!({"command": "echo sk-toolinsecret99"}),
            signature: None,
        },
        CoreContent::Image {
            source: serde_json::json!({"url": "data:;sk-imagesecret55"}),
        },
        CoreContent::Document {
            source: serde_json::json!({"text": "sk-docsecret1234"}),
        },
        CoreContent::Opaque {
            block: serde_json::json!({"type": "future_block", "data": "sk-opaquesecret77"}),
        },
    ];
    let mut request = core_request(false, "rotate sk-clientsecret77 now");
    request.messages[0]
        .content
        .splice(1..1, untouched.iter().cloned());
    request = with_tool_result(request, "export KEY=sk-clientsecret77");

    guard
        .transform_request(&mut request)
        .await
        .expect("the mask pass runs");

    let after_first_turn = &request.messages[0].content;
    assert_eq!(
        after_first_turn.first(),
        Some(&CoreContent::Text {
            text: "rotate [REDACTED] now".to_owned(),
            cache: None,
        })
    );
    assert_eq!(&after_first_turn[1..], &untouched[..]);
    match request.messages[1].content.first() {
        Some(CoreContent::ToolResult { content, .. }) => assert_eq!(
            content,
            &vec![CoreContent::Text {
                text: "export KEY=[REDACTED]".to_owned(),
                cache: None,
            }]
        ),
        other => panic!("the tool result is still a tool result, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// The warn action.

/// The warning lines the current thread writes while `probe` runs.
async fn warnings_during<F, Fut>(probe: F) -> String
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = ()>,
{
    let buffer = Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
    use tracing_subscriber::Layer as _;
    use tracing_subscriber::layer::SubscriberExt as _;
    let layer = tracing_subscriber::fmt::layer()
        .with_ansi(false)
        .with_writer(WarningBuffer(Arc::clone(&buffer)))
        .with_filter(tracing_subscriber::filter::LevelFilter::WARN);
    let subscriber = tracing_subscriber::registry().with(layer);
    {
        let _default = tracing::subscriber::set_default(subscriber);
        probe().await;
    }
    let bytes = buffer.lock().expect("buffer lock").clone();
    String::from_utf8_lossy(&bytes).into_owned()
}

#[derive(Clone)]
struct WarningBuffer(Arc<std::sync::Mutex<Vec<u8>>>);

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for WarningBuffer {
    type Writer = WarningBufferGuard<'a>;

    fn make_writer(&'a self) -> Self::Writer {
        WarningBufferGuard(self.0.lock().expect("buffer lock"))
    }
}

struct WarningBufferGuard<'a>(std::sync::MutexGuard<'a, Vec<u8>>);

impl std::io::Write for WarningBufferGuard<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn a_warn_rule_passes_the_text_and_the_stream_and_logs_the_rule_not_the_match() {
    let rule = PatternRule::new(
        r"sk-[a-z0-9]{8,}",
        RuleAction::Warn,
        RuleScope::Requests,
        "client key in the prompt",
    )
    .expect("rule");
    let guard = Guardrail::deny_only(Arc::new(rule), FailPolicy::Closed);

    let mut request = core_request(false, "rotate sk-clientsecret77 and sk-othersecret12 now");
    let before = request.clone();
    let logged = warnings_during(async || {
        assert!(matches!(
            guard.inspect_request(&request).await,
            Ok(GuardDecision::Allow)
        ));
        guard
            .transform_request(&mut request)
            .await
            .expect("a warn rule never fails a text");
        assert!(matches!(
            guard
                .inspect_request(&core_request(true, "stream sk-clientsecret77"))
                .await,
            Ok(GuardDecision::Allow)
        ));
    })
    .await;
    assert_eq!(request, before, "a warn rule changes nothing");
    assert!(
        logged.contains("client key in the prompt") && logged.contains("hits=2"),
        "the warning names the rule and counts the matches: {logged}"
    );
    assert!(
        !logged.contains("clientsecret77") && !logged.contains("othersecret12"),
        "the warning never carries the matched text: {logged}"
    );

    let quiet = warnings_during(async || {
        assert!(matches!(
            guard
                .inspect_request(&core_request(false, "nothing to see"))
                .await,
            Ok(GuardDecision::Allow)
        ));
    })
    .await;
    assert!(quiet.is_empty(), "no match, no warning: {quiet}");
}

// ---------------------------------------------------------------------------
// Through a real engine against a loopback upstream.

fn test_config() -> AppConfig {
    AppConfig {
        server: ServerConfig {
            bind: "127.0.0.1:0".parse().expect("bind"),
            request_timeout: Duration::from_secs(30),
            shutdown_timeout: Duration::from_secs(5),
            log_level: "info".to_owned(),
            hot_reload: false,
            allowed_origins: None,
            server_name: "guardrails-test".to_owned(),
            rate_limit_rpm: 1000,
            trust_forwarded_headers: false,
            log_format: Default::default(),
            admin_bind: None,
            admin_on_main_listener: false,
            endpoint_families: Default::default(),
            upstream_timeouts: Default::default(),
            bare_v1: Default::default(),
            ollama: Default::default(),
            tls: None,
            preflight: Default::default(),
            semantic_cache: Default::default(),
            guardrails: Default::default(),
            cache: Default::default(),
            idempotency: Default::default(),
            metrics: Default::default(),
        },
        auth: Default::default(),
        storage: None,
        replica: None,
        mcp: None,
    }
}

/// A fake upstream that records the request body and echoes a response
/// containing a secret, so both masking directions are observable.
async fn spawn_upstream() -> (String, Arc<Mutex<Vec<serde_json::Value>>>) {
    let captured: Arc<Mutex<Vec<serde_json::Value>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&captured);
    let app = Router::new().route(
        "/{*path}",
        axum::routing::post(move |body: String| {
            let sink = Arc::clone(&sink);
            async move {
                let value: serde_json::Value = serde_json::from_str(&body).unwrap_or_default();
                sink.lock().await.push(value);
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "application/json")],
                    r#"{"id":"msg_h","type":"message","role":"assistant","content":[{"type":"text","text":"the upstream saw sk-upstreamsecret99"}],"model":"claude-sonnet-4-6","stop_reason":"end_turn","stop_sequence":null,"usage":{"input_tokens":10,"output_tokens":4}}"#,
                )
                    .into_response()
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, app).await {
            tracing::trace!(%error, "fake upstream stopped");
        }
    });
    (format!("http://{addr}/v1/messages"), captured)
}

async fn engine_with(
    guard: Arc<dyn Guard>,
) -> (Engine, String, Arc<Mutex<Vec<serde_json::Value>>>) {
    engine_with_guards(vec![guard]).await
}

async fn engine_with_guards(
    guards: Vec<Arc<dyn Guard>>,
) -> (Engine, String, Arc<Mutex<Vec<serde_json::Value>>>) {
    let (endpoint, captured) = spawn_upstream().await;
    let mut adapters = std::collections::HashMap::new();
    adapters.insert(
        "messages".to_owned(),
        ProviderAdapterConfig {
            protocol: "anthropic_messages".to_owned(),
            endpoint: endpoint.clone(),
            headers: Arc::new(std::collections::HashMap::new()),
            forward_inbound_headers: None,
            lossy: false,
        },
    );
    let provider = ProviderConfig {
        name: "fake".to_owned(),
        api_key: secrecy::SecretString::from("upstream-key"),
        auth_style: AuthStyle::XApiKey,
        passthrough_auth: false,
        api_keys: None,
        retry: None,
        egress: None,
        adapters,
        routes: ProviderRoutesConfig {
            messages: Some("messages".to_owned()),
            ..Default::default()
        },
        model_aliases: std::collections::HashMap::new(),
        discovery: None,
        catalog: None,
        pricing: Default::default(),
        concurrency: None,
        pricing_sync: None,
        prompt_cache: None,
    };
    let registry = ProviderRegistry::from_providers(vec![provider]).expect("registry");
    let mut builder = EngineBuilder::new(test_config())
        .providers(Arc::new(registry))
        .event_bus(Arc::new(NoopBus) as Arc<dyn EventBus>);
    for guard in guards {
        builder = builder.guard(guard);
    }
    let engine = builder.build().expect("engine builds");
    (engine, endpoint, captured)
}

fn engine_request(core: CoreRequest) -> EngineRequest {
    engine_request_on(
        core,
        serde_json::json!({"model": "claude-sonnet-4-6", "max_tokens": 64}),
    )
}

/// An Anthropic-dialect request whose raw client body is `wire`: with a
/// same-format upstream, those bytes are what the passthrough would send.
fn engine_request_on(core: CoreRequest, wire: serde_json::Value) -> EngineRequest {
    EngineRequest::new(
        "fake",
        ProviderRouteKind::Messages,
        ClientDialect::Anthropic,
        core,
        InboundRequest {
            auth: None,
            headers: Default::default(),
            wire: llm_proxy_adapters::ClientWireRequest::new(
                llm_proxy_adapters::ClientWireFormat::AnthropicMessages,
                wire,
            ),
        },
    )
    .with_request_id("req-g")
    .with_caller("caller-g")
    .with_body_hash("hash-g")
}

/// A secret that appears only inside a tool result, where an agent's
/// command output lands, reaches a same-format upstream masked. The
/// rewrite sits outside the top-level text blocks, so the re-encode signal
/// has to see it, or the raw passthrough carries the secret.
#[tokio::test]
async fn a_match_inside_a_tool_result_reaches_a_same_format_upstream_masked() {
    let rule = PatternRule::mask(r"sk-[a-z0-9]{8,}", "[REDACTED]").expect("rule");
    let guard = Arc::new(Guardrail::masking(Arc::new(rule), FailPolicy::Closed));
    let (engine, _endpoint, captured) = engine_with(guard).await;

    let output = "export KEY=sk-clientsecret77";
    let wire = serde_json::json!({
        "model": "claude-sonnet-4-6",
        "max_tokens": 64,
        "messages": [
            {"role": "user", "content": "run it"},
            {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "toolu_1", "content": output},
            ]},
        ],
    });
    engine
        .execute(engine_request_on(
            with_tool_result(core_request(false, "run it"), output),
            wire,
        ))
        .await
        .expect("request served");

    let upstream_text = captured
        .lock()
        .await
        .pop()
        .expect("upstream saw a request")
        .to_string();
    assert!(
        !upstream_text.contains("sk-clientsecret77"),
        "the tool result's secret reached the upstream: {upstream_text}"
    );
    assert!(
        upstream_text.contains("[REDACTED]"),
        "the masked core reached the upstream: {upstream_text}"
    );
}

/// The done-when of the masking path: the secret never reaches the
/// upstream, and the upstream's secret never reaches the client.
#[tokio::test]
async fn the_engine_masks_both_directions_against_a_live_upstream() {
    let rule = PatternRule::mask(r"sk-[a-z0-9]{8,}", "[REDACTED]").expect("rule");
    let guard = Arc::new(Guardrail::masking(Arc::new(rule), FailPolicy::Closed));
    let (engine, _endpoint, captured) = engine_with(guard).await;

    let response = engine
        .execute(engine_request(core_request(
            false,
            "rotate sk-clientsecret77 now",
        )))
        .await
        .expect("request served");
    let upstream_body = captured.lock().await.pop().expect("upstream saw a request");
    let upstream_text = upstream_body.to_string();
    assert!(
        !upstream_text.contains("sk-clientsecret77"),
        "the client's secret never reaches the upstream, got {upstream_text}"
    );
    assert!(
        upstream_text.contains("[REDACTED]"),
        "the placeholder reached the upstream"
    );
    match response.core.content.first() {
        Some(CoreContent::Text { text, .. }) => {
            assert!(!text.contains("sk-upstreamsecret99"), "got {text}");
            assert!(text.contains("[REDACTED]"), "got {text}");
        }
        other => panic!("text block expected, got {other:?}"),
    }
}

/// The pattern appears only in the model's output: the request is clean
/// (so nothing forces a core re-encode) and the same-format passthrough is
/// eligible — it must still be suppressed, or the client would receive the
/// raw upstream bytes with the secret while the cache and ledger hold the
/// masked core.
#[tokio::test]
async fn a_response_only_masking_reaches_the_same_format_client_masked() {
    let rule = PatternRule::mask(r"sk-[a-z0-9]{8,}", "[REDACTED]").expect("rule");
    let guard = Arc::new(Guardrail::masking(Arc::new(rule), FailPolicy::Closed));
    let (engine, _endpoint, _captured) = engine_with(guard).await;

    let response = engine
        .execute(engine_request(core_request(
            false,
            "a perfectly clean prompt",
        )))
        .await
        .expect("request served");
    assert!(
        response.raw_body.is_none(),
        "the same-format raw passthrough must not carry the unmasked upstream bytes, got {:?}",
        response
            .raw_body
            .as_deref()
            .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
    );
    match response.core.content.first() {
        Some(CoreContent::Text { text, .. }) => {
            assert!(!text.contains("sk-upstreamsecret99"), "got {text}");
            assert!(text.contains("[REDACTED]"), "got {text}");
        }
        other => panic!("text block expected, got {other:?}"),
    }
}

/// Guards run in the order they were added, and each judges what the ones
/// before it left: a deny guard ahead of a masking guard sees the text the
/// mask would have replaced and refuses it; behind it, the mask has already
/// replaced the text and the request goes on masked.
#[tokio::test]
async fn guards_run_in_order_over_what_the_earlier_ones_left() {
    let deny = || {
        Arc::new(Guardrail::deny_only(
            Arc::new(PatternRule::deny(r"sk-[a-z0-9]{8,}", "no client keys").expect("rule")),
            FailPolicy::Closed,
        )) as Arc<dyn Guard>
    };
    let mask = || {
        Arc::new(Guardrail::masking(
            Arc::new(PatternRule::mask(r"sk-[a-z0-9]{8,}", "[REDACTED]").expect("rule")),
            FailPolicy::Closed,
        )) as Arc<dyn Guard>
    };
    let prompt = "rotate sk-clientsecret77 now";

    let (engine, _endpoint, captured) = engine_with_guards(vec![deny(), mask()]).await;
    let error = engine
        .execute(engine_request(core_request(false, prompt)))
        .await
        .expect_err("the deny guard comes first and sees the text");
    assert!(
        matches!(&error, EngineError::InvalidRequest(message) if message.contains("no client keys")),
        "got {error:?}"
    );
    assert!(
        captured.lock().await.is_empty(),
        "nothing reached the upstream"
    );

    let (engine, _endpoint, captured) = engine_with_guards(vec![mask(), deny()]).await;
    engine
        .execute(engine_request(core_request(false, prompt)))
        .await
        .expect("the mask comes first, and the deny guard then sees a placeholder");
    let upstream = captured
        .lock()
        .await
        .pop()
        .expect("upstream saw a request")
        .to_string();
    assert!(
        !upstream.contains("sk-clientsecret77") && upstream.contains("[REDACTED]"),
        "the masked text went on: {upstream}"
    );
}

/// A denied request never reaches the upstream at all.
#[tokio::test]
async fn the_engine_refuses_a_denied_request_before_egress() {
    let rule = PatternRule::deny(r"\bforbidden-topic\b", "topic is not allowed").expect("rule");
    let guard = Arc::new(Guardrail::deny_only(Arc::new(rule), FailPolicy::Closed));
    let (engine, _endpoint, captured) = engine_with(guard).await;

    let error = engine
        .execute(engine_request(core_request(
            false,
            "tell me about forbidden-topic",
        )))
        .await
        .expect_err("denied");
    assert!(
        matches!(error, EngineError::InvalidRequest(ref message) if message.contains("not allowed")),
        "got {error:?}"
    );
    assert!(
        captured.lock().await.is_empty(),
        "the denied request never reached the upstream"
    );
}

/// The plan's stream rule through the engine: a masking guard refuses a
/// streaming request before egress, naming the chunk reason.
#[tokio::test]
async fn the_engine_refuses_a_streaming_request_under_a_masking_guard() {
    let rule = PatternRule::mask(r"sk-[a-z0-9]{8,}", "[REDACTED]").expect("rule");
    let guard = Arc::new(Guardrail::masking(Arc::new(rule), FailPolicy::Closed));
    let (engine, _endpoint, captured) = engine_with(guard).await;

    let error = engine
        .execute_stream(engine_request(core_request(
            true,
            "stream sk-clientsecret77",
        )))
        .await
        .expect_err("streams are refused under masking guards");
    assert!(
        matches!(&error, EngineError::InvalidRequest(message) if message.contains("chunk")),
        "got {error:?}"
    );
    assert!(
        captured.lock().await.is_empty(),
        "the refused stream never reached the upstream"
    );
}

#[tokio::test]
async fn a_response_deny_rule_rejects_text_accumulated_across_stream_deltas() {
    use llm_proxy_protocol::core::CoreEvent;
    let rule = PatternRule::new(
        "secret-pattern",
        RuleAction::Deny,
        RuleScope::Responses,
        "response denied",
    )
    .expect("rule");
    let guard = Guardrail::post_hoc(Arc::new(rule), FailPolicy::Closed);

    let first = guard
        .inspect_event(
            StreamId::new(1),
            &CoreEvent::TextDelta {
                index: 0,
                text: "the secret-".to_owned(),
            },
        )
        .await
        .expect("first delta inspected");
    assert!(
        matches!(first, GuardDecision::Allow),
        "the pattern is split across deltas, got {first:?}"
    );

    let second = guard
        .inspect_event(
            StreamId::new(1),
            &CoreEvent::TextDelta {
                index: 0,
                text: "pattern arrived".to_owned(),
            },
        )
        .await
        .expect("second delta inspected");
    assert!(
        matches!(&second, GuardDecision::Reject(message) if message.contains("response denied")),
        "the accumulated text matches on the completing delta, got {second:?}"
    );
}

#[tokio::test]
async fn a_response_rule_allows_benign_deltas_and_resets_at_stream_end() {
    use llm_proxy_protocol::core::{CoreEvent, StopReason};
    let rule = PatternRule::new(
        "secret-pattern",
        RuleAction::Deny,
        RuleScope::Responses,
        "response denied",
    )
    .expect("rule");
    let guard = Guardrail::post_hoc(Arc::new(rule), FailPolicy::Closed);

    // Stream one ends with an incomplete pattern: allowed, and its text
    // must not carry into the next stream on the same guard.
    for event in [
        CoreEvent::TextDelta {
            index: 0,
            text: "secret-".to_owned(),
        },
        CoreEvent::MessageStop {
            stop_reason: StopReason::EndTurn,
            stop_sequence: None,
        },
    ] {
        let decision = guard
            .inspect_event(StreamId::new(1), &event)
            .await
            .expect("inspected");
        assert!(
            matches!(decision, GuardDecision::Allow),
            "event {event:?} got {decision:?}"
        );
    }
    let next_stream = guard
        .inspect_event(
            StreamId::new(1),
            &CoreEvent::TextDelta {
                index: 0,
                text: "pattern alone".to_owned(),
            },
        )
        .await
        .expect("next stream inspected");
    assert!(
        matches!(next_stream, GuardDecision::Allow),
        "accumulation resets per stream, so the halves never combine, got {next_stream:?}"
    );
}

#[tokio::test]
async fn a_response_warn_rule_warns_but_allows_streamed_text() {
    use llm_proxy_protocol::core::CoreEvent;
    let rule = PatternRule::new(
        "warn-word",
        RuleAction::Warn,
        RuleScope::Responses,
        "warn label",
    )
    .expect("rule");
    let guard = Guardrail::post_hoc(Arc::new(rule), FailPolicy::Closed);
    let decision = guard
        .inspect_event(
            StreamId::new(1),
            &CoreEvent::TextDelta {
                index: 0,
                text: "a warn-word here".to_owned(),
            },
        )
        .await
        .expect("inspected");
    assert!(
        matches!(decision, GuardDecision::Allow),
        "warn never rejects, got {decision:?}"
    );
}

#[tokio::test]
async fn interleaved_streams_keep_separate_guard_accumulations() {
    use llm_proxy_engine::StreamId;
    use llm_proxy_protocol::core::CoreEvent;
    let rule = PatternRule::new(
        "secret-pattern",
        RuleAction::Deny,
        RuleScope::Responses,
        "response denied",
    )
    .expect("rule");
    let guard = Guardrail::post_hoc(Arc::new(rule), FailPolicy::Closed);
    let stream_a = StreamId::new(1);
    let stream_b = StreamId::new(2);
    let text = |text: &str| CoreEvent::TextDelta {
        index: 0,
        text: text.to_owned(),
    };

    // Stream A starts a split pattern.
    let decision = guard
        .inspect_event(stream_a, &text("secret-"))
        .await
        .expect("stream a first delta");
    assert!(matches!(decision, GuardDecision::Allow), "{decision:?}");

    // Stream B starts and runs benign traffic in between: it must neither
    // clear A's accumulation nor combine its own text with A's.
    let decision = guard
        .inspect_event(
            stream_b,
            &CoreEvent::MessageStart {
                id: None,
                model: llm_proxy_protocol::core::ModelRef {
                    requested: "m".to_owned(),
                    upstream: None,
                },
            },
        )
        .await
        .expect("stream b start");
    assert!(matches!(decision, GuardDecision::Allow), "{decision:?}");
    let decision = guard
        .inspect_event(stream_b, &text("benign pattern words"))
        .await
        .expect("stream b delta");
    assert!(matches!(decision, GuardDecision::Allow), "{decision:?}");

    // Stream A completes its pattern: still rejected on its own stream.
    let decision = guard
        .inspect_event(stream_a, &text("pattern"))
        .await
        .expect("stream a completing delta");
    assert!(
        matches!(&decision, GuardDecision::Reject(message) if message.contains("response denied")),
        "A's split pattern survives B's activity, got {decision:?}"
    );

    // Stream B is unaffected by A's rejection.
    let decision = guard
        .inspect_event(stream_b, &text("more benign"))
        .await
        .expect("stream b after a rejected");
    assert!(matches!(decision, GuardDecision::Allow), "{decision:?}");

    // end_stream drops a stream's state: a half pattern left behind by a
    // stream the engine has ended cannot complete in a later stream.
    let decision = guard
        .inspect_event(stream_a, &text("secret-"))
        .await
        .expect("stream a new half pattern");
    assert!(matches!(decision, GuardDecision::Allow), "{decision:?}");
    guard.end_stream(stream_a).await;
    let decision = guard
        .inspect_event(stream_a, &text("pattern"))
        .await
        .expect("delta after end_stream");
    assert!(
        matches!(decision, GuardDecision::Allow),
        "end_stream dropped the half pattern, got {decision:?}"
    );
}
