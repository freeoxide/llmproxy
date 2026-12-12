//! Post-commit streaming terminal-row tests (E2-2): exactly one terminal
//! ledger row per stream, trailing decode errors surfaced, in-band
//! upstream errors sanitised before they reach the client.

#![cfg(test)]

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::post;
use futures::StreamExt;
use llm_proxy_adapters::{
    AnthropicAdapter, ClientWireFormat, ClientWireRequest, ProtocolName, ProviderAdapter,
    ProviderAdapterTarget, ProviderError, ProviderStreamDecoder, ProxyRequest, SseFrame,
};
use llm_proxy_core::{
    AppConfig, AuthStyle, ProviderAdapterConfig, ProviderConfig, ProviderRegistry,
    ProviderRouteKind, ProviderRoutesConfig, ServerConfig,
};
use llm_proxy_engine::{ClientDialect, Engine, EngineBuilder, EngineRequest, InboundRequest};
use llm_proxy_protocol::core::{
    CoreContent, CoreEvent, CoreMessage, CoreRequest, CoreRole, ModelRef, SamplingOptions,
};
use llm_proxy_storage::{EventBus, ProxyEvent, RecordingBus};

async fn spawn_upstream(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let addr = listener.local_addr().expect("fake upstream addr");
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, app).await {
            tracing::trace!(%error, "fake upstream stopped");
        }
    });
    format!("http://{addr}/v1/messages")
}

fn test_config() -> AppConfig {
    AppConfig {
        server: ServerConfig {
            bind: "127.0.0.1:0".parse().expect("bind addr"),
            request_timeout: Duration::from_secs(30),
            shutdown_timeout: Duration::from_secs(5),
            log_level: "info".to_owned(),
            hot_reload: false,
            allowed_origins: None,
            server_name: "engine-test".to_owned(),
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

fn provider(endpoint: String, protocol: &str) -> ProviderConfig {
    let mut adapters = std::collections::HashMap::new();
    adapters.insert(
        "messages".to_owned(),
        ProviderAdapterConfig {
            protocol: protocol.to_owned(),
            endpoint,
            headers: Arc::new(std::collections::HashMap::new()),
            forward_inbound_headers: None,
            lossy: false,
        },
    );
    ProviderConfig {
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
            chat_completions: None,
            ..Default::default()
        },
        model_aliases: std::collections::HashMap::new(),
        discovery: None,
        catalog: None,
        pricing: Default::default(),
        concurrency: None,
        pricing_sync: None,
        prompt_cache: None,
    }
}

fn engine_request(request_id: &str) -> EngineRequest {
    EngineRequest::new(
        "fake",
        ProviderRouteKind::Messages,
        ClientDialect::Anthropic,
        CoreRequest {
            model: ModelRef {
                requested: "claude-sonnet-4-6".to_owned(),
                upstream: None,
            },
            messages: vec![CoreMessage {
                role: CoreRole::User,
                content: vec![CoreContent::Text {
                    text: "hello".to_owned(),
                    cache: None,
                }],
            }],
            system: Vec::new(),
            tools: Vec::new(),
            tool_choice: None,
            sampling: SamplingOptions::default(),
            stream: true,
            metadata: Default::default(),
            provider_hints: Default::default(),
        },
        InboundRequest {
            auth: None,
            headers: Default::default(),
            wire: ClientWireRequest::new(
                ClientWireFormat::AnthropicMessages,
                serde_json::json!({}),
            ),
        },
    )
    .with_request_id(request_id.to_owned())
    .with_body_hash(format!("hash-{request_id}"))
}

fn build_engine(endpoint: String, bus: Arc<RecordingBus>) -> Engine {
    let registry = ProviderRegistry::from_providers(vec![provider(endpoint, "anthropic_messages")])
        .expect("provider registry");
    EngineBuilder::new(test_config())
        .providers(Arc::new(registry))
        .event_bus(bus as Arc<dyn EventBus>)
        .build()
        .expect("engine builds")
}

fn sse_router(frames: Vec<String>) -> Router {
    Router::new().route(
        "/{*path}",
        post(move || {
            let frames = frames.clone();
            async move {
                let body_stream = futures::stream::iter(
                    frames
                        .into_iter()
                        .map(|frame| Ok::<_, std::convert::Infallible>(bytes::Bytes::from(frame))),
                );
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Body::from_stream(body_stream),
                )
                    .into_response()
            }
        }),
    )
}

fn sse_router_throttled(frames: Vec<String>, delay: Duration) -> Router {
    Router::new().route(
        "/{*path}",
        post(move || {
            let frames = frames.clone();
            async move {
                let body_stream = futures::stream::iter(
                    frames
                        .into_iter()
                        .map(|frame| Ok::<_, std::convert::Infallible>(bytes::Bytes::from(frame))),
                )
                .then(move |chunk| async move {
                    tokio::time::sleep(delay).await;
                    chunk
                });
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Body::from_stream(body_stream),
                )
                    .into_response()
            }
        }),
    )
}

const START: &str = "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_s\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"model\":\"claude-sonnet-4-6\",\"stop_reason\":null,\"stop_sequence\":null,\"usage\":{\"input_tokens\":7,\"output_tokens\":0}}}\n\n";
const TEXT_HI: &str = "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}\n\n";
const STOP: &str = "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n";

async fn collect(engine: &Engine, request_id: &str) -> Vec<CoreEvent> {
    let stream = engine
        .execute_stream(engine_request(request_id))
        .await
        .expect("stream commits");
    let mut all = stream.head;
    let mut tail = stream.tail;
    while let Some(event) = tail.next().await {
        all.push(event);
    }
    all
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Terminal {
    Completed(i32),
    Failed(String, String, i32),
}

fn terminal_rows(bus: &RecordingBus, request_id: &str) -> Vec<Terminal> {
    bus.snapshot()
        .into_iter()
        .filter_map(|event| match event {
            ProxyEvent::ResponseCompleted(row) if row.request_id == request_id => {
                Some(Terminal::Completed(row.usage.output_tokens))
            }
            ProxyEvent::ResponseFailed(row) if row.request_id == request_id => {
                Some(Terminal::Failed(
                    row.error_kind,
                    row.message,
                    row.usage.as_ref().map_or(-1, |usage| usage.output_tokens),
                ))
            }
            _ => None,
        })
        .collect()
}

fn error_messages(events: &[CoreEvent]) -> Vec<String> {
    events
        .iter()
        .filter_map(|event| match event {
            CoreEvent::Error { error } => Some(error.message().to_owned()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn an_in_band_error_followed_by_usage_writes_exactly_one_failure_row() {
    let frames = vec![
        START.to_owned(),
        TEXT_HI.to_owned(),
        "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"overloaded\"}}\n\n".to_owned(),
        "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\",\"stop_sequence\":null},\"usage\":{\"output_tokens\":9}}\n\n".to_owned(),
        STOP.to_owned(),
    ];
    let endpoint = spawn_upstream(sse_router(frames)).await;
    let bus = Arc::new(RecordingBus::new());
    let engine = build_engine(endpoint, Arc::clone(&bus));

    let events = collect(&engine, "req-usage-after-error").await;
    assert_eq!(
        error_messages(&events).len(),
        1,
        "one in-band error: {events:?}"
    );

    let rows = terminal_rows(&bus, "req-usage-after-error");
    assert_eq!(rows.len(), 1, "exactly one terminal row: {rows:?}");
    match &rows[0] {
        Terminal::Failed(_, _, output) => assert_eq!(
            *output, 9,
            "the one deferred row carries the final billed usage reported after the error"
        ),
        other => panic!("the row must be the failure, got {other:?}"),
    }
}

#[tokio::test]
async fn client_disconnect_after_an_in_band_error_writes_one_terminal_row() {
    let frames = vec![
        START.to_owned(),
        TEXT_HI.to_owned(),
        "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"overloaded\"}}\n\n".to_owned(),
        STOP.to_owned(),
    ];
    let endpoint = spawn_upstream(sse_router_throttled(frames, Duration::from_millis(200))).await;
    let bus = Arc::new(RecordingBus::new());
    let engine = build_engine(endpoint, Arc::clone(&bus));

    let stream = engine
        .execute_stream(engine_request("req-disconnect-after-error"))
        .await
        .expect("stream commits");
    let mut all = stream.head;
    let mut tail = stream.tail;
    loop {
        let event = tail.next().await.expect("the in-band error arrives");
        let is_error = matches!(event, CoreEvent::Error { .. });
        all.push(event);
        if is_error {
            break;
        }
    }
    drop(tail);
    tokio::time::sleep(Duration::from_millis(700)).await;

    let rows = terminal_rows(&bus, "req-disconnect-after-error");
    assert_eq!(
        rows.len(),
        1,
        "exactly one terminal row after disconnect: {rows:?}; events {all:?}"
    );
}

#[tokio::test]
async fn a_truncated_stream_writes_one_failure_row() {
    let endpoint = spawn_upstream(sse_router(vec![
        START.to_owned(),
        TEXT_HI.to_owned(),
        USAGE3.to_owned(),
    ]))
    .await;
    let bus = Arc::new(RecordingBus::new());
    let engine = build_engine(endpoint, Arc::clone(&bus));

    let events = collect(&engine, "req-truncated").await;
    assert_eq!(
        error_messages(&events).len(),
        1,
        "one truncation error in-band: {events:?}"
    );
    assert!(
        events
            .iter()
            .any(|event| matches!(event, CoreEvent::MessageStop { .. })),
        "framing ends with a terminal: {events:?}"
    );
    let rows = terminal_rows(&bus, "req-truncated");
    assert_eq!(rows.len(), 1, "exactly one terminal row: {rows:?}");
    match &rows[0] {
        Terminal::Failed(_, _, output) => {
            assert_eq!(*output, 3, "the deferred row carries the reported usage");
        }
        other => panic!("truncation is a failure: {other:?}"),
    }
}

#[tokio::test]
async fn an_in_band_error_message_reaches_the_client_sanitised() {
    let token = "abcdefghijklmnopqrstuvwx123456";
    let frames = vec![
        START.to_owned(),
        TEXT_HI.to_owned(),
        format!(
            "event: error\ndata: {{\"type\":\"error\",\"error\":{{\"type\":\"authentication_error\",\"message\":\"Incorrect API key provided: Bearer {token}\"}}}}\n\n"
        ),
        STOP.to_owned(),
    ];
    let endpoint = spawn_upstream(sse_router(frames)).await;
    let bus = Arc::new(RecordingBus::new());
    let engine = build_engine(endpoint, Arc::clone(&bus));

    let events = collect(&engine, "req-bearer").await;
    let messages = error_messages(&events);
    assert_eq!(messages.len(), 1, "one in-band error: {events:?}");
    assert!(
        !messages[0].contains(token),
        "the credential must not reach the client: {}",
        messages[0]
    );
    assert!(
        !messages[0].contains("Bearer"),
        "the bearer prefix must not reach the client: {}",
        messages[0]
    );
    let rows = terminal_rows(&bus, "req-bearer");
    assert_eq!(rows.len(), 1, "exactly one terminal row: {rows:?}");
}

/// A decoder that really errors on a marker frame: the built-in decoders
/// swallow malformed JSON, so a trailing-frame decode error cannot be
/// produced through them.
#[derive(Debug)]
struct BoomDecoder {
    inner: Box<dyn ProviderStreamDecoder + Send>,
}

impl ProviderStreamDecoder for BoomDecoder {
    fn decode_frame(&mut self, frame: &SseFrame) -> Result<Vec<CoreEvent>, ProviderError> {
        if frame.data.contains("E2_BOOM") {
            return Err(ProviderError::SseFraming("boom-cause-marker".to_owned()));
        }
        self.inner.decode_frame(frame)
    }
    fn finish(&mut self) -> Result<Vec<CoreEvent>, ProviderError> {
        self.inner.finish()
    }
    fn saw_terminal(&self) -> bool {
        self.inner.saw_terminal()
    }
}

#[derive(Debug)]
struct BoomAdapter {
    inner: AnthropicAdapter,
}

impl ProviderAdapter for BoomAdapter {
    fn protocol(&self) -> ProtocolName {
        ProtocolName::new("e2_boom_stream")
    }
    fn encode_request(
        &self,
        core: &CoreRequest,
        target: &ProviderAdapterTarget,
        client: &ClientWireRequest,
    ) -> Result<ProxyRequest, ProviderError> {
        self.inner.encode_request(core, target, client)
    }
    fn decode_response(
        &self,
        bytes: &[u8],
        target: &ProviderAdapterTarget,
    ) -> Result<llm_proxy_protocol::core::CoreResponse, ProviderError> {
        self.inner.decode_response(bytes, target)
    }
    fn new_stream_decoder(
        &self,
        target: &ProviderAdapterTarget,
    ) -> Box<dyn ProviderStreamDecoder + Send> {
        Box::new(BoomDecoder {
            inner: Box::new(self.inner.new_stream_decoder(target)),
        })
    }
}

fn build_boom_engine(endpoint: String, bus: Arc<RecordingBus>) -> Engine {
    let registry = ProviderRegistry::from_providers(vec![provider(endpoint, "e2_boom_stream")])
        .expect("provider registry");
    EngineBuilder::new(test_config())
        .providers(Arc::new(registry))
        .adapters({
            let mut adapters = llm_proxy_adapters::ProviderAdapterRegistry::new();
            adapters
                .register(Arc::new(BoomAdapter {
                    inner: AnthropicAdapter::new(),
                }))
                .expect("register boom adapter");
            Arc::new(adapters)
        })
        .event_bus(bus as Arc<dyn EventBus>)
        .build()
        .expect("engine builds")
}

#[tokio::test]
async fn a_trailing_frame_decode_error_is_surfaced_not_a_clean_end() {
    let frames = vec![
        START.to_owned(),
        TEXT_HI.to_owned(),
        USAGE3.to_owned(),
        STOP.to_owned(),
        // No blank line: this frame only completes at sse_framer.finish(),
        // after the upstream EOF, where the decoder really errors.
        "data: {\"type\":\"E2_BOOM\"}".to_owned(),
    ];
    let endpoint = spawn_upstream(sse_router(frames)).await;
    let bus = Arc::new(RecordingBus::new());
    let engine = build_boom_engine(endpoint, Arc::clone(&bus));

    let events = collect(&engine, "req-trailing-boom").await;
    let messages = error_messages(&events);
    assert_eq!(
        messages.len(),
        1,
        "the trailing error reaches the client in-band: {events:?}"
    );
    let rows = terminal_rows(&bus, "req-trailing-boom");
    assert_eq!(rows.len(), 1, "exactly one terminal row: {rows:?}");
    match &rows[0] {
        Terminal::Failed(_, message, output) => {
            assert!(
                message.contains("boom-cause-marker"),
                "the cause is in the failure row: {message}"
            );
            assert_eq!(*output, 3, "the deferred row carries the reported usage");
        }
        other => panic!("a trailing decode error is a failure, not a clean end: {other:?}"),
    }
}

#[tokio::test]
async fn a_decode_error_mid_stream_writes_one_failure_row() {
    let frames = vec![
        START.to_owned(),
        TEXT_HI.to_owned(),
        USAGE3.to_owned(),
        "data: {\"type\":\"E2_BOOM\"}\n\n".to_owned(),
        STOP.to_owned(),
    ];
    let endpoint = spawn_upstream(sse_router(frames)).await;
    let bus = Arc::new(RecordingBus::new());
    let engine = build_boom_engine(endpoint, Arc::clone(&bus));

    let events = collect(&engine, "req-mid-boom").await;
    assert_eq!(
        error_messages(&events).len(),
        1,
        "one in-band decode error: {events:?}"
    );
    let rows = terminal_rows(&bus, "req-mid-boom");
    assert_eq!(rows.len(), 1, "exactly one terminal row: {rows:?}");
    match &rows[0] {
        Terminal::Failed(_, _, output) => assert_eq!(
            *output, 3,
            "the deferred row carries the usage reported before the decode error"
        ),
        other => panic!("decode error is a failure: {other:?}"),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StreamGuardBehaviour {
    RecordOnly,
    RejectSecret,
    ErrSecret,
}

#[derive(Debug)]
struct StreamGuard {
    behaviour: StreamGuardBehaviour,
    seen: Arc<std::sync::Mutex<Vec<String>>>,
}

fn event_summary(event: &CoreEvent) -> String {
    match event {
        CoreEvent::MessageStart { .. } => "MessageStart".to_owned(),
        CoreEvent::TextDelta { text, .. } => format!("TextDelta:{text}"),
        CoreEvent::UsageDelta { .. } => "UsageDelta".to_owned(),
        CoreEvent::MessageStop { .. } => "MessageStop".to_owned(),
        CoreEvent::Error { .. } => "Error".to_owned(),
        _ => "Other".to_owned(),
    }
}

#[async_trait::async_trait]
impl llm_proxy_engine::Guard for StreamGuard {
    async fn inspect_event(
        &self,
        _stream: llm_proxy_engine::StreamId,
        event: &CoreEvent,
    ) -> Result<llm_proxy_engine::GuardDecision, llm_proxy_engine::EngineError> {
        self.seen
            .lock()
            .expect("seen lock")
            .push(event_summary(event));
        let secret = matches!(event, CoreEvent::TextDelta { text, .. } if text.contains("SECRET2"));
        if secret {
            match self.behaviour {
                StreamGuardBehaviour::RejectSecret => {
                    return Ok(llm_proxy_engine::GuardDecision::Reject(
                        "stream guard refused the secret".to_owned(),
                    ));
                }
                StreamGuardBehaviour::ErrSecret => {
                    return Err(llm_proxy_engine::EngineError::Internal(
                        "stream guard exploded".to_owned(),
                    ));
                }
                StreamGuardBehaviour::RecordOnly => {}
            }
        }
        Ok(llm_proxy_engine::GuardDecision::Allow)
    }
}

fn build_guarded_engine(
    endpoint: String,
    bus: Arc<RecordingBus>,
    guard: Arc<dyn llm_proxy_engine::Guard>,
) -> Engine {
    let registry = ProviderRegistry::from_providers(vec![provider(endpoint, "anthropic_messages")])
        .expect("provider registry");
    EngineBuilder::new(test_config())
        .providers(Arc::new(registry))
        .guard(guard)
        .event_bus(bus as Arc<dyn EventBus>)
        .build()
        .expect("engine builds")
}

const TEXT_HELLO: &str = "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hello \"}}\n\n";
const TEXT_SECRET: &str = "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"SECRET2\"}}\n\n";
const USAGE3: &str = "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":null,\"stop_sequence\":null},\"usage\":{\"output_tokens\":3}}\n\n";

fn text_deltas(events: &[CoreEvent]) -> Vec<String> {
    events
        .iter()
        .filter_map(|event| match event {
            CoreEvent::TextDelta { text, .. } => Some(text.clone()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn every_post_commit_event_reaches_the_guards_before_forwarding() {
    let frames = vec![
        START.to_owned(),
        TEXT_HELLO.to_owned(),
        USAGE3.to_owned(),
        TEXT_SECRET.to_owned(),
        STOP.to_owned(),
    ];
    let endpoint = spawn_upstream(sse_router(frames)).await;
    let bus = Arc::new(RecordingBus::new());
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let engine = build_guarded_engine(
        endpoint,
        Arc::clone(&bus),
        Arc::new(StreamGuard {
            behaviour: StreamGuardBehaviour::RejectSecret,
            seen: Arc::clone(&seen),
        }),
    );
    let events = collect(&engine, "req-guard-secret").await;
    assert_eq!(
        text_deltas(&events),
        vec!["hello ".to_owned()],
        "the secret delta is not forwarded: {events:?}"
    );
    let messages = error_messages(&events);
    assert_eq!(messages.len(), 1, "one in-band guard error: {events:?}");
    assert!(
        messages[0].contains("stream guard refused"),
        "the guard reason reaches the client in-band: {}",
        messages[0]
    );
    assert!(
        matches!(events.last(), Some(CoreEvent::MessageStop { .. })),
        "a synthetic terminal keeps framing valid after the error: {events:?}"
    );
    let seen = seen.lock().expect("seen lock").clone();
    assert_eq!(
        seen,
        vec![
            "MessageStart",
            "TextDelta:hello ",
            "UsageDelta",
            "TextDelta:SECRET2",
            "MessageStop",
        ],
        "the guard saw the head, every forwarded post-commit event, the rejected delta, and the finalizer terminal"
    );
    let rows = terminal_rows(&bus, "req-guard-secret");
    assert_eq!(rows.len(), 1, "exactly one terminal row: {rows:?}");
    match &rows[0] {
        Terminal::Failed(kind, message, output) => {
            assert_eq!(kind, "InvalidRequest");
            assert!(message.contains("stream guard refused"), "{message}");
            assert_eq!(*output, 3, "usage reported before the rejection is billed");
        }
        other => panic!("guard rejection is a failure row, got {other:?}"),
    }
}

#[tokio::test]
async fn a_guard_error_after_commit_is_one_in_band_error_and_one_failure_row() {
    let frames = vec![
        START.to_owned(),
        TEXT_HELLO.to_owned(),
        USAGE3.to_owned(),
        TEXT_SECRET.to_owned(),
        STOP.to_owned(),
    ];
    let endpoint = spawn_upstream(sse_router(frames)).await;
    let bus = Arc::new(RecordingBus::new());
    let engine = build_guarded_engine(
        endpoint,
        Arc::clone(&bus),
        Arc::new(StreamGuard {
            behaviour: StreamGuardBehaviour::ErrSecret,
            seen: Arc::new(std::sync::Mutex::new(Vec::new())),
        }),
    );
    let events = collect(&engine, "req-guard-err").await;
    assert_eq!(text_deltas(&events), vec!["hello ".to_owned()]);
    let messages = error_messages(&events);
    assert_eq!(messages.len(), 1, "one in-band error: {events:?}");
    assert_eq!(
        messages[0], "internal server error",
        "a guard failure reaches the client only as the generic internal message, like the head path"
    );
    let rows = terminal_rows(&bus, "req-guard-err");
    assert_eq!(rows.len(), 1, "exactly one terminal row: {rows:?}");
    match &rows[0] {
        Terminal::Failed(kind, message, output) => {
            assert_eq!(kind, "Internal");
            assert!(
                message.contains("stream guard exploded"),
                "the guard detail stays in the ledger row: {message}"
            );
            assert_eq!(*output, 3, "usage reported before the error is billed");
        }
        other => panic!("guard error is a failure row, got {other:?}"),
    }
}

#[tokio::test]
async fn a_recording_guard_on_a_clean_stream_sees_every_forwarded_event() {
    let frames = vec![
        START.to_owned(),
        TEXT_HELLO.to_owned(),
        USAGE3.to_owned(),
        STOP.to_owned(),
    ];
    let endpoint = spawn_upstream(sse_router(frames)).await;
    let bus = Arc::new(RecordingBus::new());
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let engine = build_guarded_engine(
        endpoint,
        Arc::clone(&bus),
        Arc::new(StreamGuard {
            behaviour: StreamGuardBehaviour::RecordOnly,
            seen: Arc::clone(&seen),
        }),
    );
    let events = collect(&engine, "req-guard-clean").await;
    let forwarded: Vec<String> = events.iter().map(event_summary).collect();
    let seen = seen.lock().expect("seen lock").clone();
    assert_eq!(seen, forwarded, "every forwarded event was inspected first");
    let rows = terminal_rows(&bus, "req-guard-clean");
    assert_eq!(rows.len(), 1, "exactly one terminal row: {rows:?}");
    assert!(matches!(rows[0], Terminal::Completed(3)), "{rows:?}");
}

/// A decoder whose marker frame decodes to a rejecting text delta followed
/// by a usage delta in the same batch: the usage after the rejecting event
/// was still reported by the provider in that batch.
#[derive(Debug)]
struct BatchUsageDecoder {
    inner: Box<dyn ProviderStreamDecoder + Send>,
}

impl ProviderStreamDecoder for BatchUsageDecoder {
    fn decode_frame(&mut self, frame: &SseFrame) -> Result<Vec<CoreEvent>, ProviderError> {
        if frame.data.contains("BATCH_SECRET") {
            let usage = llm_proxy_protocol::core::Usage {
                output_tokens: 7,
                ..llm_proxy_protocol::core::Usage::default()
            };
            return Ok(vec![
                CoreEvent::TextDelta {
                    index: 0,
                    text: "SECRET2".to_owned(),
                },
                CoreEvent::UsageDelta { usage },
            ]);
        }
        self.inner.decode_frame(frame)
    }
    fn finish(&mut self) -> Result<Vec<CoreEvent>, ProviderError> {
        self.inner.finish()
    }
    fn saw_terminal(&self) -> bool {
        self.inner.saw_terminal()
    }
}

#[derive(Debug)]
struct BatchUsageAdapter {
    inner: AnthropicAdapter,
}

impl ProviderAdapter for BatchUsageAdapter {
    fn protocol(&self) -> ProtocolName {
        ProtocolName::new("e2_batch_stream")
    }
    fn encode_request(
        &self,
        core: &CoreRequest,
        target: &ProviderAdapterTarget,
        client: &ClientWireRequest,
    ) -> Result<ProxyRequest, ProviderError> {
        self.inner.encode_request(core, target, client)
    }
    fn decode_response(
        &self,
        bytes: &[u8],
        target: &ProviderAdapterTarget,
    ) -> Result<llm_proxy_protocol::core::CoreResponse, ProviderError> {
        self.inner.decode_response(bytes, target)
    }
    fn new_stream_decoder(
        &self,
        target: &ProviderAdapterTarget,
    ) -> Box<dyn ProviderStreamDecoder + Send> {
        Box::new(BatchUsageDecoder {
            inner: Box::new(self.inner.new_stream_decoder(target)),
        })
    }
}

#[tokio::test]
async fn usage_reported_after_a_rejecting_event_in_the_same_batch_is_still_billed() {
    let frames = vec![
        START.to_owned(),
        TEXT_HELLO.to_owned(),
        "data: {\"type\":\"BATCH_SECRET\"}\n\n".to_owned(),
        STOP.to_owned(),
    ];
    let endpoint = spawn_upstream(sse_router(frames)).await;
    let bus = Arc::new(RecordingBus::new());
    let registry = ProviderRegistry::from_providers(vec![provider(endpoint, "e2_batch_stream")])
        .expect("provider registry");
    let engine = EngineBuilder::new(test_config())
        .providers(Arc::new(registry))
        .adapters({
            let mut adapters = llm_proxy_adapters::ProviderAdapterRegistry::new();
            adapters
                .register(Arc::new(BatchUsageAdapter {
                    inner: AnthropicAdapter::new(),
                }))
                .expect("register batch adapter");
            Arc::new(adapters)
        })
        .guard(Arc::new(StreamGuard {
            behaviour: StreamGuardBehaviour::RejectSecret,
            seen: Arc::new(std::sync::Mutex::new(Vec::new())),
        }))
        .event_bus(Arc::clone(&bus) as Arc<dyn EventBus>)
        .build()
        .expect("engine builds");

    let events = collect(&engine, "req-batch-usage").await;
    assert_eq!(
        text_deltas(&events),
        vec!["hello ".to_owned()],
        "the secret delta is not forwarded: {events:?}"
    );
    assert_eq!(
        error_messages(&events).len(),
        1,
        "one guard error: {events:?}"
    );
    let rows = terminal_rows(&bus, "req-batch-usage");
    assert_eq!(rows.len(), 1, "exactly one terminal row: {rows:?}");
    match &rows[0] {
        Terminal::Failed(_, _, output) => assert_eq!(
            *output, 7,
            "the usage decoded in the rejecting batch (after the rejected event) is billed"
        ),
        other => panic!("guard rejection is a failure row, got {other:?}"),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CountingBehaviour {
    Allow,
    RejectAll,
}

/// Records the StreamId of every inspection and end call, per guard.
#[derive(Debug)]
struct CountingGuard {
    behaviour: CountingBehaviour,
    inspected: Arc<std::sync::Mutex<Vec<llm_proxy_engine::StreamId>>>,
    ended: Arc<std::sync::Mutex<Vec<llm_proxy_engine::StreamId>>>,
}

impl CountingGuard {
    fn new(behaviour: CountingBehaviour) -> Arc<Self> {
        Arc::new(Self {
            behaviour,
            inspected: Arc::new(std::sync::Mutex::new(Vec::new())),
            ended: Arc::new(std::sync::Mutex::new(Vec::new())),
        })
    }
    fn inspected_ids(&self) -> Vec<llm_proxy_engine::StreamId> {
        self.inspected.lock().expect("inspected lock").clone()
    }
    fn ended_ids(&self) -> Vec<llm_proxy_engine::StreamId> {
        self.ended.lock().expect("ended lock").clone()
    }
    async fn wait_ended(&self) {
        for _ in 0..200 {
            if !self.ended_ids().is_empty() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    fn assert_ended_once_for_the_inspected_stream(&self) {
        let inspected = self.inspected_ids();
        assert!(!inspected.is_empty(), "the stream was inspected");
        let stream = inspected[0];
        assert!(
            inspected.iter().all(|id| *id == stream),
            "every inspection carried the one stream id: {inspected:?}"
        );
        assert_eq!(
            self.ended_ids(),
            vec![stream],
            "exactly one end_stream, for the inspected stream"
        );
    }
}

#[async_trait::async_trait]
impl llm_proxy_engine::Guard for CountingGuard {
    async fn inspect_event(
        &self,
        stream: llm_proxy_engine::StreamId,
        _event: &CoreEvent,
    ) -> Result<llm_proxy_engine::GuardDecision, llm_proxy_engine::EngineError> {
        self.inspected.lock().expect("inspected lock").push(stream);
        match self.behaviour {
            CountingBehaviour::Allow => Ok(llm_proxy_engine::GuardDecision::Allow),
            CountingBehaviour::RejectAll => Ok(llm_proxy_engine::GuardDecision::Reject(
                "counting guard refuses".to_owned(),
            )),
        }
    }

    async fn end_stream(&self, stream: llm_proxy_engine::StreamId) {
        self.ended.lock().expect("ended lock").push(stream);
    }
}

#[tokio::test]
async fn end_stream_fires_once_for_clean_in_band_and_truncated_streams() {
    let error_frame = "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"overloaded\"}}\n\n".to_owned();
    for frames in [
        vec![START.to_owned(), TEXT_HI.to_owned(), STOP.to_owned()],
        vec![
            START.to_owned(),
            TEXT_HI.to_owned(),
            error_frame,
            STOP.to_owned(),
        ],
        vec![START.to_owned(), TEXT_HI.to_owned()],
    ] {
        let endpoint = spawn_upstream(sse_router(frames)).await;
        let guard = CountingGuard::new(CountingBehaviour::Allow);
        let engine = build_guarded_engine(
            endpoint,
            Arc::new(RecordingBus::new()),
            Arc::clone(&guard) as Arc<dyn llm_proxy_engine::Guard>,
        );
        let _ = collect(&engine, "req-end-clean").await;
        guard.assert_ended_once_for_the_inspected_stream();
    }
}

#[tokio::test]
async fn end_stream_fires_once_after_a_head_rejection() {
    let endpoint = spawn_upstream(sse_router(vec![
        START.to_owned(),
        TEXT_HI.to_owned(),
        STOP.to_owned(),
    ]))
    .await;
    let guard = CountingGuard::new(CountingBehaviour::RejectAll);
    let engine = build_guarded_engine(
        endpoint,
        Arc::new(RecordingBus::new()),
        Arc::clone(&guard) as Arc<dyn llm_proxy_engine::Guard>,
    );
    let refused = engine
        .execute_stream(engine_request("req-end-head-reject"))
        .await;
    assert!(refused.is_err(), "the head rejection refuses the stream");
    guard.wait_ended().await;
    guard.assert_ended_once_for_the_inspected_stream();
}

#[tokio::test]
async fn end_stream_fires_once_after_a_client_disconnect_post_commit() {
    let endpoint = spawn_upstream(sse_router_throttled(
        vec![START.to_owned(), TEXT_HI.to_owned(), STOP.to_owned()],
        Duration::from_millis(200),
    ))
    .await;
    let guard = CountingGuard::new(CountingBehaviour::Allow);
    let engine = build_guarded_engine(
        endpoint,
        Arc::new(RecordingBus::new()),
        Arc::clone(&guard) as Arc<dyn llm_proxy_engine::Guard>,
    );
    let stream = engine
        .execute_stream(engine_request("req-end-disconnect"))
        .await
        .expect("stream commits");
    let mut tail = stream.tail;
    let _first = tail.next().await.expect("first post-commit event");
    drop(tail);
    guard.wait_ended().await;
    guard.assert_ended_once_for_the_inspected_stream();
}

#[tokio::test]
async fn no_inspection_or_end_for_a_pre_commit_failure() {
    let leading_error = "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"overloaded\"}}\n\n".to_owned();
    let endpoint = spawn_upstream(sse_router(vec![leading_error])).await;
    let guard = CountingGuard::new(CountingBehaviour::Allow);
    let engine = build_guarded_engine(
        endpoint,
        Arc::new(RecordingBus::new()),
        Arc::clone(&guard) as Arc<dyn llm_proxy_engine::Guard>,
    );
    let refused = engine
        .execute_stream(engine_request("req-end-precommit"))
        .await;
    assert!(refused.is_err(), "a leading in-band error never commits");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        guard.inspected_ids().is_empty(),
        "no event was ever inspected: {:?}",
        guard.inspected_ids()
    );
    assert!(
        guard.ended_ids().is_empty(),
        "no stream id was assigned, so no end_stream is owed: {:?}",
        guard.ended_ids()
    );
}

#[tokio::test]
async fn joiner_replay_never_inspects_or_ends_a_second_stream() {
    let endpoint = spawn_upstream(sse_router_throttled(
        vec![START.to_owned(), TEXT_HI.to_owned(), STOP.to_owned()],
        Duration::from_millis(150),
    ))
    .await;
    let guard = CountingGuard::new(CountingBehaviour::Allow);
    let engine = build_guarded_engine(
        endpoint,
        Arc::new(RecordingBus::new()),
        Arc::clone(&guard) as Arc<dyn llm_proxy_engine::Guard>,
    );
    // Same caller + body hash as the leader request the collect helper
    // builds, so this request joins the leader's share.
    let leader = engine
        .execute_stream(engine_request("req-end-leader"))
        .await
        .expect("leader commits");
    let mut leader_tail = leader.tail;
    let joiner = engine
        .execute_stream(
            engine_request("req-end-joiner").with_body_hash("hash-req-end-leader".to_owned()),
        )
        .await
        .expect("joiner joins the committed share");
    let mut leader_events = leader.head;
    while let Some(event) = leader_tail.next().await {
        leader_events.push(event);
    }
    let mut joiner_events = joiner.head;
    let mut joiner_tail = joiner.tail;
    while let Some(event) = joiner_tail.next().await {
        joiner_events.push(event);
    }
    assert_eq!(
        joiner_events, leader_events,
        "the joiner replays the leader"
    );
    guard.assert_ended_once_for_the_inspected_stream();
}

#[tokio::test]
async fn no_inspection_or_end_for_a_cache_hit() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let app = Router::new().route(
        "/{*path}",
        post(move || {
            let calls = Arc::clone(&counted);
            async move {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "application/json")],
                    r#"{"id":"msg_1","type":"message","role":"assistant","content":[{"type":"text","text":"hello from upstream"}],"model":"claude-sonnet-4-6","stop_reason":"end_turn","stop_sequence":null,"usage":{"input_tokens":10,"output_tokens":4}}"#,
                )
                    .into_response()
            }
        }),
    );
    let endpoint = spawn_upstream(app).await;
    let guard = CountingGuard::new(CountingBehaviour::Allow);
    let registry = ProviderRegistry::from_providers(vec![provider(endpoint, "anthropic_messages")])
        .expect("provider registry");
    let engine = EngineBuilder::new(test_config())
        .providers(Arc::new(registry))
        .guard(Arc::clone(&guard) as Arc<dyn llm_proxy_engine::Guard>)
        .cache(Arc::new(llm_proxy_engine::MemoryCache::new(
            Duration::from_secs(60),
            16,
        )))
        .event_bus(Arc::new(RecordingBus::new()) as Arc<dyn EventBus>)
        .build()
        .expect("engine builds");

    let mut request = engine_request("req-cache-hit");
    request.core.stream = false;
    engine.execute(request.clone()).await.expect("first runs");
    engine
        .execute(request)
        .await
        .expect("second is a cache hit");
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the second request was served from the cache"
    );
    assert!(
        guard.inspected_ids().is_empty(),
        "a cache hit never presents an event for inspection"
    );
    assert!(
        guard.ended_ids().is_empty(),
        "a cache hit assigns no stream id and owes no end_stream"
    );
}
