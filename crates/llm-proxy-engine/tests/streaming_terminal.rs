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
    Failed(String, String),
}

fn terminal_rows(bus: &RecordingBus, request_id: &str) -> Vec<Terminal> {
    bus.snapshot()
        .into_iter()
        .filter_map(|event| match event {
            ProxyEvent::ResponseCompleted(row) if row.request_id == request_id => {
                Some(Terminal::Completed(row.usage.output_tokens))
            }
            ProxyEvent::ResponseFailed(row) if row.request_id == request_id => {
                Some(Terminal::Failed(row.error_kind, row.message))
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
        Terminal::Failed(_, _) => {}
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
    let endpoint = spawn_upstream(sse_router(vec![START.to_owned(), TEXT_HI.to_owned()])).await;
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
    assert!(
        matches!(rows[0], Terminal::Failed(_, _)),
        "truncation is a failure: {rows:?}"
    );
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
        Terminal::Failed(_, message) => assert!(
            message.contains("boom-cause-marker"),
            "the cause is in the failure row: {message}"
        ),
        other => panic!("a trailing decode error is a failure, not a clean end: {other:?}"),
    }
}

#[tokio::test]
async fn a_decode_error_mid_stream_writes_one_failure_row() {
    let frames = vec![
        START.to_owned(),
        TEXT_HI.to_owned(),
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
    assert!(
        matches!(rows[0], Terminal::Failed(_, _)),
        "decode error is a failure: {rows:?}"
    );
}
