//! Plan 04 behaviour tests against loopback fake upstreams: pools, the
//! retry ladder, pre-output failover, hold budgets, credential pools,
//! session affinity and the exhaustion signals — through the same engine
//! the server and the SDK run.

#![cfg(test)]

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::routing::post;
use futures::StreamExt;
use llm_proxy_adapters::{ClientWireFormat, ClientWireRequest};
use llm_proxy_core::{
    AffinityConfig, AffinityConflictPolicy, AppConfig, AuthStyle, Counter, IdempotencyConfig,
    ModelId, ModelPricing, PoolConfig, PoolStrategy, ProviderAdapterConfig, ProviderConfig,
    ProviderRegistry, ProviderRouteKind, ProviderRoutesConfig, RetryConfig, ServerConfig,
    UpstreamTimeoutsConfig,
};
use llm_proxy_engine::{
    Admission, AdmissionClaim, AdmissionTicket, Affinity, AffinityTable, ClientDialect,
    CooldownReason, CooldownStore, Cooldowns, Engine, EngineBuilder, EngineError, EngineRequest,
    Guard, GuardDecision, MemoryCache, RestingCooldown,
};
use llm_proxy_protocol::core::{
    CoreContent, CoreEvent, CoreMessage, CoreRequest, CoreResponse, CoreRole, ModelRef,
    SamplingOptions,
};
use llm_proxy_storage::{
    AttemptCompleted, AttemptOutcome, EventBus, ProxyEvent, RecordingBus, RequestReceived,
    ResponseCompleted, ResponseFailed,
};
use rust_decimal::Decimal;
use secrecy::SecretString;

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

const ANTHROPIC_OK_BODY: &str = r#"{"id":"msg_1","type":"message","role":"assistant","content":[{"type":"text","text":"hello from upstream"}],"model":"claude-sonnet-4-6","stop_reason":"end_turn","stop_sequence":null,"usage":{"input_tokens":10,"output_tokens":4}}"#;

fn upstream_json(status: StatusCode, body: &'static str) -> Router {
    Router::new().route(
        "/{*path}",
        post(move || async move { (status, [(header::CONTENT_TYPE, "application/json")], body) }),
    )
}

/// An upstream that always answers 429, advertising the given `Retry-After`.
fn throttled_upstream_with_retry_after(retry_after: &'static str) -> Router {
    Router::new().route(
        "/{*path}",
        post(move || async move {
            (
                StatusCode::TOO_MANY_REQUESTS,
                [
                    (header::CONTENT_TYPE, "application/json"),
                    (header::RETRY_AFTER, retry_after),
                ],
                r#"{"type":"error","error":{"type":"rate_limit_error","message":"slow down"}}"#,
            )
        }),
    )
}

/// A 429 whose only reset signal is an Anthropic RFC 3339 reset timestamp —
/// no `Retry-After` — the shape a real Anthropic throttle answers with.
fn throttled_upstream_with_reset_header(reset: String) -> Router {
    Router::new().route(
        "/{*path}",
        post(move || async move {
            let mut response = (
                StatusCode::TOO_MANY_REQUESTS,
                [(header::CONTENT_TYPE, "application/json")],
                r#"{"type":"error","error":{"type":"rate_limit_error","message":"slow down"}}"#,
            )
                .into_response();
            response.headers_mut().insert(
                axum::http::HeaderName::from_static("anthropic-ratelimit-requests-reset"),
                axum::http::HeaderValue::from_str(&reset).expect("valid reset header value"),
            );
            response
        }),
    )
}

fn upstream_ok_stream() -> Router {
    Router::new().route(
        "/{*path}",
        post(|| async {
            let events = vec![
                Event::default()
                    .event("message_start")
                    .data(r#"{"type":"message_start","message":{"id":"msg_s","type":"message","role":"assistant","content":[],"model":"claude-sonnet-4-6","stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":7,"output_tokens":0}}}"#),
                Event::default()
                    .event("content_block_delta")
                    .data(r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}"#),
                Event::default()
                    .event("message_delta")
                    .data(r#"{"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":1}}"#),
                Event::default()
                    .event("message_stop")
                    .data(r#"{"type":"message_stop"}"#),
            ];
            let stream = futures::stream::iter(events.into_iter().map(Ok::<_, std::convert::Infallible>));
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "text/event-stream")],
                Sse::new(stream)
                    .keep_alive(KeepAlive::default())
                    .into_response(),
            )
        }),
    )
}

/// A 200 whose first SSE frame is an error event (backlog 2): the stream
/// rejects in-band before any output.
fn upstream_stream_leading_error() -> Router {
    Router::new().route(
        "/{*path}",
        post(|| async {
            let events = vec![Event::default().event("error").data(
                r#"{"type":"error","error":{"type":"overloaded_error","message":"overloaded"}}"#,
            )];
            let stream =
                futures::stream::iter(events.into_iter().map(Ok::<_, std::convert::Infallible>));
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "text/event-stream")],
                Sse::new(stream).into_response(),
            )
        }),
    )
}

/// A stream that starts, then ends without a terminal event.
fn upstream_stream_truncated() -> Router {
    Router::new().route(
        "/{*path}",
        post(|| async {
            let events = vec![
                Event::default()
                    .event("message_start")
                    .data(r#"{"type":"message_start","message":{"id":"msg_t","type":"message","role":"assistant","content":[],"model":"claude-sonnet-4-6","stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":5,"output_tokens":0}}}"#),
                Event::default()
                    .event("content_block_delta")
                    .data(r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"partial"}}"#),
            ];
            let stream = futures::stream::iter(events.into_iter().map(Ok::<_, std::convert::Infallible>));
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "text/event-stream")],
                Sse::new(stream).into_response(),
            )
        }),
    )
}

/// A stream that opens, then stays silent forever: headers arrive, no
/// event ever does.
fn upstream_silent_stream() -> Router {
    Router::new().route(
        "/{*path}",
        post(|| async {
            let never = futures::stream::pending::<Result<Event, std::convert::Infallible>>();
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "text/event-stream")],
                Sse::new(never).into_response(),
            )
        }),
    )
}

/// A stream that closes without ever emitting an event.
fn upstream_empty_stream() -> Router {
    Router::new().route(
        "/{*path}",
        post(|| async {
            let stream = futures::stream::empty::<Result<Event, std::convert::Infallible>>();
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "text/event-stream")],
                Sse::new(stream).into_response(),
            )
        }),
    )
}

/// An upstream that only answers when the right key arrives; 401 otherwise.
fn upstream_key_check(
    expected_key: &'static str,
    seen: Arc<std::sync::Mutex<Vec<String>>>,
) -> Router {
    upstream_key_check_tagged(expected_key, "upstream", seen)
}

/// [`upstream_key_check`] whose success body names the member (`from-{tag}`).
fn upstream_key_check_tagged(
    expected_key: &'static str,
    tag: &'static str,
    seen: Arc<std::sync::Mutex<Vec<String>>>,
) -> Router {
    Router::new().route(
        "/{*path}",
        post(move |headers: axum::http::HeaderMap| async move {
            let got = headers
                .get("x-api-key")
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_owned();
            seen.lock().expect("seen lock").push(got.clone());
            if got == expected_key {
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "application/json")],
                    tagged_ok_body(tag),
                )
            } else {
                (
                    StatusCode::UNAUTHORIZED,
                    [(header::CONTENT_TYPE, "application/json")],
                    r#"{"type":"error","error":{"type":"authentication_error","message":"bad key"}}"#
                        .to_owned(),
                )
            }
        }),
    )
}

/// A successful Anthropic body whose text names the member that served it.
fn tagged_ok_body(tag: &str) -> String {
    format!(
        r#"{{"id":"msg_{tag}","type":"message","role":"assistant","content":[{{"type":"text","text":"from-{tag}"}}],"model":"claude-sonnet-4-6","stop_reason":"end_turn","stop_sequence":null,"usage":{{"input_tokens":10,"output_tokens":4}}}}"#
    )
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
            cache: Default::default(),
            idempotency: Default::default(),
            metrics: Default::default(),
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
        },
        auth: Default::default(),
        storage: None,
        replica: None,
        mcp: None,
    }
}

/// Test aid: a JSON tuple response that also carries `Retry-After`.
trait IntoResponseWithRetryAfter {
    fn into_response_with_retry_after(self, retry_after: &'static str) -> axum::response::Response;
}

impl IntoResponseWithRetryAfter
    for (
        StatusCode,
        [(axum::http::HeaderName, &'static str); 1],
        &'static str,
    )
{
    fn into_response_with_retry_after(self, retry_after: &'static str) -> axum::response::Response {
        let (status, headers, body) = self;
        let mut response = (status, headers, body).into_response();
        response.headers_mut().insert(
            header::RETRY_AFTER,
            axum::http::HeaderValue::from_static(retry_after),
        );
        response
    }
}

fn member(name: &str, endpoint: String, api_keys: Option<Vec<&str>>) -> ProviderConfig {
    let adapters = std::collections::HashMap::from([(
        "messages".to_owned(),
        ProviderAdapterConfig {
            protocol: "anthropic_messages".to_owned(),
            endpoint,
            headers: Arc::new(std::collections::HashMap::new()),
            forward_inbound_headers: None,
            lossy: false,
        },
    )]);
    ProviderConfig {
        name: name.to_owned(),
        api_key: SecretString::from("base-key"),
        api_keys: api_keys.map(|keys| {
            keys.into_iter()
                .map(|k| SecretString::from(k.to_owned()))
                .collect()
        }),
        auth_style: AuthStyle::XApiKey,
        passthrough_auth: false,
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

/// [`member`] charging `input` and `output` millionths of a dollar per token,
/// in and out, for the model the tests ask for.
fn priced(mut provider: ProviderConfig, input: i64, output: i64) -> ProviderConfig {
    provider.pricing.insert(
        ModelId::new("claude-sonnet-4-6"),
        ModelPricing {
            input: Decimal::new(input, 6),
            output: Decimal::new(output, 6),
            ..ModelPricing::default()
        },
    );
    provider
}

fn pool(
    name: &str,
    members: Vec<&str>,
    retry: RetryConfig,
    affinity: AffinityConfig,
) -> PoolConfig {
    PoolConfig {
        name: name.to_owned(),
        members: members.into_iter().map(str::to_owned).collect(),
        strategy: Default::default(),
        weights: Default::default(),
        retry,
        affinity,
        health: Default::default(),
    }
}

/// [`pool`] routed by `strategy`, reading `weights` under `weighted`.
fn routed(
    name: &str,
    members: &[&str],
    strategy: PoolStrategy,
    weights: &[(&str, u32)],
    retry: RetryConfig,
) -> PoolConfig {
    let mut config = pool(name, members.to_vec(), retry, Default::default());
    config.strategy = strategy;
    config.weights = weights
        .iter()
        .map(|(member, weight)| ((*member).to_owned(), *weight))
        .collect();
    config
}

/// One attempt per member, then a `cooldown` after a transient failure.
fn one_attempt(cooldown: Duration) -> RetryConfig {
    RetryConfig {
        max_attempts: 1,
        backoff: Duration::from_millis(5),
        cooldown,
        total_timeout: Duration::ZERO,
        hold: Duration::ZERO,
    }
}

/// Members named and tagged `tags`; the one at each position fails its first
/// `fail_first` calls there with a 500. Returns the members and the counter
/// of calls each one took.
async fn tagged_members(
    tags: &[&'static str],
    fail_first: &[u32],
) -> (Vec<ProviderConfig>, Vec<Arc<std::sync::Mutex<u32>>>) {
    let mut members = Vec::new();
    let mut calls = Vec::new();
    for (tag, fail_first) in tags.iter().zip(fail_first) {
        let (router, calls_on_member) = upstream_tagged(tag, *fail_first);
        members.push(member(tag, spawn_upstream(router).await, None));
        calls.push(calls_on_member);
    }
    (members, calls)
}

fn call_counts(calls: &[Arc<std::sync::Mutex<u32>>]) -> Vec<u32> {
    calls
        .iter()
        .map(|calls| *calls.lock().expect("call counter"))
        .collect()
}

/// Who served each of `requests` sequential requests to `route`.
async fn served_by(engine: &Engine, route: &str, requests: usize) -> Vec<String> {
    let mut served = Vec::with_capacity(requests);
    for _ in 0..requests {
        let response = engine
            .execute(engine_request(route, false))
            .await
            .expect("served");
        served.push(response_text(&response));
    }
    served
}

/// Waits until `cooldowns` no longer holds `member` out.
async fn await_cooldown(cooldowns: &CooldownStore, member: &str) {
    for _ in 0..200 {
        if cooldowns
            .provider_available(member, time::OffsetDateTime::now_utc())
            .await
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{member} is still cooling after two seconds");
}

fn ladder_retry() -> RetryConfig {
    RetryConfig {
        max_attempts: 2,
        backoff: Duration::from_millis(10),
        cooldown: Duration::from_millis(50),
        total_timeout: Duration::ZERO,
        hold: Duration::ZERO,
    }
}

fn build_engine_with(
    config: AppConfig,
    providers: Vec<ProviderConfig>,
    pools: Vec<PoolConfig>,
) -> (Engine, Arc<RecordingBus>) {
    let registry = ProviderRegistry::from_parts(providers, pools).expect("registry with pools");
    let bus = Arc::new(RecordingBus::new());
    let engine = EngineBuilder::new(config)
        .providers(Arc::new(registry))
        .event_bus(Arc::<RecordingBus>::clone(&bus) as Arc<dyn EventBus>)
        .build()
        .expect("engine builds");
    (engine, bus)
}

fn build_engine(
    providers: Vec<ProviderConfig>,
    pools: Vec<PoolConfig>,
) -> (Engine, Arc<RecordingBus>) {
    build_engine_with(test_config(), providers, pools)
}

/// [`build_engine`] on a cooldown store the test keeps, to read what cooled.
fn build_engine_on(
    providers: Vec<ProviderConfig>,
    pools: Vec<PoolConfig>,
    cooldowns: Arc<dyn Cooldowns>,
) -> (Engine, Arc<RecordingBus>) {
    let registry = ProviderRegistry::from_parts(providers, pools).expect("registry with pools");
    let bus = Arc::new(RecordingBus::new());
    let engine = EngineBuilder::new(test_config())
        .providers(Arc::new(registry))
        .cooldowns(cooldowns)
        .event_bus(Arc::<RecordingBus>::clone(&bus) as Arc<dyn EventBus>)
        .build()
        .expect("engine builds");
    (engine, bus)
}

/// [`build_engine`] with `cache` behind the pool's answers and the
/// idempotency store on, so a request can be served as a copy of another.
fn build_engine_caching(
    providers: Vec<ProviderConfig>,
    pools: Vec<PoolConfig>,
    cache: MemoryCache,
) -> (Engine, Arc<RecordingBus>) {
    let registry = ProviderRegistry::from_parts(providers, pools).expect("registry with pools");
    let bus = Arc::new(RecordingBus::new());
    let mut config = test_config();
    config.server.idempotency = IdempotencyConfig {
        enabled: true,
        ttl: Duration::from_secs(3600),
        max_entries: 1024,
    };
    let engine = EngineBuilder::new(config)
        .providers(Arc::new(registry))
        .cache(Arc::new(cache))
        .event_bus(Arc::<RecordingBus>::clone(&bus) as Arc<dyn EventBus>)
        .build()
        .expect("engine builds");
    (engine, bus)
}

fn core_request(stream: bool, text: &str) -> CoreRequest {
    CoreRequest {
        model: ModelRef {
            requested: "claude-sonnet-4-6".to_owned(),
            upstream: None,
        },
        messages: vec![CoreMessage {
            role: CoreRole::User,
            content: vec![CoreContent::Text {
                text: text.to_owned(),
                cache: None,
            }],
        }],
        system: Vec::new(),
        tools: Vec::new(),
        tool_choice: None,
        sampling: SamplingOptions::default(),
        stream,
        metadata: Default::default(),
        provider_hints: Default::default(),
    }
}

fn engine_request(route: &str, stream: bool) -> EngineRequest {
    EngineRequest::new(
        route,
        ProviderRouteKind::Messages,
        ClientDialect::Anthropic,
        core_request(stream, "hello"),
        llm_proxy_engine::InboundRequest {
            auth: None,
            headers: Default::default(),
            wire: ClientWireRequest::new(
                ClientWireFormat::AnthropicMessages,
                serde_json::json!({}),
            ),
        },
    )
    .with_request_id("req-plan04")
    .with_body_hash("hash")
}

/// A request to `route` that says `prompt`, and carries `key` as its
/// `Idempotency-Key` when set. The prompt is the request's body digest too,
/// so two requests saying the same thing share a cache entry or a flight.
fn saying(route: &str, prompt: &str, key: Option<&str>, stream: bool) -> EngineRequest {
    let mut headers = std::collections::HashMap::new();
    if let Some(key) = key {
        headers.insert("idempotency-key".to_owned(), key.to_owned());
    }
    EngineRequest::new(
        route,
        ProviderRouteKind::Messages,
        ClientDialect::Anthropic,
        core_request(stream, prompt),
        llm_proxy_engine::InboundRequest {
            auth: None,
            headers,
            wire: ClientWireRequest::new(
                ClientWireFormat::AnthropicMessages,
                serde_json::json!({}),
            ),
        },
    )
    .with_body_hash(prompt)
}

fn attempts(bus: &RecordingBus) -> Vec<AttemptCompleted> {
    bus.snapshot()
        .into_iter()
        .filter_map(|event| match event {
            ProxyEvent::AttemptCompleted(attempt) => Some(attempt),
            _ => None,
        })
        .collect()
}

/// How many requests `bus` records as served without an upstream call of
/// their own: a cache hit, a replay or a join.
fn served_copies(bus: &RecordingBus) -> usize {
    bus.snapshot()
        .into_iter()
        .filter(|event| matches!(event, ProxyEvent::ResponseCompleted(row) if row.cache_hit))
        .count()
}

#[tokio::test]
async fn pool_survives_a_429_from_its_first_member_and_the_ledger_shows_every_attempt() {
    let primary = spawn_upstream(throttled_upstream_with_retry_after("0")).await;
    let secondary = spawn_upstream(upstream_json(StatusCode::OK, ANTHROPIC_OK_BODY)).await;
    let (engine, bus) = build_engine(
        vec![
            member("primary", primary, None),
            member("secondary", secondary, None),
        ],
        vec![pool(
            "both",
            vec!["primary", "secondary"],
            ladder_retry(),
            Default::default(),
        )],
    );

    let response = engine
        .execute(engine_request("both", false))
        .await
        .expect("the pool fails over past the 429");
    assert_eq!(response.core.usage.input_tokens, 10);

    let rows = attempts(&bus);
    assert_eq!(
        rows.len(),
        3,
        "two attempts against the first member (max_attempts=2), then the failover"
    );
    assert_eq!(rows[0].provider, "primary");
    assert_eq!(rows[0].outcome, AttemptOutcome::Failed);
    assert_eq!(rows[0].http_status, Some(429));
    assert_eq!(rows[0].route, "both");
    assert_eq!(rows[0].attempt, 0);
    assert_eq!(rows[1].provider, "primary");
    assert_eq!(rows[1].outcome, AttemptOutcome::Failed);
    assert_eq!(rows[1].attempt, 1);
    assert_eq!(rows[2].provider, "secondary");
    assert_eq!(rows[2].outcome, AttemptOutcome::Succeeded);
    assert_eq!(rows[2].attempt, 2);
    assert!(
        bus.snapshot()
            .iter()
            .any(|event| matches!(event, ProxyEvent::ResponseCompleted(_))),
        "the successful attempt completes the request row"
    );
}

#[tokio::test]
async fn pool_survives_a_5xx_from_its_first_member_and_the_ledger_shows_every_attempt() {
    let broken = spawn_upstream(upstream_json(
        StatusCode::INTERNAL_SERVER_ERROR,
        r#"{"error":"boom"}"#,
    ))
    .await;
    let good = spawn_upstream(upstream_json(StatusCode::OK, ANTHROPIC_OK_BODY)).await;
    let (engine, bus) = build_engine(
        vec![member("broken", broken, None), member("good", good, None)],
        vec![pool(
            "pair",
            vec!["broken", "good"],
            ladder_retry(),
            Default::default(),
        )],
    );

    let response = engine
        .execute(engine_request("pair", false))
        .await
        .expect("the pool fails over past the 500");
    assert_eq!(response.core.usage.input_tokens, 10);

    let rows = attempts(&bus);
    assert_eq!(
        rows.len(),
        3,
        "two attempts against the broken member (max_attempts=2), then the failover"
    );
    assert_eq!(rows[0].provider, "broken");
    assert_eq!(rows[0].attempt, 0);
    assert_eq!(rows[0].outcome, AttemptOutcome::Failed);
    assert_eq!(rows[0].http_status, Some(500));
    assert_eq!(rows[1].provider, "broken");
    assert_eq!(rows[1].attempt, 1);
    assert_eq!(rows[1].outcome, AttemptOutcome::Failed);
    assert_eq!(rows[1].http_status, Some(500));
    assert_eq!(rows[2].provider, "good");
    assert_eq!(rows[2].attempt, 2);
    assert_eq!(rows[2].outcome, AttemptOutcome::Succeeded);
    assert_eq!(rows[2].http_status, None);
    assert!(
        rows.iter().all(|row| row.route == "pair"),
        "every attempt row names the pool route"
    );
}

#[tokio::test]
async fn pool_survives_a_connect_error_from_its_first_member_and_the_ledger_shows_every_attempt() {
    // Bind a listener, take its port, drop it: a reliably closed port whose
    // connect is refused immediately (never a hard-coded port).
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a throwaway listener");
    let closed_port = listener.local_addr().expect("listener addr").port();
    drop(listener);
    let dead = format!("http://127.0.0.1:{closed_port}/v1/messages");
    let good = spawn_upstream(upstream_json(StatusCode::OK, ANTHROPIC_OK_BODY)).await;
    let (engine, bus) = build_engine(
        vec![member("dead", dead, None), member("good", good, None)],
        vec![pool(
            "pair",
            vec!["dead", "good"],
            ladder_retry(),
            Default::default(),
        )],
    );

    let response = engine
        .execute(engine_request("pair", false))
        .await
        .expect("the pool fails over past the connect error");
    assert_eq!(response.core.usage.input_tokens, 10);

    // A refused connect is a transport failure, not an `Api` error and not a
    // timeout: `map_provider_error` surfaces it as `Upstream` with the
    // generic 502 on every failed attempt row.
    let rows = attempts(&bus);
    assert_eq!(
        rows.len(),
        3,
        "two connect errors against the dead member (max_attempts=2), then the failover"
    );
    assert_eq!(rows[0].provider, "dead");
    assert_eq!(rows[0].attempt, 0);
    assert_eq!(rows[0].outcome, AttemptOutcome::Failed);
    assert_eq!(rows[0].http_status, Some(502));
    assert_eq!(rows[0].error_kind.as_deref(), Some("Upstream"));
    assert_eq!(rows[1].provider, "dead");
    assert_eq!(rows[1].attempt, 1);
    assert_eq!(rows[1].outcome, AttemptOutcome::Failed);
    assert_eq!(rows[1].http_status, Some(502));
    assert_eq!(rows[1].error_kind.as_deref(), Some("Upstream"));
    assert_eq!(rows[2].provider, "good");
    assert_eq!(rows[2].attempt, 2);
    assert_eq!(rows[2].outcome, AttemptOutcome::Succeeded);
    assert_eq!(rows[2].http_status, None);
    assert!(
        rows.iter().all(|row| row.route == "pair"),
        "every attempt row names the pool route"
    );
}

#[tokio::test]
async fn a_direct_provider_route_never_fails_over_or_wraps_the_error() {
    let provider_upstream = spawn_upstream(throttled_upstream_with_retry_after("0")).await;
    let (engine, bus) = build_engine(vec![member("solo", provider_upstream, None)], vec![]);

    let error = engine
        .execute(engine_request("solo", false))
        .await
        .expect_err("the 429 surfaces to the client");
    assert!(
        matches!(error, EngineError::Upstream { status: 429, .. }),
        "a direct provider route returns the raw 429, got {error:?}"
    );
    assert_eq!(error.status_code(), 429);
    assert_eq!(attempts(&bus).len(), 1, "exactly one attempt, no ladder");
}

#[tokio::test]
async fn a_direct_provider_route_surfaces_a_500_unwrapped_with_one_attempt() {
    let broken = spawn_upstream(upstream_json(
        StatusCode::INTERNAL_SERVER_ERROR,
        r#"{"error":"boom"}"#,
    ))
    .await;
    let (engine, bus) = build_engine(vec![member("solo", broken, None)], vec![]);

    let error = engine
        .execute(engine_request("solo", false))
        .await
        .expect_err("the 500 surfaces to the client unwrapped");
    assert!(
        matches!(error, EngineError::Upstream { status: 500, .. }),
        "a direct provider route returns the raw 500, never RetryExhausted, got {error:?}"
    );
    assert_eq!(attempts(&bus).len(), 1, "exactly one attempt, no ladder");
}

#[tokio::test]
async fn a_direct_provider_route_surfaces_a_connect_error_with_one_attempt() {
    // Bind a listener, take its port, drop it: a reliably closed port whose
    // connect is refused immediately (never a hard-coded port).
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a throwaway listener");
    let closed_port = listener.local_addr().expect("listener addr").port();
    drop(listener);
    let dead = format!("http://127.0.0.1:{closed_port}/v1/messages");
    let (engine, bus) = build_engine(vec![member("dead", dead, None)], vec![]);

    let error = engine
        .execute(engine_request("dead", false))
        .await
        .expect_err("the connect error surfaces to the client unwrapped");
    assert!(
        matches!(error, EngineError::Upstream { status: 502, .. }),
        "a refused connect surfaces as the generic 502, never RetryExhausted, got {error:?}"
    );
    assert_eq!(attempts(&bus).len(), 1, "exactly one attempt, no ladder");
}

#[tokio::test]
async fn an_exhausted_pool_reports_retries_exhausted_with_a_computed_retry_after() {
    let first = spawn_upstream(throttled_upstream_with_retry_after("17")).await;
    let second = spawn_upstream(throttled_upstream_with_retry_after("23")).await;
    let (engine, _bus) = build_engine(
        vec![member("first", first, None), member("second", second, None)],
        vec![pool(
            "limited",
            vec!["first", "second"],
            RetryConfig {
                max_attempts: 1,
                backoff: Duration::from_millis(5),
                cooldown: Duration::from_millis(50),
                total_timeout: Duration::ZERO,
                hold: Duration::ZERO,
            },
            Default::default(),
        )],
    );

    let error = engine
        .execute(engine_request("limited", false))
        .await
        .expect_err("both members are rate limited");
    let EngineError::RetryExhausted {
        attempts,
        retry_after,
        ..
    } = &error
    else {
        panic!("expected RetryExhausted, got {error:?}");
    };
    assert_eq!(*attempts, 2);
    assert_eq!(
        *retry_after,
        Some(Duration::from_secs(23)),
        "the longest advertised reset wins"
    );
    assert_eq!(error.status_code(), 429);
    assert!(!error.should_retry(), "the client is told not to retry");
}

#[tokio::test]
async fn a_stream_that_fails_before_commit_fails_over() {
    let bad = spawn_upstream(upstream_stream_leading_error()).await;
    let good = spawn_upstream(upstream_ok_stream()).await;
    let (engine, bus) = build_engine(
        vec![member("bad", bad, None), member("good", good, None)],
        vec![pool(
            "streamed",
            vec!["bad", "good"],
            ladder_retry(),
            Default::default(),
        )],
    );

    let stream = engine
        .execute_stream(engine_request("streamed", true))
        .await
        .expect("failover happens before any byte is committed");
    assert!(
        !stream.head.is_empty(),
        "the head comes from the second member"
    );
    let mut all = stream.head.clone();
    let mut tail = stream.tail;
    while let Some(event) = tail.next().await {
        all.push(event);
    }
    assert!(
        all.iter()
            .any(|event| matches!(event, CoreEvent::MessageStop { .. })),
        "the good member's terminal arrives"
    );

    let rows = attempts(&bus);
    assert_eq!(
        rows.len(),
        3,
        "two failed attempts on the bad member, then the commit"
    );
    assert_eq!(rows[0].outcome, AttemptOutcome::Failed);
    assert_eq!(rows[1].outcome, AttemptOutcome::Failed);
    assert_eq!(rows[2].outcome, AttemptOutcome::Streaming);
    assert_eq!(rows[2].provider, "good");
}

#[tokio::test]
async fn a_stream_that_fails_after_commit_ends_with_an_in_band_error_and_a_failed_row() {
    let bad = spawn_upstream(upstream_stream_truncated()).await;
    let good = spawn_upstream(upstream_ok_stream()).await;
    let (engine, bus) = build_engine(
        vec![member("bad", bad, None), member("good", good, None)],
        vec![pool(
            "streamed",
            vec!["bad", "good"],
            ladder_retry(),
            Default::default(),
        )],
    );

    let stream = engine
        .execute_stream(engine_request("streamed", true))
        .await
        .expect("the first member's prefix commits");
    assert!(!stream.head.is_empty());
    let mut all = stream.head.clone();
    let mut tail = stream.tail;
    while let Some(event) = tail.next().await {
        all.push(event);
    }
    assert!(
        all.iter()
            .any(|event| matches!(event, CoreEvent::Error { .. })),
        "the truncation is an in-band error, got {all:?}"
    );

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        bus.snapshot()
            .iter()
            .any(|event| matches!(event, ProxyEvent::ResponseFailed(_))),
        "a committed stream that dies records a failed ledger row"
    );
}

#[tokio::test]
async fn the_hold_budget_commits_a_silent_stream_and_covers_the_gap() {
    // The upstream opens and stays silent forever: with a hold budget, the
    // engine commits (empty head) instead of holding the HTTP response
    // hostage — from there heartbeats cover the silence.
    let silent = spawn_upstream(upstream_silent_stream()).await;
    let (engine, bus) = build_engine(
        vec![member("silent", silent, None)],
        vec![pool(
            "held",
            vec!["silent"],
            RetryConfig {
                max_attempts: 1,
                backoff: Duration::from_millis(5),
                cooldown: Duration::from_millis(50),
                total_timeout: Duration::ZERO,
                hold: Duration::from_millis(300),
            },
            Default::default(),
        )],
    );

    let started = std::time::Instant::now();
    let stream = engine
        .execute_stream(engine_request("held", true))
        .await
        .expect("the hold budget commits the stream");
    assert!(
        stream.head.is_empty(),
        "silence commits with an empty head; heartbeats cover it from here"
    );
    assert!(
        started.elapsed() >= Duration::from_millis(250),
        "the engine waited out the hold budget before committing"
    );
    let rows = attempts(&bus);
    assert_eq!(
        rows.last().map(|row| row.outcome),
        Some(AttemptOutcome::Streaming),
        "the committed attempt is recorded even though no event arrived"
    );
    // Dropping the tail cancels the stream (the client went away).
    drop(stream.tail);
}

#[tokio::test]
async fn without_a_hold_budget_a_silent_stream_keeps_http_error_semantics() {
    let silent = spawn_upstream(upstream_empty_stream()).await;
    let (engine, _bus) = build_engine(
        vec![member("silent", silent, None)],
        vec![pool(
            "unheld",
            vec!["silent"],
            ladder_retry(),
            Default::default(),
        )],
    );

    let error = engine
        .execute_stream(engine_request("unheld", true))
        .await
        .expect_err("nothing was committed, so the failure keeps its status");
    assert_eq!(error.status_code(), 502);
}

#[tokio::test]
async fn the_ladder_deadline_spans_all_attempts() {
    // The member fails fast; the backoff between attempts outlives the
    // ladder's total deadline, so the second attempt must not run.
    let failing = spawn_upstream(upstream_json(
        StatusCode::INTERNAL_SERVER_ERROR,
        r#"{"error":"down"}"#,
    ))
    .await;
    let (engine, _bus) = build_engine(
        vec![member("failing", failing, None)],
        vec![pool(
            "racing",
            vec!["failing"],
            RetryConfig {
                max_attempts: 5,
                backoff: Duration::from_millis(500),
                cooldown: Duration::from_millis(50),
                total_timeout: Duration::from_millis(100),
                hold: Duration::ZERO,
            },
            Default::default(),
        )],
    );

    let started = std::time::Instant::now();
    let error = engine
        .execute(engine_request("racing", false))
        .await
        .expect_err("the deadline stops the ladder");
    assert!(
        matches!(error, EngineError::RetryExhausted { .. }),
        "the deadline exhaustion is reported as an exhausted ladder, got {error:?}"
    );
    assert!(
        started.elapsed() < Duration::from_millis(400),
        "the ladder stopped at its deadline instead of sleeping the full backoff"
    );
}

/// A always-500 upstream plus a long backoff: whichever deadline the ladder
/// honours decides whether it retries past 400ms.
async fn spawn_racing_deadline_upstream() -> String {
    spawn_upstream(upstream_json(
        StatusCode::INTERNAL_SERVER_ERROR,
        r#"{"error":"down"}"#,
    ))
    .await
}

fn racing_deadline_pool() -> PoolConfig {
    pool(
        "racing",
        vec!["failing"],
        RetryConfig {
            max_attempts: 5,
            backoff: Duration::from_millis(500),
            cooldown: Duration::from_millis(50),
            total_timeout: Duration::ZERO,
            hold: Duration::ZERO,
        },
        Default::default(),
    )
}

#[tokio::test]
async fn the_server_total_tightens_a_looser_route_deadline() {
    // The route allows ten seconds; the server-wide upstream total of 100ms
    // must cut the ladder short anyway (fix brief 04-3). `first_byte` is
    // shrunk below the total so the config stays self-consistent even though
    // constructing it directly skips validation.
    let failing = spawn_racing_deadline_upstream().await;
    let mut config = test_config();
    config.server.upstream_timeouts = UpstreamTimeoutsConfig {
        first_byte: Duration::from_millis(50),
        total: Some(Duration::from_millis(100)),
        ..Default::default()
    };
    let mut route = ladder_retry();
    route.max_attempts = 5;
    route.backoff = Duration::from_millis(500);
    route.total_timeout = Duration::from_secs(10);
    let (engine, _bus) = build_engine_with(
        config,
        vec![member("failing", failing, None)],
        vec![PoolConfig {
            retry: route,
            ..racing_deadline_pool()
        }],
    );

    let started = std::time::Instant::now();
    let error = engine
        .execute(engine_request("racing", false))
        .await
        .expect_err("the server total stops the ladder");
    assert!(
        matches!(error, EngineError::RetryExhausted { .. }),
        "the deadline exhaustion is reported as an exhausted ladder, got {error:?}"
    );
    assert!(
        started.elapsed() < Duration::from_millis(400),
        "the ladder honoured the server total instead of running to the 10s route deadline"
    );
}

#[tokio::test]
async fn a_looser_server_total_does_not_loosen_the_route_deadline() {
    // The inverse: a ten-second server total must not push the ladder past
    // the route's own 100ms deadline.
    let failing = spawn_racing_deadline_upstream().await;
    let mut config = test_config();
    config.server.upstream_timeouts = UpstreamTimeoutsConfig {
        total: Some(Duration::from_secs(10)),
        ..Default::default()
    };
    let mut route = ladder_retry();
    route.max_attempts = 5;
    route.backoff = Duration::from_millis(500);
    route.total_timeout = Duration::from_millis(100);
    let (engine, _bus) = build_engine_with(
        config,
        vec![member("failing", failing, None)],
        vec![PoolConfig {
            retry: route,
            ..racing_deadline_pool()
        }],
    );

    let started = std::time::Instant::now();
    let error = engine
        .execute(engine_request("racing", false))
        .await
        .expect_err("the route deadline still stops the ladder");
    assert!(
        matches!(error, EngineError::RetryExhausted { .. }),
        "the deadline exhaustion is reported as an exhausted ladder, got {error:?}"
    );
    assert!(
        started.elapsed() < Duration::from_millis(400),
        "the ladder honoured the route deadline instead of running to the 10s server total"
    );
}

/// An upstream that accepts the request and never answers at all: neither
/// headers nor an error, so only the ladder's total deadline (not the
/// transport's 60s first-byte timeout) can end the attempt.
fn upstream_never_answers() -> Router {
    Router::new().route(
        "/{*path}",
        post(|| async {
            let never = std::future::pending::<axum::response::Response>();
            never.await
        }),
    )
}

#[tokio::test]
async fn the_ladder_deadline_bounds_an_attempt_in_flight() {
    // The member hangs forever with the transport's first-byte timeout at
    // its 60s default: the ladder's 200ms total must cut the attempt short,
    // record its row, and end without a further attempt.
    let silent = spawn_upstream(upstream_never_answers()).await;
    let (engine, bus) = build_engine(
        vec![member("silent", silent, None)],
        vec![pool(
            "racing",
            vec!["silent"],
            RetryConfig {
                max_attempts: 3,
                backoff: Duration::from_millis(10),
                cooldown: Duration::from_millis(50),
                total_timeout: Duration::from_millis(200),
                hold: Duration::ZERO,
            },
            Default::default(),
        )],
    );

    let started = std::time::Instant::now();
    let error = engine
        .execute(engine_request("racing", false))
        .await
        .expect_err("the ladder deadline ends the hanging attempt");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "the ladder deadline must bound the attempt instead of the 60s first-byte timeout"
    );
    assert!(
        matches!(error, EngineError::RetryExhausted { .. }),
        "the deadline exhaustion is reported as an exhausted ladder, got {error:?}"
    );
    let rows = attempts(&bus);
    assert_eq!(
        rows.len(),
        1,
        "the deadline check prevents a further attempt after the timeout"
    );
    assert_eq!(rows[0].outcome, AttemptOutcome::Failed);
    assert_eq!(
        rows[0].error_kind.as_deref(),
        Some("UpstreamTimeout"),
        "the hanging attempt is recorded as a timeout, got {:?}",
        rows[0].error_kind
    );
}

#[tokio::test]
async fn the_ladder_deadline_bounds_a_stream_before_commit() {
    // The upstream opens the stream and then never sends an event; with no
    // hold budget the pre-commit window waits on it, and the ladder's 200ms
    // total — not the 60s idle timeout — must end it before any commit.
    let silent = spawn_upstream(upstream_silent_stream()).await;
    let (engine, bus) = build_engine(
        vec![member("silent", silent, None)],
        vec![pool(
            "racing",
            vec!["silent"],
            RetryConfig {
                max_attempts: 3,
                backoff: Duration::from_millis(10),
                cooldown: Duration::from_millis(50),
                total_timeout: Duration::from_millis(200),
                hold: Duration::ZERO,
            },
            Default::default(),
        )],
    );

    let started = std::time::Instant::now();
    let error = engine
        .execute_stream(engine_request("racing", true))
        .await
        .expect_err("the ladder deadline ends the silent stream before commit");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "the ladder deadline must bound the pre-commit wait instead of the 60s idle timeout"
    );
    assert!(
        matches!(error, EngineError::RetryExhausted { .. }),
        "the deadline exhaustion is reported as an exhausted ladder, got {error:?}"
    );
    let rows = attempts(&bus);
    assert_eq!(
        rows.len(),
        1,
        "the deadline check prevents a further attempt after the timeout"
    );
    assert_eq!(rows[0].outcome, AttemptOutcome::Failed);
    assert_eq!(
        rows[0].error_kind.as_deref(),
        Some("UpstreamTimeout"),
        "the silent attempt is recorded as a timeout, got {:?}",
        rows[0].error_kind
    );
}

#[tokio::test]
async fn a_provider_retry_ladder_retries_the_same_member() {
    // The upstream fails the first request with 500 and succeeds after.
    let counter = Arc::new(std::sync::Mutex::new(0u32));
    let seen = Arc::clone(&counter);
    let app = Router::new().route(
        "/{*path}",
        post(move || {
            let seen = Arc::clone(&seen);
            async move {
                let mut n = seen.lock().expect("counter");
                *n += 1;
                if *n == 1 {
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        [(header::CONTENT_TYPE, "application/json")],
                        r#"{"error":"first try fails"}"#.to_owned(),
                    )
                } else {
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "application/json")],
                        ANTHROPIC_OK_BODY.to_owned(),
                    )
                }
            }
        }),
    );
    let endpoint = spawn_upstream(app).await;
    let mut provider = member("flaky", endpoint, None);
    provider.retry = Some(RetryConfig {
        max_attempts: 2,
        backoff: Duration::from_millis(10),
        cooldown: Duration::from_millis(50),
        total_timeout: Duration::ZERO,
        hold: Duration::ZERO,
    });
    let registry =
        llm_proxy_core::ProviderRegistry::from_parts(vec![provider], vec![]).expect("registry");
    let bus = Arc::new(RecordingBus::new());
    let engine = EngineBuilder::new(test_config())
        .providers(Arc::new(registry))
        .event_bus(Arc::<RecordingBus>::clone(&bus) as Arc<dyn EventBus>)
        .build()
        .expect("engine builds");

    let response = engine
        .execute(engine_request("flaky", false))
        .await
        .expect("the same member is retried");
    assert_eq!(response.core.usage.input_tokens, 10);
    let rows = attempts(&bus);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].provider, "flaky");
    assert_eq!(rows[1].provider, "flaky");
}

#[tokio::test]
async fn credential_pools_rotate_away_from_a_rejected_key() {
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let upstream = spawn_upstream(upstream_key_check("good-key", Arc::clone(&seen))).await;
    let (engine, bus) = build_engine(
        vec![member("keys", upstream, Some(vec!["good-key"]))],
        vec![pool(
            "keyed",
            vec!["keys"],
            RetryConfig {
                max_attempts: 3,
                backoff: Duration::from_millis(5),
                cooldown: Duration::from_millis(50),
                total_timeout: Duration::ZERO,
                hold: Duration::ZERO,
            },
            Default::default(),
        )],
    );

    let response = engine
        .execute(engine_request("keyed", false))
        .await
        .expect("rotation finds the working key");

    let tried = seen.lock().expect("seen lock").clone();
    assert!(
        tried.len() >= 2,
        "the first (base) key must be rejected before rotation, tried {tried:?}"
    );
    assert_eq!(*tried.last().expect("at least one try"), "good-key");

    let snapshot = bus.snapshot();
    let completed = snapshot
        .iter()
        .find_map(|event| match event {
            ProxyEvent::ResponseCompleted(completed) => Some(completed),
            _ => None,
        })
        .expect("completed row");
    assert_eq!(
        completed.credential_id.as_deref(),
        Some("key-1"),
        "the ledger records which key served the request"
    );
    let _ = response;
}

#[tokio::test]
async fn a_rejected_key_stays_out_of_rotation_for_later_requests_while_it_cools() {
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let upstream = spawn_upstream(upstream_key_check("good-key", Arc::clone(&seen))).await;
    let (engine, bus) = build_engine(
        vec![member("keys", upstream, Some(vec!["good-key"]))],
        vec![pool(
            "keyed",
            vec!["keys"],
            RetryConfig {
                max_attempts: 3,
                backoff: Duration::from_millis(5),
                cooldown: Duration::from_secs(30),
                total_timeout: Duration::ZERO,
                hold: Duration::ZERO,
            },
            Default::default(),
        )],
    );

    // First request: the base key is rejected (and cools down for the
    // configured 30s); rotation moves on to the working key.
    engine
        .execute(engine_request("keyed", false))
        .await
        .expect("rotation finds the working key");
    assert_eq!(
        seen.lock().expect("seen lock").clone(),
        vec!["base-key".to_owned(), "good-key".to_owned()]
    );

    // Second request: round-robin would come back to the base key, but it
    // is still cooling from the rejection — the pick must skip it without
    // spending an upstream call on it.
    engine
        .execute(engine_request("keyed", false))
        .await
        .expect("served by the working key alone");
    assert_eq!(
        seen.lock().expect("seen lock").clone(),
        vec![
            "base-key".to_owned(),
            "good-key".to_owned(),
            "good-key".to_owned()
        ],
        "a cooling key is not retried on a later request"
    );
    let rows = attempts(&bus);
    assert_eq!(
        rows.len(),
        3,
        "two attempts for the first request, one for the second"
    );
    assert_eq!(rows[2].outcome, AttemptOutcome::Succeeded);
    assert_eq!(rows[2].credential_id.as_deref(), Some("key-1"));
}

/// A [`CredentialSource`] call against the default source, outside the
/// engine: the pick must still hand back a key when every key is excluded.
#[tokio::test]
async fn the_default_pick_falls_back_to_rotation_when_every_key_is_cooling() {
    use llm_proxy_engine::{ConfigCredentialSource, CredentialQuery, CredentialSource};

    let source = ConfigCredentialSource::new();
    let keys = vec![
        SecretString::from("k0".to_owned()),
        SecretString::from("k1".to_owned()),
    ];
    let cooling = vec!["key-0".to_owned(), "key-1".to_owned()];
    let pick = source
        .pick(&CredentialQuery {
            provider: "p",
            keys: &keys,
            passthrough: false,
            inbound: None,
            avoid: Some("key-1"),
            cooling: &cooling,
        })
        .await
        .expect("cooldowns reorder, they never refuse service");
    assert_eq!(
        pick.credential_id.as_deref(),
        Some("key-0"),
        "the key that just failed is still the last resort"
    );
}

#[tokio::test]
async fn session_ids_land_on_usage_rows_from_header_and_metadata() {
    let good = spawn_upstream(upstream_json(StatusCode::OK, ANTHROPIC_OK_BODY)).await;
    let (engine, bus) = build_engine(vec![member("solo", good, None)], vec![]);

    let mut request = engine_request("solo", false);
    request.inbound.headers.insert(
        "x-claude-code-session-id".to_owned(),
        "sess-header".to_owned(),
    );
    engine.execute(request).await.expect("runs");

    let mut request = engine_request("solo", false);
    request.core.metadata.user_id = Some("user-42".to_owned());
    engine.execute(request).await.expect("runs");

    let snapshot = bus.snapshot();
    let sessions: Vec<Option<String>> = snapshot
        .iter()
        .filter_map(|event| match event {
            ProxyEvent::RequestReceived(RequestReceived { session_id, .. }) => {
                Some(session_id.clone())
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        sessions,
        vec![Some("sess-header".to_owned()), Some("user-42".to_owned())],
        "the session header wins; metadata.user_id is the fallback"
    );
}

/// An upstream whose body names its member, failing its first N requests.
fn upstream_tagged(tag: &'static str, fail_first: u32) -> (Router, Arc<std::sync::Mutex<u32>>) {
    upstream_tagged_failing_with(tag, fail_first, StatusCode::INTERNAL_SERVER_ERROR)
}

/// [`upstream_tagged`] with the status its first `fail_first` calls answer.
fn upstream_tagged_failing_with(
    tag: &'static str,
    fail_first: u32,
    status: StatusCode,
) -> (Router, Arc<std::sync::Mutex<u32>>) {
    let counter = Arc::new(std::sync::Mutex::new(0u32));
    let seen = Arc::clone(&counter);
    let router = Router::new().route(
        "/{*path}",
        post(move || {
            let seen = Arc::clone(&seen);
            async move {
                let calls = {
                    let mut n = seen.lock().expect("counter");
                    *n += 1;
                    *n
                };
                if calls <= fail_first {
                    (
                        status,
                        [(header::CONTENT_TYPE, "application/json")],
                        r#"{"error":"warming up"}"#.to_owned(),
                    )
                } else {
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "application/json")],
                        tagged_ok_body(tag),
                    )
                }
            }
        }),
    );
    (router, counter)
}

fn response_text(response: &llm_proxy_engine::EngineResponse) -> String {
    response
        .core
        .content
        .iter()
        .find_map(|content| match content {
            CoreContent::Text { text, .. } => Some(text.clone()),
            _ => None,
        })
        .unwrap_or_default()
}

#[tokio::test]
async fn sticky_affinity_pins_a_session_to_the_member_that_served_it() {
    let (primary_router, _primary_calls) = upstream_tagged("primary", 1);
    let (secondary_router, _secondary_calls) = upstream_tagged("secondary", 0);
    let primary = spawn_upstream(primary_router).await;
    let secondary = spawn_upstream(secondary_router).await;
    let (engine, _bus) = build_engine(
        vec![
            member("primary", primary, None),
            member("secondary", secondary, None),
        ],
        vec![pool(
            "sticky",
            vec!["primary", "secondary"],
            RetryConfig {
                max_attempts: 1,
                backoff: Duration::from_millis(5),
                cooldown: Duration::from_millis(80),
                total_timeout: Duration::ZERO,
                hold: Duration::ZERO,
            },
            AffinityConfig {
                sticky: true,
                on_conflict: AffinityConflictPolicy::Strip,
                ..Default::default()
            },
        )],
    );

    let with_session = || {
        let mut request = engine_request("sticky", false);
        request
            .inbound
            .headers
            .insert("x-claude-code-session-id".to_owned(), "sess-1".to_owned());
        request
    };

    // First request: primary is warming up (500) and cools down; secondary
    // serves and gets the pin.
    let first = engine.execute(with_session()).await.expect("served");
    assert_eq!(response_text(&first), "from-secondary");

    // Cooldown expiry: primary is healthy again and first in config order.
    tokio::time::sleep(Duration::from_millis(120)).await;

    // A session-less request walks the configured order: primary first.
    let anonymous = engine
        .execute(engine_request("sticky", false))
        .await
        .expect("served");
    assert_eq!(
        response_text(&anonymous),
        "from-primary",
        "without a session the configured order stands"
    );

    // The pinned session goes back to its member.
    let second = engine.execute(with_session()).await.expect("served");
    assert_eq!(
        response_text(&second),
        "from-secondary",
        "a sticky session returns to the member that served it"
    );
}

/// An upstream that serves its first `healthy_calls` calls, then always
/// fails: lets a test pin a session to a member before killing it.
fn upstream_dies_after(tag: &'static str, healthy_calls: u32) -> Router {
    let counter = Arc::new(std::sync::Mutex::new(0u32));
    Router::new().route(
        "/{*path}",
        post(move || {
            let counter = Arc::clone(&counter);
            async move {
                let calls = {
                    let mut n = counter.lock().expect("counter");
                    *n += 1;
                    *n
                };
            if calls <= healthy_calls {
                let body = format!(
                    r#"{{"id":"msg_{tag}","type":"message","role":"assistant","content":[{{"type":"text","text":"from-{tag}"}}],"model":"claude-sonnet-4-6","stop_reason":"end_turn","stop_sequence":null,"usage":{{"input_tokens":10,"output_tokens":4}}}}"#
                );
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "application/json")],
                    body,
                )
            } else {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    [(header::CONTENT_TYPE, "application/json")],
                    r#"{"error":"died"}"#.to_owned(),
                )
            }
            }
        }),
    )
}

#[tokio::test]
async fn refuse_policy_fails_the_switch_instead_of_serving_elsewhere() {
    let alpha = spawn_upstream(upstream_dies_after("alpha", 1)).await;
    let beta = spawn_upstream(upstream_dies_after("beta", u32::MAX)).await;
    let (engine, _bus) = build_engine(
        vec![member("alpha", alpha, None), member("beta", beta, None)],
        vec![pool(
            "strict",
            vec!["alpha", "beta"],
            RetryConfig {
                max_attempts: 1,
                backoff: Duration::from_millis(5),
                cooldown: Duration::from_millis(500),
                total_timeout: Duration::ZERO,
                hold: Duration::ZERO,
            },
            AffinityConfig {
                sticky: true,
                on_conflict: AffinityConflictPolicy::Refuse,
                ..Default::default()
            },
        )],
    );

    let with_session = || {
        let mut request = engine_request("strict", false);
        request
            .inbound
            .headers
            .insert("x-claude-code-session-id".to_owned(), "sess-r".to_owned());
        request
    };

    // The session pins to alpha, which serves exactly one request.
    let first = engine.execute(with_session()).await.expect("served");
    assert_eq!(response_text(&first), "from-alpha");

    // alpha now fails; the refuse policy must stop the pinned session from
    // being switched to beta.
    let error = engine
        .execute(with_session())
        .await
        .expect_err("the switch is refused");
    assert!(
        matches!(error, EngineError::AffinityRefused { .. }),
        "expected AffinityRefused, got {error:?}"
    );
    assert_eq!(error.status_code(), 503);
}

#[tokio::test]
async fn refuse_policy_holds_when_the_pinned_member_is_already_cooling() {
    // alpha serves exactly one request, then 500s; a long cooldown keeps it
    // out of the candidate order for the rest of the test.
    let alpha = spawn_upstream(upstream_dies_after("alpha", 1)).await;
    let beta = spawn_upstream(upstream_dies_after("beta", u32::MAX)).await;
    let (engine, bus) = build_engine(
        vec![member("alpha", alpha, None), member("beta", beta, None)],
        vec![pool(
            "strict",
            vec!["alpha", "beta"],
            RetryConfig {
                max_attempts: 1,
                backoff: Duration::from_millis(5),
                cooldown: Duration::from_secs(30),
                total_timeout: Duration::ZERO,
                hold: Duration::ZERO,
            },
            AffinityConfig {
                sticky: true,
                on_conflict: AffinityConflictPolicy::Refuse,
                ..Default::default()
            },
        )],
    );

    let with_session = || {
        let mut request = engine_request("strict", false);
        request.inbound.headers.insert(
            "x-claude-code-session-id".to_owned(),
            "sess-cool".to_owned(),
        );
        request
    };

    // The session pins to alpha.
    let first = engine.execute(with_session()).await.expect("served");
    assert_eq!(response_text(&first), "from-alpha");

    // A session-less request burns alpha's health: alpha 500s, enters its
    // cooldown, and the anonymous request fails over to beta.
    let anonymous = engine
        .execute(engine_request("strict", false))
        .await
        .expect("served by beta");
    assert_eq!(response_text(&anonymous), "from-beta");
    let rows_before = attempts(&bus).len();

    // alpha is cooling when the pinned session's next request orders its
    // candidates, so beta would be the ladder's *first* attempt. The refuse
    // policy must stop that switch too, without ever reaching beta.
    let error = engine
        .execute(with_session())
        .await
        .expect_err("the switch is refused before any attempt");
    assert!(
        matches!(error, EngineError::AffinityRefused { .. }),
        "expected AffinityRefused, got {error:?}"
    );
    assert_eq!(
        attempts(&bus).len(),
        rows_before,
        "no attempt may be sent to a member other than the pinned one"
    );
}

#[tokio::test]
async fn a_client_fault_does_not_demote_the_pool_member() {
    // alpha answers its first call with a 400, then serves; beta always
    // serves. A long cooldown would keep alpha demoted if a 400 counted.
    let (alpha_router, _alpha_calls) =
        upstream_tagged_failing_with("alpha", 1, StatusCode::BAD_REQUEST);
    let (beta_router, _beta_calls) = upstream_tagged("beta", 0);
    let alpha = spawn_upstream(alpha_router).await;
    let beta = spawn_upstream(beta_router).await;
    let (engine, bus) = build_engine(
        vec![member("alpha", alpha, None), member("beta", beta, None)],
        vec![pool(
            "both",
            vec!["alpha", "beta"],
            RetryConfig {
                max_attempts: 1,
                backoff: Duration::from_millis(5),
                cooldown: Duration::from_secs(30),
                total_timeout: Duration::ZERO,
                hold: Duration::ZERO,
            },
            Default::default(),
        )],
    );

    // One client's malformed request: terminal for that request, and no
    // failover.
    let error = engine
        .execute(engine_request("both", false))
        .await
        .expect_err("a 400 is terminal");
    assert!(
        matches!(error, EngineError::Upstream { status: 400, .. }),
        "got {error:?}"
    );

    // Everyone else's next request still reaches alpha first: a fault
    // deterministic for one request is no verdict on the member.
    let response = engine
        .execute(engine_request("both", false))
        .await
        .expect("served");
    assert_eq!(
        response_text(&response),
        "from-alpha",
        "a 400 must not cool the member for every other client"
    );
    let rows = attempts(&bus);
    assert_eq!(rows.len(), 2, "the 400, then the served request");
    assert_eq!(rows[0].provider, "alpha");
    assert_eq!(rows[0].outcome, AttemptOutcome::Failed);
    assert_eq!(rows[1].provider, "alpha");
    assert_eq!(rows[1].outcome, AttemptOutcome::Succeeded);
}

#[tokio::test]
async fn a_rejected_key_cools_the_key_not_the_member() {
    // "keyed" has two keys and only accepts the second; "spare" always
    // serves. A rejected key must not push the whole member behind spare.
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let keyed = spawn_upstream(upstream_key_check_tagged(
        "good-key",
        "keyed",
        Arc::clone(&seen),
    ))
    .await;
    let (spare_router, _spare_calls) = upstream_tagged("spare", 0);
    let spare = spawn_upstream(spare_router).await;
    let (engine, bus) = build_engine(
        vec![
            member("keyed", keyed, Some(vec!["good-key"])),
            member("spare", spare, None),
        ],
        vec![pool(
            "pooled",
            vec!["keyed", "spare"],
            RetryConfig {
                max_attempts: 2,
                backoff: Duration::from_millis(5),
                cooldown: Duration::from_secs(30),
                total_timeout: Duration::ZERO,
                hold: Duration::ZERO,
            },
            Default::default(),
        )],
    );

    // key-0 is rejected; the member rotates to its working key and serves.
    let first = engine
        .execute(engine_request("pooled", false))
        .await
        .expect("served after rotation");
    assert_eq!(response_text(&first), "from-keyed");

    // Only key-0 cooled: the member stays first in the order and serves
    // the next request with its working key in one attempt.
    let second = engine
        .execute(engine_request("pooled", false))
        .await
        .expect("served");
    assert_eq!(
        response_text(&second),
        "from-keyed",
        "a rejected key must not demote the whole member"
    );
    assert_eq!(
        seen.lock().expect("seen lock").clone(),
        vec![
            "base-key".to_owned(),
            "good-key".to_owned(),
            "good-key".to_owned()
        ]
    );
    let rows = attempts(&bus);
    assert_eq!(rows.len(), 3, "rejection, rotation, then one direct hit");
    assert_eq!(rows[2].provider, "keyed");
    assert_eq!(rows[2].outcome, AttemptOutcome::Succeeded);
    assert_eq!(rows[2].credential_id.as_deref(), Some("key-1"));
}

/// What rests for `member` at `cooldowns`: each resting credential's id and
/// reason, or the member's own entry with no credential.
async fn resting_for(
    cooldowns: &CooldownStore,
    member: &str,
) -> Vec<(Option<String>, Option<CooldownReason>)> {
    cooldowns
        .resting(time::OffsetDateTime::now_utc())
        .await
        .into_iter()
        .filter(|entry| entry.provider == member)
        .map(|entry| (entry.credential_id, entry.reason))
        .collect()
}

#[tokio::test]
async fn a_throttled_member_rests_as_rate_limited_and_a_faulty_one_as_an_upstream_error() {
    let cooldowns = Arc::new(CooldownStore::new());
    let long = one_attempt(Duration::from_secs(30));

    let limited = spawn_upstream(throttled_upstream_with_retry_after("2")).await;
    let spare = spawn_upstream(upstream_json(StatusCode::OK, SPARE_OK_BODY)).await;
    let (engine, _) = build_engine_on(
        vec![
            member("limited", limited, None),
            member("spare", spare, None),
        ],
        vec![pool(
            "throttled",
            vec!["limited", "spare"],
            long.clone(),
            Default::default(),
        )],
        Arc::clone(&cooldowns) as Arc<dyn Cooldowns>,
    );
    engine
        .execute(engine_request("throttled", false))
        .await
        .expect("the spare serves");
    assert_eq!(
        resting_for(&cooldowns, "limited").await,
        vec![(None, Some(CooldownReason::RateLimited))],
        "a 429 rests its member as rate-limited"
    );
    assert!(
        resting_for(&cooldowns, "spare").await.is_empty(),
        "the member that served rests nothing"
    );

    let broken = spawn_upstream(upstream_json(
        StatusCode::INTERNAL_SERVER_ERROR,
        r#"{"type":"error","error":{"type":"api_error","message":"boom"}}"#,
    ))
    .await;
    let standby = spawn_upstream(upstream_json(StatusCode::OK, SPARE_OK_BODY)).await;
    let (engine, _) = build_engine_on(
        vec![
            member("broken", broken, None),
            member("standby", standby, None),
        ],
        vec![pool(
            "faulty",
            vec!["broken", "standby"],
            long,
            Default::default(),
        )],
        Arc::clone(&cooldowns) as Arc<dyn Cooldowns>,
    );
    engine
        .execute(engine_request("faulty", false))
        .await
        .expect("the standby serves");
    assert_eq!(
        resting_for(&cooldowns, "broken").await,
        vec![(None, Some(CooldownReason::UpstreamError))],
        "a 500 rests its member as an upstream error"
    );
}

#[tokio::test]
async fn a_rejected_key_rests_as_auth_rejected_while_its_member_keeps_serving() {
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let upstream = spawn_upstream(upstream_key_check("good-key", Arc::clone(&seen))).await;
    let cooldowns = Arc::new(CooldownStore::new());
    let (engine, _) = build_engine_on(
        vec![member("keys", upstream, Some(vec!["good-key"]))],
        vec![pool(
            "keyed",
            vec!["keys"],
            RetryConfig {
                max_attempts: 3,
                backoff: Duration::from_millis(5),
                cooldown: Duration::from_secs(30),
                total_timeout: Duration::ZERO,
                hold: Duration::ZERO,
            },
            Default::default(),
        )],
        Arc::clone(&cooldowns) as Arc<dyn Cooldowns>,
    );
    engine
        .execute(engine_request("keyed", false))
        .await
        .expect("the working key serves");
    assert_eq!(
        resting_for(&cooldowns, "keys").await,
        vec![(Some("key-0".to_owned()), Some(CooldownReason::AuthRejected))],
        "only the rejected key rests, as auth-rejected: its member still has a key"
    );
}

#[tokio::test]
async fn a_client_fault_rests_nothing() {
    let (router, _calls) = upstream_tagged_failing_with("faulty", 1, StatusCode::BAD_REQUEST);
    let faulty = spawn_upstream(router).await;
    let cooldowns = Arc::new(CooldownStore::new());
    let (engine, _) = build_engine_on(
        vec![member("faulty", faulty, None)],
        vec![pool(
            "blamed",
            vec!["faulty"],
            one_attempt(Duration::from_secs(30)),
            Default::default(),
        )],
        Arc::clone(&cooldowns) as Arc<dyn Cooldowns>,
    );
    let error = engine
        .execute(engine_request("blamed", false))
        .await
        .expect_err("a 400 is terminal");
    assert!(
        matches!(error, EngineError::Upstream { status: 400, .. }),
        "got {error:?}"
    );
    assert!(
        cooldowns
            .resting(time::OffsetDateTime::now_utc())
            .await
            .is_empty(),
        "a request's own fault rests neither the member nor a key"
    );
}

fn strict_pool() -> PoolConfig {
    pool(
        "strict",
        vec!["alpha", "beta"],
        RetryConfig {
            max_attempts: 1,
            backoff: Duration::from_millis(5),
            cooldown: Duration::from_millis(50),
            total_timeout: Duration::ZERO,
            hold: Duration::ZERO,
        },
        AffinityConfig {
            sticky: true,
            on_conflict: AffinityConflictPolicy::Refuse,
            ..Default::default()
        },
    )
}

fn with_session(route: &str, session: &str) -> EngineRequest {
    let mut request = engine_request(route, false);
    request
        .inbound
        .headers
        .insert("x-claude-code-session-id".to_owned(), session.to_owned());
    request
}

/// A request to `route` that carries `session` and says `prompt`, in its
/// body too, which [`upstream_by_prompt`] reads.
fn session_saying(route: &str, prompt: &str, session: &str, stream: bool) -> EngineRequest {
    let mut request = EngineRequest::new(
        route,
        ProviderRouteKind::Messages,
        ClientDialect::Anthropic,
        core_request(stream, prompt),
        llm_proxy_engine::InboundRequest {
            auth: None,
            headers: Default::default(),
            wire: ClientWireRequest::new(
                ClientWireFormat::AnthropicMessages,
                serde_json::json!({
                    "stream": stream,
                    "messages": [{"role": "user", "content": [{"type": "text", "text": prompt}]}],
                }),
            ),
        },
    )
    .with_request_id("req-plan04")
    .with_body_hash("hash");
    request
        .inbound
        .headers
        .insert("x-claude-code-session-id".to_owned(), session.to_owned());
    request
}

#[tokio::test]
async fn a_direct_route_does_not_pin_the_session() {
    let solo = spawn_upstream(upstream_json(StatusCode::OK, ANTHROPIC_OK_BODY)).await;
    let (alpha_router, _) = upstream_tagged("alpha", 0);
    let (beta_router, _) = upstream_tagged("beta", 0);
    let alpha = spawn_upstream(alpha_router).await;
    let beta = spawn_upstream(beta_router).await;
    let (engine, _bus) = build_engine(
        vec![
            member("solo", solo, None),
            member("alpha", alpha, None),
            member("beta", beta, None),
        ],
        vec![strict_pool()],
    );

    // Served by a direct provider route: pinning is a sticky pool's
    // opt-in, so this leaves no pin behind.
    engine
        .execute(with_session("solo", "sess-direct"))
        .await
        .expect("served directly");

    // The same session on a Refuse pool whose members do not include
    // "solo" is served by the pool's first member, not refused.
    let response = engine
        .execute(with_session("strict", "sess-direct"))
        .await
        .expect("a direct route leaves no pin to refuse against");
    assert_eq!(response_text(&response), "from-alpha");
}

#[tokio::test]
async fn a_non_sticky_pool_does_not_pin_the_session() {
    let (gamma_router, _) = upstream_tagged("gamma", 0);
    let (alpha_router, _) = upstream_tagged("alpha", 0);
    let (beta_router, _) = upstream_tagged("beta", 0);
    let gamma = spawn_upstream(gamma_router).await;
    let alpha = spawn_upstream(alpha_router).await;
    let beta = spawn_upstream(beta_router).await;
    let (engine, _bus) = build_engine(
        vec![
            member("gamma", gamma, None),
            member("alpha", alpha, None),
            member("beta", beta, None),
        ],
        vec![
            pool(
                "loose",
                vec!["gamma"],
                ladder_retry(),
                AffinityConfig {
                    sticky: false,
                    on_conflict: AffinityConflictPolicy::Strip,
                    ..Default::default()
                },
            ),
            strict_pool(),
        ],
    );

    // Served by a pool that did not opt into pinning.
    let first = engine
        .execute(with_session("loose", "sess-loose"))
        .await
        .expect("served by the loose pool");
    assert_eq!(response_text(&first), "from-gamma");

    // No pin was recorded, so the Refuse pool serves the session normally.
    let response = engine
        .execute(with_session("strict", "sess-loose"))
        .await
        .expect("a non-sticky pool leaves no pin to refuse against");
    assert_eq!(response_text(&response), "from-alpha");
}

/// A streaming upstream that only answers when the right key arrives; 401
/// otherwise.
fn upstream_key_check_stream(
    expected_key: &'static str,
    seen: Arc<std::sync::Mutex<Vec<String>>>,
) -> Router {
    Router::new().route(
        "/{*path}",
        post(move |headers: axum::http::HeaderMap| async move {
            let got = headers
                .get("x-api-key")
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_owned();
            seen.lock().expect("seen lock").push(got.clone());
            if got == expected_key {
                let events = vec![
                    Event::default()
                        .event("message_start")
                        .data(r#"{"type":"message_start","message":{"id":"msg_k","type":"message","role":"assistant","content":[],"model":"claude-sonnet-4-6","stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":7,"output_tokens":0}}}"#),
                    Event::default()
                        .event("message_stop")
                        .data(r#"{"type":"message_stop"}"#),
                ];
                let stream = futures::stream::iter(
                    events.into_iter().map(Ok::<_, std::convert::Infallible>),
                );
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Sse::new(stream).into_response(),
                )
                    .into_response()
            } else {
                (
                    StatusCode::UNAUTHORIZED,
                    [(header::CONTENT_TYPE, "application/json")],
                    r#"{"type":"error","error":{"type":"authentication_error","message":"bad key"}}"#,
                )
                    .into_response()
            }
        }),
    )
}

/// Two members, each with a two-key pool. The first member fails every
/// call transiently, so the ladder moves on with its `key-0` as the failed
/// credential; the second member only accepts its own `key-0` (the shared
/// base key). A hint that leaked across the member boundary would skip
/// that key and the request would fail.
fn two_members_with_key_pools(
    first_endpoint: String,
    second_endpoint: String,
) -> (Engine, Arc<RecordingBus>) {
    build_engine(
        vec![
            member("first", first_endpoint, Some(vec!["first-extra"])),
            member("second", second_endpoint, Some(vec!["second-extra"])),
        ],
        vec![pool(
            "keyed-pair",
            vec!["first", "second"],
            RetryConfig {
                max_attempts: 1,
                backoff: Duration::from_millis(5),
                cooldown: Duration::from_millis(50),
                total_timeout: Duration::ZERO,
                hold: Duration::ZERO,
            },
            Default::default(),
        )],
    )
}

#[tokio::test]
async fn a_failed_key_on_one_member_does_not_skip_the_next_members_key() {
    let first = spawn_upstream(upstream_json(
        StatusCode::INTERNAL_SERVER_ERROR,
        r#"{"error":"down"}"#,
    ))
    .await;
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let second = spawn_upstream(upstream_key_check("base-key", Arc::clone(&seen))).await;
    let (engine, bus) = two_members_with_key_pools(first, second);

    engine
        .execute(engine_request("keyed-pair", false))
        .await
        .expect("the second member serves with its own first key");

    assert_eq!(
        seen.lock().expect("seen lock").clone(),
        vec!["base-key".to_owned()],
        "the second member's first pick is its own key-0, not key-1"
    );
    let rows = attempts(&bus);
    assert_eq!(rows.len(), 2, "one failed attempt, then the serving one");
    assert_eq!(rows[0].provider, "first");
    assert_eq!(rows[0].credential_id.as_deref(), Some("key-0"));
    assert_eq!(rows[1].provider, "second");
    assert_eq!(rows[1].outcome, AttemptOutcome::Succeeded);
    assert_eq!(rows[1].credential_id.as_deref(), Some("key-0"));
}

#[tokio::test]
async fn a_failed_key_on_one_member_does_not_skip_the_next_members_key_when_streaming() {
    let first = spawn_upstream(upstream_json(
        StatusCode::INTERNAL_SERVER_ERROR,
        r#"{"error":"down"}"#,
    ))
    .await;
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let second = spawn_upstream(upstream_key_check_stream("base-key", Arc::clone(&seen))).await;
    let (engine, bus) = two_members_with_key_pools(first, second);

    let stream = engine
        .execute_stream(engine_request("keyed-pair", true))
        .await
        .expect("the second member's stream commits with its own first key");
    let mut tail = stream.tail;
    while tail.next().await.is_some() {}

    assert_eq!(
        seen.lock().expect("seen lock").clone(),
        vec!["base-key".to_owned()],
        "the second member's first pick is its own key-0, not key-1"
    );
    let rows = attempts(&bus);
    assert_eq!(rows.len(), 2, "one failed attempt, then the commit");
    assert_eq!(rows[0].provider, "first");
    assert_eq!(rows[0].credential_id.as_deref(), Some("key-0"));
    assert_eq!(rows[1].provider, "second");
    assert_eq!(rows[1].outcome, AttemptOutcome::Streaming);
    assert_eq!(rows[1].credential_id.as_deref(), Some("key-0"));
}

#[tokio::test]
async fn the_health_probe_clears_a_members_cooldown_when_it_recovers() {
    // "probed" 429s once with a long advertised reset, then serves with a
    // distinguishable body (input_tokens=1); "spare" always serves with
    // input_tokens=2. The first request fails over to the spare and cools
    // "probed" for the advertised 300s; the probe (every 50ms) must clear
    // that cooldown so the next request reaches "probed" again.
    let calls = Arc::new(AtomicU32::new(0));
    let probed_endpoint = spawn_upstream(probed_upstream(Arc::clone(&calls))).await;
    let spare_endpoint = spawn_upstream(upstream_json(StatusCode::OK, SPARE_OK_BODY)).await;
    let mut probed_member = member("probed", probed_endpoint, None);
    // The probe needs a model the member serves.
    probed_member.model_aliases.insert(
        "claude-sonnet-4-6".to_owned(),
        "claude-sonnet-4-6".to_owned(),
    );
    let mut spare_member = member("spare", spare_endpoint, None);
    spare_member.model_aliases.insert(
        "claude-sonnet-4-6".to_owned(),
        "claude-sonnet-4-6".to_owned(),
    );
    let (engine, _bus) = build_engine(
        vec![probed_member, spare_member],
        vec![PoolConfig {
            name: "probing".to_owned(),
            members: vec!["probed".to_owned(), "spare".to_owned()],
            strategy: Default::default(),
            weights: Default::default(),
            retry: RetryConfig {
                max_attempts: 1,
                backoff: Duration::from_millis(5),
                cooldown: Duration::from_millis(50),
                total_timeout: Duration::ZERO,
                hold: Duration::ZERO,
            },
            affinity: Default::default(),
            health: llm_proxy_core::PoolHealthConfig {
                probe_interval: Some(Duration::from_millis(50)),
            },
        }],
    );

    // First request: probed 429s (300s advertised reset) and the pool fails
    // over to the spare.
    let first = engine
        .execute(engine_request("probing", false))
        .await
        .expect("the pool fails over to the spare");
    assert_eq!(first.core.usage.input_tokens, 2, "the spare served it");

    // Without the probe, the 300s cooldown keeps probed out of rotation.
    // The probe recovers it within its interval.
    let mut recovered = false;
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if let Ok(response) = engine.execute(engine_request("probing", false)).await
            && response.core.usage.input_tokens == 1
        {
            recovered = true;
            break;
        }
    }
    assert!(
        recovered,
        "the probe must restore the cooled member before the advertised reset"
    );
}

/// The negative control for the probe test above: the same upstream (429
/// with a 300s reset, then 200) recovers on its side, but with the probe
/// off (`probe_interval = None`, the pool default) the engine never learns
/// that — the advertised cooldown stands and no synthetic probe request
/// ever reaches the upstream.
#[tokio::test]
async fn without_a_probe_a_cooled_member_stays_cooled_after_the_upstream_recovers() {
    let calls = Arc::new(AtomicU32::new(0));
    let probed_endpoint = spawn_upstream(probed_upstream(Arc::clone(&calls))).await;
    let spare_endpoint = spawn_upstream(upstream_json(StatusCode::OK, SPARE_OK_BODY)).await;
    let mut probed_member = member("probed", probed_endpoint, None);
    probed_member.model_aliases.insert(
        "claude-sonnet-4-6".to_owned(),
        "claude-sonnet-4-6".to_owned(),
    );
    let mut spare_member = member("spare", spare_endpoint, None);
    spare_member.model_aliases.insert(
        "claude-sonnet-4-6".to_owned(),
        "claude-sonnet-4-6".to_owned(),
    );
    let cooldowns = Arc::new(CooldownStore::new());
    let engine = build_engine_with_cooldowns(
        vec![probed_member, spare_member],
        vec![PoolConfig {
            name: "probing".to_owned(),
            members: vec!["probed".to_owned(), "spare".to_owned()],
            strategy: Default::default(),
            weights: Default::default(),
            retry: RetryConfig {
                max_attempts: 1,
                backoff: Duration::from_millis(5),
                cooldown: Duration::from_millis(50),
                total_timeout: Duration::ZERO,
                hold: Duration::ZERO,
            },
            affinity: Default::default(),
            // The default: no probe interval, the probe is off.
            health: llm_proxy_core::PoolHealthConfig::default(),
        }],
        &cooldowns,
    );

    // First request: probed 429s (300s advertised reset) and the pool
    // fails over to the spare.
    let first = engine
        .execute(engine_request("probing", false))
        .await
        .expect("the pool fails over to the spare");
    assert_eq!(first.core.usage.input_tokens, 2, "the spare served it");
    assert!(
        !cooldowns
            .provider_available("probed", time::OffsetDateTime::now_utc())
            .await,
        "the 429 with its 300s reset cools the member"
    );

    // Wait far longer than the positive test's 50ms probe interval (the
    // same 20 × 50ms budget): the upstream would answer 200 by now, but
    // nothing probes it, so the cooldown must stand.
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !cooldowns
                .provider_available("probed", time::OffsetDateTime::now_utc())
                .await,
            "without the probe the cooled member stays cooled past its wait"
        );
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "only the initial 429 reached the upstream: no probe ran and no later request did"
    );
}

/// Serves one 429 with `Retry-After: 300`, then a distinguishable 200.
/// `calls` counts every request that reached the upstream; each test owns
/// its counter, so tests sharing this fake stay independent.
fn probed_upstream(calls: Arc<AtomicU32>) -> Router {
    Router::new().route(
        "/{*path}",
        post(move || async move {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                return (
                    StatusCode::TOO_MANY_REQUESTS,
                    [(header::CONTENT_TYPE, "application/json")],
                    r#"{"error":"slow"}"#,
                )
                    .into_response_with_retry_after("300");
            }
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                PROBED_OK_BODY,
            )
                .into_response()
        }),
    )
}

const PROBED_OK_BODY: &str = r#"{"id":"msg_p","type":"message","role":"assistant","content":[{"type":"text","text":"ok"}],"model":"claude-sonnet-4-6","stop_reason":"end_turn","stop_sequence":null,"usage":{"input_tokens":1,"output_tokens":1}}"#;
const SPARE_OK_BODY: &str = r#"{"id":"msg_s","type":"message","role":"assistant","content":[{"type":"text","text":"spare"}],"model":"claude-sonnet-4-6","stop_reason":"end_turn","stop_sequence":null,"usage":{"input_tokens":2,"output_tokens":1}}"#;

/// A 429 whose error object says its quota is back in a few seconds: the
/// body alone, no reset header.
const SPENT_FOR_30S: &str = r#"{"error":{"type":"usage_limit_reached","message":"The usage limit has been reached","plan_type":"plus","resets_in_seconds":30}}"#;
const SPENT_FOR_3S: &str = r#"{"error":{"type":"usage_limit_reached","message":"The usage limit has been reached","plan_type":"plus","resets_in_seconds":3}}"#;
const SPENT_FOR_1S: &str = r#"{"error":{"type":"usage_limit_reached","message":"The usage limit has been reached","plan_type":"plus","resets_in_seconds":1}}"#;

/// Spent words that name no time.
const HIT_LIMIT_NO_TIME: &str = r#"{"type":"error","error":{"type":"rate_limit_error","message":"You've hit your usage limit"}}"#;

/// A 429 carrying `body` and, when given, `Retry-After: retry_after`.
fn upstream_429_with(body: &'static str, retry_after: Option<&'static str>) -> Router {
    Router::new().route(
        "/{*path}",
        post(move || async move {
            let mut response = (
                StatusCode::TOO_MANY_REQUESTS,
                [(header::CONTENT_TYPE, "application/json")],
                body,
            )
                .into_response();
            if let Some(retry_after) = retry_after {
                response.headers_mut().insert(
                    header::RETRY_AFTER,
                    axum::http::HeaderValue::from_static(retry_after),
                );
            }
            response
        }),
    )
}

/// An upstream whose first call is refused by a spent quota: a 429 whose
/// error object names a reset `seconds_ahead` away (`resets_at`), with no
/// reset header. Every later call is served by a body naming `tag`.
fn upstream_spent_once(seconds_ahead: i64, tag: &'static str) -> Router {
    let calls = Arc::new(std::sync::Mutex::new(0u32));
    Router::new().route(
        "/{*path}",
        post(move || {
            let calls = Arc::clone(&calls);
            async move {
                let first = {
                    let mut calls = calls.lock().expect("calls");
                    *calls += 1;
                    *calls == 1
                };
                if !first {
                    return (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "application/json")],
                        tagged_ok_body(tag),
                    );
                }
                let resets_at = time::OffsetDateTime::now_utc().unix_timestamp() + seconds_ahead;
                let body = format!(
                    r#"{{"error":{{"type":"usage_limit_reached","message":"The usage limit has been reached","plan_type":"plus","resets_at":{resets_at}}}}}"#
                );
                (
                    StatusCode::TOO_MANY_REQUESTS,
                    [(header::CONTENT_TYPE, "application/json")],
                    body,
                )
            }
        }),
    )
}

/// An upstream whose `spent_key` has spent its quota (a 429 whose body says
/// so) while its other keys serve; every key seen is recorded.
fn upstream_key_spent(spent_key: &'static str, seen: Arc<std::sync::Mutex<Vec<String>>>) -> Router {
    Router::new().route(
        "/{*path}",
        post(move |headers: axum::http::HeaderMap| async move {
            let got = headers
                .get("x-api-key")
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_owned();
            seen.lock().expect("seen lock").push(got.clone());
            if got == spent_key {
                (
                    StatusCode::TOO_MANY_REQUESTS,
                    [(header::CONTENT_TYPE, "application/json")],
                    SPENT_FOR_30S.to_owned(),
                )
            } else {
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "application/json")],
                    ANTHROPIC_OK_BODY.to_owned(),
                )
            }
        }),
    )
}

/// How much longer `member` stays out of the pool at `cooldowns`.
async fn remaining(cooldowns: &CooldownStore, member: &str) -> Option<Duration> {
    cooldowns
        .provider_remaining(member, time::OffsetDateTime::now_utc())
        .await
}

fn quota_pool() -> PoolConfig {
    pool(
        "quota",
        vec!["spent", "spare"],
        ladder_retry(),
        Default::default(),
    )
}

#[tokio::test]
async fn a_body_named_reset_fails_over_at_once_and_cools_the_member_until_it() {
    let spent = spawn_upstream(upstream_spent_once(3, "spent")).await;
    let spare = spawn_upstream(upstream_json(StatusCode::OK, SPARE_OK_BODY)).await;
    let cooldowns = Arc::new(CooldownStore::new());
    let (engine, bus) = build_engine_on(
        vec![member("spent", spent, None), member("spare", spare, None)],
        vec![quota_pool()],
        Arc::clone(&cooldowns) as Arc<dyn Cooldowns>,
    );

    let first = engine
        .execute(engine_request("quota", false))
        .await
        .expect("the pool fails over past the spent member");
    assert_eq!(first.core.usage.input_tokens, 2, "the spare served it");

    // max_attempts is 2: a plain 429 is retried on the same member first.
    let rows = attempts(&bus);
    assert_eq!(
        rows.len(),
        2,
        "one attempt on the spent member, then the spare: {rows:?}"
    );
    assert_eq!(rows[0].provider, "spent");
    assert_eq!(rows[0].outcome, AttemptOutcome::Failed);
    assert_eq!(rows[0].http_status, Some(429));
    assert_eq!(rows[1].provider, "spare");
    assert_eq!(rows[1].outcome, AttemptOutcome::Succeeded);

    // The body's reset sets the cooldown, not the configured 50ms. `resets_at`
    // is a whole second, so the wait falls up to a second short of 3s.
    let left = remaining(&cooldowns, "spent")
        .await
        .expect("the spent member is cooling");
    assert!(
        left > Duration::from_millis(1500) && left <= Duration::from_secs(3),
        "cooled for {left:?}"
    );
    // A spent quota is a throttle to the store: it rests until the reset
    // the body named, under the reason of its 429.
    assert_eq!(
        resting_for(&cooldowns, "spent").await,
        vec![(None, Some(CooldownReason::RateLimited))]
    );
    assert!(
        remaining(&cooldowns, "spare").await.is_none(),
        "the member that served is not cooling"
    );

    // Before the reset the spare still serves, and spent is not asked.
    let before = engine
        .execute(engine_request("quota", false))
        .await
        .expect("served");
    assert_eq!(before.core.usage.input_tokens, 2);
    assert_eq!(attempts(&bus).len(), 3);

    tokio::time::sleep(Duration::from_millis(3100)).await;
    let after = engine
        .execute(engine_request("quota", false))
        .await
        .expect("served");
    assert_eq!(
        response_text(&after),
        "from-spent",
        "once the reset has passed the member is asked again"
    );
}

#[tokio::test]
async fn a_stream_429_with_a_body_named_reset_fails_over_before_commit() {
    let spent = spawn_upstream(upstream_429_with(SPENT_FOR_30S, None)).await;
    let spare = spawn_upstream(upstream_ok_stream()).await;
    let cooldowns = Arc::new(CooldownStore::new());
    let (engine, bus) = build_engine_on(
        vec![member("spent", spent, None), member("spare", spare, None)],
        vec![quota_pool()],
        Arc::clone(&cooldowns) as Arc<dyn Cooldowns>,
    );

    let started = std::time::Instant::now();
    let stream = engine
        .execute_stream(engine_request("quota", true))
        .await
        .expect("the spare's stream commits");
    let mut tail = stream.tail;
    while tail.next().await.is_some() {}
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the ladder did not wait for the reset"
    );

    let rows = attempts(&bus);
    assert_eq!(
        rows.len(),
        2,
        "one attempt on the spent member, then the spare: {rows:?}"
    );
    assert_eq!(rows[0].provider, "spent");
    assert_eq!(rows[0].outcome, AttemptOutcome::Failed);
    assert_eq!(rows[0].http_status, Some(429));
    assert_eq!(rows[1].provider, "spare");
    assert_eq!(rows[1].outcome, AttemptOutcome::Streaming);
    assert!(
        remaining(&cooldowns, "spent")
            .await
            .is_some_and(|left| left > Duration::from_secs(1)),
        "the spent member cools until its reset"
    );
}

#[tokio::test]
async fn a_body_named_reset_moves_to_the_next_key_without_waiting() {
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let upstream = spawn_upstream(upstream_key_spent("base-key", Arc::clone(&seen))).await;
    let cooldowns = Arc::new(CooldownStore::new());
    let (engine, bus) = build_engine_on(
        vec![member("keys", upstream, Some(vec!["extra-key"]))],
        vec![pool("keyed", vec!["keys"], key_retry(), Default::default())],
        Arc::clone(&cooldowns) as Arc<dyn Cooldowns>,
    );

    let started = std::time::Instant::now();
    let first = engine
        .execute(engine_request("keyed", false))
        .await
        .expect("the member's other key serves");
    let elapsed = started.elapsed();
    assert_eq!(first.core.usage.input_tokens, 10);
    assert!(
        elapsed >= Duration::from_millis(300),
        "the next key is tried after the configured backoff, not at once: {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(5),
        "the ladder moved to the next key instead of waiting out the reset"
    );
    assert_eq!(
        seen.lock().expect("seen lock").clone(),
        vec!["base-key".to_owned(), "extra-key".to_owned()],
        "the spent key once, then the next one"
    );
    let rows = attempts(&bus);
    assert_eq!(rows.len(), 2, "two attempts, both on the member");
    assert!(rows.iter().all(|row| row.provider == "keys"));
    assert_eq!(rows[0].credential_id.as_deref(), Some("key-0"));
    assert_eq!(rows[0].outcome, AttemptOutcome::Failed);
    assert_eq!(rows[1].credential_id.as_deref(), Some("key-1"));
    assert_eq!(rows[1].outcome, AttemptOutcome::Succeeded);
    assert_eq!(
        cooldowns
            .cooling_credentials("keys", time::OffsetDateTime::now_utc())
            .await,
        vec!["key-0".to_owned()],
        "only the spent key cools"
    );
    assert!(
        remaining(&cooldowns, "keys").await.is_none(),
        "a member with a key to serve does not cool"
    );

    // The next request goes straight to the key that can serve.
    let second = engine
        .execute(engine_request("keyed", false))
        .await
        .expect("served");
    assert_eq!(second.core.usage.input_tokens, 10);
    assert_eq!(
        seen.lock().expect("seen lock").clone(),
        vec![
            "base-key".to_owned(),
            "extra-key".to_owned(),
            "extra-key".to_owned()
        ],
        "a spent key is not asked again while it cools"
    );
}

#[tokio::test]
async fn a_direct_route_with_a_body_named_reset_makes_one_call_and_advises_the_client() {
    let solo = spawn_upstream(upstream_429_with(SPENT_FOR_30S, None)).await;
    let mut provider = member("solo", solo, None);
    provider.retry = Some(ladder_retry());
    let (engine, bus) = build_engine(vec![provider], vec![]);

    let started = std::time::Instant::now();
    let error = engine
        .execute(engine_request("solo", false))
        .await
        .expect_err("the spent 429 surfaces to the client");
    assert!(
        matches!(error, EngineError::Upstream { status: 429, .. }),
        "one call, answered with the upstream's own 429: {error:?}"
    );
    assert_eq!(error.retry_after(), Some(Duration::from_secs(30)));
    assert_eq!(
        attempts(&bus).len(),
        1,
        "a retry would only meet the same spent quota"
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the ladder did not sleep the reset"
    );
}

#[tokio::test]
async fn a_stream_429_with_a_body_named_reset_on_a_direct_route_advises_the_client() {
    let solo = spawn_upstream(upstream_429_with(SPENT_FOR_30S, None)).await;
    let mut provider = member("solo", solo, None);
    provider.retry = Some(ladder_retry());
    let (engine, bus) = build_engine(vec![provider], vec![]);

    let error = engine
        .execute_stream(engine_request("solo", true))
        .await
        .expect_err("nothing was committed, so the spent 429 surfaces");
    assert!(
        matches!(error, EngineError::Upstream { status: 429, .. }),
        "one call, answered with the upstream's own 429: {error:?}"
    );
    assert_eq!(error.retry_after(), Some(Duration::from_secs(30)));
    assert_eq!(attempts(&bus).len(), 1);
}

#[tokio::test]
async fn the_longer_of_a_header_advice_and_a_body_reset_sets_the_cooldown() {
    for (retry_after, body) in [("1", SPENT_FOR_3S), ("3", SPENT_FOR_1S)] {
        let limited = spawn_upstream(upstream_429_with(body, Some(retry_after))).await;
        let spare = spawn_upstream(upstream_json(StatusCode::OK, SPARE_OK_BODY)).await;
        let cooldowns = Arc::new(CooldownStore::new());
        let (engine, bus) = build_engine_on(
            vec![
                member("limited", limited, None),
                member("spare", spare, None),
            ],
            vec![pool(
                "quota",
                vec!["limited", "spare"],
                ladder_retry(),
                Default::default(),
            )],
            Arc::clone(&cooldowns) as Arc<dyn Cooldowns>,
        );

        let started = std::time::Instant::now();
        let response = engine
            .execute(engine_request("quota", false))
            .await
            .expect("the spare serves");
        assert_eq!(response.core.usage.input_tokens, 2);
        assert_eq!(
            attempts(&bus).len(),
            2,
            "Retry-After: {retry_after}: the limited member is not retried"
        );
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "Retry-After: {retry_after} was not slept beside the body's reset"
        );
        let left = remaining(&cooldowns, "limited")
            .await
            .unwrap_or(Duration::ZERO);
        assert!(
            left > Duration::from_secs(2) && left <= Duration::from_secs(3),
            "Retry-After: {retry_after} with a body reset cooled for {left:?}"
        );
    }
}

#[tokio::test]
async fn spent_words_with_no_time_stay_a_plain_transient_429() {
    let limited = spawn_upstream(upstream_429_with(HIT_LIMIT_NO_TIME, None)).await;
    let spare = spawn_upstream(upstream_json(StatusCode::OK, SPARE_OK_BODY)).await;
    let cooldowns = Arc::new(CooldownStore::new());
    let (engine, bus) = build_engine_on(
        vec![
            member("limited", limited, None),
            member("spare", spare, None),
        ],
        vec![pool(
            "quota",
            vec!["limited", "spare"],
            ladder_retry(),
            Default::default(),
        )],
        Arc::clone(&cooldowns) as Arc<dyn Cooldowns>,
    );

    let response = engine
        .execute(engine_request("quota", false))
        .await
        .expect("the spare serves");
    assert_eq!(response.core.usage.input_tokens, 2);
    let rows = attempts(&bus);
    assert_eq!(
        rows.len(),
        3,
        "a 429 that names no reset is retried on its member before the failover: {rows:?}"
    );
    assert!(rows[..2].iter().all(|row| row.provider == "limited"));
    assert!(
        remaining(&cooldowns, "limited")
            .await
            .is_none_or(|left| left <= Duration::from_millis(100)),
        "the configured 50ms cooldown applies, not a quota's"
    );

    // The configured cooldown passed: the member is back in rotation.
    tokio::time::sleep(Duration::from_millis(150)).await;
    engine
        .execute(engine_request("quota", false))
        .await
        .expect("served");
    let rows = attempts(&bus);
    assert_eq!(rows.len(), 6, "{rows:?}");
    assert_eq!(rows[3].provider, "limited");
}

/// A retry ladder whose backoff is long enough to be seen on a clock.
fn key_retry() -> RetryConfig {
    RetryConfig {
        max_attempts: 2,
        backoff: Duration::from_millis(300),
        cooldown: Duration::from_millis(50),
        total_timeout: Duration::ZERO,
        hold: Duration::ZERO,
    }
}

/// [`upstream_key_spent`] for streams: the spent key's 429, or an SSE
/// stream.
fn upstream_key_spent_stream(
    spent_key: &'static str,
    seen: Arc<std::sync::Mutex<Vec<String>>>,
) -> Router {
    Router::new().route(
        "/{*path}",
        post(move |headers: axum::http::HeaderMap| async move {
            let got = headers
                .get("x-api-key")
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_owned();
            seen.lock().expect("seen lock").push(got.clone());
            if got == spent_key {
                return (
                    StatusCode::TOO_MANY_REQUESTS,
                    [(header::CONTENT_TYPE, "application/json")],
                    SPENT_FOR_30S.to_owned(),
                )
                    .into_response();
            }
            let events = vec![
                Event::default()
                    .event("message_start")
                    .data(r#"{"type":"message_start","message":{"id":"msg_k","type":"message","role":"assistant","content":[],"model":"claude-sonnet-4-6","stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":7,"output_tokens":0}}}"#),
                Event::default()
                    .event("message_stop")
                    .data(r#"{"type":"message_stop"}"#),
            ];
            let stream =
                futures::stream::iter(events.into_iter().map(Ok::<_, std::convert::Infallible>));
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "text/event-stream")],
                Sse::new(stream).into_response(),
            )
                .into_response()
        }),
    )
}

/// Reads a committed stream to its end.
async fn drain(stream: llm_proxy_engine::EngineStream) {
    let mut tail = stream.tail;
    while tail.next().await.is_some() {}
}

#[tokio::test]
async fn a_stream_429_with_a_body_named_reset_moves_to_the_next_key() {
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let upstream = spawn_upstream(upstream_key_spent_stream("base-key", Arc::clone(&seen))).await;
    let cooldowns = Arc::new(CooldownStore::new());
    let (engine, bus) = build_engine_on(
        vec![member("keys", upstream, Some(vec!["extra-key"]))],
        vec![pool("keyed", vec!["keys"], key_retry(), Default::default())],
        Arc::clone(&cooldowns) as Arc<dyn Cooldowns>,
    );

    let started = std::time::Instant::now();
    let stream = engine
        .execute_stream(engine_request("keyed", true))
        .await
        .expect("the member's next key serves the stream");
    let committed = started.elapsed();
    drain(stream).await;
    assert!(
        committed >= Duration::from_millis(300),
        "the next key is tried after the configured backoff, not at once: {committed:?}"
    );
    assert!(
        committed < Duration::from_secs(5),
        "the ladder moved to the next key instead of waiting out the reset"
    );
    assert_eq!(
        seen.lock().expect("seen lock").clone(),
        vec!["base-key".to_owned(), "extra-key".to_owned()],
        "the spent key once, then the next one"
    );
    let rows = attempts(&bus);
    assert_eq!(rows.len(), 2, "two attempts, both on the member: {rows:?}");
    assert_eq!(rows[0].provider, "keys");
    assert_eq!(rows[0].credential_id.as_deref(), Some("key-0"));
    assert_eq!(rows[0].outcome, AttemptOutcome::Failed);
    assert_eq!(rows[0].http_status, Some(429));
    assert_eq!(rows[1].provider, "keys");
    assert_eq!(rows[1].credential_id.as_deref(), Some("key-1"));
    assert_eq!(rows[1].outcome, AttemptOutcome::Streaming);
    assert_eq!(
        cooldowns
            .cooling_credentials("keys", time::OffsetDateTime::now_utc())
            .await,
        vec!["key-0".to_owned()],
        "only the spent key cools"
    );

    // The next stream goes straight to the key that can serve.
    drain(
        engine
            .execute_stream(engine_request("keyed", true))
            .await
            .expect("served"),
    )
    .await;
    assert_eq!(
        seen.lock().expect("seen lock").clone(),
        vec![
            "base-key".to_owned(),
            "extra-key".to_owned(),
            "extra-key".to_owned()
        ],
        "a spent key is not asked again while it cools"
    );
}

#[tokio::test]
async fn a_pool_whose_members_are_all_spent_answers_as_an_exhausted_ladder() {
    let first = spawn_upstream(upstream_429_with(SPENT_FOR_30S, None)).await;
    let second = spawn_upstream(upstream_429_with(SPENT_FOR_3S, None)).await;
    let (engine, bus) = build_engine(
        vec![member("first", first, None), member("second", second, None)],
        vec![pool(
            "spent",
            vec!["first", "second"],
            ladder_retry(),
            Default::default(),
        )],
    );

    let error = engine
        .execute(engine_request("spent", false))
        .await
        .expect_err("no member has anything to serve");
    let EngineError::RetryExhausted {
        attempts: calls,
        last,
        retry_after,
    } = &error
    else {
        panic!("a pool that walked its members is an exhausted ladder, got {error:?}");
    };
    assert_eq!(
        *calls, 2,
        "one call per member: a spent member is not retried"
    );
    assert!(matches!(
        last.as_ref(),
        EngineError::Upstream { status: 429, .. }
    ));
    assert_eq!(
        *retry_after,
        Some(Duration::from_secs(3)),
        "the last member's reset is the advice"
    );
    assert_eq!(error.status_code(), 429);
    assert!(
        !error.should_retry(),
        "as for a pool exhausted by header-advised 429s"
    );
    assert_eq!(attempts(&bus).len(), 2);
}

#[tokio::test]
async fn a_stream_from_a_pool_whose_members_are_all_spent_answers_as_an_exhausted_ladder() {
    let first = spawn_upstream(upstream_429_with(SPENT_FOR_30S, None)).await;
    let second = spawn_upstream(upstream_429_with(SPENT_FOR_3S, None)).await;
    let (engine, bus) = build_engine(
        vec![member("first", first, None), member("second", second, None)],
        vec![pool(
            "spent",
            vec!["first", "second"],
            ladder_retry(),
            Default::default(),
        )],
    );

    let error = engine
        .execute_stream(engine_request("spent", true))
        .await
        .expect_err("nothing was committed and no member has anything to serve");
    let EngineError::RetryExhausted {
        attempts: calls,
        last,
        ..
    } = &error
    else {
        panic!("a pool that walked its members is an exhausted ladder, got {error:?}");
    };
    assert_eq!(*calls, 2, "one call per member");
    assert!(matches!(
        last.as_ref(),
        EngineError::Upstream { status: 429, .. }
    ));
    assert!(!error.should_retry());
    assert_eq!(attempts(&bus).len(), 2);
}

#[tokio::test]
async fn a_spent_last_member_ends_a_pool_like_any_other_last_failure() {
    let down = spawn_upstream(upstream_json(
        StatusCode::INTERNAL_SERVER_ERROR,
        r#"{"error":"down"}"#,
    ))
    .await;
    let spent = spawn_upstream(upstream_429_with(SPENT_FOR_30S, None)).await;
    let (engine, bus) = build_engine(
        vec![member("down", down, None), member("spent", spent, None)],
        vec![pool(
            "mixed",
            vec!["down", "spent"],
            ladder_retry(),
            Default::default(),
        )],
    );

    let error = engine
        .execute(engine_request("mixed", false))
        .await
        .expect_err("no member serves");
    let EngineError::RetryExhausted {
        attempts: calls,
        last,
        ..
    } = &error
    else {
        panic!("the pool's ladder ran out, got {error:?}");
    };
    assert_eq!(
        *calls, 3,
        "two on the member that failed transiently, one on the spent one"
    );
    assert!(matches!(
        last.as_ref(),
        EngineError::Upstream { status: 429, .. }
    ));
    assert_eq!(error.retry_after(), Some(Duration::from_secs(30)));
    let rows = attempts(&bus);
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert_eq!(rows[2].provider, "spent");
    assert_eq!(rows[2].http_status, Some(429));
}

/// How many of `served` each answer appears in.
fn tally(served: &[String]) -> HashMap<&str, usize> {
    let mut tally = HashMap::new();
    for answer in served {
        *tally.entry(answer.as_str()).or_default() += 1;
    }
    tally
}

/// Who served each of `requests` sequential requests to `route`, as counted
/// by the text of the answer.
async fn served_counts(engine: &Engine, route: &str, requests: usize) -> HashMap<String, usize> {
    let served = served_by(engine, route, requests).await;
    tally(&served)
        .into_iter()
        .map(|(answer, count)| (answer.to_owned(), count))
        .collect()
}

#[tokio::test]
async fn rotate_spreads_requests_evenly_over_healthy_members() {
    let (members, _) = tagged_members(&["a", "b", "c"], &[0, 0, 0]).await;
    let (engine, _) = build_engine(
        members,
        vec![routed(
            "turn",
            &["a", "b", "c"],
            PoolStrategy::Rotate,
            &[],
            one_attempt(Duration::from_secs(30)),
        )],
    );

    let served = served_counts(&engine, "turn", 90).await;
    assert_eq!(
        served,
        HashMap::from([
            ("from-a".to_owned(), 30),
            ("from-b".to_owned(), 30),
            ("from-c".to_owned(), 30)
        ]),
        "ninety requests, thirty per member"
    );
}

#[tokio::test]
async fn weighted_follows_the_member_weights() {
    let (members, _) = tagged_members(&["a", "b"], &[0, 0]).await;
    let (engine, _) = build_engine(
        members,
        vec![routed(
            "shares",
            &["a", "b"],
            PoolStrategy::Weighted,
            &[("a", 3), ("b", 1)],
            one_attempt(Duration::from_secs(30)),
        )],
    );

    let served = served_counts(&engine, "shares", 40).await;
    assert_eq!(
        served,
        HashMap::from([("from-a".to_owned(), 30), ("from-b".to_owned(), 10)]),
        "a member weighing 3 takes three requests for every one of the member weighing 1"
    );
}

#[tokio::test]
async fn a_cooling_member_is_skipped_under_every_strategy() {
    // a fails its first call; b and c always serve. Under `weighted` a and b
    // weigh 3 and c 1, so the first pick is still a; `cheapest` and
    // `fastest`, with no price and no sample to go by, start on a as
    // `ordered` does.
    for (strategy, weights) in [
        (PoolStrategy::Ordered, vec![]),
        (PoolStrategy::Rotate, vec![]),
        (PoolStrategy::Weighted, vec![("a", 3), ("b", 3), ("c", 1)]),
        (PoolStrategy::Cheapest, vec![]),
        (PoolStrategy::Fastest, vec![]),
    ] {
        let (members, calls) = tagged_members(&["a", "b", "c"], &[1, 0, 0]).await;
        let cooldowns = Arc::new(CooldownStore::new());
        let pool = routed(
            "cooling",
            &["a", "b", "c"],
            strategy,
            &weights,
            one_attempt(Duration::from_millis(300)),
        );
        let (engine, _) = build_engine_on(
            members,
            vec![pool],
            Arc::clone(&cooldowns) as Arc<dyn Cooldowns>,
        );

        let served = served_by(&engine, "cooling", 6).await;
        assert_eq!(
            served.first().map(String::as_str),
            Some("from-b"),
            "{strategy:?}: the request that met a's 500 is served by the next member"
        );
        assert_eq!(
            call_counts(&calls)[0],
            1,
            "{strategy:?}: a takes no request while it cools down"
        );
        assert!(
            !cooldowns
                .provider_available("a", time::OffsetDateTime::now_utc())
                .await,
            "the later requests ran inside a's cooldown"
        );

        await_cooldown(&cooldowns, "a").await;
        served_by(&engine, "cooling", 12).await;
        assert!(
            call_counts(&calls)[0] >= 2,
            "{strategy:?}: a serves again once its cooldown has passed"
        );
    }
}

#[tokio::test]
async fn weighted_keeps_to_the_weights_while_a_member_cools() {
    // a fails its first call and weighs what b does; c weighs 1.
    let (members, calls) = tagged_members(&["a", "b", "c"], &[1, 0, 0]).await;
    let cooldowns = Arc::new(CooldownStore::new());
    let pool = routed(
        "cooling",
        &["a", "b", "c"],
        PoolStrategy::Weighted,
        &[("a", 3), ("b", 3), ("c", 1)],
        one_attempt(Duration::from_millis(300)),
    );
    let (engine, _) = build_engine_on(
        members,
        vec![pool],
        Arc::clone(&cooldowns) as Arc<dyn Cooldowns>,
    );

    // a's 500 meets the pool's first request and b serves it; the four after
    // it run inside a's cooldown.
    let served = served_by(&engine, "cooling", 5).await;
    assert_eq!(
        served.first().map(String::as_str),
        Some("from-b"),
        "the request that met a's 500 fails over"
    );
    assert_eq!(
        tally(&served[1..]),
        HashMap::from([("from-b", 3), ("from-c", 1)]),
        "while a cools, b and c share the requests by their own weights"
    );
    assert_eq!(
        call_counts(&calls)[0],
        1,
        "a takes no request while it cools down"
    );
    assert!(
        !cooldowns
            .provider_available("a", time::OffsetDateTime::now_utc())
            .await,
        "the later requests ran inside a's cooldown"
    );

    await_cooldown(&cooldowns, "a").await;
    let back = served_by(&engine, "cooling", 7).await;
    assert_eq!(
        tally(&back),
        HashMap::from([("from-a", 3), ("from-b", 3), ("from-c", 1)]),
        "a takes its share again as soon as it is back"
    );
}

#[tokio::test]
async fn failover_works_under_every_strategy() {
    // alpha and beta fail their first call; spare always serves. One attempt
    // per member, so every failure is a failover to the next in the order.
    // Under `rotate` and `weighted` the turn also reaches beta, behind
    // spare; `ordered` starts on spare once alpha is cooling, and so do
    // `cheapest` and `fastest`, which here have neither a price nor a
    // sample to go by.
    for (strategy, failed_members) in [
        (PoolStrategy::Ordered, vec!["alpha"]),
        (PoolStrategy::Rotate, vec!["alpha", "beta"]),
        (PoolStrategy::Weighted, vec!["alpha", "beta"]),
        (PoolStrategy::Cheapest, vec!["alpha"]),
        (PoolStrategy::Fastest, vec!["alpha"]),
    ] {
        let (members, _) = tagged_members(&["alpha", "spare", "beta"], &[1, 0, 1]).await;
        let (engine, bus) = build_engine(
            members,
            vec![routed(
                "ladder",
                &["alpha", "spare", "beta"],
                strategy,
                &[],
                one_attempt(Duration::from_secs(30)),
            )],
        );

        let mut served = Vec::new();
        for request in 1..=3 {
            let response = engine
                .execute(
                    engine_request("ladder", false).with_request_id(format!("request-{request}")),
                )
                .await
                .expect("served");
            served.push(response_text(&response));
        }
        assert_eq!(
            served,
            ["from-spare", "from-spare", "from-spare"],
            "{strategy:?}: every request ends on the member that serves"
        );

        let rows = attempts(&bus);
        let mut failed_per_member = BTreeMap::new();
        for request in 1..=3 {
            let id = format!("request-{request}");
            let own: Vec<&AttemptCompleted> =
                rows.iter().filter(|row| row.request_id == id).collect();
            let Some((last, before)) = own.split_last() else {
                panic!("{strategy:?}, {id}: the request has a ledger row");
            };
            assert_eq!(
                last.outcome,
                AttemptOutcome::Succeeded,
                "{strategy:?}, {id}: the request ends on its success"
            );
            for row in before {
                assert_eq!(
                    row.outcome,
                    AttemptOutcome::Failed,
                    "{strategy:?}, {id}: every attempt before it failed"
                );
                *failed_per_member.entry(row.provider.as_str()).or_default() += 1;
            }
        }
        let expected: BTreeMap<&str, usize> =
            failed_members.iter().map(|member| (*member, 1)).collect();
        assert_eq!(
            failed_per_member, expected,
            "{strategy:?}: each member the strategy started on failed exactly once"
        );
    }
}

#[tokio::test]
async fn a_pinned_session_stays_on_its_member_under_rotate() {
    // a fails its first call; b always serves.
    for on_conflict in [
        AffinityConflictPolicy::Strip,
        AffinityConflictPolicy::Refuse,
    ] {
        let (members, calls) = tagged_members(&["a", "b"], &[1, 0]).await;
        let cooldowns = Arc::new(CooldownStore::new());
        let mut pool = routed(
            "sticky",
            &["a", "b"],
            PoolStrategy::Rotate,
            &[],
            one_attempt(Duration::from_millis(80)),
        );
        pool.affinity = AffinityConfig {
            sticky: true,
            on_conflict,
            ..Default::default()
        };
        let (engine, _) = build_engine_on(
            members,
            vec![pool],
            Arc::clone(&cooldowns) as Arc<dyn Cooldowns>,
        );

        // The pool's first turn is a: its 500 hands the session to b, which
        // takes the pin.
        let first = engine
            .execute(with_session("sticky", "sess-turn"))
            .await
            .expect("served");
        assert_eq!(response_text(&first), "from-b");
        await_cooldown(&cooldowns, "a").await;

        // a is healthy again and the rotation keeps reaching it, so a session
        // started anywhere but on b would be switched (or, under `refuse`,
        // refused).
        let mut anonymous = Vec::new();
        let mut pinned = Vec::new();
        for _ in 0..3 {
            anonymous.push(response_text(
                &engine
                    .execute(engine_request("sticky", false))
                    .await
                    .expect("served"),
            ));
            pinned.push(response_text(
                &engine
                    .execute(with_session("sticky", "sess-turn"))
                    .await
                    .expect("the pinned session is served"),
            ));
        }
        assert_eq!(
            pinned,
            ["from-b", "from-b", "from-b"],
            "{on_conflict:?}: the session stays on the member it is pinned to"
        );
        assert_eq!(
            anonymous,
            ["from-b", "from-a", "from-b"],
            "{on_conflict:?}: requests without a session keep taking the pool's turns in order"
        );
        assert_eq!(call_counts(&calls), [2, 6], "{on_conflict:?}");
    }
}

#[tokio::test]
async fn a_pinned_session_on_a_weighted_pool_fails_over_to_the_rounds_pick() {
    // a serves two requests, then fails; b and c always serve.
    let (b, _) = upstream_tagged("b", 0);
    let (c, _) = upstream_tagged("c", 0);
    let mut pool = routed(
        "sticky",
        &["a", "b", "c"],
        PoolStrategy::Weighted,
        &[("a", 9), ("b", 1), ("c", 8)],
        one_attempt(Duration::from_secs(30)),
    );
    pool.affinity = AffinityConfig {
        sticky: true,
        on_conflict: AffinityConflictPolicy::Strip,
        ..Default::default()
    };
    let (engine, bus) = build_engine(
        vec![
            member("a", spawn_upstream(upstream_dies_after("a", 2)).await, None),
            member("b", spawn_upstream(b).await, None),
            member("c", spawn_upstream(c).await, None),
        ],
        vec![pool],
    );

    // a outweighs the rest, so the session's first request is a's and pins
    // it there; the pin keeps its second request on a, ahead of c.
    for _ in 0..2 {
        let served = engine
            .execute(with_session("sticky", "sess-weighted"))
            .await
            .expect("served by the pinned member");
        assert_eq!(response_text(&served), "from-a");
    }

    // a has now paid twice, so c is the pick: once a fails, the ladder
    // reaches c before b.
    let third = engine
        .execute(with_session("sticky", "sess-weighted"))
        .await
        .expect("a fails and the request fails over");
    assert_eq!(
        response_text(&third),
        "from-c",
        "the pinned member, then the round's pick"
    );
    let rows = attempts(&bus);
    let walked: Vec<(&str, AttemptOutcome)> = rows
        .iter()
        .map(|row| (row.provider.as_str(), row.outcome))
        .collect();
    assert_eq!(
        walked,
        [
            ("a", AttemptOutcome::Succeeded),
            ("a", AttemptOutcome::Succeeded),
            ("a", AttemptOutcome::Failed),
            ("c", AttemptOutcome::Succeeded),
        ],
        "the ladder walks the pinned member, then the pick, and never reaches b"
    );
}

#[tokio::test]
async fn a_pin_does_not_reach_a_rotate_pool_that_is_not_sticky() {
    let (members, _) = tagged_members(&["a", "b"], &[0, 0]).await;
    let mut maker = routed(
        "maker",
        &["a", "b"],
        PoolStrategy::Ordered,
        &[],
        one_attempt(Duration::from_secs(30)),
    );
    maker.affinity = AffinityConfig {
        sticky: true,
        on_conflict: AffinityConflictPolicy::Strip,
        ..Default::default()
    };
    let loose = routed(
        "loose",
        &["a", "b"],
        PoolStrategy::Rotate,
        &[],
        one_attempt(Duration::from_secs(30)),
    );
    let (engine, _) = build_engine(members, vec![maker, loose]);

    // The sticky pool serves the session from a and pins it there.
    let pinned = engine
        .execute(with_session("maker", "sess-shared"))
        .await
        .expect("served");
    assert_eq!(response_text(&pinned), "from-a");

    // The pin is the sticky pool's own: on the pool that is not sticky the
    // session takes the turns like any other request.
    let mut served = Vec::new();
    for _ in 0..4 {
        served.push(response_text(
            &engine
                .execute(with_session("loose", "sess-shared"))
                .await
                .expect("served"),
        ));
    }
    assert_eq!(
        served,
        ["from-a", "from-b", "from-a", "from-b"],
        "a pin made by another pool does not hold the session here"
    );
}

#[tokio::test]
async fn cheapest_sends_the_request_to_the_lowest_priced_member() {
    // a is listed first and charges twice what b does per input token.
    let a = priced(
        member("a", spawn_upstream(upstream_tagged("a", 0).0).await, None),
        4,
        10,
    );
    let b = priced(
        member("b", spawn_upstream(upstream_tagged("b", 0).0).await, None),
        2,
        10,
    );
    let cost = routed(
        "cost",
        &["a", "b"],
        PoolStrategy::Cheapest,
        &[],
        one_attempt(Duration::from_secs(30)),
    );
    let (engine, _) = build_engine(vec![a, b], vec![cost.clone()]);
    assert_eq!(
        served_by(&engine, "cost", 3).await,
        ["from-b"; 3],
        "every request starts on the member that costs least"
    );

    // With no price to go by, the first member serves.
    let (members, _) = tagged_members(&["a", "b"], &[0, 0]).await;
    let (engine, _) = build_engine(members, vec![cost]);
    assert_eq!(
        served_by(&engine, "cost", 3).await,
        ["from-a"; 3],
        "an unpriced pool keeps the failover order"
    );
}

/// An admission step that records every reservation's input estimate and
/// admits everything, so a test can observe exactly what one request
/// reserved.
#[derive(Debug, Default)]
struct RecordingAdmission {
    estimates: std::sync::Mutex<Vec<u64>>,
}

impl RecordingAdmission {
    fn estimates(&self) -> Vec<u64> {
        self.estimates.lock().expect("estimates lock").clone()
    }
}

#[async_trait]
impl Admission for RecordingAdmission {
    async fn reserve(&self, claim: &AdmissionClaim<'_>) -> Result<AdmissionTicket, EngineError> {
        self.estimates
            .lock()
            .expect("estimates lock")
            .push(claim.estimated_input_tokens);
        Ok(AdmissionTicket::default())
    }
}

#[tokio::test]
async fn the_input_estimate_is_counted_once_per_request_however_many_members_are_candidates() {
    // Three priced members: `cheapest` prices every one of them with the
    // request's input estimate, so a count taken per candidate would show.
    for stream in [false, true] {
        let (members, calls) = if stream {
            let mut members = Vec::new();
            for tag in ["a", "b", "c"] {
                let endpoint = spawn_upstream(upstream_tagged_stream(tag, 0)).await;
                members.push(member(tag, endpoint, None));
            }
            (members, None)
        } else {
            let (members, calls) = tagged_members(&["a", "b", "c"], &[0, 0, 0]).await;
            (members, Some(calls))
        };
        let members: Vec<_> = members
            .into_iter()
            .map(|member| priced(member, 2, 10))
            .collect();
        let admission = Arc::new(RecordingAdmission::default());
        let registry = ProviderRegistry::from_parts(
            members,
            vec![routed(
                "cost",
                &["a", "b", "c"],
                PoolStrategy::Cheapest,
                &[],
                one_attempt(Duration::from_secs(30)),
            )],
        )
        .expect("registry with pools");
        let engine = EngineBuilder::new(test_config())
            .providers(Arc::new(registry))
            .admission(Arc::clone(&admission) as Arc<dyn Admission>)
            .build()
            .expect("engine builds");

        let request = saying("cost", "hello", None, stream);
        let expected =
            llm_proxy_engine::preflight::estimate_input_tokens(&Counter::new(), &request.core);
        let served = if stream {
            let committed = engine
                .execute_stream(request)
                .await
                .expect("the stream commits");
            stream_text(committed).await
        } else {
            response_text(&engine.execute(request).await.expect("served"))
        };
        assert_eq!(served, "from-a", "all three price alike, so a serves");
        assert_eq!(
            admission.estimates(),
            vec![expected],
            "{stream:?}: one request over three candidates reserves exactly one input estimate"
        );
        if let Some(calls) = calls {
            assert_eq!(
                call_counts(&calls),
                [1, 0, 0],
                "{stream:?}: the request went to one member once"
            );
        }
    }
}

#[tokio::test]
async fn fastest_prefers_the_member_that_answers_first() {
    // slow waits 150 ms before its first event; fast answers at once and is
    // listed first.
    let fast = member(
        "fast",
        spawn_upstream(upstream_tagged_stream("fast", 0)).await,
        None,
    );
    let slow = member(
        "slow",
        spawn_upstream(paused(
            upstream_tagged_stream("slow", 0),
            Duration::from_millis(150),
        ))
        .await,
        None,
    );
    let (engine, _) = build_engine(
        vec![fast, slow],
        vec![routed(
            "swift",
            &["fast", "slow"],
            PoolStrategy::Fastest,
            &[],
            one_attempt(Duration::from_secs(30)),
        )],
    );

    // Nothing is measured, so the first stream starts on fast and measures
    // it. The four after it start there too, slow being unmeasured; the
    // sixth explores slow, which measures it in turn.
    let mut served = Vec::new();
    for prompt in [
        "one", "two", "three", "four", "five", "six", "seven", "eight", "nine",
    ] {
        served.push(answered_by(engine.clone(), saying("swift", prompt, None, true)).await);
    }
    assert_eq!(
        served,
        [
            "from-fast",
            "from-fast",
            "from-fast",
            "from-fast",
            "from-fast",
            "from-slow",
            "from-fast",
            "from-fast",
            "from-fast",
        ],
        "the probe measures the slow member once; every request after it is served by the fast one"
    );
}

#[tokio::test]
async fn a_stream_committed_in_silence_measures_nothing() {
    // fast answers at once and is listed first; silent never sends an event,
    // so a stream started there commits on an empty head once the hold
    // budget runs out.
    let fast = member(
        "fast",
        spawn_upstream(upstream_tagged_stream("fast", 0)).await,
        None,
    );
    let silent = member(
        "silent",
        spawn_upstream(upstream_silent_stream()).await,
        None,
    );
    let mut held = one_attempt(Duration::from_secs(30));
    held.hold = Duration::from_millis(200);
    let (engine, _) = build_engine(
        vec![fast, silent],
        vec![routed(
            "held",
            &["fast", "silent"],
            PoolStrategy::Fastest,
            &[],
            held,
        )],
    );

    // The first stream measures fast and the sixth probes silent. Had the
    // hold budget's expiry counted as a sample, silent would be measured,
    // and nothing after that would start there.
    let mut served = Vec::new();
    for request in 1..=11 {
        let stream = engine
            .execute_stream(saying("held", &request.to_string(), None, true))
            .await
            .expect("the stream commits");
        served.push(if stream.head.is_empty() {
            "silent".to_owned()
        } else {
            stream_text(stream).await
        });
    }
    assert_eq!(
        served,
        [
            "from-fast",
            "from-fast",
            "from-fast",
            "from-fast",
            "from-fast",
            "silent",
            "from-fast",
            "from-fast",
            "from-fast",
            "from-fast",
            "silent",
        ],
        "the hold budget running out is no first-event time: silent stays unmeasured, so the \
         probe comes round to it again"
    );
}

#[tokio::test]
async fn fastest_without_streamed_requests_keeps_the_configured_order() {
    let (members, calls) = tagged_members(&["a", "b", "c"], &[0, 0, 0]).await;
    let (engine, _) = build_engine(
        members,
        vec![routed(
            "swift",
            &["a", "b", "c"],
            PoolStrategy::Fastest,
            &[],
            one_attempt(Duration::from_secs(30)),
        )],
    );

    assert_eq!(
        served_by(&engine, "swift", 10).await,
        ["from-a"; 10],
        "a request that is not a stream measures no member, so none is ranked ahead of the first"
    );
    assert_eq!(
        call_counts(&calls),
        [10, 0, 0],
        "and nothing is sent looking for a measurement"
    );
}

#[tokio::test]
async fn a_pinned_session_stays_on_its_member_under_cheapest_and_fastest() {
    // b is listed first and is the cheaper and the faster of the two; the
    // session is pinned to a before it asks.
    for strategy in [PoolStrategy::Cheapest, PoolStrategy::Fastest] {
        let stream = strategy == PoolStrategy::Fastest;
        let answer = |tag| {
            if stream {
                upstream_tagged_stream(tag, 0)
            } else {
                upstream_tagged(tag, 0).0
            }
        };
        let b = priced(member("b", spawn_upstream(answer("b")).await, None), 1, 1);
        let a = priced(
            member(
                "a",
                spawn_upstream(paused(answer("a"), Duration::from_millis(150))).await,
                None,
            ),
            4,
            4,
        );
        let mut sticky = routed(
            "sticky",
            &["b", "a"],
            strategy,
            &[],
            one_attempt(Duration::from_secs(30)),
        );
        sticky.affinity = AffinityConfig {
            sticky: true,
            ..Default::default()
        };
        let registry =
            ProviderRegistry::from_parts(vec![a, b], vec![sticky]).expect("registry with pools");
        let affinity = Arc::new(AffinityTable::new(16));
        affinity
            .record("sess", "a", 0, time::OffsetDateTime::now_utc())
            .await;
        let engine = EngineBuilder::new(test_config())
            .providers(Arc::new(registry))
            .affinity(affinity)
            .build()
            .expect("engine builds");

        let mut served = Vec::new();
        for (prompt, session) in [
            ("one", None),
            ("two", Some("sess")),
            ("three", None),
            ("four", Some("sess")),
        ] {
            let mut request = saying("sticky", prompt, None, stream);
            if let Some(session) = session {
                request
                    .inbound
                    .headers
                    .insert("x-claude-code-session-id".to_owned(), session.to_owned());
            }
            served.push(answered_by(engine.clone(), request).await);
        }
        assert_eq!(
            served,
            ["from-b", "from-a", "from-b", "from-a"],
            "{strategy:?}: the session's requests start on a, where it is pinned; the others on b"
        );
    }
}

/// An answer from `tag` whose report of the prompt cache follows what the
/// request says: 2000 tokens read to `cached`, 1500 written to `written`,
/// no cache count at all to `plain` (which reports 9000 plain input
/// tokens), and 10 read to anything else.
fn answered_by_prompt(tag: &str, body: &[u8]) -> axum::response::Response {
    let prompt = String::from_utf8_lossy(body);
    let (read, written, input) = if prompt.contains("plain") {
        (serde_json::Value::Null, serde_json::Value::Null, 9000)
    } else if prompt.contains("cached") {
        (serde_json::json!(2000), serde_json::Value::Null, 10)
    } else if prompt.contains("written") {
        (serde_json::Value::Null, serde_json::json!(1500), 10)
    } else {
        (serde_json::json!(10), serde_json::Value::Null, 10)
    };
    serde_json::json!({
        "id": format!("msg_{tag}"),
        "type": "message",
        "role": "assistant",
        "content": [{"type": "text", "text": format!("from-{tag}")}],
        "model": "claude-sonnet-4-6",
        "stop_reason": "end_turn",
        "stop_sequence": null,
        "usage": {
            "input_tokens": input,
            "output_tokens": 4,
            "cache_read_input_tokens": read,
            "cache_creation_input_tokens": written,
        },
    })
    .to_string()
    .into_response()
}

/// An upstream that names its member in its answer and answers 500 while
/// the request says `down-{tag}`.
fn upstream_by_prompt(tag: &'static str) -> Router {
    Router::new().route(
        "/{*path}",
        post(move |body: axum::body::Bytes| async move {
            if String::from_utf8_lossy(&body).contains(&format!("down-{tag}")) {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    [(header::CONTENT_TYPE, "application/json")],
                    r#"{"error":"warming up"}"#.to_owned(),
                )
                    .into_response();
            }
            answered_by_prompt(tag, &body)
        }),
    )
}

/// The members `a` and `b` and the pool `worth` over them, in that order:
/// `a` answers as [`upstream_by_prompt`] does and `b` through `router`. A
/// member that answered 500 is back 80 ms later, and a request that says
/// `down-a` reaches `b`.
async fn worth_pool(router: Router, affinity: AffinityConfig) -> (Vec<ProviderConfig>, PoolConfig) {
    let a = spawn_upstream(upstream_by_prompt("a")).await;
    let b = spawn_upstream(router).await;
    (
        vec![member("a", a, None), member("b", b, None)],
        pool(
            "worth",
            vec!["a", "b"],
            one_attempt(Duration::from_millis(80)),
            affinity,
        ),
    )
}

/// An engine over [`worth_pool`] with `b` answering through `router`: the
/// engine and the cooldown store a test waits a member's cooldown out on.
async fn worth_engine_over(
    router: Router,
    affinity: AffinityConfig,
) -> (Engine, Arc<CooldownStore>) {
    let (members, pool) = worth_pool(router, affinity).await;
    let cooldowns = Arc::new(CooldownStore::new());
    let (engine, _) = build_engine_on(
        members,
        vec![pool],
        Arc::clone(&cooldowns) as Arc<dyn Cooldowns>,
    );
    (engine, cooldowns)
}

/// [`worth_engine_over`] with both members answering from the prompt, the
/// pool pinned from `threshold` cache tokens for `cold_after`.
async fn worth_engine(
    threshold: Option<u64>,
    cold_after: Option<Duration>,
) -> (Engine, Arc<CooldownStore>) {
    worth_engine_over(
        upstream_by_prompt("b"),
        AffinityConfig {
            sticky: true,
            pin_after_cache_tokens: threshold,
            cold_after,
            ..Default::default()
        },
    )
    .await
}

#[tokio::test]
async fn a_session_is_pinned_only_once_its_cache_is_worth_it() {
    let (engine, cooldowns) = worth_engine(Some(1024), None).await;
    let session = |prompt: &str| session_saying("worth", prompt, "sess-worth", false);

    // b answers twice, once with ten cache tokens read and once with none:
    // neither is worth a pin, so once a is back the session follows the
    // configured order to it.
    for prompt in ["down-a hello", "down-a plain"] {
        let served = engine.execute(session(prompt)).await.expect("served");
        assert_eq!(response_text(&served), "from-b", "{prompt}");
    }
    await_cooldown(&cooldowns, "a").await;
    let unpinned = engine.execute(session("hello")).await.expect("served");
    assert_eq!(
        response_text(&unpinned),
        "from-a",
        "input tokens and a few cache tokens do not pin a session"
    );

    // b's next answer reads 2000 tokens from its cache.
    let cached = engine
        .execute(session("down-a cached"))
        .await
        .expect("served");
    assert_eq!(response_text(&cached), "from-b");
    await_cooldown(&cooldowns, "a").await;
    let pinned = engine.execute(session("hello")).await.expect("served");
    assert_eq!(
        response_text(&pinned),
        "from-b",
        "the session stays on the member its cache is worth a pin to"
    );
}

#[tokio::test]
async fn a_cache_write_counts_towards_the_threshold() {
    let (engine, cooldowns) = worth_engine(Some(1024), None).await;

    // b's answer wrote 1500 tokens to its cache and read none: a first
    // turn, whose cache the next one would read.
    let written = engine
        .execute(session_saying(
            "worth",
            "down-a written",
            "sess-written",
            false,
        ))
        .await
        .expect("served by b");
    assert_eq!(response_text(&written), "from-b");
    await_cooldown(&cooldowns, "a").await;
    let next = engine
        .execute(session_saying("worth", "hello", "sess-written", false))
        .await
        .expect("served");
    assert_eq!(
        response_text(&next),
        "from-b",
        "cache written counts like cache read"
    );
}

#[tokio::test]
async fn a_pin_lapses_when_the_session_goes_cold() {
    let (engine, cooldowns) = worth_engine(None, Some(Duration::from_millis(300))).await;
    let session = |prompt: &str| session_saying("worth", prompt, "sess-cold", false);

    let first = engine
        .execute(session("down-a"))
        .await
        .expect("served by b");
    assert_eq!(response_text(&first), "from-b");
    await_cooldown(&cooldowns, "a").await;
    let warm = engine.execute(session("hello")).await.expect("served");
    assert_eq!(
        response_text(&warm),
        "from-b",
        "inside the window the session stays on its member"
    );

    // 400 ms with no request from the session: past its window.
    tokio::time::sleep(Duration::from_millis(400)).await;
    let cold = engine.execute(session("hello")).await.expect("served");
    assert_eq!(
        response_text(&cold),
        "from-a",
        "a cold session follows the configured order again"
    );

    // The next answer is worth a new pin.
    let again = engine
        .execute(session("down-a"))
        .await
        .expect("served by b");
    assert_eq!(response_text(&again), "from-b");
    await_cooldown(&cooldowns, "a").await;
    let repinned = engine.execute(session("hello")).await.expect("served");
    assert_eq!(response_text(&repinned), "from-b", "and pins again");
}

#[tokio::test]
async fn a_pin_made_on_one_engine_holds_on_another_over_the_same_table() {
    let (members, pool) = worth_pool(
        upstream_by_prompt("b"),
        AffinityConfig {
            sticky: true,
            pin_after_cache_tokens: Some(1024),
            ..Default::default()
        },
    )
    .await;
    let registry =
        Arc::new(ProviderRegistry::from_parts(members, vec![pool]).expect("registry with pools"));
    let affinity = Arc::new(AffinityTable::default());
    let build = || {
        EngineBuilder::new(test_config())
            .providers(Arc::clone(&registry))
            .affinity(Arc::clone(&affinity) as Arc<dyn Affinity>)
            .build()
            .expect("engine builds")
    };
    let before = build();
    let after = build();

    let pinned = before
        .execute(session_saying(
            "worth",
            "down-a cached",
            "sess-rebuilt",
            false,
        ))
        .await
        .expect("served by b");
    assert_eq!(response_text(&pinned), "from-b");

    // The second engine's cooldowns start empty, so a is its first
    // candidate: only the pin keeps the session on b.
    let session = after
        .execute(session_saying("worth", "hello", "sess-rebuilt", false))
        .await
        .expect("served");
    assert_eq!(
        response_text(&session),
        "from-b",
        "the pin holds on a rebuilt engine"
    );
    let anonymous = after
        .execute(engine_request("worth", false))
        .await
        .expect("served");
    assert_eq!(
        response_text(&anonymous),
        "from-a",
        "a request without the session takes the order"
    );
}

/// A [`CooldownStore`] that counts how often it is asked whether a member is
/// past its cooldown.
#[derive(Debug, Default)]
struct CountingCooldowns {
    store: CooldownStore,
    checks: AtomicUsize,
}

#[async_trait]
impl Cooldowns for CountingCooldowns {
    async fn cooldown_provider(
        &self,
        provider: &str,
        until: time::OffsetDateTime,
        reason: CooldownReason,
    ) {
        self.store.cooldown_provider(provider, until, reason).await;
    }

    async fn cooldown_credential(
        &self,
        provider: &str,
        credential_id: &str,
        until: time::OffsetDateTime,
        reason: CooldownReason,
    ) {
        self.store
            .cooldown_credential(provider, credential_id, until, reason)
            .await;
    }

    async fn resting(&self, now: time::OffsetDateTime) -> Vec<RestingCooldown> {
        self.store.resting(now).await
    }

    async fn clear_provider(&self, provider: &str) {
        self.store.clear_provider(provider).await;
    }

    async fn provider_available(&self, provider: &str, now: time::OffsetDateTime) -> bool {
        self.checks
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.store.provider_available(provider, now).await
    }

    async fn cooling_credentials(&self, provider: &str, now: time::OffsetDateTime) -> Vec<String> {
        self.store.cooling_credentials(provider, now).await
    }

    async fn provider_remaining(
        &self,
        provider: &str,
        now: time::OffsetDateTime,
    ) -> Option<Duration> {
        self.store.provider_remaining(provider, now).await
    }

    async fn soonest_reset(
        &self,
        providers: &[&str],
        now: time::OffsetDateTime,
    ) -> Option<Duration> {
        self.store.soonest_reset(providers, now).await
    }
}

#[tokio::test]
async fn a_request_sweeps_health_once_per_member() {
    let (members, _) = tagged_members(&["a", "b", "c"], &[0, 0, 0]).await;
    let cooldowns = Arc::new(CountingCooldowns::default());
    let pool = routed(
        "swept",
        &["a", "b", "c"],
        PoolStrategy::Rotate,
        &[],
        one_attempt(Duration::from_secs(30)),
    );
    let (engine, _) = build_engine_on(
        members,
        vec![pool],
        Arc::clone(&cooldowns) as Arc<dyn Cooldowns>,
    );

    engine
        .execute(engine_request("swept", false))
        .await
        .expect("served");

    assert_eq!(
        cooldowns.checks.load(std::sync::atomic::Ordering::SeqCst),
        4,
        "the allowlist verdict probes the first member once, then one sweep of the three \
         members serves both the reservation and the ladder"
    );
}

/// An SSE stream whose text names the member that served it; the member's
/// first `fail_first` calls answer a 500 instead.
fn upstream_tagged_stream(tag: &'static str, fail_first: u32) -> Router {
    let calls = Arc::new(std::sync::Mutex::new(0u32));
    Router::new().route(
        "/{*path}",
        post(move || {
            let calls = Arc::clone(&calls);
            async move {
                let call = {
                    let mut calls = calls.lock().expect("call counter");
                    *calls += 1;
                    *calls
                };
                if call <= fail_first {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        [(header::CONTENT_TYPE, "application/json")],
                        r#"{"error":"warming up"}"#.to_owned(),
                    )
                        .into_response();
                }
                let events = vec![
                    Event::default().event("message_start").data(
                        r#"{"type":"message_start","message":{"id":"msg_s","type":"message","role":"assistant","content":[],"model":"claude-sonnet-4-6","stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":7,"output_tokens":0}}}"#,
                    ),
                    Event::default().event("content_block_delta").data(format!(
                        r#"{{"type":"content_block_delta","index":0,"delta":{{"type":"text_delta","text":"from-{tag}"}}}}"#
                    )),
                    Event::default()
                        .event("message_stop")
                        .data(r#"{"type":"message_stop"}"#),
                ];
                let stream = futures::stream::iter(
                    events.into_iter().map(Ok::<_, std::convert::Infallible>),
                );
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Sse::new(stream).into_response(),
                )
                    .into_response()
            }
        }),
    )
}

/// An SSE upstream that serves its first `healthy_calls` calls, then always
/// fails: lets a test pin a session to a member before killing it.
fn upstream_stream_dies_after(tag: &'static str, healthy_calls: u32) -> Router {
    let calls = Arc::new(std::sync::Mutex::new(0u32));
    Router::new().route(
        "/{*path}",
        post(move || {
            let calls = Arc::clone(&calls);
            async move {
                let call = {
                    let mut calls = calls.lock().expect("call counter");
                    *calls += 1;
                    *calls
                };
                if call > healthy_calls {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        [(header::CONTENT_TYPE, "application/json")],
                        r#"{"error":"died"}"#.to_owned(),
                    )
                        .into_response();
                }
                let events = vec![
                    Event::default().event("message_start").data(
                        r#"{"type":"message_start","message":{"id":"msg_s","type":"message","role":"assistant","content":[],"model":"claude-sonnet-4-6","stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":7,"output_tokens":0}}}"#,
                    ),
                    Event::default().event("content_block_delta").data(format!(
                        r#"{{"type":"content_block_delta","index":0,"delta":{{"type":"text_delta","text":"from-{tag}"}}}}"#
                    )),
                    Event::default()
                        .event("message_stop")
                        .data(r#"{"type":"message_stop"}"#),
                ];
                let stream = futures::stream::iter(
                    events.into_iter().map(Ok::<_, std::convert::Infallible>),
                );
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Sse::new(stream).into_response(),
                )
                    .into_response()
            }
        }),
    )
}

/// The text a committed stream carries, read to its end.
async fn stream_text(stream: llm_proxy_engine::EngineStream) -> String {
    let mut text = String::new();
    let mut events = stream.head;
    let mut tail = stream.tail;
    while let Some(event) = tail.next().await {
        events.push(event);
    }
    for event in events {
        if let CoreEvent::TextDelta { text: delta, .. } = event {
            text.push_str(&delta);
        }
    }
    text
}

#[tokio::test]
async fn a_stream_takes_the_pools_turn_like_any_other_request() {
    let mut members = Vec::new();
    for tag in ["a", "b", "c"] {
        let endpoint = spawn_upstream(upstream_tagged_stream(tag, 0)).await;
        members.push(member(tag, endpoint, None));
    }
    let (engine, _) = build_engine(
        members,
        vec![routed(
            "streams",
            &["a", "b", "c"],
            PoolStrategy::Rotate,
            &[],
            one_attempt(Duration::from_secs(30)),
        )],
    );

    let mut served = Vec::new();
    for _ in 0..4 {
        served.push(
            stream_text(
                engine
                    .execute_stream(engine_request("streams", true))
                    .await
                    .expect("the stream commits"),
            )
            .await,
        );
    }
    assert_eq!(
        served,
        ["from-a", "from-b", "from-c", "from-a"],
        "a stream is one turn of the rotation, like a request"
    );
}

/// A streaming request to `route` that carries `session`.
fn session_stream(route: &str, session: &str) -> EngineRequest {
    let mut request = engine_request(route, true);
    request
        .inbound
        .headers
        .insert("x-claude-code-session-id".to_owned(), session.to_owned());
    request
}

#[tokio::test]
async fn a_pinned_session_stays_on_its_member_in_a_stream_under_rotate() {
    // a fails its first call; b always serves.
    for on_conflict in [
        AffinityConflictPolicy::Strip,
        AffinityConflictPolicy::Refuse,
    ] {
        let a = spawn_upstream(upstream_tagged_stream("a", 1)).await;
        let b = spawn_upstream(upstream_tagged_stream("b", 0)).await;
        let cooldowns = Arc::new(CooldownStore::new());
        let mut pool = routed(
            "sticky-stream",
            &["a", "b"],
            PoolStrategy::Rotate,
            &[],
            one_attempt(Duration::from_millis(80)),
        );
        pool.affinity = AffinityConfig {
            sticky: true,
            on_conflict,
            ..Default::default()
        };
        let (engine, _) = build_engine_on(
            vec![member("a", a, None), member("b", b, None)],
            vec![pool],
            Arc::clone(&cooldowns) as Arc<dyn Cooldowns>,
        );

        // The pool's first turn is a: its 500 hands the session's stream to
        // b, which takes the pin.
        let first = engine
            .execute_stream(session_stream("sticky-stream", "sess-stream"))
            .await
            .expect("the stream fails over to the next member");
        assert_eq!(stream_text(first).await, "from-b");
        await_cooldown(&cooldowns, "a").await;

        // a is healthy again and the rotation keeps reaching it, so a stream
        // started anywhere but on b would switch (or, under `refuse`, be
        // refused).
        let mut anonymous = Vec::new();
        let mut pinned = Vec::new();
        for _ in 0..3 {
            let stream = engine
                .execute_stream(engine_request("sticky-stream", true))
                .await
                .expect("the stream commits");
            anonymous.push(stream_text(stream).await);
            let stream = engine
                .execute_stream(session_stream("sticky-stream", "sess-stream"))
                .await
                .expect("the pinned session's stream is served");
            pinned.push(stream_text(stream).await);
        }
        assert_eq!(
            pinned,
            ["from-b", "from-b", "from-b"],
            "{on_conflict:?}: the session's streams stay on the member it is pinned to"
        );
        assert_eq!(
            anonymous,
            ["from-b", "from-a", "from-b"],
            "{on_conflict:?}: streams without a session keep taking the pool's turns in order"
        );
    }
}

#[tokio::test]
async fn a_pinned_session_on_a_weighted_pool_fails_over_to_the_rounds_pick_in_a_stream() {
    // a serves two streams, then fails; b and c always serve.
    let mut pool = routed(
        "sticky-stream",
        &["a", "b", "c"],
        PoolStrategy::Weighted,
        &[("a", 9), ("b", 1), ("c", 8)],
        one_attempt(Duration::from_secs(30)),
    );
    pool.affinity = AffinityConfig {
        sticky: true,
        on_conflict: AffinityConflictPolicy::Strip,
        ..Default::default()
    };
    let (engine, bus) = build_engine(
        vec![
            member(
                "a",
                spawn_upstream(upstream_stream_dies_after("a", 2)).await,
                None,
            ),
            member(
                "b",
                spawn_upstream(upstream_tagged_stream("b", 0)).await,
                None,
            ),
            member(
                "c",
                spawn_upstream(upstream_tagged_stream("c", 0)).await,
                None,
            ),
        ],
        vec![pool],
    );

    // a outweighs the rest, so the session's first stream is a's and pins
    // it there; the pin keeps the second stream on a, ahead of c.
    for _ in 0..2 {
        let stream = engine
            .execute_stream(session_stream("sticky-stream", "sess-weighted-stream"))
            .await
            .expect("served by the pinned member");
        assert_eq!(stream_text(stream).await, "from-a");
    }

    // a has now paid twice, so c is the pick: once a fails, the ladder
    // reaches c before b.
    let third = engine
        .execute_stream(session_stream("sticky-stream", "sess-weighted-stream"))
        .await
        .expect("a fails and the stream fails over");
    assert_eq!(
        stream_text(third).await,
        "from-c",
        "the pinned member, then the round's pick"
    );
    let rows = attempts(&bus);
    let walked: Vec<(&str, AttemptOutcome)> = rows
        .iter()
        .map(|row| (row.provider.as_str(), row.outcome))
        .collect();
    assert_eq!(
        walked,
        [
            ("a", AttemptOutcome::Streaming),
            ("a", AttemptOutcome::Streaming),
            ("a", AttemptOutcome::Failed),
            ("c", AttemptOutcome::Streaming),
        ],
        "the ladder walks the pinned member, then the pick, and never reaches b"
    );
}

/// A stream's `message_start`: seven input tokens and nothing of the
/// prompt cache.
const STREAM_START: &str = r#"{"type":"message_start","message":{"id":"msg_s","type":"message","role":"assistant","content":[],"model":"claude-sonnet-4-6","stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":7,"output_tokens":0}}}"#;
/// A `message_delta` reporting 2000 tokens read from the prompt cache, and
/// no stop reason.
const CACHED_DELTA: &str = r#"{"type":"message_delta","delta":{"stop_reason":null,"stop_sequence":null},"usage":{"input_tokens":7,"output_tokens":1,"cache_read_input_tokens":2000}}"#;
const STREAM_STOP: &str = r#"{"type":"message_stop"}"#;

/// One event of an Anthropic stream.
fn sse_event(name: &'static str, data: &'static str) -> Result<Event, std::convert::Infallible> {
    Ok(Event::default().event(name).data(data))
}

/// The events one stream of a [`stream_member`] answers with.
type StreamEvents = futures::stream::BoxStream<'static, Result<Event, std::convert::Infallible>>;

/// A member that answers a stream with what `events` yields when asked, and
/// anything else like [`upstream_by_prompt`] does for `b`.
fn stream_member(events: impl Fn() -> StreamEvents + Send + Sync + 'static) -> Router {
    let events: Arc<dyn Fn() -> StreamEvents + Send + Sync> = Arc::new(events);
    Router::new().route("/{*path}", post(stream_answer).with_state(events))
}

async fn stream_answer(
    axum::extract::State(events): axum::extract::State<Arc<dyn Fn() -> StreamEvents + Send + Sync>>,
    body: axum::body::Bytes,
) -> axum::response::Response {
    if !asks_for_stream(&body) {
        return answered_by_prompt("b", &body);
    }
    sse(events())
}

/// An SSE stream that opens on a `message_delta` reporting 2000 tokens read
/// from the prompt cache, then stays open.
fn upstream_stream_head_usage() -> Router {
    stream_member(|| {
        futures::stream::iter([sse_event("message_delta", CACHED_DELTA)])
            .chain(futures::stream::pending())
            .boxed()
    })
}

/// An SSE stream that opens on a `message_start` reporting no cache, and
/// once `release` is notified goes on to a `message_delta` reporting 2000
/// tokens read from the prompt cache, then its terminal.
fn upstream_stream_final_usage(release: Arc<tokio::sync::Notify>) -> Router {
    stream_member(move || {
        let release = Arc::clone(&release);
        let rest = futures::stream::once(async move {
            release.notified().await;
            sse_event("message_delta", CACHED_DELTA)
        })
        .chain(futures::stream::iter([sse_event(
            "message_stop",
            STREAM_STOP,
        )]));
        futures::stream::iter([sse_event("message_start", STREAM_START)])
            .chain(rest)
            .boxed()
    })
}

/// An SSE stream that opens on a `message_start` reporting no cache, then
/// reports 2000 tokens read from the prompt cache, and ends without a
/// terminal event.
fn upstream_stream_cut_after_usage() -> Router {
    stream_member(|| {
        futures::stream::iter([
            sse_event("message_start", STREAM_START),
            sse_event("message_delta", CACHED_DELTA),
        ])
        .boxed()
    })
}

fn sse(
    events: impl futures::Stream<Item = Result<Event, std::convert::Infallible>> + Send + 'static,
) -> axum::response::Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/event-stream")],
        Sse::new(events),
    )
        .into_response()
}

/// Whether an Anthropic request body asks for a stream.
fn asks_for_stream(body: &[u8]) -> bool {
    serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .and_then(|request| request.get("stream").and_then(serde_json::Value::as_bool))
        .unwrap_or(false)
}

#[tokio::test]
async fn a_stream_pins_with_the_usage_its_head_reported() {
    let (engine, cooldowns) = worth_engine_over(
        upstream_stream_head_usage(),
        AffinityConfig {
            sticky: true,
            pin_after_cache_tokens: Some(1024),
            ..Default::default()
        },
    )
    .await;

    // a's 500 sends the session's stream to b, whose head reports 2000
    // cache tokens. The stream then stays open, so nothing but the commit
    // could have recorded the pin.
    let _open = engine
        .execute_stream(session_saying("worth", "down-a", "sess-head", true))
        .await
        .expect("the stream fails over to b and commits");
    await_cooldown(&cooldowns, "a").await;
    let served = engine
        .execute(session_saying("worth", "hello", "sess-head", false))
        .await
        .expect("served");
    assert_eq!(
        response_text(&served),
        "from-b",
        "a stream pins with the usage its head reported"
    );
}

#[tokio::test]
async fn a_stream_pins_with_the_usage_its_final_frame_reported() {
    let release = Arc::new(tokio::sync::Notify::new());
    let (engine, cooldowns) = worth_engine_over(
        upstream_stream_final_usage(Arc::clone(&release)),
        AffinityConfig {
            sticky: true,
            pin_after_cache_tokens: Some(1024),
            ..Default::default()
        },
    )
    .await;

    // b's head reports no usage: with the stream still open the session
    // follows the configured order, a being back.
    let stream = engine
        .execute_stream(session_saying("worth", "down-a", "sess-final", true))
        .await
        .expect("the stream fails over to b and commits");
    assert!(
        stream
            .head
            .iter()
            .all(|event| !matches!(event, CoreEvent::UsageDelta { .. })),
        "the head reports no usage"
    );
    await_cooldown(&cooldowns, "a").await;
    let open = engine
        .execute(session_saying("worth", "hello", "sess-final", false))
        .await
        .expect("served");
    assert_eq!(
        response_text(&open),
        "from-a",
        "until the stream reports usage the session is not pinned"
    );

    // The final frame reports 2000 cache tokens.
    release.notify_one();
    stream_text(stream).await;
    let closed = engine
        .execute(session_saying("worth", "hello", "sess-final", false))
        .await
        .expect("served");
    assert_eq!(
        response_text(&closed),
        "from-b",
        "a stream pins with the usage its final frame reported"
    );
}

#[tokio::test]
async fn a_stream_that_fails_after_reporting_usage_still_pins_with_it() {
    let (engine, cooldowns) = worth_engine_over(
        upstream_stream_cut_after_usage(),
        AffinityConfig {
            sticky: true,
            pin_after_cache_tokens: Some(1024),
            ..Default::default()
        },
    )
    .await;

    // b's stream reports 2000 cache tokens, then ends without a terminal
    // event.
    let stream = engine
        .execute_stream(session_saying("worth", "down-a", "sess-cut", true))
        .await
        .expect("the stream fails over to b and commits");
    let mut events = stream.head;
    let mut tail = stream.tail;
    while let Some(event) = tail.next().await {
        events.push(event);
    }
    assert!(
        events
            .iter()
            .any(|event| matches!(event, CoreEvent::Error { .. })),
        "the stream ends in an in-band error"
    );
    await_cooldown(&cooldowns, "a").await;
    let served = engine
        .execute(session_saying("worth", "hello", "sess-cut", false))
        .await
        .expect("served");
    assert_eq!(
        response_text(&served),
        "from-b",
        "the usage a failed stream reported still pins the session"
    );
}

#[tokio::test]
async fn a_usage_less_stream_head_does_not_unpin_an_already_pinned_session() {
    let release = Arc::new(tokio::sync::Notify::new());
    let (engine, cooldowns) = worth_engine_over(
        upstream_stream_final_usage(Arc::clone(&release)),
        AffinityConfig {
            sticky: true,
            pin_after_cache_tokens: Some(1024),
            ..Default::default()
        },
    )
    .await;

    // First turn: pin sess-keep on b with 2000 cache tokens.
    let first = engine
        .execute_stream(session_saying("worth", "down-a", "sess-keep", true))
        .await
        .expect("fails over to b and commits");
    release.notify_one();
    stream_text(first).await;
    await_cooldown(&cooldowns, "a").await;

    // Second turn on the already-pinned session: stream commits on b with a
    // usage-less head and stays open. A concurrent request must still hit b.
    let open = engine
        .execute_stream(session_saying("worth", "hello", "sess-keep", true))
        .await
        .expect("commits on pinned member b");
    assert!(
        open.head
            .iter()
            .all(|event| !matches!(event, CoreEvent::UsageDelta { .. })),
        "the head carries no usage"
    );
    let during = engine
        .execute(session_saying("worth", "hello", "sess-keep", false))
        .await
        .expect("concurrent request served");
    assert_eq!(
        response_text(&during),
        "from-b",
        "a usage-less stream head must not overwrite an existing pin with 0"
    );

    // Client disconnects before the final usage frame arrives; the pin holds.
    drop(open);
    tokio::time::sleep(Duration::from_millis(30)).await;
    let after_disconnect = engine
        .execute(session_saying("worth", "hello", "sess-keep", false))
        .await
        .expect("post-disconnect request served");
    assert_eq!(
        response_text(&after_disconnect),
        "from-b",
        "disconnecting before final usage must not lose an existing pin"
    );
}

#[tokio::test]
async fn below_threshold_sessions_do_not_evict_a_warm_pinned_session() {
    let (members, pool) = worth_pool(
        upstream_by_prompt("b"),
        AffinityConfig {
            sticky: true,
            pin_after_cache_tokens: Some(1024),
            ..Default::default()
        },
    )
    .await;
    let registry =
        Arc::new(ProviderRegistry::from_parts(members, vec![pool]).expect("registry with pools"));
    let cooldowns = Arc::new(CooldownStore::new());
    let affinity = Arc::new(AffinityTable::new(2));
    let engine = EngineBuilder::new(test_config())
        .providers(registry)
        .cooldowns(Arc::clone(&cooldowns) as Arc<dyn Cooldowns>)
        .affinity(affinity as Arc<dyn Affinity>)
        .build()
        .expect("engine builds");

    // Pin sess-warm on b with 2000 cache tokens.
    let warm = engine
        .execute(session_saying("worth", "down-a cached", "sess-warm", false))
        .await
        .expect("served by b");
    assert_eq!(response_text(&warm), "from-b");
    await_cooldown(&cooldowns, "a").await;

    // Ten unpinned single-turn sessions whose responses report < 1024 cache
    // tokens must not occupy slots in the 2-slot AffinityTable.
    for i in 0..10 {
        let _ = engine
            .execute(session_saying(
                "worth",
                "plain",
                &format!("single-turn-{i}"),
                false,
            ))
            .await
            .expect("single turn served");
    }

    let still_warm = engine
        .execute(session_saying("worth", "hello", "sess-warm", false))
        .await
        .expect("served");
    assert_eq!(
        response_text(&still_warm),
        "from-b",
        "below-threshold sessions must not evict a genuinely pinned warm session"
    );
}

#[tokio::test]
async fn a_pool_with_one_healthy_member_returning_spent_429_answers_as_exhausted_ladder() {
    let cooling = spawn_upstream(upstream_json(StatusCode::OK, SPARE_OK_BODY)).await;
    let spent = spawn_upstream(upstream_429_with(SPENT_FOR_3S, None)).await;
    let cooldowns = Arc::new(CooldownStore::new());
    cooldowns
        .cooldown_provider(
            "cooling",
            time::OffsetDateTime::now_utc() + Duration::from_secs(30),
            CooldownReason::RateLimited,
        )
        .await;
    let (engine, bus) = build_engine_on(
        vec![
            member("cooling", cooling, None),
            member("spent", spent, None),
        ],
        vec![pool(
            "half-spent",
            vec!["cooling", "spent"],
            ladder_retry(),
            Default::default(),
        )],
        Arc::clone(&cooldowns) as Arc<dyn Cooldowns>,
    );

    // Non-streaming: only one call is made (to `spent`), yet the multi-member
    // pool is now exhausted and must answer RetryExhausted (should_retry = false).
    let error = engine
        .execute(engine_request("half-spent", false))
        .await
        .expect_err("pool exhausted");
    assert!(
        matches!(error, EngineError::RetryExhausted { attempts: 1, .. }),
        "multi-member pool with cooling sibling must wrap as RetryExhausted, got {error:?}"
    );
    assert!(!error.should_retry());
    assert_eq!(error.status_code(), 429);
    assert_eq!(attempts(&bus).len(), 1);

    // Streaming: reset `spent`'s cooldown while `cooling` stays cooled.
    let cooldowns_stream = Arc::new(CooldownStore::new());
    cooldowns_stream
        .cooldown_provider(
            "cooling",
            time::OffsetDateTime::now_utc() + Duration::from_secs(30),
            CooldownReason::RateLimited,
        )
        .await;
    let cooling2 = spawn_upstream(upstream_json(StatusCode::OK, SPARE_OK_BODY)).await;
    let spent2 = spawn_upstream(upstream_429_with(SPENT_FOR_3S, None)).await;
    let (stream_engine, stream_bus) = build_engine_on(
        vec![
            member("cooling", cooling2, None),
            member("spent", spent2, None),
        ],
        vec![pool(
            "half-spent",
            vec!["cooling", "spent"],
            ladder_retry(),
            Default::default(),
        )],
        cooldowns_stream as Arc<dyn Cooldowns>,
    );
    let stream_err = stream_engine
        .execute_stream(engine_request("half-spent", true))
        .await
        .expect_err("stream pool exhausted");
    assert!(
        matches!(stream_err, EngineError::RetryExhausted { attempts: 1, .. }),
        "multi-member stream pool with cooling sibling must wrap as RetryExhausted, got {stream_err:?}"
    );
    assert!(!stream_err.should_retry());
    assert_eq!(stream_err.status_code(), 429);
    assert_eq!(attempts(&stream_bus).len(), 1);
}

/// The member `request`'s answer names, a stream read to its end.
async fn answered_by(engine: Engine, request: EngineRequest) -> String {
    if request.core.stream {
        let stream = engine
            .execute_stream(request)
            .await
            .expect("the stream commits");
        return stream_text(stream).await;
    }
    let response = engine.execute(request).await.expect("served");
    response_text(&response)
}

/// `router` behind a pause of `delay` before each answer, so identical
/// requests overlap in flight.
fn paused(router: Router, delay: Duration) -> Router {
    async fn pause(
        axum::extract::State(delay): axum::extract::State<Duration>,
        request: axum::extract::Request,
        next: axum::middleware::Next,
    ) -> axum::response::Response {
        tokio::time::sleep(delay).await;
        next.run(request).await
    }
    router.layer(axum::middleware::from_fn_with_state(delay, pause))
}

#[tokio::test]
async fn a_served_copy_takes_no_turn_from_the_pool() {
    // a weighs 3 and b 1, so a pool left to itself answers a, a, b, a, ...
    // The original takes the first a; the three requests sent after the copy
    // must take the next three turns. The rows are the ways a request is
    // answered without an upstream call of its own, in the order the
    // lifecycle meets them.
    for (copied, stream, keyed, joins) in [
        ("an idempotent replay", false, true, false),
        ("a cache hit", false, false, false),
        ("a single-flight join", false, false, true),
        ("a stream's idempotent replay", true, true, false),
        ("a stream's single-flight join", true, false, true),
    ] {
        // A paused upstream keeps the original in flight for the copy to
        // join.
        let pause = if joins {
            Duration::from_millis(100)
        } else {
            Duration::ZERO
        };
        let mut members = Vec::new();
        for tag in ["a", "b"] {
            let router = if stream {
                upstream_tagged_stream(tag, 0)
            } else {
                upstream_tagged(tag, 0).0
            };
            members.push(member(
                tag,
                spawn_upstream(paused(router, pause)).await,
                None,
            ));
        }
        let pool = routed(
            "copies",
            &["a", "b"],
            PoolStrategy::Weighted,
            &[("a", 3), ("b", 1)],
            one_attempt(Duration::from_secs(30)),
        );
        let (engine, bus) = build_engine_caching(
            members,
            vec![pool],
            MemoryCache::new(Duration::from_secs(60), 16),
        );

        let shared = || saying("copies", "shared", keyed.then_some("key"), stream);
        let (first, second) = if joins {
            // Boxed: the pair is over clippy's 16 KiB limit for one future.
            Box::pin(futures::future::join(
                answered_by(engine.clone(), shared()),
                answered_by(engine.clone(), shared()),
            ))
            .await
        } else {
            (
                answered_by(engine.clone(), shared()).await,
                answered_by(engine.clone(), shared()).await,
            )
        };
        assert_eq!(
            [first, second],
            ["from-a"; 2],
            "{copied}: both requests are answered, and alike"
        );
        assert_eq!(
            served_copies(&bus),
            1,
            "{copied}: one of the two was served as a copy"
        );

        let mut after = Vec::new();
        for prompt in ["one", "two", "three"] {
            after.push(answered_by(engine.clone(), saying("copies", prompt, None, stream)).await);
        }
        assert_eq!(
            after,
            ["from-a", "from-b", "from-a"],
            "{copied}: the turns run on from where the original left them"
        );
    }
}

/// Builds the engine over `providers`/`pools` with the test's own cooldown
/// store, so the passive-health view stays observable from the test.
fn build_engine_with_cooldowns(
    providers: Vec<ProviderConfig>,
    pools: Vec<PoolConfig>,
    cooldowns: &Arc<CooldownStore>,
) -> Engine {
    let registry = ProviderRegistry::from_parts(providers, pools).expect("registry with pools");
    EngineBuilder::new(test_config())
        .providers(Arc::new(registry))
        .cooldowns(Arc::clone(cooldowns) as Arc<dyn Cooldowns>)
        .build()
        .expect("engine builds")
}

/// A one-attempt pool whose first member throttles: fix brief 04-5 pins the
/// passive-health cooldown to the reset the upstream advertised, not the
/// ladder's configured cooldown.
async fn throttle_failover_setup(throttle: Router) -> (Engine, Arc<CooldownStore>) {
    let primary = spawn_upstream(throttle).await;
    let secondary = spawn_upstream(upstream_json(StatusCode::OK, ANTHROPIC_OK_BODY)).await;
    let cooldowns = Arc::new(CooldownStore::new());
    let engine = build_engine_with_cooldowns(
        vec![
            member("primary", primary, None),
            member("secondary", secondary, None),
        ],
        vec![pool(
            "both",
            vec!["primary", "secondary"],
            RetryConfig {
                max_attempts: 1,
                backoff: Duration::from_millis(5),
                cooldown: Duration::from_millis(50),
                total_timeout: Duration::ZERO,
                hold: Duration::ZERO,
            },
            Default::default(),
        )],
        &cooldowns,
    );
    (engine, cooldowns)
}

/// The cooldown must last the advertised reset (2s), not the configured
/// 50ms ladder cooldown, and lift once the reset passes.
#[tokio::test]
async fn a_429_cools_the_member_until_the_advertised_reset() {
    let (engine, cooldowns) =
        throttle_failover_setup(throttled_upstream_with_retry_after("2")).await;

    let response = engine
        .execute(engine_request("both", false))
        .await
        .expect("the pool fails over to the secondary");
    assert_eq!(response.core.usage.input_tokens, 10, "the secondary served");

    let now = time::OffsetDateTime::now_utc();
    assert!(
        !cooldowns.provider_available("primary", now).await,
        "the 429 puts the member into cooldown"
    );
    let remaining = cooldowns
        .soonest_reset(&["primary"], now)
        .await
        .expect("the cooled member reports its reset");
    assert!(
        (Duration::from_millis(1500)..=Duration::from_millis(2500)).contains(&remaining),
        "the cooldown lasts the advertised 2s, got {remaining:?}"
    );

    tokio::time::sleep(Duration::from_millis(2200)).await;
    assert!(
        cooldowns
            .provider_available("primary", time::OffsetDateTime::now_utc())
            .await,
        "the member is back once the advertised reset passes"
    );
}

/// An Anthropic reset timestamp with no `Retry-After` must set the cooldown
/// too: before reset-header parsing this fell back to the configured 50ms.
#[tokio::test]
async fn an_anthropic_rfc3339_reset_header_sets_the_cooldown() {
    let reset = (time::OffsetDateTime::now_utc() + time::Duration::seconds(2))
        .format(&time::format_description::well_known::Rfc3339)
        .expect("format the reset timestamp");
    let (engine, cooldowns) =
        throttle_failover_setup(throttled_upstream_with_reset_header(reset)).await;

    let response = engine
        .execute(engine_request("both", false))
        .await
        .expect("the pool fails over to the secondary");
    assert_eq!(response.core.usage.input_tokens, 10, "the secondary served");

    let now = time::OffsetDateTime::now_utc();
    assert!(
        !cooldowns.provider_available("primary", now).await,
        "the 429 puts the member into cooldown"
    );
    let remaining = cooldowns
        .soonest_reset(&["primary"], now)
        .await
        .expect("the cooled member reports its reset");
    assert!(
        (Duration::from_millis(1500)..=Duration::from_millis(2500)).contains(&remaining),
        "the RFC 3339 reset (2s ahead) sets the cooldown, got {remaining:?}"
    );
}

// ---- Plan 04-1: the failover strip (provider-bound state) ----

type CapturedBodies = Arc<std::sync::Mutex<Vec<String>>>;

fn captured_bodies() -> CapturedBodies {
    Arc::new(std::sync::Mutex::new(Vec::new()))
}

fn bodies_of(captured: &CapturedBodies) -> Vec<String> {
    captured.lock().expect("capture lock").clone()
}

/// An upstream that records every request body it receives, then answers
/// with the fixed status/body (modelled on [`upstream_key_check`], which
/// records headers the same way).
fn upstream_body_capture(
    status: StatusCode,
    body: &'static str,
    captured: CapturedBodies,
) -> Router {
    Router::new().route(
        "/{*path}",
        post(move |raw: axum::body::Bytes| async move {
            captured
                .lock()
                .expect("capture lock")
                .push(String::from_utf8_lossy(&raw).into_owned());
            (status, [(header::CONTENT_TYPE, "application/json")], body)
        }),
    )
}

/// An `EngineRequest` whose raw client body is the same-format Anthropic
/// mirror of the core, so same-format passthrough is possible.
fn engine_request_with_wire(
    route: &str,
    core: CoreRequest,
    wire_body: serde_json::Value,
) -> EngineRequest {
    EngineRequest::new(
        route,
        ProviderRouteKind::Messages,
        ClientDialect::Anthropic,
        core,
        llm_proxy_engine::InboundRequest {
            auth: None,
            headers: Default::default(),
            wire: ClientWireRequest::new(ClientWireFormat::AnthropicMessages, wire_body),
        },
    )
    .with_request_id("req-plan04-1")
    .with_body_hash("hash")
}

fn text_block(text: &str) -> CoreContent {
    CoreContent::Text {
        text: text.to_owned(),
        cache: None,
    }
}

fn plain_core(messages: Vec<CoreMessage>) -> CoreRequest {
    CoreRequest {
        model: ModelRef {
            requested: "claude-sonnet-4-6".to_owned(),
            upstream: None,
        },
        system: Vec::new(),
        messages,
        tools: Vec::new(),
        tool_choice: None,
        sampling: SamplingOptions::default(),
        stream: false,
        metadata: Default::default(),
        provider_hints: Default::default(),
    }
}

async fn failing_then_serving_pair() -> (Engine, CapturedBodies, CapturedBodies) {
    let failing = captured_bodies();
    let serving = captured_bodies();
    let a = spawn_upstream(upstream_body_capture(
        StatusCode::INTERNAL_SERVER_ERROR,
        r#"{"type":"error","error":{"type":"api_error","message":"boom"}}"#,
        Arc::clone(&failing),
    ))
    .await;
    let b = spawn_upstream(upstream_body_capture(
        StatusCode::OK,
        ANTHROPIC_OK_BODY,
        Arc::clone(&serving),
    ))
    .await;
    let (engine, _bus) = build_engine(
        vec![member("a", a, None), member("b", b, None)],
        vec![pool(
            "pair",
            vec!["a", "b"],
            ladder_retry(),
            Default::default(),
        )],
    );
    (engine, failing, serving)
}

#[tokio::test]
async fn failover_drops_earlier_turn_thinking_and_tool_signatures() {
    let (engine, served_to_a, served_to_b) = failing_then_serving_pair().await;
    // Two assistant turns. The first carries signed thinking plus a signed
    // tool_use, answered by a user tool_result; the second is plain text and
    // the request ends with a user text message, so no tool loop is open.
    let core = plain_core(vec![
        CoreMessage {
            role: CoreRole::User,
            content: vec![text_block("find the weather")],
        },
        CoreMessage {
            role: CoreRole::Assistant,
            content: vec![
                CoreContent::Thinking {
                    text: "pondering".to_owned(),
                    signature: Some("sig-1".to_owned()),
                },
                CoreContent::ToolUse {
                    id: "toolu_1".to_owned(),
                    name: "get_weather".to_owned(),
                    input: serde_json::json!({"city": "sf"}),
                    signature: Some("tsig-1".to_owned()),
                },
            ],
        },
        CoreMessage {
            role: CoreRole::User,
            content: vec![CoreContent::ToolResult {
                tool_use_id: "toolu_1".to_owned(),
                content: vec![text_block("sunny")],
                is_error: false,
                cache: None,
            }],
        },
        CoreMessage {
            role: CoreRole::Assistant,
            content: vec![text_block("It is sunny.")],
        },
        CoreMessage {
            role: CoreRole::User,
            content: vec![text_block("thanks")],
        },
    ]);
    let wire_body = serde_json::json!({
        "model": "claude-sonnet-4-6",
        "max_tokens": 64,
        "messages": [
            {"role": "user", "content": [{"type": "text", "text": "find the weather"}]},
            {"role": "assistant", "content": [
                {"type": "thinking", "thinking": "pondering", "signature": "sig-1"},
                {"type": "tool_use", "id": "toolu_1", "name": "get_weather",
                 "input": {"city": "sf"}, "signature": "tsig-1"}
            ]},
            {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "toolu_1",
                 "content": [{"type": "text", "text": "sunny"}]}
            ]},
            {"role": "assistant", "content": [{"type": "text", "text": "It is sunny."}]},
            {"role": "user", "content": [{"type": "text", "text": "thanks"}]}
        ],
    });

    engine
        .execute(engine_request_with_wire("pair", core, wire_body))
        .await
        .expect("the pool fails over to member b");

    let to_a = bodies_of(&served_to_a);
    assert_eq!(to_a.len(), 2, "member a serves both ladder attempts");
    for body in &to_a {
        assert!(
            body.contains(r#""signature":"sig-1""#) && body.contains(r#""type":"thinking""#),
            "member a issued the signed thinking, so its raw body carries it: {body}"
        );
    }
    let to_b = bodies_of(&served_to_b);
    assert_eq!(to_b.len(), 1, "member b serves the failover once");
    assert!(
        !to_b[0].contains("signature"),
        "member b must not receive any provider signature: {}",
        to_b[0]
    );
    assert!(
        !to_b[0].contains("thinking"),
        "member b must not receive thinking blocks: {}",
        to_b[0]
    );
}

#[tokio::test]
async fn failover_refuses_signed_thinking_in_an_open_tool_loop() {
    let (engine, _served_to_a, served_to_b) = failing_then_serving_pair().await;

    // The last assistant turn carries signed thinking plus a tool_use, and
    // the final user message answers it: the tool loop is open, so the
    // thinking block must go back unmodified to its own provider.
    let core = plain_core(vec![
        CoreMessage {
            role: CoreRole::User,
            content: vec![text_block("find the weather")],
        },
        CoreMessage {
            role: CoreRole::Assistant,
            content: vec![
                CoreContent::Thinking {
                    text: "pondering".to_owned(),
                    signature: Some("sig-1".to_owned()),
                },
                CoreContent::ToolUse {
                    id: "toolu_1".to_owned(),
                    name: "get_weather".to_owned(),
                    input: serde_json::json!({"city": "sf"}),
                    signature: Some("tsig-1".to_owned()),
                },
            ],
        },
        CoreMessage {
            role: CoreRole::User,
            content: vec![CoreContent::ToolResult {
                tool_use_id: "toolu_1".to_owned(),
                content: vec![text_block("sunny")],
                is_error: false,
                cache: None,
            }],
        },
    ]);
    let wire_body = serde_json::json!({
        "model": "claude-sonnet-4-6",
        "max_tokens": 64,
        "messages": [
            {"role": "user", "content": [{"type": "text", "text": "find the weather"}]},
            {"role": "assistant", "content": [
                {"type": "thinking", "thinking": "pondering", "signature": "sig-1"},
                {"type": "tool_use", "id": "toolu_1", "name": "get_weather",
                 "input": {"city": "sf"}, "signature": "tsig-1"}
            ]},
            {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "toolu_1",
                 "content": [{"type": "text", "text": "sunny"}]}
            ]}
        ],
    });

    let error = engine
        .execute(engine_request_with_wire("pair", core, wire_body))
        .await
        .expect_err("signed thinking in an open tool loop cannot fail over");
    assert!(
        error.to_string().contains("signed thinking"),
        "the error must name the cause: {error}"
    );
    assert!(
        bodies_of(&served_to_b).is_empty(),
        "member b must receive zero calls"
    );
}

#[tokio::test]
async fn failover_refuses_to_move_a_file_reference_between_members() {
    let (engine, _served_to_a, served_to_b) = failing_then_serving_pair().await;

    let core = plain_core(vec![CoreMessage {
        role: CoreRole::User,
        content: vec![CoreContent::Image {
            source: serde_json::json!({"type": "file", "file_id": "file_123"}),
        }],
    }]);
    let wire_body = serde_json::json!({
        "model": "claude-sonnet-4-6",
        "max_tokens": 64,
        "messages": [
            {"role": "user", "content": [
                {"type": "image", "source": {"type": "file", "file_id": "file_123"}}
            ]}
        ],
    });

    let error = engine
        .execute(engine_request_with_wire("pair", core, wire_body))
        .await
        .expect_err("a provider file reference cannot move between members");
    assert!(
        error.to_string().contains("file reference"),
        "the error must name the cause: {error}"
    );
    assert!(
        bodies_of(&served_to_b).is_empty(),
        "member b must receive zero calls"
    );
}

#[tokio::test]
async fn a_request_with_nothing_to_strip_keeps_same_format_passthrough() {
    let (engine, _served_to_a, served_to_b) = failing_then_serving_pair().await;

    let core = plain_core(vec![
        CoreMessage {
            role: CoreRole::User,
            content: vec![text_block("hello")],
        },
        CoreMessage {
            role: CoreRole::Assistant,
            content: vec![text_block("hi there")],
        },
        CoreMessage {
            role: CoreRole::User,
            content: vec![text_block("thanks")],
        },
    ]);
    let wire_body = serde_json::json!({
        "model": "claude-sonnet-4-6",
        "max_tokens": 64,
        "messages": [
            {"role": "user", "content": [{"type": "text", "text": "hello"}]},
            {"role": "assistant", "content": [{"type": "text", "text": "hi there"}]},
            {"role": "user", "content": [{"type": "text", "text": "thanks"}]}
        ],
        // Not modelled by the core: only same-format passthrough carries it.
        "seed": 7,
    });
    let expected_on_the_wire = serde_json::to_string(&wire_body).expect("serialize client body");

    engine
        .execute(engine_request_with_wire("pair", core, wire_body))
        .await
        .expect("the pool fails over with the raw body");

    let to_b = bodies_of(&served_to_b);
    assert_eq!(to_b.len(), 1, "member b serves the failover once");
    assert_eq!(
        to_b[0], expected_on_the_wire,
        "with nothing to strip the client's raw body must reach member b byte-for-byte"
    );
}

/// A guard whose `inspect_response` refuses every completed response.
#[derive(Debug)]
struct RejectingResponseGuard;

#[async_trait]
impl Guard for RejectingResponseGuard {
    async fn inspect_response(
        &self,
        _response: &CoreResponse,
    ) -> Result<GuardDecision, EngineError> {
        Ok(GuardDecision::Reject(
            "refused by the response guard".to_owned(),
        ))
    }
}

/// A guard whose `inspect_event` refuses every streamed event.
#[derive(Debug)]
struct RejectingStreamGuard;

#[async_trait]
impl Guard for RejectingStreamGuard {
    async fn inspect_event(
        &self,
        _stream: llm_proxy_engine::StreamId,
        _event: &CoreEvent,
    ) -> Result<GuardDecision, EngineError> {
        Ok(GuardDecision::Reject(
            "refused by the stream guard".to_owned(),
        ))
    }
}

/// An ok-everywhere `[primary, secondary]` pool wired to the test's own
/// cooldown store and ledger bus, with `guard` installed: the shape the
/// guard-rejection tests need to observe both the ledger and the cooldowns.
fn build_guarded_engine(
    guard: Arc<dyn Guard>,
    cooldowns: &Arc<CooldownStore>,
    bus: &Arc<RecordingBus>,
    endpoints: &[String; 2],
) -> Engine {
    let registry = ProviderRegistry::from_parts(
        vec![
            member("primary", endpoints[0].clone(), None),
            member("secondary", endpoints[1].clone(), None),
        ],
        vec![pool(
            "both",
            vec!["primary", "secondary"],
            ladder_retry(),
            Default::default(),
        )],
    )
    .expect("registry with pools");
    EngineBuilder::new(test_config())
        .providers(Arc::new(registry))
        .cooldowns(Arc::clone(cooldowns) as Arc<dyn Cooldowns>)
        .guard(guard)
        .event_bus(Arc::clone(bus) as Arc<dyn EventBus>)
        .build()
        .expect("engine builds")
}

/// Fix brief 04-6: the provider answered and billed the attempt the proxy's
/// guard then refused, so the ledger carries its failed row — and because a
/// guard refusal is proxy policy, not an upstream fault, the member does not
/// cool and the ladder does not fail over (exactly one attempt happened).
#[tokio::test]
async fn a_guard_rejected_response_still_writes_a_failed_attempt_row() {
    let primary = spawn_upstream(upstream_json(StatusCode::OK, ANTHROPIC_OK_BODY)).await;
    let secondary = spawn_upstream(upstream_json(StatusCode::OK, ANTHROPIC_OK_BODY)).await;
    let cooldowns = Arc::new(CooldownStore::new());
    let bus = Arc::new(RecordingBus::new());
    let engine = build_guarded_engine(
        Arc::new(RejectingResponseGuard),
        &cooldowns,
        &bus,
        &[primary, secondary],
    );

    let error = engine
        .execute(engine_request("both", false))
        .await
        .expect_err("the guard refuses the completed response");
    assert!(
        matches!(error, EngineError::InvalidRequest(_)),
        "the guard rejection surfaces as InvalidRequest, got {error:?}"
    );

    let rows = attempts(&bus);
    assert_eq!(rows.len(), 1, "the billed attempt writes exactly one row");
    assert_eq!(rows[0].provider, "primary");
    assert_eq!(rows[0].attempt, 0);
    assert_eq!(rows[0].outcome, AttemptOutcome::Failed);
    assert_eq!(
        rows[0].http_status,
        Some(400),
        "the row records the guard error's status"
    );
    assert_eq!(rows[0].error_kind.as_deref(), Some("InvalidRequest"));

    let now = time::OffsetDateTime::now_utc();
    assert!(
        cooldowns.provider_available("primary", now).await,
        "a guard refusal is proxy policy: the member that answered is not cooled"
    );
    assert!(
        cooldowns.provider_available("secondary", now).await,
        "the member the ladder never reached is not cooled"
    );
}

/// The streaming twin: a guard rejection of the buffered prefix also ends
/// the attempt after the provider billed it, so its failed row exists even
/// though the attempt never committed as `Streaming`.
#[tokio::test]
async fn a_guard_rejected_stream_still_writes_a_failed_attempt_row() {
    let primary = spawn_upstream(upstream_ok_stream()).await;
    let secondary = spawn_upstream(upstream_ok_stream()).await;
    let cooldowns = Arc::new(CooldownStore::new());
    let bus = Arc::new(RecordingBus::new());
    let engine = build_guarded_engine(
        Arc::new(RejectingStreamGuard),
        &cooldowns,
        &bus,
        &[primary, secondary],
    );

    let error = engine
        .execute_stream(engine_request("both", true))
        .await
        .expect_err("the guard refuses the streamed prefix");
    assert!(
        matches!(error, EngineError::InvalidRequest(_)),
        "the guard rejection surfaces as InvalidRequest, got {error:?}"
    );

    let rows = attempts(&bus);
    assert_eq!(rows.len(), 1, "the billed attempt writes exactly one row");
    assert_eq!(rows[0].provider, "primary");
    assert_eq!(rows[0].outcome, AttemptOutcome::Failed);
    assert_eq!(rows[0].http_status, Some(400));

    let now = time::OffsetDateTime::now_utc();
    assert!(
        cooldowns.provider_available("primary", now).await,
        "a guard refusal is proxy policy: the member that answered is not cooled"
    );
}

/// [`upstream_ok_stream`] with a pause before every SSE event: a stream the
/// client can drop mid-flight. The un-throttled twin fits whole into the
/// engine's event-channel buffer, so a dropped tail could lose the race
/// against the engine's own clean end.
fn upstream_ok_stream_throttled() -> Router {
    Router::new().route(
        "/{*path}",
        post(|| async {
            let events = vec![
                Event::default()
                    .event("message_start")
                    .data(r#"{"type":"message_start","message":{"id":"msg_s","type":"message","role":"assistant","content":[],"model":"claude-sonnet-4-6","stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":7,"output_tokens":0}}}"#),
                Event::default()
                    .event("content_block_delta")
                    .data(r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}"#),
                Event::default()
                    .event("message_delta")
                    .data(r#"{"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":1}}"#),
                Event::default()
                    .event("message_stop")
                    .data(r#"{"type":"message_stop"}"#),
            ];
            let stream = futures::stream::iter(
                events.into_iter().map(Ok::<_, std::convert::Infallible>),
            )
            .then(|event| async move {
                tokio::time::sleep(Duration::from_millis(200)).await;
                event
            });
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "text/event-stream")],
                Sse::new(stream).into_response(),
            )
        }),
    )
}

/// Terminal ledger rows of one request: its `ResponseCompleted` and
/// `ResponseFailed` events, in arrival order.
fn terminal_rows(bus: &RecordingBus) -> Vec<TerminalRow> {
    bus.snapshot()
        .into_iter()
        .filter_map(|event| match event {
            ProxyEvent::ResponseCompleted(completed) => Some(TerminalRow::Completed(completed)),
            ProxyEvent::ResponseFailed(failed) => Some(TerminalRow::Failed(failed)),
            _ => None,
        })
        .collect()
}

#[derive(Debug)]
enum TerminalRow {
    Completed(ResponseCompleted),
    Failed(ResponseFailed),
}

/// Plan 04 step 7, ledger side: a clean stream guarantees exactly one
/// terminal row — `ResponseCompleted` with the usage the stream reported —
/// and its committed attempt row is `Streaming`, the terminal outcome
/// living on the request's row. Client-visible events are not the
/// guarantee: the in-band error path emits a `CoreEvent::Error` but no
/// `UsageDelta` to the client, so the ledger row is what pins the usage.
#[tokio::test]
async fn a_clean_stream_writes_exactly_one_completed_row_with_the_streamed_usage() {
    let solo = spawn_upstream(upstream_ok_stream()).await;
    let (engine, bus) = build_engine(
        vec![member("solo", solo, None)],
        vec![pool(
            "clean",
            vec!["solo"],
            ladder_retry(),
            Default::default(),
        )],
    );

    let stream = engine
        .execute_stream(engine_request("clean", true))
        .await
        .expect("the clean stream commits");
    let mut all = stream.head.clone();
    let mut tail = stream.tail;
    while let Some(event) = tail.next().await {
        all.push(event);
    }
    assert!(
        all.iter()
            .any(|event| matches!(event, CoreEvent::MessageStop { .. })),
        "the clean stream reaches its terminal event, got {all:?}"
    );

    // Draining the tail to `None` only happens after the stream task has
    // finished, and it records the terminal row before closing the channel:
    // the rows are settled without waiting on the task.
    let terminals = terminal_rows(&bus);
    assert_eq!(
        terminals.len(),
        1,
        "exactly one terminal row per clean stream, never zero or two"
    );
    let TerminalRow::Completed(completed) = &terminals[0] else {
        panic!("a clean stream ends in ResponseCompleted, got {terminals:?}");
    };
    assert_eq!(
        completed.usage.input_tokens, 7,
        "the row carries message_start's input usage"
    );
    assert_eq!(
        completed.usage.output_tokens, 1,
        "the row carries message_delta's output usage"
    );
    assert!(
        bus.snapshot()
            .iter()
            .all(|event| !matches!(event, ProxyEvent::ResponseFailed(_))),
        "a clean stream writes no failure row"
    );
    let rows = attempts(&bus);
    assert_eq!(rows.len(), 1, "one attempt served the whole stream");
    assert_eq!(rows[0].provider, "solo");
    assert_eq!(
        rows[0].outcome,
        AttemptOutcome::Streaming,
        "a committed stream's attempt row is Streaming; its terminal outcome \
         lives on the request row"
    );
}

/// The drop twin: a client that hangs up mid-stream leaves exactly one
/// terminal row and it is the cancellation — never zero (the stream
/// vanished from the ledger) or two (the cancellation and the completion
/// the client never received).
#[tokio::test]
async fn a_stream_dropped_by_the_client_writes_one_terminal_row() {
    let solo = spawn_upstream(upstream_ok_stream_throttled()).await;
    let (engine, bus) = build_engine(
        vec![member("solo", solo, None)],
        vec![pool(
            "dropped",
            vec!["solo"],
            ladder_retry(),
            Default::default(),
        )],
    );

    let stream = engine
        .execute_stream(engine_request("dropped", true))
        .await
        .expect("the first chunk commits the stream");
    let mut tail = stream.tail;
    let first = tokio::time::timeout(Duration::from_secs(5), tail.next())
        .await
        .expect("the first tail event arrives within the throttle gap");
    assert!(first.is_some(), "the committed stream still has events");
    drop(tail);

    // The dropped tail cancels the stream task; wait (bounded) for it to
    // write the row instead of racing it with a fixed sleep.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let terminals = loop {
        let terminals = terminal_rows(&bus);
        if !terminals.is_empty() || std::time::Instant::now() >= deadline {
            break terminals;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(
        terminals.len(),
        1,
        "exactly one terminal row, never zero or two, got {terminals:?}"
    );
    let TerminalRow::Failed(failed) = &terminals[0] else {
        panic!("a dropped stream ends in the cancellation row, got {terminals:?}");
    };
    assert_eq!(
        failed.error_kind, "ClientCancelled",
        "the terminal row records why the stream ended"
    );
    assert!(
        bus.snapshot()
            .iter()
            .all(|event| !matches!(event, ProxyEvent::ResponseCompleted(_))),
        "the engine never records the completion the client did not receive"
    );
}
