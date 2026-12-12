//! Plan 04 server-surface tests: pools served at `/providers/{pool}/v1/...`,
//! the retry-exhaustion response signals, and the bare `/v1/*` opt-in.

#![cfg(test)]

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use axum::response::IntoResponse;
use axum::response::sse::{Event, Sse};
use axum::routing::{get, post};
use bytes::Bytes;
use futures::StreamExt;
use llm_proxy_adapters::ProviderAdapterRegistry;
use llm_proxy_core::{
    AppConfig, AuthStyle, BareV1Config, EndpointFamilyConfig, PoolConfig, PoolStrategy,
    ProviderAdapterConfig, ProviderCatalogConfig, ProviderCatalogMode, ProviderConfig,
    ProviderDiscoveryConfig, ProviderDiscoveryKind, ProviderRegistry, ProviderRouteKind,
    ProviderRoutesConfig, RetryConfig, ServerConfig, StaticModelCatalogEntry,
};
use llm_proxy_server::{AppState, BuildInfo, build_router};
use llm_proxy_storage::{EventBus, ProxyEvent, RecordingBus};
use llm_proxy_transport::ProxyClient;
use serde_json::{Value, json};
use tower::ServiceExt;

const ANTHROPIC_OK_BODY: &str = r#"{"id":"msg_1","type":"message","role":"assistant","content":[{"type":"text","text":"hello"}],"model":"claude-sonnet-4-6","stop_reason":"end_turn","stop_sequence":null,"usage":{"input_tokens":10,"output_tokens":4}}"#;

async fn spawn_json_upstream(
    status: StatusCode,
    body: &'static str,
    retry_after: Option<&'static str>,
) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, json_router(status, body, retry_after)).await {
            tracing::trace!(%error, "fake upstream stopped");
        }
    });
    format!("http://{addr}/v1/messages")
}

fn json_router(
    status: StatusCode,
    body: &'static str,
    retry_after: Option<&'static str>,
) -> Router {
    Router::new().route(
        "/{*path}",
        post(move || async move {
            let mut response = (
                status,
                [(header::CONTENT_TYPE, "application/json")],
                body.to_owned(),
            )
                .into_response();
            if let Some(value) = retry_after
                && let Ok(header_value) = value.parse()
            {
                response
                    .headers_mut()
                    .insert(header::RETRY_AFTER, header_value);
            }
            response
        }),
    )
}

fn member(name: &str, endpoint: String) -> ProviderConfig {
    ProviderConfig {
        name: name.to_owned(),
        api_key: secrecy::SecretString::from("k"),
        api_keys: None,
        auth_style: AuthStyle::XApiKey,
        passthrough_auth: false,
        retry: None,
        egress: None,
        adapters: HashMap::from([(
            "messages".to_owned(),
            ProviderAdapterConfig {
                protocol: "anthropic_messages".to_owned(),
                endpoint,
                headers: Arc::new(HashMap::new()),
                forward_inbound_headers: None,
                lossy: false,
            },
        )]),
        routes: ProviderRoutesConfig {
            messages: Some("messages".to_owned()),
            chat_completions: None,
            ..Default::default()
        },
        model_aliases: HashMap::new(),
        discovery: None,
        catalog: None,
        pricing: Default::default(),
        concurrency: None,
        pricing_sync: None,
        prompt_cache: None,
    }
}

fn ladder() -> RetryConfig {
    RetryConfig {
        max_attempts: 1,
        backoff: Duration::from_millis(5),
        cooldown: Duration::from_millis(50),
        total_timeout: Duration::ZERO,
        hold: Duration::ZERO,
    }
}

fn state_with(
    providers: Vec<ProviderConfig>,
    pools: Vec<PoolConfig>,
    bare: BareV1Config,
    bus: Arc<RecordingBus>,
) -> AppState {
    state_from(app_config(bare), providers, pools, bus, None)
}

/// The config of every test here: the bare routes given by `bare`, no
/// per-family limits.
fn app_config(bare: BareV1Config) -> AppConfig {
    AppConfig {
        server: ServerConfig {
            bind: "127.0.0.1:3456".parse().unwrap(),
            request_timeout: Duration::from_secs(300),
            shutdown_timeout: Duration::from_secs(30),
            log_level: "info".to_owned(),
            hot_reload: false,
            allowed_origins: None,
            server_name: "routing-test".to_owned(),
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
            bare_v1: bare,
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

/// A state on `config`, reading catalog caches from `catalog_dir` when set.
fn state_from(
    config: AppConfig,
    providers: Vec<ProviderConfig>,
    pools: Vec<PoolConfig>,
    bus: Arc<RecordingBus>,
    catalog_dir: Option<std::path::PathBuf>,
) -> AppState {
    let registry = ProviderRegistry::from_parts(providers, pools).expect("registry with pool");
    AppState::new_with_catalog_dir(
        config,
        registry,
        ProviderAdapterRegistry::builtin(),
        ProxyClient::try_new().expect("client"),
        BuildInfo {
            name: "test",
            version: "0.0.0",
            target: "test",
            git_sha: "test",
        },
        catalog_dir,
    )
    .expect("app state")
    .with_event_bus(bus as Arc<dyn EventBus>)
}

fn messages_request(uri: &str, model: &str) -> Request<Body> {
    let body = format!(
        r#"{{"model":"{model}","max_tokens":16,"messages":[{{"role":"user","content":"hi"}}]}}"#
    );
    Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body))
        .unwrap()
}

#[tokio::test]
async fn a_pool_route_survives_its_first_members_429_over_http() {
    let limited = spawn_json_upstream(
        StatusCode::TOO_MANY_REQUESTS,
        r#"{"error":"slow"}"#,
        Some("1"),
    )
    .await;
    let healthy = spawn_json_upstream(StatusCode::OK, ANTHROPIC_OK_BODY, None).await;
    let bus = Arc::new(RecordingBus::new());
    let state = state_with(
        vec![member("limited", limited), member("healthy", healthy)],
        vec![PoolConfig {
            name: "team".to_owned(),
            members: vec!["limited".to_owned(), "healthy".to_owned()],
            strategy: Default::default(),
            weights: Default::default(),
            retry: ladder(),
            affinity: Default::default(),
            health: Default::default(),
        }],
        BareV1Config::default(),
        Arc::clone(&bus),
    );
    let app = build_router(state);

    let response = app
        .oneshot(messages_request(
            "/providers/team/v1/messages",
            "claude-sonnet-4-6",
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    let attempt_rows = bus
        .snapshot()
        .iter()
        .filter(|event| matches!(event, ProxyEvent::AttemptCompleted(_)))
        .count();
    assert_eq!(attempt_rows, 2, "the ledger shows every attempt");
}

#[tokio::test]
async fn an_exhausted_pool_carries_the_retry_terminality_signals() {
    let first = spawn_json_upstream(
        StatusCode::TOO_MANY_REQUESTS,
        r#"{"error":"a"}"#,
        Some("11"),
    )
    .await;
    let second = spawn_json_upstream(
        StatusCode::TOO_MANY_REQUESTS,
        r#"{"error":"b"}"#,
        Some("13"),
    )
    .await;
    let bus = Arc::new(RecordingBus::new());
    let state = state_with(
        vec![member("first", first), member("second", second)],
        vec![PoolConfig {
            name: "limited".to_owned(),
            members: vec!["first".to_owned(), "second".to_owned()],
            strategy: Default::default(),
            weights: Default::default(),
            retry: ladder(),
            affinity: Default::default(),
            health: Default::default(),
        }],
        BareV1Config::default(),
        bus,
    );
    let app = build_router(state);

    let response = app
        .oneshot(messages_request(
            "/providers/limited/v1/messages",
            "claude-sonnet-4-6",
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        response
            .headers()
            .get("x-should-retry")
            .and_then(|v| v.to_str().ok()),
        Some("false"),
        "the proxy exhausted its own retries; the client must not retry"
    );
    assert_eq!(
        response
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok()),
        Some("13"),
        "the computed Retry-After reflects the longest advertised reset"
    );
}

#[tokio::test]
async fn a_direct_provider_route_429_follows_the_policy_table() {
    let solo = spawn_json_upstream(
        StatusCode::TOO_MANY_REQUESTS,
        r#"{"error":"slow"}"#,
        Some("3"),
    )
    .await;
    let bus = Arc::new(RecordingBus::new());
    let state = state_with(
        vec![member("solo", solo)],
        vec![],
        BareV1Config::default(),
        bus,
    );
    let app = build_router(state);

    let response = app
        .oneshot(messages_request(
            "/providers/solo/v1/messages",
            "claude-sonnet-4-6",
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    // One policy table (plan 05 step 1): a 429 the proxy did not retry
    // itself is a genuine upstream throttle the client may retry after the
    // advised wait — true, unlike an exhausted ladder — and the upstream's
    // Retry-After survives the mapping.
    assert_eq!(
        response
            .headers()
            .get("x-should-retry")
            .and_then(|v| v.to_str().ok()),
        Some("true"),
        "a 429 on a route with no ladder is retryable by the client"
    );
    assert_eq!(
        response
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok()),
        Some("3"),
        "the upstream-advised wait reaches the client"
    );
}

/// A 429 whose error object says its quota is back in 30 seconds: the body
/// alone, no reset header.
const SPENT_FOR_30S: &str = r#"{"error":{"type":"usage_limit_reached","message":"The usage limit has been reached","plan_type":"plus","resets_in_seconds":30}}"#;

#[tokio::test]
async fn a_direct_route_429_whose_body_names_a_reset_carries_it_as_retry_after() {
    let solo = spawn_json_upstream(StatusCode::TOO_MANY_REQUESTS, SPENT_FOR_30S, None).await;
    let mut provider = member("solo", solo);
    // Two attempts per member: the second would only meet the same spent quota.
    provider.retry = Some(RetryConfig {
        max_attempts: 2,
        ..ladder()
    });
    let bus = Arc::new(RecordingBus::new());
    let state = state_with(
        vec![provider],
        vec![],
        BareV1Config::default(),
        Arc::clone(&bus),
    );
    let app = build_router(state);

    let response = app
        .oneshot(messages_request(
            "/providers/solo/v1/messages",
            "claude-sonnet-4-6",
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    let header = |name: &str| {
        response
            .headers()
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    };
    assert_eq!(
        header("retry-after").as_deref(),
        Some("30"),
        "the reset the body named is the client's advice"
    );
    assert_eq!(
        header("x-should-retry").as_deref(),
        Some("true"),
        "the proxy made one call and did not retry: the policy table's 429 row stands"
    );
    let attempt_rows = bus
        .snapshot()
        .iter()
        .filter(|event| matches!(event, ProxyEvent::AttemptCompleted(_)))
        .count();
    assert_eq!(attempt_rows, 1);
}

#[tokio::test]
async fn bare_v1_routes_return_404_when_left_off() {
    let bus = Arc::new(RecordingBus::new());
    let state = state_with(vec![], vec![], BareV1Config::default(), bus);
    let app = build_router(state);

    let model = "claude-sonnet-4-6";
    for request in [
        messages_request("/v1/messages", model),
        messages_request("/v1/chat/completions", model),
        messages_request("/v1/responses", model),
        get_request("/v1/models"),
    ] {
        let uri = request.uri().path().to_owned();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(
            response.status(),
            StatusCode::NOT_FOUND,
            "bare {uri} must 404 while server.bare_v1 is off"
        );
    }
}

#[tokio::test]
async fn bare_v1_resolves_a_model_to_a_provider_when_enabled() {
    let healthy = spawn_json_upstream(StatusCode::OK, ANTHROPIC_OK_BODY, None).await;
    let bus = Arc::new(RecordingBus::new());
    let state = state_with(
        vec![member("healthy", healthy)],
        vec![],
        BareV1Config {
            enabled: true,
            models: HashMap::from([("claude-sonnet-4-6".to_owned(), "healthy".to_owned())]),
            default_target: Some("healthy".to_owned()),
        },
        bus,
    );
    let app = build_router(state);

    // A mapped model resolves and runs through the same engine.
    let response = app
        .clone()
        .oneshot(messages_request("/v1/messages", "claude-sonnet-4-6"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    // An unmapped model falls back to the default target.
    let response = app
        .clone()
        .oneshot(messages_request("/v1/messages", "claude-opus-4-6"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn bare_v1_resolves_a_model_to_a_pool_when_enabled() {
    let limited =
        spawn_json_upstream(StatusCode::TOO_MANY_REQUESTS, r#"{"error":"slow"}"#, None).await;
    let healthy = spawn_json_upstream(StatusCode::OK, ANTHROPIC_OK_BODY, None).await;
    let bus = Arc::new(RecordingBus::new());
    let state = state_with(
        vec![member("limited", limited), member("healthy", healthy)],
        vec![PoolConfig {
            name: "team".to_owned(),
            members: vec!["limited".to_owned(), "healthy".to_owned()],
            strategy: Default::default(),
            weights: Default::default(),
            retry: ladder(),
            affinity: Default::default(),
            health: Default::default(),
        }],
        BareV1Config {
            enabled: true,
            models: HashMap::from([("claude-sonnet-4-6".to_owned(), "team".to_owned())]),
            default_target: None,
        },
        Arc::clone(&bus),
    );
    let app = build_router(state);

    let response = app
        .oneshot(messages_request("/v1/messages", "claude-sonnet-4-6"))
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "the bare route runs the pool's failover like the scoped route"
    );
    let attempt_rows = bus
        .snapshot()
        .iter()
        .filter(|event| matches!(event, ProxyEvent::AttemptCompleted(_)))
        .count();
    assert_eq!(attempt_rows, 2);
}

/// An upstream that opens the stream (headers) and then stays silent
/// forever: no event ever arrives (modelled on the engine suite's
/// `upstream_silent_stream`).
fn silent_stream_router() -> Router {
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

async fn spawn_silent_stream_upstream() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, silent_stream_router()).await {
            tracing::trace!(%error, "fake upstream stopped");
        }
    });
    format!("http://{addr}/v1/messages")
}

fn streaming_messages_request(uri: &str, model: &str) -> Request<Body> {
    let body = format!(
        r#"{{"model":"{model}","max_tokens":16,"stream":true,"messages":[{{"role":"user","content":"hi"}}]}}"#
    );
    Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body))
        .unwrap()
}

/// The axum SSE default keep-alive frame (`KeepAlive::new()` without an
/// event): a bare comment.
const KEEPALIVE_COMMENT: &[u8; 3] = b":\n\n";

#[tokio::test]
async fn a_committed_silent_stream_emits_keepalive_comments() {
    let silent = spawn_silent_stream_upstream().await;
    let bus = Arc::new(RecordingBus::new());
    let state = state_with(
        vec![member("silent", silent)],
        vec![PoolConfig {
            name: "held".to_owned(),
            members: vec!["silent".to_owned()],
            strategy: Default::default(),
            weights: Default::default(),
            retry: RetryConfig {
                max_attempts: 1,
                backoff: Duration::from_millis(5),
                cooldown: Duration::from_millis(50),
                total_timeout: Duration::ZERO,
                hold: Duration::from_millis(200),
            },
            affinity: Default::default(),
            health: Default::default(),
        }],
        BareV1Config::default(),
        bus,
    );
    let app = build_router(state);

    let response = app
        .oneshot(streaming_messages_request(
            "/providers/held/v1/messages",
            "claude-sonnet-4-6",
        ))
        .await
        .expect("the hold budget commits the silent stream");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("text/event-stream"),
    );

    // The upstream never speaks, so the only bytes the client can receive
    // are the server's keep-alive comments: read for one HEARTBEAT_INTERVAL
    // (3s, `core_pipeline.rs`) plus margin.
    let mut body = response.into_body().into_data_stream();
    let mut received = Vec::new();
    loop {
        let frame = tokio::time::timeout(Duration::from_millis(4000), body.next()).await;
        let Ok(Some(Ok(chunk))) = frame else {
            break;
        };
        received.extend_from_slice(&chunk);
        if received
            .windows(KEEPALIVE_COMMENT.len())
            .any(|window| window == KEEPALIVE_COMMENT)
        {
            break;
        }
    }
    assert!(
        received
            .windows(KEEPALIVE_COMMENT.len())
            .any(|window| window == KEEPALIVE_COMMENT),
        "a committed silent stream must be covered by keep-alive comments, got {:?}",
        String::from_utf8_lossy(&received),
    );
}

#[tokio::test]
async fn a_stream_with_no_hold_budget_sends_nothing_before_the_first_event() {
    let silent = spawn_silent_stream_upstream().await;
    let bus = Arc::new(RecordingBus::new());
    let state = state_with(
        vec![member("silent", silent)],
        vec![PoolConfig {
            name: "unheld".to_owned(),
            members: vec!["silent".to_owned()],
            strategy: Default::default(),
            weights: Default::default(),
            retry: ladder(),
            affinity: Default::default(),
            health: Default::default(),
        }],
        BareV1Config::default(),
        bus,
    );
    let app = build_router(state);

    // `hold = 0`: the engine commits nothing while the upstream is silent,
    // so the server builds no HTTP response — a real status code for the
    // failure stays possible.
    let outcome = tokio::time::timeout(
        Duration::from_millis(300),
        app.oneshot(streaming_messages_request(
            "/providers/unheld/v1/messages",
            "claude-sonnet-4-6",
        )),
    )
    .await;
    assert!(
        outcome.is_err(),
        "with hold = 0 a silent upstream must not start the HTTP response before the first event"
    );
}

/// A 200 whose text names the member that served it.
fn tagged_body(tag: &str) -> String {
    format!(
        r#"{{"id":"msg_{tag}","type":"message","role":"assistant","content":[{{"type":"text","text":"from-{tag}"}}],"model":"claude-sonnet-4-6","stop_reason":"end_turn","stop_sequence":null,"usage":{{"input_tokens":10,"output_tokens":4}}}}"#
    )
}

async fn spawn_tagged_upstream(tag: &'static str) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let addr = listener.local_addr().expect("addr");
    let router = Router::new().route(
        "/{*path}",
        post(move || async move {
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                tagged_body(tag),
            )
        }),
    );
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, router).await {
            tracing::trace!(%error, "fake upstream stopped");
        }
    });
    format!("http://{addr}/v1/messages")
}

#[tokio::test]
async fn a_rotate_pool_takes_its_turns_over_http() {
    let first = spawn_tagged_upstream("first").await;
    let second = spawn_tagged_upstream("second").await;
    let state = state_with(
        vec![member("first", first), member("second", second)],
        vec![PoolConfig {
            name: "turns".to_owned(),
            members: vec!["first".to_owned(), "second".to_owned()],
            strategy: PoolStrategy::Rotate,
            weights: Default::default(),
            retry: ladder(),
            affinity: Default::default(),
            health: Default::default(),
        }],
        BareV1Config::default(),
        Arc::new(RecordingBus::new()),
    );
    let app = build_router(state);

    let mut served = Vec::new();
    for _ in 0..4 {
        let response = app
            .clone()
            .oneshot(messages_request(
                "/providers/turns/v1/messages",
                "claude-sonnet-4-6",
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body = String::from_utf8_lossy(&body);
        let member = ["first", "second"]
            .into_iter()
            .find(|member| body.contains(&format!("from-{member}")));
        served.push(member.unwrap_or_else(|| panic!("a member's body, got {body}")));
    }
    assert_eq!(
        served,
        ["first", "second", "first", "second"],
        "the strategy set on the pool reaches the engine the server runs"
    );
}

fn pool(name: &str, members: &[&str]) -> PoolConfig {
    PoolConfig {
        name: name.to_owned(),
        members: members.iter().map(|member| (*member).to_owned()).collect(),
        strategy: Default::default(),
        weights: Default::default(),
        retry: ladder(),
        affinity: Default::default(),
        health: Default::default(),
    }
}

/// `provider` with a catalog listing `ids`, each with a window of 4096.
fn cataloged(mut provider: ProviderConfig, ids: &[&str]) -> ProviderConfig {
    provider.catalog = Some(ProviderCatalogConfig {
        mode: ProviderCatalogMode::Hybrid,
        enforce: false,
        cache_ttl: Duration::from_secs(3600),
        allow: vec!["*".to_owned()],
        deny: vec![],
        models: ids
            .iter()
            .map(|id| StaticModelCatalogEntry {
                id: (*id).to_owned(),
                display_name: Some(format!("{id} on {}", provider.name)),
                supports: vec![ProviderRouteKind::Messages],
                context_length: Some(4096),
            })
            .collect(),
    });
    provider
}

/// `provider` also fetching its model list from an OpenAI-style `endpoint`.
fn discovering(mut provider: ProviderConfig, endpoint: String) -> ProviderConfig {
    provider.discovery = Some(ProviderDiscoveryConfig {
        kind: ProviderDiscoveryKind::OpenAiCompatibleModels,
        endpoint,
        headers: HashMap::new(),
        max_pages: 100,
        max_models: 20_000,
        max_response_bytes: 4 * 1024 * 1024,
    });
    provider
}

fn family(max_body_bytes: usize, request_timeout: Duration) -> EndpointFamilyConfig {
    EndpointFamilyConfig {
        max_body_bytes,
        request_timeout,
        max_response_body_bytes: None,
    }
}

/// A fake model list that never answers.
async fn spawn_silent_model_list() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake model list");
    let addr = listener.local_addr().expect("addr");
    let router = Router::new().route(
        "/v1/models",
        get(std::future::pending::<axum::response::Response>),
    );
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, router).await {
            tracing::trace!(%error, "fake model list stopped");
        }
    });
    format!("http://{addr}/v1/models")
}

/// `provider` also serving the Responses dialect through its messages
/// adapter.
fn serving_responses(mut provider: ProviderConfig) -> ProviderConfig {
    provider.routes.responses = Some("messages".to_owned());
    provider
}

fn get_request(uri: &str) -> Request<Body> {
    Request::builder()
        .method("GET")
        .uri(uri)
        .body(Body::empty())
        .unwrap()
}

fn responses_request(uri: &str, model: &str) -> Request<Body> {
    let body = format!(r#"{{"model":"{model}","input":"hi","stream":false}}"#);
    Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body))
        .unwrap()
}

/// Sends `request` and answers its status with the JSON body.
async fn answered(app: &Router, request: Request<Body>) -> (StatusCode, Value) {
    let response = app.clone().oneshot(request).await.expect("served");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let body = serde_json::from_slice(&bytes).expect("JSON body");
    (status, body)
}

/// The `(id, owned_by)` pairs of a models listing.
fn pairs_of(listing: &Value) -> Vec<(&str, &str)> {
    listing["data"]
        .as_array()
        .expect("data array")
        .iter()
        .map(|card| {
            (
                card["id"].as_str().expect("id"),
                card["owned_by"].as_str().expect("owned_by"),
            )
        })
        .collect()
}

/// Which of `members` served a bare `/v1/messages` request for `model`.
async fn served_by(app: &Router, model: &str, members: &[&str]) -> String {
    let response = app
        .clone()
        .oneshot(messages_request("/v1/messages", model))
        .await
        .expect("served");
    assert_eq!(response.status(), StatusCode::OK, "for {model}");
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let body = String::from_utf8_lossy(&body);
    members
        .iter()
        .find(|member| body.contains(&format!("from-{member}")))
        .map(|member| (*member).to_owned())
        .unwrap_or_else(|| panic!("no listed member's body, got {body}"))
}

/// The request bodies a capturing upstream received, oldest first.
type Received = Arc<tokio::sync::Mutex<Vec<Bytes>>>;

/// A fake upstream answering 200 with `reply` and keeping what it receives.
async fn spawn_capturing_upstream(reply: &'static str) -> (String, Received) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake upstream");
    let addr = listener.local_addr().expect("addr");
    let received: Received = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let slot = Arc::clone(&received);
    let router = Router::new().route(
        "/{*path}",
        post(move |body: Bytes| {
            let slot = Arc::clone(&slot);
            async move {
                slot.lock().await.push(body);
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "application/json")],
                    reply.to_owned(),
                )
            }
        }),
    );
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, router).await {
            tracing::trace!(%error, "fake upstream stopped");
        }
    });
    (format!("http://{addr}/v1/messages"), received)
}

/// The JSON bodies a capturing upstream received, oldest first.
async fn received_json(received: &Received) -> Vec<Value> {
    received
        .lock()
        .await
        .iter()
        .map(|body| serde_json::from_slice(body).expect("upstream body is JSON"))
        .collect()
}

/// A fake OpenAI-style model list answering `ids`, counting its hits.
async fn spawn_discovery_upstream(ids: &'static [&'static str]) -> (String, Arc<AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake model list");
    let addr = listener.local_addr().expect("addr");
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&hits);
    let router = Router::new().route(
        "/v1/models",
        get(move || {
            let counter = Arc::clone(&counter);
            async move {
                counter.fetch_add(1, Ordering::Relaxed);
                let data: Vec<Value> = ids.iter().map(|id| json!({"id": id})).collect();
                axum::Json(json!({"object": "list", "data": data}))
            }
        }),
    );
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, router).await {
            tracing::trace!(%error, "fake model list stopped");
        }
    });
    (format!("http://{addr}/v1/models"), hits)
}

fn bare(models: &[(&str, &str)], default_target: Option<&str>) -> BareV1Config {
    BareV1Config {
        enabled: true,
        models: models
            .iter()
            .map(|(model, target)| ((*model).to_owned(), (*target).to_owned()))
            .collect(),
        default_target: default_target.map(str::to_owned),
    }
}

#[tokio::test]
async fn bare_v1_models_lists_each_mapped_model_under_its_target() {
    let a = spawn_tagged_upstream("a").await;
    let b = spawn_tagged_upstream("b").await;
    let c = spawn_tagged_upstream("c").await;
    let state = state_with(
        vec![
            cataloged(member("a", a), &["gpt-4o"]),
            member("b", b),
            cataloged(member("c", c), &["m2", "m1"]),
        ],
        vec![],
        bare(&[("gpt-4o", "a"), ("claude", "b")], Some("c")),
        Arc::new(RecordingBus::new()),
    );
    let app = build_router(state);

    let (status, listing) = answered(&app, get_request("/v1/models")).await;
    assert_eq!(status, StatusCode::OK, "{listing}");
    assert_eq!(listing["object"], "list");
    assert_eq!(listing["has_more"], false);
    let listed = pairs_of(&listing);
    assert_eq!(
        listed,
        [("claude", "b"), ("gpt-4o", "a"), ("m1", "c"), ("m2", "c"),],
        "the mapped models by name, then the default target's catalog"
    );
    assert_eq!(listing["first_id"], "claude");
    assert_eq!(listing["last_id"], "m2");
    let cards = listing["data"].as_array().expect("data array");
    // A model the target's catalog lists carries that entry.
    assert_eq!(cards[1]["display_name"], "gpt-4o on a");
    assert_eq!(cards[1]["context_length"], 4096);
    assert_eq!(cards[1]["supports"], json!(["messages"]));
    // One it does not list is still listed, bare.
    assert!(cards[0]["display_name"].is_null());
    assert!(cards[0]["context_length"].is_null());
    assert_eq!(cards[0]["supports"], json!([]));

    // Every listed model reaches the target its card names.
    for (model, owner) in listed {
        assert_eq!(served_by(&app, model, &["a", "b", "c"]).await, owner);
    }
}

#[tokio::test]
async fn bare_v1_models_lists_mapped_models_by_name() {
    let a = spawn_tagged_upstream("a").await;
    // The map is a HashMap, so it hands these over in an order that differs
    // from one process to the next.
    let names = [
        "lima", "zulu", "alpha", "echo", "bravo", "kilo", "uniform", "delta",
    ];
    let mapped: Vec<(&str, &str)> = names.iter().map(|name| (*name, "a")).collect();
    let state = state_with(
        vec![member("a", a)],
        vec![],
        bare(&mapped, None),
        Arc::new(RecordingBus::new()),
    );
    let app = build_router(state);

    let (_, listing) = answered(&app, get_request("/v1/models")).await;
    let listed = pairs_of(&listing);
    let mut by_name = names;
    by_name.sort_unstable();
    assert_eq!(
        listed,
        by_name.iter().map(|name| (*name, "a")).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn bare_v1_models_lets_a_mapped_name_win_over_the_default_targets_same_id() {
    let a = spawn_tagged_upstream("a").await;
    let c = spawn_tagged_upstream("c").await;
    let state = state_with(
        vec![member("a", a), cataloged(member("c", c), &["m1", "m2"])],
        vec![],
        bare(&[("m1", "a")], Some("c")),
        Arc::new(RecordingBus::new()),
    );
    let app = build_router(state);

    assert_eq!(
        pairs_of(&answered(&app, get_request("/v1/models")).await.1),
        [("m1", "a"), ("m2", "c")],
        "m1 is listed once, under the target it is mapped to"
    );
    assert_eq!(served_by(&app, "m1", &["a", "c"]).await, "a");
}

#[tokio::test]
async fn bare_v1_models_leaves_out_a_mapped_model_whose_target_is_gone() {
    let a = spawn_tagged_upstream("a").await;
    let c = spawn_tagged_upstream("c").await;
    let state = state_with(
        vec![member("a", a), cataloged(member("c", c), &["m1"])],
        vec![],
        bare(&[("m1", "gone"), ("m2", "a")], Some("c")),
        Arc::new(RecordingBus::new()),
    );
    let app = build_router(state);

    assert_eq!(
        pairs_of(&answered(&app, get_request("/v1/models")).await.1),
        [("m2", "a")],
        "the default target's m1 is not advertised either: a request for it 404s"
    );
    let (status, error) = answered(&app, messages_request("/v1/messages", "m1")).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{error}");
}

#[tokio::test]
async fn bare_v1_models_lists_a_pool_targets_catalog_once_under_the_pool() {
    let x = spawn_tagged_upstream("x").await;
    let y = spawn_tagged_upstream("y").await;
    let state = state_with(
        vec![
            cataloged(member("x", x), &["p1", "shared"]),
            cataloged(member("y", y), &["shared", "p2"]),
        ],
        vec![pool("team", &["x", "y"])],
        bare(&[("m1", "team")], Some("team")),
        Arc::new(RecordingBus::new()),
    );
    let app = build_router(state);

    // The scoped route lists each member's catalog in turn; an id both
    // list appears once, where the first lists it.
    let (_, scoped) = answered(&app, get_request("/providers/team/v1/models")).await;
    let scoped = pairs_of(&scoped);
    assert_eq!(scoped, [("p1", "team"), ("shared", "team"), ("p2", "team")]);

    let (_, listing) = answered(&app, get_request("/v1/models")).await;
    let listed = pairs_of(&listing);
    let (mapped, rest) = listed.split_first().expect("a listed card");
    assert_eq!(*mapped, ("m1", "team"), "the mapped model comes first");
    assert_eq!(
        rest, scoped,
        "then the pool's cards, as the scoped route lists them"
    );
    for (model, _) in &listed {
        assert!(
            ["x", "y"].contains(&served_by(&app, model, &["x", "y"]).await.as_str()),
            "{model} is served by a member of the pool"
        );
    }
}

#[tokio::test]
async fn bare_v1_models_refresh_live_reads_a_targets_discovery() {
    let (discovery, hits) = spawn_discovery_upstream(&["live-1"]).await;
    let c = spawn_tagged_upstream("c").await;
    let provider = discovering(cataloged(member("c", c), &["static-1"]), discovery);
    let state = state_with(
        vec![provider],
        vec![],
        bare(&[], Some("c")),
        Arc::new(RecordingBus::new()),
    );
    let app = build_router(state);

    let (_, listing) = answered(&app, get_request("/v1/models")).await;
    assert_eq!(
        pairs_of(&listing),
        [("static-1", "c")],
        "a plain listing asks no discovery"
    );
    assert_eq!(hits.load(Ordering::Relaxed), 0);

    let (status, listing) = answered(&app, get_request("/v1/models?refresh=live")).await;
    assert_eq!(status, StatusCode::OK, "{listing}");
    assert_eq!(pairs_of(&listing), [("live-1", "c"), ("static-1", "c")]);
    assert_eq!(hits.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn bare_v1_models_takes_its_timeout_from_the_models_family() {
    let silent = spawn_silent_model_list().await;
    let provider = discovering(cataloged(member("c", String::new()), &[]), silent);
    let mut config = app_config(bare(&[], Some("c")));
    config.server.endpoint_families.insert(
        "models".to_owned(),
        family(1 << 20, Duration::from_millis(300)),
    );
    let state = state_from(
        config,
        vec![provider],
        vec![],
        Arc::new(RecordingBus::new()),
        None,
    );
    let app = build_router(state);

    let (status, _) = answered(&app, get_request("/v1/models?refresh=live")).await;
    assert_eq!(status, StatusCode::REQUEST_TIMEOUT);
}

#[tokio::test]
async fn bare_v1_models_fails_when_a_targets_catalog_cannot_be_read() {
    let c = spawn_tagged_upstream("c").await;
    let catalog_dir = tempfile::tempdir().expect("catalog dir");
    std::fs::write(catalog_dir.path().join("c.toml"), "not a catalog {{{{").expect("cache file");
    let bus = Arc::new(RecordingBus::new());
    let state = state_from(
        app_config(bare(&[("m1", "c")], Some("c"))),
        vec![member("c", c)],
        vec![],
        Arc::clone(&bus),
        Some(catalog_dir.path().to_path_buf()),
    );
    let app = build_router(state);

    let (status, error) = answered(&app, get_request("/v1/models")).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{error}");
    assert_eq!(error["error"]["type"], "server_error");
    assert_eq!(error["error"]["message"], "internal server error");
    assert!(
        error.get("type").is_none(),
        "no Anthropic 'type' field: {error}"
    );

    let events = bus.snapshot();
    let [ProxyEvent::ResponseFailed(row)] = events.as_slice() else {
        panic!("one failure row, got {events:?}");
    };
    assert_eq!(row.provider.as_deref(), Some("c"));
    assert_eq!(row.error_kind, "Internal");
    assert_eq!(row.http_status, 500);
}

#[tokio::test]
async fn bare_v1_models_handler_errors_are_openai_shaped() {
    let c = spawn_tagged_upstream("c").await;
    let state = state_with(
        vec![member("c", c)],
        vec![],
        bare(&[], Some("c")),
        Arc::new(RecordingBus::new()),
    );
    let app = build_router(state);

    let (status, error) = answered(&app, get_request("/v1/models?refresh=live&refresh=live")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    assert_eq!(error["error"]["type"], "invalid_request_error");
    assert!(error["error"]["message"].is_string());
    assert!(
        error.get("type").is_none(),
        "no Anthropic 'type' field: {error}"
    );
}

#[tokio::test]
async fn bare_v1_responses_runs_a_mapped_model_through_its_target() {
    let (upstream, received) = spawn_capturing_upstream(ANTHROPIC_OK_BODY).await;
    let bus = Arc::new(RecordingBus::new());
    let state = state_with(
        vec![serving_responses(member("a", upstream))],
        vec![],
        bare(&[("gpt-4o", "a")], None),
        Arc::clone(&bus),
    );
    let app = build_router(state);

    let (status, response) = answered(&app, responses_request("/v1/responses", "gpt-4o")).await;
    assert_eq!(status, StatusCode::OK, "{response}");
    assert_eq!(response["object"], "response");
    assert_eq!(response["model"], "gpt-4o");
    assert_eq!(response["output"][0]["content"][0]["text"], "hello");

    // The target speaks Anthropic Messages, so that is what it received.
    let sent = received_json(&received).await;
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0]["model"], "gpt-4o");
    assert_eq!(sent[0]["messages"][0]["role"], "user");
    let content = &sent[0]["messages"][0]["content"];
    let text = content.as_str().or_else(|| content[0]["text"].as_str());
    assert_eq!(text, Some("hi"));
    assert!(sent[0]["max_tokens"].is_number());
    assert!(sent[0].get("input").is_none());

    // No default target: an unmapped model is a 404 in the Responses shape
    // and writes a ResponseFailed row to the ledger.
    let (status, error) = answered(&app, responses_request("/v1/responses", "other")).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{error}");
    assert_eq!(error["error"]["type"], "invalid_request_error");
    assert!(error["error"]["message"].is_string());
    assert!(
        error.get("type").is_none(),
        "no Anthropic 'type' field: {error}"
    );
    // Invalid JSON is a 400 and also writes a ResponseFailed row.
    let bad_json = Request::builder()
        .method("POST")
        .uri("/v1/responses")
        .header("content-type", "application/json")
        .body(Body::from("{not json"))
        .expect("request");
    let (status, _) = answered(&app, bad_json).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let failed: Vec<_> = bus
        .snapshot()
        .into_iter()
        .filter_map(|event| match event {
            ProxyEvent::ResponseFailed(row) => {
                Some((row.http_status, row.model.map(|model| model.requested)))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        failed,
        vec![(404, Some("other".to_owned())), (400, None)],
        "bare /v1/responses refusals emit ResponseFailed ledger rows"
    );
    assert_eq!(
        received_json(&received).await.len(),
        1,
        "no upstream was asked"
    );
}

#[tokio::test]
async fn bare_v1_responses_fails_over_inside_a_pool_target() {
    let limited =
        spawn_json_upstream(StatusCode::TOO_MANY_REQUESTS, r#"{"error":"slow"}"#, None).await;
    let healthy = spawn_json_upstream(StatusCode::OK, ANTHROPIC_OK_BODY, None).await;
    let bus = Arc::new(RecordingBus::new());
    let state = state_with(
        vec![
            serving_responses(member("limited", limited)),
            serving_responses(member("healthy", healthy)),
        ],
        vec![pool("team", &["limited", "healthy"])],
        bare(&[("gpt-4o", "team")], None),
        Arc::clone(&bus),
    );
    let app = build_router(state);

    let (status, response) = answered(&app, responses_request("/v1/responses", "gpt-4o")).await;
    assert_eq!(status, StatusCode::OK, "{response}");
    assert_eq!(response["object"], "response");
    let attempt_rows = bus
        .snapshot()
        .iter()
        .filter(|event| matches!(event, ProxyEvent::AttemptCompleted(_)))
        .count();
    assert_eq!(
        attempt_rows, 2,
        "the bare route runs the pool's failover like the scoped route"
    );
}

#[tokio::test]
async fn bare_v1_responses_takes_its_limits_from_the_responses_family() {
    const BODY: &str = r#"{"model":"gpt-4o","input":"hi","stream":false}"#;
    let request = || {
        Request::builder()
            .method("POST")
            .uri("/v1/responses")
            .header("content-type", "application/json")
            .body(Body::from(BODY))
            .unwrap()
    };
    let (upstream, received) = spawn_capturing_upstream(ANTHROPIC_OK_BODY).await;
    let providers = vec![serving_responses(member("a", upstream))];
    let bare = bare(&[("gpt-4o", "a")], None);
    // One family's body limit set just under this request's size.
    let app_with_limit_on = |family_name: &str| {
        let mut config = app_config(bare.clone());
        config.server.endpoint_families.insert(
            family_name.to_owned(),
            family(BODY.len() - 1, Duration::from_secs(300)),
        );
        build_router(state_from(
            config,
            providers.clone(),
            vec![],
            Arc::new(RecordingBus::new()),
            None,
        ))
    };

    let (status, error) = answered(&app_with_limit_on("responses"), request()).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{error}");
    assert!(
        error.get("type").is_none(),
        "no Anthropic 'type' field: {error}"
    );
    assert_eq!(received_json(&received).await.len(), 0);

    let (status, response) = answered(&app_with_limit_on("chat_completions"), request()).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "another family's limit does not reach this route: {response}"
    );
}

#[tokio::test]
async fn bare_v1_responses_refuses_other_methods_in_the_responses_error_shape() {
    let c = spawn_tagged_upstream("c").await;
    let state = state_with(
        vec![member("c", c)],
        vec![],
        bare(&[], Some("c")),
        Arc::new(RecordingBus::new()),
    );
    let app = build_router(state);

    let (status, error) = answered(&app, get_request("/v1/responses")).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{error}");
    assert_eq!(error["error"]["type"], "invalid_request_error");
    assert!(error["error"]["message"].is_string());
    assert!(
        error.get("type").is_none(),
        "no Anthropic 'type' field: {error}"
    );
}
