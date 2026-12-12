//! Failover admission through the engine: re-pricing budget-window holds
//! and re-checking the model allowlist when the ladder moves to a later
//! pool member (fake upstreams, in-memory backend).

#![cfg(test)]

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::http::{StatusCode, header};
use axum::routing::post;
use llm_proxy_adapters::{ClientWireFormat, ClientWireRequest};
use llm_proxy_core::{
    AppConfig, AuthConfig, AuthMode, AuthStyle, BudgetWindow, ClientKeySpec, KeyBudgetConfig,
    ModelId, ModelPricing, PoolConfig, ProviderAdapterConfig, ProviderConfig, ProviderRegistry,
    ProviderRouteKind, ProviderRoutesConfig, RetryConfig, ServerConfig, UnestimatableCostPolicy,
    WindowMetric, WindowPeriod,
};
use llm_proxy_engine::{
    ClientDialect, Engine, EngineBuilder, EngineRequest, InboundRequest, PolicyAdmission,
};
use llm_proxy_protocol::core::{
    CoreContent, CoreMessage, CoreRequest, CoreRole, ModelRef, SamplingOptions,
};
use llm_proxy_storage::{EventBus, RecordingBus};
use rust_decimal::Decimal;
use time::OffsetDateTime;

async fn spawn(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind upstream");
    let addr = listener.local_addr().expect("upstream addr");
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, app).await {
            tracing::trace!(%error, "upstream stopped");
        }
    });
    format!("http://{addr}/v1/messages")
}

fn ok_counting(calls: Arc<AtomicUsize>) -> Router {
    Router::new().route(
        "/{*path}",
        post(move || {
            let calls = Arc::clone(&calls);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "application/json")],
                    r#"{"id":"msg_1","type":"message","role":"assistant","content":[{"type":"text","text":"hello"}],"model":"m","stop_reason":"end_turn","stop_sequence":null,"usage":{"input_tokens":10,"output_tokens":4}}"#,
                )
            }
        }),
    )
}

fn failing_counting(calls: Arc<AtomicUsize>) -> Router {
    Router::new().route(
        "/{*path}",
        post(move || {
            let calls = Arc::clone(&calls);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    [(header::CONTENT_TYPE, "application/json")],
                    r#"{"error":"boom"}"#,
                )
            }
        }),
    )
}

fn test_config() -> AppConfig {
    AppConfig {
        server: ServerConfig {
            bind: "127.0.0.1:0".parse().expect("bind"),
            request_timeout: Duration::from_secs(30),
            shutdown_timeout: Duration::from_secs(5),
            log_level: "info".to_owned(),
            hot_reload: false,
            allowed_origins: None,
            server_name: "failover-admission-test".to_owned(),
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

fn member(
    name: &str,
    endpoint: String,
    pricing: Option<(&str, &str, &str)>,
    aliases: &[(&str, &str)],
) -> ProviderConfig {
    let adapters = HashMap::from([(
        "messages".to_owned(),
        ProviderAdapterConfig {
            protocol: "anthropic_messages".to_owned(),
            endpoint,
            headers: Arc::new(HashMap::new()),
            forward_inbound_headers: None,
            lossy: false,
        },
    )]);
    let pricing_map = pricing.map_or_else(HashMap::new, |(model, input, output)| {
        HashMap::from([(
            ModelId::new(model),
            ModelPricing {
                input: input.parse().expect("input price"),
                output: output.parse().expect("output price"),
                ..ModelPricing::default()
            },
        )])
    });
    ProviderConfig {
        name: name.to_owned(),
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
        model_aliases: aliases
            .iter()
            .map(|(requested, upstream)| ((*requested).to_owned(), (*upstream).to_owned()))
            .collect(),
        discovery: None,
        catalog: None,
        pricing: pricing_map,
        concurrency: None,
        pricing_sync: None,
        prompt_cache: None,
    }
}

fn pool(name: &str, members: &[&str]) -> PoolConfig {
    PoolConfig {
        name: name.to_owned(),
        members: members.iter().map(|member| (*member).to_owned()).collect(),
        strategy: Default::default(),
        weights: Default::default(),
        retry: RetryConfig {
            max_attempts: 1,
            backoff: Duration::from_millis(5),
            cooldown: Duration::ZERO,
            total_timeout: Duration::ZERO,
            hold: Duration::ZERO,
        },
        affinity: Default::default(),
        health: Default::default(),
    }
}

fn cost_window(max: &str) -> BudgetWindow {
    BudgetWindow {
        period: WindowPeriod::Day,
        days: None,
        hours: None,
        metric: WindowMetric::Cost,
        max: max.parse().expect("window max"),
        models: Vec::new(),
    }
}

fn auth(
    allow_models: &[&str],
    budget: Option<KeyBudgetConfig>,
    windows: Vec<BudgetWindow>,
) -> AuthConfig {
    AuthConfig {
        mode: AuthMode::ClientKeys,
        clients: HashMap::from([(
            "laptop".to_owned(),
            ClientKeySpec::Policy {
                verifier: secrecy::SecretString::from("$argon2id$v=19$m=8,t=1,p=1$c2FsdA$aGFzaA"),
                allow_models: allow_models
                    .iter()
                    .map(|model| (*model).to_owned())
                    .collect(),
                allow_providers: Vec::new(),
                limits: None,
                budget,
                windows,
            },
        )]),
        admin: None,
        legacy_bare_tokens: false,
    }
}

fn fixed_clock() -> OffsetDateTime {
    OffsetDateTime::parse(
        "2026-11-22T12:00:00Z",
        &time::format_description::well_known::Rfc3339,
    )
    .expect("fixed instant")
}

fn build(
    providers: Vec<ProviderConfig>,
    pools: Vec<PoolConfig>,
    auth: &AuthConfig,
) -> (Engine, Arc<RecordingBus>) {
    let registry = ProviderRegistry::from_parts(providers, pools).expect("registry");
    let instant = fixed_clock();
    let admission =
        Arc::new(PolicyAdmission::from_config(auth, &registry).with_clock(move || instant));
    let bus = Arc::new(RecordingBus::new());
    let engine = EngineBuilder::new(test_config())
        .providers(Arc::new(registry))
        .event_bus(Arc::clone(&bus) as Arc<dyn EventBus>)
        .admission(admission as Arc<dyn llm_proxy_engine::Admission>)
        .build()
        .expect("engine");
    (engine, bus)
}

fn engine_request(route: &str, requested: &str, nonce: &str) -> EngineRequest {
    let core = CoreRequest {
        model: ModelRef {
            requested: requested.to_owned(),
            upstream: None,
        },
        messages: vec![CoreMessage {
            role: CoreRole::User,
            content: vec![CoreContent::Text {
                text: format!("hello {nonce}"),
                cache: None,
            }],
        }],
        system: Vec::new(),
        tools: Vec::new(),
        tool_choice: None,
        sampling: SamplingOptions {
            max_tokens: Some(10),
            ..SamplingOptions::default()
        },
        stream: false,
        metadata: Default::default(),
        provider_hints: Default::default(),
    };
    EngineRequest::new(
        route,
        ProviderRouteKind::Messages,
        ClientDialect::Anthropic,
        core,
        InboundRequest {
            auth: None,
            headers: Default::default(),
            wire: ClientWireRequest::new(
                ClientWireFormat::AnthropicMessages,
                serde_json::json!({}),
            ),
        },
    )
    .with_request_id(format!("req-{nonce}"))
    .with_caller("laptop".to_owned())
    .with_body_hash(format!("hash-{nonce}"))
}

#[tokio::test]
async fn a_failover_past_the_cost_window_cap_is_skipped_not_served_at_zero() {
    let cheap_calls = Arc::new(AtomicUsize::new(0));
    let costly_calls = Arc::new(AtomicUsize::new(0));
    let cheap = spawn(failing_counting(Arc::clone(&cheap_calls))).await;
    let costly = spawn(ok_counting(Arc::clone(&costly_calls))).await;
    let (engine, _bus) = build(
        vec![
            member("cheap", cheap, Some(("m", "0", "0.001")), &[]),
            member("costly", costly, Some(("m", "0", "0.01")), &[]),
        ],
        vec![pool("pool", &["cheap", "costly"])],
        &auth(&[], None, vec![cost_window("0.05")]),
    );

    let error = engine
        .execute(engine_request("pool", "m", "cap"))
        .await
        .expect_err("the pricier member's 0.10 USD hold exceeds the 0.05 USD window");
    assert_eq!(error.status_code(), 402, "got {error:?}");
    assert_eq!(
        cheap_calls.load(Ordering::SeqCst),
        1,
        "the cheap member was tried"
    );
    assert_eq!(
        costly_calls.load(Ordering::SeqCst),
        0,
        "the pricier member must be skipped, never served into the window"
    );
}

#[tokio::test]
async fn a_failover_to_an_unpriced_member_is_refused_for_a_cost_window_key() {
    let costly_calls = Arc::new(AtomicUsize::new(0));
    let cheap = spawn(failing_counting(Arc::new(AtomicUsize::new(0)))).await;
    let costly = spawn(ok_counting(Arc::clone(&costly_calls))).await;
    let (engine, _bus) = build(
        vec![
            member("cheap", cheap, Some(("m", "0", "0.001")), &[]),
            member("costly", costly, None, &[]),
        ],
        vec![pool("pool", &["cheap", "costly"])],
        &auth(&[], None, vec![cost_window("1")]),
    );

    let error = engine
        .execute(engine_request("pool", "m", "unpriced"))
        .await
        .expect_err("the default unestimatable policy refuses the pricier fallback");
    assert_eq!(error.status_code(), 402, "got {error:?}");
    assert_eq!(costly_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn after_a_served_failover_the_window_spent_the_serving_members_price() {
    let costly_calls = Arc::new(AtomicUsize::new(0));
    let cheap = spawn(failing_counting(Arc::new(AtomicUsize::new(0)))).await;
    let costly = spawn(ok_counting(Arc::clone(&costly_calls))).await;
    let (engine, _bus) = build(
        vec![
            member("cheap", cheap, Some(("m", "0", "0.001")), &[]),
            member("costly", costly, Some(("m", "0", "0.01")), &[]),
        ],
        vec![pool("pool", &["cheap", "costly"])],
        // The first failover bills 0.04 USD. A second request reserves
        // 0.01 USD on the cheap member and would need a 0.10 USD hold on
        // the costly one: 0.04 spent + 0.10 held > 0.12, so it is refused
        // at the failover. Had the first answer settled at the cheap
        // member's 0.004 USD, the second would have been served.
        &auth(&[], None, vec![cost_window("0.12")]),
    );

    engine
        .execute(engine_request("pool", "m", "first"))
        .await
        .expect("the first failover fits and serves");
    assert_eq!(costly_calls.load(Ordering::SeqCst), 1);

    let error = engine
        .execute(engine_request("pool", "m", "second"))
        .await
        .expect_err("the window already spent the serving member's price");
    assert_eq!(error.status_code(), 402, "got {error:?}");
    assert_eq!(
        costly_calls.load(Ordering::SeqCst),
        1,
        "the second request never reaches the pricier member"
    );
}

async fn alias_pool(allow_models: &[&str]) -> (Engine, Arc<AtomicUsize>) {
    let costly_calls = Arc::new(AtomicUsize::new(0));
    let claude = spawn(failing_counting(Arc::new(AtomicUsize::new(0)))).await;
    let gpt = spawn(ok_counting(Arc::clone(&costly_calls))).await;
    let (engine, _bus) = build(
        vec![
            member(
                "a-claude",
                claude,
                Some(("claude-sonnet-4-6", "0", "0.001")),
                &[("fast", "claude-sonnet-4-6")],
            ),
            member(
                "b-gpt",
                gpt,
                Some(("gpt-5", "0", "0.001")),
                &[("fast", "gpt-5")],
            ),
        ],
        vec![pool("fast", &["a-claude", "b-gpt"])],
        &auth(allow_models, None, Vec::new()),
    );
    (engine, costly_calls)
}

#[tokio::test]
async fn a_failover_outside_the_model_allowlist_is_not_served() {
    let (engine, gpt_calls) = alias_pool(&["claude-*"]).await;
    let error = engine
        .execute(engine_request("fast", "fast", "denied"))
        .await
        .expect_err("the gpt member is outside this key's allowlist");
    assert_eq!(error.status_code(), 403, "got {error:?}");
    assert_eq!(gpt_calls.load(Ordering::SeqCst), 0);

    let (engine, gpt_calls) = alias_pool(&["claude-*", "gpt-*"]).await;
    engine
        .execute(engine_request("fast", "fast", "allowed"))
        .await
        .expect("a key allowing both models is served by the second");
    assert_eq!(gpt_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn an_unpriced_failover_serves_under_a_reserve_usd_budget() {
    let costly_calls = Arc::new(AtomicUsize::new(0));
    let cheap = spawn(failing_counting(Arc::new(AtomicUsize::new(0)))).await;
    let costly = spawn(ok_counting(Arc::clone(&costly_calls))).await;
    let budget = KeyBudgetConfig {
        usd_per_day: Decimal::new(10, 0),
        unestimatable: UnestimatableCostPolicy::ReserveUsd {
            usd: Decimal::new(2, 2),
        },
        assumed_max_output_tokens: 10,
    };
    let (engine, _bus) = build(
        vec![
            member("cheap", cheap, Some(("m", "0", "0.001")), &[]),
            member("costly", costly, None, &[]),
        ],
        vec![pool("pool", &["cheap", "costly"])],
        &auth(&[], Some(budget), vec![cost_window("1")]),
    );

    engine
        .execute(engine_request("pool", "m", "reserved"))
        .await
        .expect("the reserve-usd amount prices the unpriced failover");
    assert_eq!(costly_calls.load(Ordering::SeqCst), 1);
}
