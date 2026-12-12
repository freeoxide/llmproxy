//! Reasoning-token accounting through the engine: a provider-reported
//! usage whose output total already includes its reasoning subset is
//! billed once, and client dialects see the same token totals.

#![cfg(test)]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::http::{StatusCode, header};
use axum::routing::post;
use llm_proxy_adapters::{ClientWireFormat, ClientWireRequest};
use llm_proxy_core::{
    AppConfig, AuthStyle, ModelId, ModelPricing, ProviderAdapterConfig, ProviderConfig,
    ProviderRegistry, ProviderRouteKind, ProviderRoutesConfig, ServerConfig,
};
use llm_proxy_engine::{ClientDialect, Engine, EngineBuilder, EngineRequest, InboundRequest};
use llm_proxy_protocol::core::{
    CoreContent, CoreMessage, CoreRequest, CoreRole, ModelRef, SamplingOptions,
};
use llm_proxy_storage::{EventBus, ProxyEvent, RecordingBus};
use rust_decimal::Decimal;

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
    format!("http://{addr}/v1/chat/completions")
}

fn upstream() -> Router {
    Router::new().route(
        "/{*path}",
        post(|| async {
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                r#"{"id":"chatcmpl-1","object":"chat.completion","created":1,"model":"gpt-5","choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}],"usage":{"prompt_tokens":100,"completion_tokens":1000,"total_tokens":1100,"completion_tokens_details":{"reasoning_tokens":800}}}"#,
            )
        }),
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
            server_name: "reasoning-test".to_owned(),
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

fn provider(endpoint: String, reasoning: Decimal) -> ProviderConfig {
    let adapters = HashMap::from([(
        "chat".to_owned(),
        ProviderAdapterConfig {
            protocol: "openai_chat_completions".to_owned(),
            endpoint,
            headers: Arc::new(HashMap::new()),
            forward_inbound_headers: None,
            lossy: false,
        },
    )]);
    ProviderConfig {
        name: "fake-openai".to_owned(),
        api_key: secrecy::SecretString::from("upstream-key"),
        auth_style: AuthStyle::Bearer,
        passthrough_auth: false,
        api_keys: None,
        retry: None,
        egress: None,
        adapters,
        routes: ProviderRoutesConfig {
            messages: None,
            chat_completions: Some("chat".to_owned()),
            ..Default::default()
        },
        model_aliases: HashMap::new(),
        discovery: None,
        catalog: None,
        pricing: HashMap::from([(
            ModelId::new("gpt-5"),
            ModelPricing {
                input: Decimal::new(1, 3),
                output: Decimal::new(2, 3),
                reasoning,
                ..ModelPricing::default()
            },
        )]),
        concurrency: None,
        pricing_sync: None,
        prompt_cache: None,
    }
}

fn engine_request(dialect: ClientDialect, nonce: &str) -> EngineRequest {
    let wire = match dialect {
        ClientDialect::OpenAiChat => ClientWireRequest::new(
            ClientWireFormat::OpenAiChatCompletions,
            serde_json::json!({"model": "gpt-5", "messages": []}),
        ),
        _ => ClientWireRequest::new(ClientWireFormat::AnthropicMessages, serde_json::json!({})),
    };
    let core = CoreRequest {
        model: ModelRef {
            requested: "gpt-5".to_owned(),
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
        "fake-openai",
        ProviderRouteKind::ChatCompletions,
        dialect,
        core,
        InboundRequest {
            auth: None,
            headers: Default::default(),
            wire,
        },
    )
    .with_request_id(format!("req-reasoning-{nonce}"))
    .with_caller("laptop".to_owned())
    .with_body_hash(format!("hash-{nonce}"))
}

fn build(endpoint: String, reasoning: Decimal) -> (Engine, Arc<RecordingBus>) {
    let registry =
        ProviderRegistry::from_providers(vec![provider(endpoint, reasoning)]).expect("registry");
    let bus = Arc::new(RecordingBus::new());
    let engine = EngineBuilder::new(test_config())
        .providers(Arc::new(registry))
        .event_bus(Arc::clone(&bus) as Arc<dyn EventBus>)
        .build()
        .expect("engine");
    (engine, bus)
}

#[tokio::test]
async fn reasoning_tokens_are_billed_once_and_client_dialects_see_the_same_totals() {
    let endpoint = spawn_upstream(upstream()).await;
    let (engine, bus) = build(endpoint.clone(), Decimal::new(3, 3));

    let openai = engine
        .execute(engine_request(ClientDialect::OpenAiChat, "openai"))
        .await
        .expect("openai client served");
    assert_eq!(openai.core.usage.input_tokens, 100);
    assert_eq!(openai.core.usage.output_tokens, 1000);
    assert_eq!(openai.core.usage.reasoning_tokens, Some(800));

    let recorded_cost = bus
        .snapshot()
        .into_iter()
        .find_map(|event| match event {
            ProxyEvent::ResponseCompleted(row) => row.cost,
            _ => None,
        })
        .expect("a priced completion row");
    assert_eq!(recorded_cost.output, Decimal::new(400, 3));
    assert_eq!(recorded_cost.reasoning, Decimal::new(2400, 3));
    assert_eq!(recorded_cost.total, Decimal::new(2900, 3));

    let anthropic = engine
        .execute(engine_request(ClientDialect::Anthropic, "anthropic"))
        .await
        .expect("anthropic client served");
    let anthropic_wire =
        llm_proxy_protocol::client::anthropic::encode_response(anthropic.core.clone())
            .expect("anthropic encode");
    assert_eq!(anthropic_wire.usage.input_tokens, 100);
    assert_eq!(anthropic_wire.usage.output_tokens, 1000);
    assert_eq!(
        anthropic_wire.usage.input_tokens + anthropic_wire.usage.output_tokens,
        1100
    );

    let openai_wire = llm_proxy_protocol::client::openai_chat::encode_response(openai.core.clone())
        .expect("openai encode");
    let usage = openai_wire.usage.expect("openai usage");
    assert_eq!(usage.prompt_tokens, 100);
    assert_eq!(usage.completion_tokens, 1000);
    assert_eq!(usage.total_tokens, 1100);
    assert_eq!(
        usage
            .completion_tokens_details
            .and_then(|details| details.reasoning_tokens),
        Some(800)
    );

    // With no separate reasoning price, every output token is billed at
    // the output rate and the reasoning part of the cost is zero.
    let (unpriced_reasoning_engine, unpriced_bus) = build(endpoint, Decimal::ZERO);
    unpriced_reasoning_engine
        .execute(engine_request(ClientDialect::OpenAiChat, "flat"))
        .await
        .expect("flat-priced client served");
    let flat_cost = unpriced_bus
        .snapshot()
        .into_iter()
        .find_map(|event| match event {
            ProxyEvent::ResponseCompleted(row) => row.cost,
            _ => None,
        })
        .expect("a priced completion row");
    assert_eq!(flat_cost.output, Decimal::new(2000, 3));
    assert_eq!(flat_cost.reasoning, Decimal::ZERO);
    assert_eq!(flat_cost.total, Decimal::new(2100, 3));
}
