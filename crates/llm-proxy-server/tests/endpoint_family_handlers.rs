//! Non-chat endpoint families (plan 09 step 7, audit conflict 16) end to
//! end: each family handler resolves its route through the provider
//! registry, admits through the same step the chat pipeline uses,
//! forwards with the provider's credential and the surgical edit (model
//! aliasing), and writes usage rows. Audio and file bodies pass through
//! verbatim; unknown JSON fields survive. Requests keep the client's
//! method and query, answers keep the upstream's status and content
//! type, and upstream failures follow the one client-status policy.
//!
//! The fake upstream answers the way the real implementations do (see
//! `live_families.rs`, which runs the same shapes against them).

#![cfg(test)]
#![cfg(feature = "endpoint-families")]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::http::{HeaderMap, Method, Request, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use llm_proxy_adapters::ProviderAdapterRegistry;
use llm_proxy_core::{
    AppConfig, AuthMode, AuthStyle, ClientKeySpec, KeyBudgetConfig, KeyWindowLimits, ModelId,
    ModelPricing, ProviderAdapterConfig, ProviderConfig, ProviderRegistry, ProviderRouteKind,
    ProviderRoutesConfig, ServerConfig, UnestimatableCostPolicy,
};
use llm_proxy_server::{AppState, BuildInfo, build_router};
use llm_proxy_storage::{ProxyEvent, RecordingBus};
use llm_proxy_transport::ProxyClient;
use rust_decimal::Decimal;
use tokio::sync::Mutex;
use tower::ServiceExt;

/// One request as the upstream saw it.
#[derive(Debug, Clone)]
struct Seen {
    method: Method,
    path: String,
    query: Option<String>,
    auth: String,
    content_types: Vec<String>,
    /// Every header as `(lowercased name, value)`, repeated names included.
    headers: Vec<(String, String)>,
    body: Bytes,
}

impl Seen {
    /// First value the upstream saw for `name` (names arrive lowercased).
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(seen_name, _)| seen_name == name)
            .map(|(_, value)| value.as_str())
    }
}

type Capture = Arc<Mutex<Vec<Seen>>>;

/// What the fake answers for a path: the real servers' shapes for the
/// families, and scripted failures for the paths that name one.
fn answer(path: &str) -> Response {
    let json = |status: StatusCode, body: &'static str| {
        (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
    };
    if path.ends_with("audio/speech") {
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "audio/wav")],
            &b"RIFF\x24\x00\x00\x00WAVEfmt "[..],
        )
            .into_response();
    }
    if path.ends_with("audio/transcriptions") {
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
            "the quick brown fox",
        )
            .into_response();
    }
    if path.ends_with("/content") {
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "application/octet-stream"),
                (
                    header::CONTENT_DISPOSITION,
                    "attachment; filename=\"in.jsonl\"",
                ),
            ],
            "{\"custom_id\":\"a\"}\n",
        )
            .into_response();
    }
    if path.contains("missing") {
        return json(
            StatusCode::NOT_FOUND,
            r#"{"error":{"message":"No such File object: file-missing","type":"invalid_request_error"}}"#,
        );
    }
    if path.contains("rejected") {
        return json(
            StatusCode::BAD_REQUEST,
            r#"{"error":{"message":"upstream-private detail: purpose must be batch"}}"#,
        );
    }
    if path.contains("denied") {
        return json(
            StatusCode::UNAUTHORIZED,
            r#"{"error":{"message":"Incorrect API key provided: sk-ups*****-key"}}"#,
        );
    }
    if path.contains("throttled") {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            [
                (header::CONTENT_TYPE, "application/json"),
                (header::RETRY_AFTER, "7"),
            ],
            r#"{"error":{"message":"slow down"}}"#,
        )
            .into_response();
    }
    if path.contains("notthere") {
        return json(StatusCode::NOT_FOUND, r#"{"detail":"Not Found"}"#);
    }
    if path.contains("created") {
        return json(StatusCode::CREATED, r#"{"id":"thing_1","object":"thing"}"#);
    }
    if path.contains("gone") {
        return StatusCode::NO_CONTENT.into_response();
    }
    if path.contains("stream") {
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/event-stream")],
            "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n",
        )
            .into_response();
    }
    json(
        StatusCode::OK,
        r#"{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.1,0.2]}],"model":"text-embedding-3-small","usage":{"prompt_tokens":5,"total_tokens":5}}"#,
    )
}

async fn spawn_upstream() -> (String, Capture) {
    let captured: Capture = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&captured);
    let app = Router::new().route(
        "/{*path}",
        axum::routing::any(
            move |method: Method,
                  path: axum::extract::Path<String>,
                  uri: Uri,
                  headers: HeaderMap,
                  body: Bytes| {
                let sink = Arc::clone(&sink);
                async move {
                    let header_text = |name: header::HeaderName| {
                        headers
                            .get(name)
                            .and_then(|value| value.to_str().ok())
                            .unwrap_or_default()
                            .to_owned()
                    };
                    let mut seen_headers: Vec<(String, String)> = Vec::new();
                    for (name, value) in headers.iter() {
                        let Ok(text) = value.to_str() else {
                            continue;
                        };
                        seen_headers.push((name.as_str().to_owned(), text.to_owned()));
                    }
                    sink.lock().await.push(Seen {
                        method,
                        path: path.to_string(),
                        query: uri.query().map(str::to_owned),
                        auth: header_text(header::AUTHORIZATION),
                        content_types: headers
                            .get_all(header::CONTENT_TYPE)
                            .iter()
                            .filter_map(|value| value.to_str().ok().map(str::to_owned))
                            .collect(),
                        headers: seen_headers,
                        body: body.clone(),
                    });
                    answer(&path)
                }
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind upstream");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, app).await {
            tracing::trace!(%error, "fake upstream stopped");
        }
    });
    (format!("http://{addr}"), captured)
}

/// Each family at its own endpoint under `base`, as a real provider
/// lays them out, and the native route over `base` itself.
fn provider_config(base: &str) -> ProviderConfig {
    let mut adapters: HashMap<String, ProviderAdapterConfig> = HashMap::new();
    for (family, path) in [
        (ProviderRouteKind::Embeddings, "embeddings"),
        (ProviderRouteKind::Rerank, "rerank"),
        (
            ProviderRouteKind::AudioTranscriptions,
            "audio/transcriptions",
        ),
        (ProviderRouteKind::AudioSpeech, "audio/speech"),
        (ProviderRouteKind::ImagesGenerations, "images/generations"),
        (ProviderRouteKind::Files, "files"),
        (ProviderRouteKind::Batches, "batches"),
    ] {
        adapters.insert(
            format!("{family:?}"),
            ProviderAdapterConfig {
                protocol: "openai_chat_completions".to_owned(),
                endpoint: format!("{base}/v1/{path}"),
                headers: Arc::new(HashMap::new()),
                forward_inbound_headers: None,
                lossy: false,
            },
        );
    }
    adapters.insert(
        "Native".to_owned(),
        ProviderAdapterConfig {
            protocol: "openai_chat_completions".to_owned(),
            endpoint: base.to_owned(),
            headers: Arc::new(HashMap::new()),
            forward_inbound_headers: None,
            lossy: false,
        },
    );
    let mut model_aliases = HashMap::new();
    model_aliases.insert(
        "embed-small".to_owned(),
        "text-embedding-3-small".to_owned(),
    );
    model_aliases.insert("voice".to_owned(), "tts-1-hd".to_owned());
    ProviderConfig {
        name: "fake".to_owned(),
        api_key: secrecy::SecretString::from("sk-upstream-key"),
        auth_style: AuthStyle::Bearer,
        passthrough_auth: false,
        api_keys: None,
        retry: None,
        egress: None,
        adapters,
        routes: ProviderRoutesConfig {
            messages: None,
            chat_completions: None,
            responses: None,
            generate_content: None,
            embeddings: Some("Embeddings".to_owned()),
            rerank: Some("Rerank".to_owned()),
            audio_transcriptions: Some("AudioTranscriptions".to_owned()),
            audio_speech: Some("AudioSpeech".to_owned()),
            images_generations: Some("ImagesGenerations".to_owned()),
            files: Some("Files".to_owned()),
            batches: Some("Batches".to_owned()),
            native: Some("Native".to_owned()),
        },
        model_aliases,
        discovery: None,
        catalog: None,
        pricing: Default::default(),
        concurrency: None,
        pricing_sync: None,
        prompt_cache: None,
    }
}

fn state(config: AppConfig, registry: ProviderRegistry, bus: Arc<RecordingBus>) -> AppState {
    AppState::new(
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
    )
    .expect("app state")
    .with_event_bus(bus)
}

fn base_config() -> AppConfig {
    AppConfig {
        server: ServerConfig {
            bind: "127.0.0.1:0".parse().expect("bind"),
            request_timeout: Duration::from_secs(30),
            shutdown_timeout: Duration::from_secs(5),
            log_level: "info".to_owned(),
            hot_reload: false,
            allowed_origins: None,
            server_name: "families-test".to_owned(),
            rate_limit_rpm: 10_000,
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

fn app_over(config: ProviderConfig) -> (Router, Arc<RecordingBus>) {
    let registry = ProviderRegistry::from_providers(vec![config]).expect("registry builds");
    let bus = Arc::new(RecordingBus::new());
    let app = build_router(state(base_config(), registry, Arc::clone(&bus)));
    (app, bus)
}

/// A PHC verifier for `secret`, as `[auth.clients]` stores them (the
/// same one-argon2-run shape `ManagedKeys::create` produces).
fn phc_of(secret: &str) -> secrecy::SecretString {
    use argon2::PasswordHasher as _;
    secrecy::SecretString::from(
        argon2::Argon2::default()
            .hash_password(secret.as_bytes())
            .expect("phc")
            .to_string(),
    )
}

async fn fixture() -> (Router, Capture, Arc<RecordingBus>) {
    let (endpoint, captured) = spawn_upstream().await;
    let (app, bus) = app_over(provider_config(&endpoint));
    (app, captured, bus)
}

async fn call(
    app: &Router,
    method: &str,
    uri: &str,
    content_type: Option<&str>,
    body: &'static [u8],
) -> Response {
    let mut request = Request::builder().method(method).uri(uri);
    if let Some(content_type) = content_type {
        request = request.header(header::CONTENT_TYPE, content_type);
    }
    app.clone()
        .oneshot(request.body(Body::from(body)).expect("request"))
        .await
        .expect("served")
}

async fn body_of(response: Response) -> Bytes {
    axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .expect("body")
}

fn header_of(response: &Response, name: header::HeaderName) -> &str {
    response
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
}

#[tokio::test]
async fn embeddings_routes_through_with_the_model_alias_and_credential() {
    let (app, captured, bus) = fixture().await;
    let body = r#"{"model":"embed-small","input":["hello"],"vendor_extra_field":true}"#;
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/providers/fake/v1/embeddings")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body))
                .expect("request"),
        )
        .await
        .expect("served");
    assert_eq!(response.status(), StatusCode::OK);

    let requests = captured.lock().await;
    let seen = &requests[0];
    assert_eq!(
        seen.path, "v1/embeddings",
        "routed to the configured family endpoint"
    );
    assert_eq!(
        seen.auth, "Bearer sk-upstream-key",
        "the provider credential"
    );
    assert_eq!(seen.content_types, vec!["application/json".to_owned()]);
    let parsed: serde_json::Value = serde_json::from_slice(&seen.body).expect("json");
    assert_eq!(
        parsed["model"].as_str(),
        Some("text-embedding-3-small"),
        "the requested model is aliased for egress"
    );
    assert_eq!(
        parsed["vendor_extra_field"].as_bool(),
        Some(true),
        "unknown fields survive (the same-dialect rule)"
    );
    drop(requests);

    // Usage rows: family-scoped route kind, the requested model kept.
    let events = bus.snapshot();
    let request_row = events
        .iter()
        .find_map(|event| match event {
            ProxyEvent::RequestReceived(row) => Some(row),
            _ => None,
        })
        .expect("request row");
    assert_eq!(request_row.route_kind, "embeddings");
    assert_eq!(request_row.model.requested, "embed-small");
    let completed = events
        .iter()
        .find_map(|event| match event {
            ProxyEvent::ResponseCompleted(row) => Some(row),
            _ => None,
        })
        .expect("completed row");
    // The upstream answered usage {prompt_tokens: 5, total_tokens: 5};
    // the row must carry it as provider-reported, not synthetic zero —
    // settlement and the ledger count family traffic through it.
    assert_eq!(completed.usage.input_tokens, 5);
    assert_eq!(
        completed.usage.provenance,
        llm_proxy_protocol::core::UsageProvenance::ProviderReported,
        "the family's reported tokens reach the ledger row"
    );
}

/// Family forwarding goes through the one runtime filter the chat
/// pipeline uses: the allowlist selects, the shared never-forwarded set
/// still wins, and a name that survives validation has no private side
/// channel into the upstream request.
#[tokio::test]
async fn family_forwarding_honours_allowlist_and_never_forwarded_set() {
    let (endpoint, captured) = spawn_upstream().await;
    let mut config = provider_config(&endpoint);
    let adapter = config
        .adapters
        .get_mut("Embeddings")
        .expect("embeddings adapter");
    // Set directly, bypassing config validation: the runtime filter is
    // what must hold even when an allowlist names a protected header.
    adapter.forward_inbound_headers = Some(vec![
        "x-custom-trace".to_owned(),
        "browser-use".to_owned(),
        "origin".to_owned(),
    ]);
    let (app, _bus) = app_over(config);
    let body = r#"{"model":"embed-small","input":["hello"]}"#;
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/providers/fake/v1/embeddings")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-custom-trace", "trace-123")
                .header("browser-use", "desktop")
                .header(header::ORIGIN, "https://app.example")
                .body(Body::from(body))
                .expect("request"),
        )
        .await
        .expect("served");
    assert_eq!(response.status(), StatusCode::OK);

    let requests = captured.lock().await;
    let seen = &requests[0];
    assert_eq!(seen.path, "v1/embeddings");
    assert_eq!(
        seen.header("x-custom-trace"),
        Some("trace-123"),
        "the allowlisted safe header is forwarded verbatim"
    );
    assert!(
        seen.header("browser-use").is_none(),
        "browser-* headers are never forwarded, even when allowlisted"
    );
    assert!(
        seen.header("origin").is_none(),
        "origin is never forwarded, even when allowlisted"
    );
}

/// The admission half of the family usage fix: a tpm-limited key must be
/// throttled by the usage its family calls report. The fake upstream
/// answers `usage {prompt_tokens: 5, total_tokens: 5}`; the small body
/// reserves 12 estimated input tokens (47 outbound bytes, chars/4), so
/// with tpm = 20 the reservation alone fits the window twice and the
/// third call inside the minute — 10 reported tokens plus its own 12 — is
/// refused before any upstream call.
#[tokio::test]
async fn a_tpm_limited_key_is_throttled_by_reported_family_usage() {
    let (endpoint, _captured) = spawn_upstream().await;
    let mut config = base_config();
    config.auth.mode = AuthMode::ClientKeys;
    config.auth.clients.insert(
        "klimited".to_owned(),
        ClientKeySpec::Policy {
            verifier: phc_of("fam-secret"),
            allow_models: vec![],
            allow_providers: vec![],
            limits: Some(KeyWindowLimits {
                rpm: None,
                tpm: Some(20),
                rpd: None,
            }),
            budget: None,
            windows: Vec::new(),
        },
    );
    let registry =
        ProviderRegistry::from_providers(vec![provider_config(&endpoint)]).expect("registry");
    let bus = Arc::new(RecordingBus::new());
    // The token window resets on the calendar minute; a wall clock could
    // roll the minute over between the first and third call and admit the
    // third spuriously. A fixed clock keeps the whole sequence inside one
    // window. The admission step is still the production
    // PolicyAdmission::from_config over this config's key policies.
    let admission = llm_proxy_engine::PolicyAdmission::from_config(&config.auth, &registry)
        .with_clock(|| {
            time::OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("fixed instant")
        });
    let app =
        build_router(state(config, registry, Arc::clone(&bus)).with_admission(Arc::new(admission)));

    for (call, expected) in [
        (1, StatusCode::OK),
        (2, StatusCode::OK),
        (3, StatusCode::TOO_MANY_REQUESTS),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/providers/fake/v1/embeddings")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, "Bearer klimited.fam-secret")
                    .body(Body::from(
                        br#"{"model":"embed-small","input":"hi"}"#.to_vec(),
                    ))
                    .expect("request"),
            )
            .await
            .expect("served");
        assert_eq!(
            response.status(),
            expected,
            "call {call}: 5 reported tokens per call against a tpm of 20 throttles the third"
        );
    }
    // The throttled call never reached the upstream but is still
    // accounted as an attributed refusal pair.
    let events = bus.snapshot();
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, ProxyEvent::ResponseFailed(_)))
            .count(),
        1,
        "the throttled call wrote a failure row"
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, ProxyEvent::RequestReceived(_)))
            .count(),
        3,
        "every call, refused or not, wrote its request row"
    );
}

/// An admission step that records every reservation's input estimate and
/// admits everything, so a test can observe exactly what the family spine
/// claimed before any real policy runs.
#[derive(Debug, Default)]
struct RecordingAdmission {
    estimates: std::sync::Mutex<Vec<u64>>,
}

impl RecordingAdmission {
    fn estimates(&self) -> Vec<u64> {
        self.estimates.lock().expect("estimates lock").clone()
    }
}

#[async_trait::async_trait]
impl llm_proxy_engine::Admission for RecordingAdmission {
    async fn reserve(
        &self,
        claim: &llm_proxy_engine::AdmissionClaim<'_>,
    ) -> Result<llm_proxy_engine::AdmissionTicket, llm_proxy_engine::EngineError> {
        self.estimates
            .lock()
            .expect("estimates lock")
            .push(claim.estimated_input_tokens);
        Ok(llm_proxy_engine::AdmissionTicket::default())
    }
}

/// A 4,000-byte JSON embeddings body: the un-aliased upstream model name
/// plus filler input, so the surgical model-alias edit leaves the length
/// untouched and the reservation estimate is exactly chars/4 of 4,000.
fn embeddings_body_of_4000_bytes() -> Vec<u8> {
    let prefix = r#"{"model":"text-embedding-3-small","input":""#;
    let suffix = r#""}"#;
    let filler = "x".repeat(4_000 - prefix.len() - suffix.len());
    let body = format!("{prefix}{filler}{suffix}");
    assert_eq!(body.len(), 4_000, "the fixture body is exactly 4,000 bytes");
    body.into_bytes()
}

/// JSON family bodies reserve a real input estimate: 4,000 bytes of body
/// must claim 1,000 input tokens at reservation time, not the zero that
/// let a burst of large embeddings pass every TPM window check.
#[tokio::test]
async fn a_json_family_call_reserves_an_input_estimate_from_the_body() {
    let (endpoint, _captured) = spawn_upstream().await;
    let registry =
        ProviderRegistry::from_providers(vec![provider_config(&endpoint)]).expect("registry");
    let admission = Arc::new(RecordingAdmission::default());
    let app = build_router(
        state(base_config(), registry, Arc::new(RecordingBus::new()))
            .with_admission(Arc::clone(&admission) as Arc<dyn llm_proxy_engine::Admission>),
    );

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/providers/fake/v1/embeddings")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(embeddings_body_of_4000_bytes()))
                .expect("request"),
        )
        .await
        .expect("served");
    assert_eq!(response.status(), StatusCode::OK);

    assert_eq!(
        admission.estimates(),
        vec![1_000],
        "the reservation carries ceil(body bytes / 4) input tokens"
    );
}

/// Opaque byte bodies (a multipart audio upload) are not tokenizable
/// text: they reserve zero input tokens, and settlement charges the
/// provider-reported usage.
#[tokio::test]
async fn a_binary_family_call_reserves_no_input_estimate() {
    let (endpoint, _captured) = spawn_upstream().await;
    let registry =
        ProviderRegistry::from_providers(vec![provider_config(&endpoint)]).expect("registry");
    let admission = Arc::new(RecordingAdmission::default());
    let app = build_router(
        state(base_config(), registry, Arc::new(RecordingBus::new()))
            .with_admission(Arc::clone(&admission) as Arc<dyn llm_proxy_engine::Admission>),
    );

    let multipart =
        b"--boundary\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.wav\"\r\n\r\nRIFF-bytes\r\n--boundary--\r\n";
    let response = call(
        &app,
        "POST",
        "/providers/fake/v1/audio/transcriptions",
        Some("multipart/form-data; boundary=boundary"),
        multipart,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);

    assert_eq!(
        admission.estimates(),
        vec![0],
        "audio bytes are not tokens: the reservation stays at zero"
    );
}

/// End to end: a key whose TPM window is 500 tokens cannot send a
/// 4,000-byte embeddings body (1,000 estimated input tokens); the
/// reservation refuses it 429 before any upstream call.
#[tokio::test]
async fn a_tpm_window_refuses_a_large_json_family_body_before_the_upstream() {
    let (endpoint, captured) = spawn_upstream().await;
    let mut config = base_config();
    config.auth.mode = AuthMode::ClientKeys;
    config.auth.clients.insert(
        "ktight".to_owned(),
        ClientKeySpec::Policy {
            verifier: phc_of("fam-secret"),
            allow_models: vec![],
            allow_providers: vec![],
            limits: Some(KeyWindowLimits {
                rpm: None,
                tpm: Some(500),
                rpd: None,
            }),
            budget: None,
            windows: Vec::new(),
        },
    );
    let registry =
        ProviderRegistry::from_providers(vec![provider_config(&endpoint)]).expect("registry");
    let app = build_router(state(config, registry, Arc::new(RecordingBus::new())));

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/providers/fake/v1/embeddings")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, "Bearer ktight.fam-secret")
                .body(Body::from(embeddings_body_of_4000_bytes()))
                .expect("request"),
        )
        .await
        .expect("served");
    assert_eq!(
        response.status(),
        StatusCode::TOO_MANY_REQUESTS,
        "1,000 estimated input tokens against tpm 500 refuse the call at reservation"
    );
    assert_eq!(
        captured.lock().await.len(),
        0,
        "the refused call never reached the upstream"
    );
}

#[tokio::test]
async fn rerank_and_images_and_batches_share_the_spine() {
    let (app, captured, _bus) = fixture().await;
    for uri in [
        "/providers/fake/v1/rerank",
        "/providers/fake/v1/images/generations",
        "/providers/fake/v1/batches",
    ] {
        let response = call(
            &app,
            "POST",
            uri,
            Some("application/json"),
            br#"{"model":"embed-small"}"#,
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK, "{uri}");
    }
    assert_eq!(captured.lock().await.len(), 3, "each family routed once");
}

#[tokio::test]
async fn audio_bodies_pass_through_verbatim_with_their_content_type() {
    let (app, captured, _bus) = fixture().await;
    // A synthetic multipart body; the proxy must not rewrite it.
    let multipart = b"--boundary\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.wav\"\r\n\r\nRIFF-bytes\r\n--boundary--\r\n";
    let response = call(
        &app,
        "POST",
        "/providers/fake/v1/audio/transcriptions",
        Some("multipart/form-data; boundary=boundary"),
        multipart,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        header_of(&response, header::CONTENT_TYPE).starts_with("text/plain"),
        "a plain-text transcript keeps its content type"
    );
    assert_eq!(body_of(response).await.as_ref(), b"the quick brown fox");
    let requests = captured.lock().await;
    let seen = &requests[0];
    assert_eq!(
        seen.content_types,
        vec!["multipart/form-data; boundary=boundary".to_owned()],
        "the client's boundary survives, sent once"
    );
    assert_eq!(
        seen.body.as_ref(),
        multipart,
        "audio bytes are forwarded verbatim"
    );
}

#[tokio::test]
async fn speech_is_a_json_request_aliased_and_answered_with_the_upstreams_audio() {
    let (app, captured, _bus) = fixture().await;
    let response = call(
        &app,
        "POST",
        "/providers/fake/v1/audio/speech",
        Some("application/json"),
        br#"{"model":"voice","input":"hello","voice":"alloy","response_format":"wav"}"#,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        header_of(&response, header::CONTENT_TYPE),
        "audio/wav",
        "the audio is not relabelled as JSON"
    );
    assert_eq!(
        body_of(response).await.as_ref(),
        b"RIFF\x24\x00\x00\x00WAVEfmt "
    );
    let requests = captured.lock().await;
    let sent: serde_json::Value = serde_json::from_slice(&requests[0].body).expect("json");
    assert_eq!(
        sent["model"].as_str(),
        Some("tts-1-hd"),
        "speech requests are JSON, so the alias applies"
    );
}

#[tokio::test]
async fn file_and_batch_resources_keep_the_clients_method_and_query() {
    let (app, captured, _bus) = fixture().await;
    let exchanges = [
        ("GET", "/providers/fake/v1/files?purpose=batch&limit=2"),
        ("GET", "/providers/fake/v1/files/file-abc"),
        ("GET", "/providers/fake/v1/files/file-abc/content"),
        ("DELETE", "/providers/fake/v1/files/file-abc"),
        ("GET", "/providers/fake/v1/batches?limit=1&after=batch_0"),
        ("GET", "/providers/fake/v1/batches/batch_1"),
        ("POST", "/providers/fake/v1/batches/batch_1/cancel"),
    ];
    for (method, uri) in exchanges {
        let response = call(&app, method, uri, None, b"").await;
        assert_eq!(response.status(), StatusCode::OK, "{method} {uri}");
    }
    let seen: Vec<(String, String, Option<String>, Vec<String>, usize)> = captured
        .lock()
        .await
        .iter()
        .map(|s| {
            (
                s.method.to_string(),
                s.path.clone(),
                s.query.clone(),
                s.content_types.clone(),
                s.body.len(),
            )
        })
        .collect();
    let bodiless = |method: &str, path: &str, query: Option<&str>| {
        (
            method.to_owned(),
            path.to_owned(),
            query.map(str::to_owned),
            Vec::<String>::new(),
            0,
        )
    };
    assert_eq!(
        seen,
        vec![
            bodiless("GET", "v1/files", Some("purpose=batch&limit=2")),
            bodiless("GET", "v1/files/file-abc", None),
            bodiless("GET", "v1/files/file-abc/content", None),
            bodiless("DELETE", "v1/files/file-abc", None),
            bodiless("GET", "v1/batches", Some("limit=1&after=batch_0")),
            bodiless("GET", "v1/batches/batch_1", None),
            bodiless("POST", "v1/batches/batch_1/cancel", None),
        ]
    );
}

#[tokio::test]
async fn a_file_download_keeps_the_upstreams_content_headers() {
    let (app, _captured, _bus) = fixture().await;
    let response = call(
        &app,
        "GET",
        "/providers/fake/v1/files/file-abc/content",
        None,
        b"",
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        header_of(&response, header::CONTENT_TYPE),
        "application/octet-stream"
    );
    assert_eq!(
        header_of(&response, header::CONTENT_DISPOSITION),
        "attachment; filename=\"in.jsonl\""
    );
    assert_eq!(body_of(response).await.as_ref(), b"{\"custom_id\":\"a\"}\n");
}

#[tokio::test]
async fn the_endpoint_query_survives_and_the_resource_goes_before_it() {
    // Azure-style endpoints carry their API version in the query.
    let (endpoint, captured) = spawn_upstream().await;
    let mut config = provider_config(&endpoint);
    for adapter in config.adapters.values_mut() {
        adapter.endpoint = format!("{}?api-version=2024-10-21", adapter.endpoint);
    }
    let (app, _bus) = app_over(config);

    let response = call(
        &app,
        "POST",
        "/providers/fake/v1/batches/batch_1/cancel",
        None,
        b"",
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let response = call(&app, "GET", "/providers/fake/v1/files?limit=5", None, b"").await;
    assert_eq!(response.status(), StatusCode::OK);

    let seen: Vec<(String, Option<String>)> = captured
        .lock()
        .await
        .iter()
        .map(|s| (s.path.clone(), s.query.clone()))
        .collect();
    assert_eq!(
        seen,
        vec![
            (
                "v1/batches/batch_1/cancel".to_owned(),
                Some("api-version=2024-10-21".to_owned())
            ),
            (
                "v1/files".to_owned(),
                Some("api-version=2024-10-21&limit=5".to_owned())
            ),
        ]
    );
}

#[tokio::test]
async fn resource_paths_that_could_leave_the_family_are_refused() {
    let (app, captured, bus) = fixture().await;
    for (method, uri) in [
        (
            "POST",
            "/providers/fake/v1/batches/..%2F..%2Fchat%2Fcompletions",
        ),
        ("POST", "/providers/fake/v1/batches/b/../../embeddings"),
        ("GET", "/providers/fake/v1/files/%2e%2e/%2e%2e/models"),
        ("GET", "/providers/fake/v1/files/file-abc%3Fpurpose=x"),
    ] {
        let response = call(&app, method, uri, None, b"").await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{method} {uri}");
        let body: serde_json::Value =
            serde_json::from_slice(&body_of(response).await).expect("json error");
        assert_eq!(
            body["error"]["type"].as_str(),
            Some("invalid_request_error"),
            "an OpenAI-shaped error: {body}"
        );
    }
    assert!(
        captured.lock().await.is_empty(),
        "nothing outside the family endpoint reached the upstream"
    );
    // Each refusal writes an attributed pair: a RequestReceived naming
    // the caller, provider and route kind, then the failure row.
    let events = bus.snapshot();
    let requests = events
        .iter()
        .filter(|event| matches!(event, ProxyEvent::RequestReceived(_)))
        .count();
    let failures = events
        .iter()
        .filter(|event| matches!(event, ProxyEvent::ResponseFailed(_)))
        .count();
    assert_eq!(requests, 4, "every refused call leaves a request row");
    assert_eq!(failures, 4, "every refused call leaves a failure row");
    assert_eq!(events.len(), 8, "nothing else: {events:?}");
    assert!(
        events.iter().all(|event| match event {
            ProxyEvent::RequestReceived(row) => {
                row.provider == "fake" && (row.route_kind == "files" || row.route_kind == "batches")
            }
            _ => true,
        }),
        "the request rows carry the caller's provider and route kind"
    );
}

#[tokio::test]
async fn upstream_failures_follow_the_one_client_status_policy() {
    let (endpoint, _captured) = spawn_upstream().await;
    let mut config = provider_config(&endpoint);
    // Point three families at scripted failures.
    for (name, path) in [
        ("Rerank", "rejected"),
        ("ImagesGenerations", "denied"),
        ("Embeddings", "throttled"),
    ] {
        if let Some(adapter) = config.adapters.get_mut(name) {
            adapter.endpoint = format!("{endpoint}/{path}");
        }
    }
    let (app, _bus) = app_over(config);
    let post = |uri: &'static str| call(&app, "POST", uri, Some("application/json"), b"{}");

    // A client-fixable 400 passes through, without the upstream's text.
    let rejected = post("/providers/fake/v1/rerank").await;
    assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        header_of(&rejected, "x-should-retry".parse().expect("name")),
        "false"
    );
    let text = String::from_utf8_lossy(&body_of(rejected).await).into_owned();
    assert!(
        !text.contains("upstream-private"),
        "no upstream body: {text}"
    );

    // The operator's credential failing is the proxy's problem: 502,
    // and the upstream's key hint never reaches the client.
    let denied = post("/providers/fake/v1/images/generations").await;
    assert_eq!(denied.status(), StatusCode::BAD_GATEWAY);
    let text = String::from_utf8_lossy(&body_of(denied).await).into_owned();
    assert!(!text.contains("sk-ups"), "no key hint: {text}");

    // A rate limit passes through with the upstream's reset advice.
    let throttled = post("/providers/fake/v1/embeddings").await;
    assert_eq!(throttled.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(header_of(&throttled, header::RETRY_AFTER), "7");
}

#[tokio::test]
async fn an_unknown_upstream_resource_is_a_404_not_an_upstream_fault() {
    let (endpoint, _captured) = spawn_upstream().await;
    let mut config = provider_config(&endpoint);
    if let Some(adapter) = config.adapters.get_mut("Embeddings") {
        adapter.endpoint = format!("{endpoint}/notthere");
    }
    let (app, _bus) = app_over(config);

    // The client named a resource the provider does not have.
    for (method, uri) in [
        ("GET", "/providers/fake/v1/files/file-missing"),
        ("POST", "/providers/fake/v1/batches/batch_missing/cancel"),
    ] {
        let response = call(&app, method, uri, None, b"").await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{method} {uri}");
        assert_eq!(
            header_of(&response, "x-should-retry".parse().expect("name")),
            "false"
        );
    }

    // A collection endpoint that 404s is a misconfigured upstream, which
    // is still the proxy's fault.
    let misrouted = call(
        &app,
        "POST",
        "/providers/fake/v1/embeddings",
        Some("application/json"),
        b"{}",
    )
    .await;
    assert_eq!(misrouted.status(), StatusCode::BAD_GATEWAY);
}

#[tokio::test]
async fn a_provider_with_egress_sends_its_family_traffic_through_its_proxy() {
    // [provider.egress]: the engine routes this provider's chat traffic
    // through its forward proxy, so its family calls must go there too,
    // never directly. The upstream host does not resolve; only the proxy
    // can answer.
    let proxy = Router::new().fallback(|uri: Uri| async move {
        (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            serde_json::json!({ "proxied": uri.to_string() }).to_string(),
        )
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind proxy");
    let proxy_addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, proxy).await {
            tracing::trace!(%error, "fake egress proxy stopped");
        }
    });

    let config = provider_config("http://egress-upstream.invalid");
    let registry = ProviderRegistry::from_providers(vec![config]).expect("registry builds");
    let egress = ProxyClient::try_with_egress_proxy(&format!("http://{proxy_addr}"))
        .expect("egress client builds");
    let bus = Arc::new(RecordingBus::new());
    let app = build_router(
        state(base_config(), registry, Arc::clone(&bus))
            .with_egress_clients(HashMap::from([("fake".to_owned(), Arc::new(egress))])),
    );

    let response = call(
        &app,
        "POST",
        "/providers/fake/v1/embeddings",
        Some("application/json"),
        br#"{"model":"embed-small","input":"hi"}"#,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body: serde_json::Value = serde_json::from_slice(&body_of(response).await).expect("json");
    assert_eq!(
        body["proxied"].as_str(),
        Some("http://egress-upstream.invalid/v1/embeddings"),
        "the family call went through the provider's egress proxy"
    );
}

#[tokio::test]
async fn a_passthrough_provider_gets_the_clients_own_key_on_family_calls() {
    let (endpoint, captured) = spawn_upstream().await;
    let mut config = provider_config(&endpoint);
    config.passthrough_auth = true;
    config.api_key = secrecy::SecretString::from("sk-operator-key-never-sent");
    let (app, _bus) = app_over(config);

    let with_key = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/providers/fake/v1/embeddings")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, "Bearer sk-client-own-key")
                .body(Body::from(r#"{"model":"embed-small","input":"hi"}"#))
                .expect("request"),
        )
        .await
        .expect("served");
    assert_eq!(with_key.status(), StatusCode::OK);
    assert_eq!(
        captured.lock().await[0].auth,
        "Bearer sk-client-own-key",
        "the client's key, as on the chat routes"
    );

    // Without a key there is nothing to forward: refused before egress.
    let without_key = call(
        &app,
        "POST",
        "/providers/fake/v1/embeddings",
        Some("application/json"),
        br#"{"model":"embed-small","input":"hi"}"#,
    )
    .await;
    assert_eq!(without_key.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(captured.lock().await.len(), 1, "no second upstream call");
}

#[tokio::test]
async fn layer_refusals_on_a_family_path_use_the_openai_error_shape() {
    // The limit layer and the method fallback answer before the handler;
    // their bodies follow the path's dialect, which for every family is
    // OpenAI's.
    let (endpoint, captured) = spawn_upstream().await;
    let registry =
        ProviderRegistry::from_providers(vec![provider_config(&endpoint)]).expect("registry");
    let mut config = base_config();
    config.server.endpoint_families.insert(
        "embeddings".to_owned(),
        llm_proxy_core::EndpointFamilyConfig {
            max_body_bytes: 64,
            request_timeout: Duration::from_secs(30),
            max_response_body_bytes: None,
        },
    );
    let app = build_router(state(config, registry, Arc::new(RecordingBus::new())));

    let too_large = call(
        &app,
        "POST",
        "/providers/fake/v1/embeddings",
        Some("application/json"),
        &[b'x'; 1024],
    )
    .await;
    let wrong_method = call(&app, "DELETE", "/providers/fake/v1/files", None, b"").await;
    for (response, status) in [
        (too_large, StatusCode::PAYLOAD_TOO_LARGE),
        (wrong_method, StatusCode::METHOD_NOT_ALLOWED),
    ] {
        assert_eq!(response.status(), status);
        let body: serde_json::Value =
            serde_json::from_slice(&body_of(response).await).expect("json error");
        assert!(
            body.get("type").is_none() && body["error"]["message"].is_string(),
            "an OpenAI error body, not another dialect's: {body}"
        );
    }
    assert!(captured.lock().await.is_empty());
}

#[tokio::test]
async fn an_unconfigured_family_is_refused_with_its_route_named() {
    // A registry with no family routes: the family kind is unconfigured,
    // refused as the chat routes refuse an unconfigured route kind —
    // `UnsupportedRoute`, rendered 404 like every other route kind the
    // registry does not resolve.
    let (endpoint, captured) = spawn_upstream().await;
    let mut config = provider_config(&endpoint);
    config.routes.embeddings = None;
    let (app, bus) = app_over(config);

    let response = call(
        &app,
        "POST",
        "/providers/fake/v1/embeddings",
        Some("application/json"),
        br#"{"model":"embed-small"}"#,
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let body: serde_json::Value =
        serde_json::from_slice(&body_of(response).await).expect("json error");
    let message = body["error"]["message"].as_str().unwrap_or_default();
    assert!(
        message.contains("\"embeddings\""),
        "the refusal names the missing route: {message}"
    );
    assert!(captured.lock().await.is_empty(), "no upstream call");
    // The refusal is accounted and attributable: the request row comes
    // first (caller, provider, route kind), then the failure row.
    let events = bus.snapshot();
    match (events.first(), events.get(1)) {
        (Some(ProxyEvent::RequestReceived(request)), Some(ProxyEvent::ResponseFailed(_))) => {
            assert_eq!(request.route_kind, "embeddings");
            assert_eq!(request.provider, "fake");
            assert_eq!(request.model.requested, "embed-small");
        }
        other => panic!(
            "an unconfigured-family refusal writes an attributed request \
             row then a failure row, got {other:?}"
        ),
    }
}

/// A native POST whose JSON body names `model`, signed with `token`.
fn native_post(uri: &str, token: &str, model: &str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(Body::from(format!(
            r#"{{"model":"{model}","prompt":"hi"}}"#
        )))
        .expect("request")
}

/// A native POST of a JSON body to `path` under the base, unsigned.
async fn native_call(app: &Router, path: &str) -> Response {
    let uri = format!("/providers/fake/native/v1/{path}");
    call(
        app,
        "POST",
        &uri,
        Some("application/json"),
        br#"{"model":"embed-small"}"#,
    )
    .await
}

/// A bodiless native GET signed with `token`.
fn native_get(uri: &str, token: &str) -> Request<Body> {
    Request::builder()
        .method("GET")
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(Body::empty())
        .expect("request")
}

#[tokio::test]
async fn native_forwards_the_path_query_and_body_to_the_base_with_the_providers_key() {
    let (app, captured, _bus) = fixture().await;
    // `embed-small` is an alias on this provider. The native body is not
    // rewritten, so the upstream must see the name the client wrote.
    let completions = br#"{"model":"embed-small","prompt":"hi","vendor_extra":{"nested":[1,2]}}"#;
    let edited = br#"{"model":"embed-small","name":"x"}"#;
    let exchanges = [
        (
            "POST",
            "/providers/fake/native/v1/completions?api-version=1",
            Some("application/json"),
            completions.as_slice(),
        ),
        ("GET", "/providers/fake/native/v1/models?limit=2", None, b""),
        (
            "DELETE",
            "/providers/fake/native/v1/files/file-abc",
            None,
            b"",
        ),
        (
            "PUT",
            "/providers/fake/native/v1/things/thing_1",
            Some("application/json"),
            edited,
        ),
        (
            "PATCH",
            "/providers/fake/native/v1/things/thing_1",
            Some("application/json"),
            edited,
        ),
    ];
    for (method, uri, content_type, body) in exchanges {
        let response = call(&app, method, uri, content_type, body).await;
        assert_eq!(response.status(), StatusCode::OK, "{method} {uri}");
    }

    // What the upstream saw, in order: (method, path, query, body, content types).
    let expected: [(Method, &str, Option<&str>, &[u8], Vec<&str>); 5] = [
        (
            Method::POST,
            "v1/completions",
            Some("api-version=1"),
            completions,
            vec!["application/json"],
        ),
        (Method::GET, "v1/models", Some("limit=2"), b"", vec![]),
        (Method::DELETE, "v1/files/file-abc", None, b"", vec![]),
        (
            Method::PUT,
            "v1/things/thing_1",
            None,
            edited,
            vec!["application/json"],
        ),
        (
            Method::PATCH,
            "v1/things/thing_1",
            None,
            edited,
            vec!["application/json"],
        ),
    ];
    let requests = captured.lock().await;
    assert_eq!(
        requests.len(),
        expected.len(),
        "one upstream call per request"
    );
    for (seen, (method, path, query, body, content_types)) in requests.iter().zip(expected) {
        assert_eq!(seen.method, method);
        assert_eq!(
            (seen.path.as_str(), seen.query.as_deref()),
            (path, query),
            "the path after /native/ and the client's query, on the base"
        );
        assert_eq!(
            seen.body.as_ref(),
            body,
            "{method}: the body goes upstream byte for byte, no alias and nothing dropped"
        );
        assert_eq!(seen.auth, "Bearer sk-upstream-key", "the provider's key");
        let content_types_seen: Vec<&str> = seen.content_types.iter().map(String::as_str).collect();
        assert_eq!(content_types_seen, content_types, "{method}");
    }
}

#[tokio::test]
async fn a_native_call_writes_the_ledger_rows_with_the_bodys_model() {
    let (app, _captured, bus) = fixture().await;
    let response = call(
        &app,
        "POST",
        "/providers/fake/native/v1/completions",
        Some("application/json"),
        br#"{"model":"embed-small","prompt":"hi"}"#,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    // A bodiless call names no model.
    let response = call(&app, "GET", "/providers/fake/native/v1/models", None, b"").await;
    assert_eq!(response.status(), StatusCode::OK);

    let events = bus.snapshot();
    let received: Vec<(&str, &str, &str)> = events
        .iter()
        .filter_map(|event| match event {
            ProxyEvent::RequestReceived(row) => Some((
                row.route_kind.as_str(),
                row.client_protocol.as_str(),
                row.model.requested.as_str(),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(
        received,
        vec![
            ("native", "native", "embed-small"),
            ("native", "native", "")
        ]
    );
    let completed: Vec<(String, i32, Option<Decimal>)> = events
        .iter()
        .filter_map(|event| match event {
            ProxyEvent::ResponseCompleted(row) => Some((
                row.model.requested.clone(),
                row.usage.input_tokens,
                row.cost.as_ref().map(|cost| cost.total),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(
        completed,
        // The answer's top-level usage object on both rows; the fixture's
        // provider prices nothing, so no cost.
        vec![
            ("embed-small".to_owned(), 5, None),
            (String::new(), 5, None)
        ],
        "{events:?}"
    );
}

#[tokio::test]
async fn native_forwards_only_the_allowlisted_inbound_headers() {
    let (base, captured) = spawn_upstream().await;
    let mut config = provider_config(&base);
    let native = config
        .adapters
        .get_mut("Native")
        .expect("the native adapter");
    native.headers = Arc::new(HashMap::from([(
        "x-static".to_owned(),
        "set-by-config".to_owned(),
    )]));
    // A registry built in code never passes the load-time check that
    // refuses these names, so the forward step has to drop them itself.
    native.forward_inbound_headers = Some(
        [
            "x-trace-id",
            "authorization",
            "x-api-key",
            "x-goog-api-key",
            "cookie",
            "origin",
            "x-request-id",
        ]
        .map(str::to_owned)
        .to_vec(),
    );
    let (app, _bus) = app_over(config);

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/providers/fake/native/v1/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, "Bearer sk-client-credential")
                .header("x-api-key", "sk-client-credential")
                .header("x-goog-api-key", "sk-client-credential")
                .header(header::COOKIE, "session=sk-client-credential")
                .header(header::ORIGIN, "https://caller.example")
                .header("x-request-id", "client-request-id")
                .header("x-trace-id", "trace-42")
                .header("x-extra", "not-listed")
                .body(Body::from(br#"{"model":"embed-small"}"#.to_vec()))
                .expect("request"),
        )
        .await
        .expect("served");
    assert_eq!(response.status(), StatusCode::OK);

    let requests = captured.lock().await;
    let seen = &requests[0];
    let mut names: Vec<&str> = seen.headers.iter().map(|(name, _)| name.as_str()).collect();
    names.sort();
    assert_eq!(
        names,
        vec![
            "accept",
            "authorization",
            "content-length",
            "content-type",
            "host",
            "x-llm-proxy-hop",
            "x-static",
            "x-trace-id",
        ],
        "the provider's key once, the static header, the allowlisted name and the \
         content type; none of the client's credentials, cookie, origin or request id"
    );
    for (name, value) in [("x-static", "set-by-config"), ("x-trace-id", "trace-42")] {
        assert!(
            seen.headers.contains(&(name.to_owned(), value.to_owned())),
            "{name} is forwarded: {:?}",
            seen.headers
        );
    }
}

#[tokio::test]
async fn native_paths_that_could_leave_the_base_are_refused() {
    let (app, captured, bus) = fixture().await;
    for (method, uri) in [
        ("GET", "/providers/fake/native/.."),
        ("GET", "/providers/fake/native/%2e%2e"),
        ("GET", "/providers/fake/native/a/../b"),
        ("GET", "/providers/fake/native/a//b"),
        ("GET", "/providers/fake/native/a/"),
        ("GET", "/providers/fake/native/a%3Fb"),
        ("GET", "/providers/fake/native/a%5Cb"),
        ("GET", "/providers/fake/native/a%25"),
        ("GET", "/providers/fake/native/a:b"),
    ] {
        let response = call(&app, method, uri, None, b"").await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{method} {uri}");
        let body: serde_json::Value =
            serde_json::from_slice(&body_of(response).await).expect("json error");
        assert_eq!(
            body["error"]["type"].as_str(),
            Some("invalid_request_error"),
            "an OpenAI-shaped error: {body}"
        );
    }
    assert!(
        captured.lock().await.is_empty(),
        "nothing outside the base reached the upstream"
    );
    let events = bus.snapshot();
    let requests = events
        .iter()
        .filter(|event| matches!(event, ProxyEvent::RequestReceived(_)))
        .count();
    let failures = events
        .iter()
        .filter(|event| matches!(event, ProxyEvent::ResponseFailed(_)))
        .count();
    assert_eq!(requests, 9, "every refused call leaves a request row");
    assert_eq!(failures, 9, "every refused call leaves a failure row");
    assert_eq!(events.len(), 18, "nothing else: {events:?}");

    // The path is checked after percent-decoding: an encoded slash is a
    // separator, naming the same path under the base as one written plainly.
    let encoded = call(&app, "GET", "/providers/fake/native/a%2Fb", None, b"").await;
    assert_eq!(encoded.status(), StatusCode::OK);
    let forwarded = captured.lock().await;
    assert_eq!(forwarded.len(), 1);
    assert_eq!(
        (forwarded[0].path.as_str(), forwarded[0].query.as_deref()),
        ("a/b", None)
    );
}

#[tokio::test]
async fn a_provider_that_does_not_map_native_answers_404_on_every_method() {
    let (base, captured) = spawn_upstream().await;
    let mut config = provider_config(&base);
    config.routes.native = None;
    let (app, bus) = app_over(config);

    for (provider, method) in [
        ("fake", "GET"),
        ("fake", "POST"),
        ("fake", "PUT"),
        ("fake", "PATCH"),
        ("fake", "DELETE"),
        ("nobody", "GET"),
    ] {
        let uri = format!("/providers/{provider}/native/v1/models");
        let response = call(&app, method, &uri, None, b"").await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{method} {uri}");
        assert_eq!(
            header_of(&response, "x-should-retry".parse().expect("name")),
            "false"
        );
        let body: serde_json::Value =
            serde_json::from_slice(&body_of(response).await).expect("json error");
        assert_eq!(
            body["error"]["type"].as_str(),
            Some("invalid_request_error"),
            "{body}"
        );
    }
    assert!(captured.lock().await.is_empty(), "no upstream call");
    // The refusal is accounted like any other: one attributed pair per call.
    let events = bus.snapshot();
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, ProxyEvent::RequestReceived(_)))
            .count(),
        6
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, ProxyEvent::ResponseFailed(_)))
            .count(),
        6
    );
}

#[tokio::test]
async fn native_upstream_failures_follow_the_one_client_status_policy() {
    let (app, _captured, _bus) = fixture().await;

    // The operator's credential failing is the proxy's problem: 502, and
    // the upstream's key hint never reaches the client.
    let denied = native_call(&app, "denied").await;
    assert_eq!(denied.status(), StatusCode::BAD_GATEWAY);
    let text = String::from_utf8_lossy(&body_of(denied).await).into_owned();
    assert!(!text.contains("sk-ups"), "no key hint: {text}");

    // A client-fixable 400 passes through, without the upstream's text.
    let rejected = native_call(&app, "rejected").await;
    assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
    let text = String::from_utf8_lossy(&body_of(rejected).await).into_owned();
    assert!(
        !text.contains("upstream-private"),
        "no upstream body: {text}"
    );

    // A rate limit passes through with the upstream's reset advice.
    let throttled = native_call(&app, "throttled").await;
    assert_eq!(throttled.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(header_of(&throttled, header::RETRY_AFTER), "7");

    // A 404 on a path that names a resource is that resource's absence.
    let absent = native_call(&app, "notthere").await;
    assert_eq!(absent.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        header_of(&absent, "x-should-retry".parse().expect("name")),
        "false"
    );
}

#[tokio::test]
async fn a_native_answer_keeps_the_upstreams_status_and_content_type() {
    let (app, _captured, _bus) = fixture().await;

    let created = call(
        &app,
        "POST",
        "/providers/fake/native/v1/created",
        Some("application/json"),
        br#"{"model":"embed-small","name":"x"}"#,
    )
    .await;
    assert_eq!(created.status(), StatusCode::CREATED);
    assert_eq!(
        header_of(&created, header::CONTENT_TYPE),
        "application/json"
    );
    assert_eq!(
        body_of(created).await.as_ref(),
        br#"{"id":"thing_1","object":"thing"}"#
    );

    let gone = call(
        &app,
        "DELETE",
        "/providers/fake/native/v1/things/gone-1",
        None,
        b"",
    )
    .await;
    assert_eq!(gone.status(), StatusCode::NO_CONTENT);
    assert!(header_of(&gone, header::CONTENT_TYPE).is_empty());
    assert!(body_of(gone).await.is_empty());

    // A stream is not relayed as it arrives: it is one whole answer.
    let streamed = call(
        &app,
        "POST",
        "/providers/fake/native/v1/streamed",
        Some("application/json"),
        br#"{"model":"embed-small","stream":true}"#,
    )
    .await;
    assert_eq!(streamed.status(), StatusCode::OK);
    assert_eq!(
        header_of(&streamed, header::CONTENT_TYPE),
        "text/event-stream"
    );
    assert_eq!(
        body_of(streamed).await.as_ref(),
        &b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n"[..]
    );
}

/// The fixture's provider under client-key auth with one policy key
/// (`id`, `secret`), and with `embed-small` priced at twice its alias
/// target's rate when `priced`. The state builds the production
/// PolicyAdmission from the config's key policies.
fn keyed_app(
    base: &str,
    id: &str,
    secret: &str,
    allow_models: &[&str],
    budget: Option<KeyBudgetConfig>,
    priced: bool,
) -> (Router, Arc<RecordingBus>) {
    let mut config = base_config();
    config.auth.mode = AuthMode::ClientKeys;
    config.auth.clients.insert(
        id.to_owned(),
        ClientKeySpec::Policy {
            verifier: phc_of(secret),
            allow_models: allow_models.iter().map(|glob| (*glob).to_owned()).collect(),
            allow_providers: vec![],
            limits: None,
            budget,
            windows: Vec::new(),
        },
    );
    let mut provider = provider_config(base);
    if priced {
        for (model, price) in [("embed-small", 2), ("text-embedding-3-small", 1)] {
            provider.pricing.insert(
                ModelId::new(model),
                ModelPricing {
                    input: Decimal::new(price, 6),
                    output: Decimal::new(price, 6),
                    ..Default::default()
                },
            );
        }
    }
    let registry = ProviderRegistry::from_providers(vec![provider]).expect("registry builds");
    let bus = Arc::new(RecordingBus::new());
    (build_router(state(config, registry, Arc::clone(&bus))), bus)
}

#[tokio::test]
async fn native_admission_holds_a_key_to_the_model_the_body_names() {
    let (base, _captured) = spawn_upstream().await;
    let (app, bus) = keyed_app(
        &base,
        "cheaponly",
        "cheap-secret",
        &["cheap-*"],
        None,
        false,
    );
    let (completions, models) = (
        "/providers/fake/native/v1/completions",
        "/providers/fake/native/v1/models",
    );

    for (model, expected) in [
        ("cheap-x", StatusCode::OK),
        ("pricey", StatusCode::FORBIDDEN),
    ] {
        let response = app
            .clone()
            .oneshot(native_post(completions, "cheaponly.cheap-secret", model))
            .await
            .expect("served");
        assert_eq!(response.status(), expected, "a body naming {model}");
    }

    let bodiless = app
        .oneshot(native_get(models, "cheaponly.cheap-secret"))
        .await
        .expect("served");
    assert_eq!(
        bodiless.status(),
        StatusCode::FORBIDDEN,
        "a request naming no model fails closed for a key held to models"
    );

    // The one call that went through is settled with the answer's usage
    // and, the model being unpriced, no cost.
    let settled: Vec<(String, i32, Option<Decimal>)> = bus
        .snapshot()
        .iter()
        .filter_map(|event| match event {
            ProxyEvent::ResponseCompleted(row) => Some((
                row.model.requested.clone(),
                row.usage.input_tokens,
                row.cost.as_ref().map(|cost| cost.total),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(settled, vec![("cheap-x".to_owned(), 5, None)]);
}

#[tokio::test]
async fn a_budgeted_key_pays_the_native_answers_usage_at_the_requested_names_price() {
    let (base, _captured) = spawn_upstream().await;
    let budget = KeyBudgetConfig {
        usd_per_day: Decimal::new(1000, 2),
        unestimatable: UnestimatableCostPolicy::Reject,
        assumed_max_output_tokens: 4096,
    };
    let (app, bus) = keyed_app(&base, "budgeted", "budget-secret", &[], Some(budget), true);
    let (completions, models) = (
        "/providers/fake/native/v1/completions",
        "/providers/fake/native/v1/models",
    );

    let priced = app
        .clone()
        .oneshot(native_post(
            completions,
            "budgeted.budget-secret",
            "embed-small",
        ))
        .await
        .expect("served");
    assert_eq!(
        priced.status(),
        StatusCode::OK,
        "a priced model under a budget"
    );

    let unestimated = app
        .oneshot(native_get(models, "budgeted.budget-secret"))
        .await
        .expect("served");
    assert_eq!(
        unestimated.status(),
        StatusCode::PAYMENT_REQUIRED,
        "a call that names no priced model cannot be estimated: refused"
    );

    let settled: Vec<(String, i32, Option<Decimal>)> = bus
        .snapshot()
        .iter()
        .filter_map(|event| match event {
            ProxyEvent::ResponseCompleted(row) => Some((
                row.model.requested.clone(),
                row.usage.input_tokens,
                row.cost.as_ref().map(|cost| cost.total),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(
        settled,
        // 5 input tokens at the requested name's price, not the alias
        // target's.
        vec![("embed-small".to_owned(), 5, Some(Decimal::new(10, 6)))]
    );
}

#[tokio::test]
async fn native_layer_refusals_use_the_openai_error_shape() {
    let (base, captured) = spawn_upstream().await;
    let registry =
        ProviderRegistry::from_providers(vec![provider_config(&base)]).expect("registry");
    let mut config = base_config();
    config.server.endpoint_families.insert(
        "native".to_owned(),
        llm_proxy_core::EndpointFamilyConfig {
            max_body_bytes: 64,
            request_timeout: Duration::from_secs(30),
            max_response_body_bytes: None,
        },
    );
    let app = build_router(state(config, registry, Arc::new(RecordingBus::new())));

    let too_large = call(
        &app,
        "POST",
        "/providers/fake/native/v1/completions",
        Some("application/json"),
        &[b'x'; 1024],
    )
    .await;
    let wrong_method = call(
        &app,
        "OPTIONS",
        "/providers/fake/native/v1/models",
        None,
        b"",
    )
    .await;
    for (response, status) in [
        (too_large, StatusCode::PAYLOAD_TOO_LARGE),
        (wrong_method, StatusCode::METHOD_NOT_ALLOWED),
    ] {
        assert_eq!(response.status(), status);
        let body: serde_json::Value =
            serde_json::from_slice(&body_of(response).await).expect("json error");
        assert!(
            body.get("type").is_none() && body["error"]["message"].is_string(),
            "an OpenAI error body, not another dialect's: {body}"
        );
    }
    assert!(captured.lock().await.is_empty());
}

#[tokio::test]
async fn native_refuses_duplicate_model_fields_before_forwarding() {
    let (base, captured) = spawn_upstream().await;
    let budget = KeyBudgetConfig {
        usd_per_day: Decimal::new(1000, 2),
        unestimatable: UnestimatableCostPolicy::ReserveUsd {
            usd: Decimal::new(1, 2),
        },
        assumed_max_output_tokens: 4096,
    };
    let (app, bus) = keyed_app(&base, "budgeted", "budget-secret", &[], Some(budget), true);

    let duplicate = Request::builder()
        .method("POST")
        .uri("/providers/fake/native/v1/completions")
        .header(header::AUTHORIZATION, "Bearer budgeted.budget-secret")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            br#"{"model":"embed-small","model":"embed-small","prompt":"hi"}"#.to_vec(),
        ))
        .expect("request");
    let response = app.oneshot(duplicate).await.expect("served");
    assert_eq!(
        response.status(),
        StatusCode::BAD_REQUEST,
        "duplicate model keys are refused rather than forwarded unattributed"
    );
    assert!(
        captured.lock().await.is_empty(),
        "a refused duplicate-model body never reaches the upstream"
    );
    let events = bus.snapshot();
    assert!(
        events
            .iter()
            .any(|event| matches!(event, ProxyEvent::RequestReceived(_)))
            && events
                .iter()
                .any(|event| matches!(event, ProxyEvent::ResponseFailed(_))),
        "the refusal leaves an attributed request/failure pair: {events:?}"
    );
}

#[tokio::test]
async fn static_adapter_headers_win_case_insensitively_over_forwarded_headers() {
    let (base, captured) = spawn_upstream().await;
    let mut config = provider_config(&base);
    let native = config
        .adapters
        .get_mut("Native")
        .expect("the native adapter");
    native.headers = Arc::new(HashMap::from([
        ("x-tenant".to_owned(), "operator-lower".to_owned()),
        ("X-Region".to_owned(), "operator-mixed".to_owned()),
    ]));
    native.forward_inbound_headers = Some(
        ["x-tenant", "x-region", "x-trace-id"]
            .map(str::to_owned)
            .to_vec(),
    );
    let (app, _bus) = app_over(config);

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/providers/fake/native/v1/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-tenant", "client-override")
                .header("x-region", "client-override")
                .header("x-trace-id", "trace-99")
                .body(Body::from(br#"{"model":"embed-small"}"#.to_vec()))
                .expect("request"),
        )
        .await
        .expect("served");
    assert_eq!(response.status(), StatusCode::OK);

    let requests = captured.lock().await;
    let seen = &requests[0];
    let values_for = |target: &str| -> Vec<&str> {
        seen.headers
            .iter()
            .filter(|(name, _)| name.eq_ignore_ascii_case(target))
            .map(|(_, value)| value.as_str())
            .collect()
    };
    assert_eq!(
        values_for("x-tenant"),
        vec!["operator-lower"],
        "exact lowercase static header wins: {:?}",
        seen.headers
    );
    assert_eq!(
        values_for("x-region"),
        vec!["operator-mixed"],
        "mixed-case static header wins without duplicating: {:?}",
        seen.headers
    );
    assert_eq!(
        values_for("x-trace-id"),
        vec!["trace-99"],
        "non-colliding allowlisted header still forwards: {:?}",
        seen.headers
    );
}
