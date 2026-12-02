//! The Ollama server API at the root (`[server.ollama]`): a client that
//! accepts nothing but an Ollama server lists, inspects and chats through
//! these routes, which one configured provider or pool answers through the
//! same engine, admission and accounting as every other route.

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    use axum::{
        Router,
        body::Body,
        http::{Method, Request, StatusCode, header},
        response::IntoResponse,
        routing::post,
    };
    use llm_proxy_adapters::ProviderAdapterRegistry;
    use llm_proxy_core::provider_config::OllamaServerConfig;
    use llm_proxy_core::{
        AppConfig, AuthStyle, PoolConfig, ProviderAdapterConfig, ProviderCatalogConfig,
        ProviderCatalogMode, ProviderConfig, ProviderRegistry, ProviderRoutesConfig, ServerConfig,
        StaticModelCatalogEntry,
    };
    use llm_proxy_server::{AppState, BuildInfo, ClientAuth, build_router};
    use llm_proxy_transport::ProxyClient;
    use serde_json::{Value, json};
    use tower::ServiceExt;

    /// The provider `[server.ollama]` points at.
    const PROVIDER: &str = "ollama-target";

    type Requests = Arc<std::sync::Mutex<Vec<Value>>>;

    /// A loopback upstream speaking OpenAI Chat Completions: it answers in
    /// the framing each request asks for, with a weather tool call or plain
    /// text, and keeps every request body it received.
    struct FakeUpstream {
        base_url: String,
        requests: Requests,
    }

    fn sse_body(events: Vec<String>) -> Body {
        let stream =
            futures::stream::iter(events.into_iter().map(|chunk| {
                Ok::<bytes::Bytes, std::convert::Infallible>(bytes::Bytes::from(chunk))
            }));
        Body::from_stream(stream)
    }

    fn chat_completion_delta(delta: &Value, finish_reason: Option<&str>) -> String {
        let chunk = json!({
            "id": "chatcmpl-fixture",
            "object": "chat.completion.chunk",
            "created": 1770000000,
            "model": "upstream-model",
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}],
        });
        format!("data: {}\n\n", chunk)
    }

    fn reply(request: &Value, tool_call: bool) -> axum::response::Response {
        let message = if tool_call {
            json!({
                "role": "assistant",
                "tool_calls": [{
                    "id": "call_abc123",
                    "type": "function",
                    "function": {"name": "get_weather", "arguments": "{\"city\":\"SF\"}"},
                }],
            })
        } else {
            json!({"role": "assistant", "content": "it is 72F"})
        };
        let usage = json!({"prompt_tokens": 21, "completion_tokens": 6, "total_tokens": 27});
        if request["stream"].as_bool().unwrap_or(false) {
            let deltas = if tool_call {
                vec![
                    chat_completion_delta(
                        &json!({"tool_calls": [{
                            "index": 0,
                            "id": "call_abc123",
                            "type": "function",
                            "function": {"name": "get_weather", "arguments": ""},
                        }]}),
                        None,
                    ),
                    chat_completion_delta(
                        &json!({"tool_calls": [{"index": 0, "function": {"arguments": "{\"city\":"}}]}),
                        None,
                    ),
                    chat_completion_delta(
                        &json!({"tool_calls": [{"index": 0, "function": {"arguments": "\"SF\"}"}}]}),
                        None,
                    ),
                ]
            } else {
                vec![
                    chat_completion_delta(&json!({"content": "it is "}), None),
                    chat_completion_delta(&json!({"content": "72F"}), None),
                ]
            };
            let finish = if tool_call { "tool_calls" } else { "stop" };
            let mut events = deltas;
            events.push(chat_completion_delta(&json!({}), Some(finish)));
            events.push("data: [DONE]\n\n".to_owned());
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "text/event-stream")],
                sse_body(events),
            )
                .into_response()
        } else {
            let body = json!({
                "id": "chatcmpl-fixture",
                "object": "chat.completion",
                "created": 1770000000,
                "model": "upstream-model",
                "choices": [{
                    "index": 0,
                    "message": message,
                    "finish_reason": if tool_call { "tool_calls" } else { "stop" },
                }],
                "usage": usage,
            });
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                serde_json::to_vec(&body).expect("serialize reply"),
            )
                .into_response()
        }
    }

    async fn spawn_fake_upstream(tool_call: bool) -> FakeUpstream {
        let requests: Requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured = Arc::clone(&requests);
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |body: bytes::Bytes| {
                let captured = Arc::clone(&captured);
                async move {
                    let request: Value =
                        serde_json::from_slice(&body).expect("upstream body is JSON");
                    captured.lock().expect("capture lock").push(request.clone());
                    reply(&request, tool_call)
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
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if tokio::net::TcpStream::connect(addr).await.is_ok() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "fake upstream did not become ready"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        FakeUpstream {
            base_url: format!("http://{addr}"),
            requests,
        }
    }

    fn entry(id: &str, context_length: Option<u32>) -> StaticModelCatalogEntry {
        StaticModelCatalogEntry {
            id: id.to_owned(),
            display_name: None,
            supports: Vec::new(),
            context_length,
        }
    }

    /// One listed model with a known window and one tagged model without.
    fn catalog() -> Vec<StaticModelCatalogEntry> {
        vec![entry("qwen:7b", Some(32768)), entry("llama3:latest", None)]
    }

    fn provider(
        name: &str,
        endpoint: String,
        lossy: bool,
        catalog: Vec<StaticModelCatalogEntry>,
    ) -> ProviderConfig {
        let adapter_name = "upstream";
        ProviderConfig {
            name: name.to_owned(),
            api_key: secrecy::SecretString::from("operator-key"),
            auth_style: AuthStyle::Bearer,
            passthrough_auth: false,
            api_keys: None,
            retry: None,
            egress: None,
            adapters: HashMap::from([(
                adapter_name.to_owned(),
                ProviderAdapterConfig {
                    protocol: "openai_chat_completions".to_owned(),
                    endpoint,
                    headers: Arc::new(HashMap::new()),
                    forward_inbound_headers: None,
                    lossy,
                },
            )]),
            routes: ProviderRoutesConfig {
                chat_completions: Some(adapter_name.to_owned()),
                ..Default::default()
            },
            model_aliases: HashMap::new(),
            discovery: None,
            catalog: Some(ProviderCatalogConfig {
                mode: ProviderCatalogMode::Static,
                enforce: false,
                cache_ttl: Duration::from_secs(86400),
                allow: vec!["*".to_owned()],
                deny: Vec::new(),
                models: catalog,
            }),
            pricing: Default::default(),
            concurrency: None,
            pricing_sync: None,
            prompt_cache: None,
        }
    }

    fn single_provider(
        upstream: &FakeUpstream,
        lossy: bool,
        catalog: Vec<StaticModelCatalogEntry>,
    ) -> ProviderRegistry {
        let chat = format!("{}/v1/chat/completions", upstream.base_url);
        ProviderRegistry::from_providers(vec![provider(PROVIDER, chat, lossy, catalog)])
            .expect("registry")
    }

    /// A state with `[server.ollama]` pointing at `target` (off when
    /// `None`), reading catalog caches from `catalog_dir` when set.
    fn ollama_state_with_catalog_dir(
        registry: ProviderRegistry,
        target: Option<&str>,
        catalog_dir: Option<std::path::PathBuf>,
    ) -> AppState {
        let config = AppConfig {
            server: ServerConfig {
                bind: "127.0.0.1:3456".parse().expect("bind"),
                request_timeout: Duration::from_secs(300),
                shutdown_timeout: Duration::from_secs(30),
                log_level: "info".to_owned(),
                hot_reload: false,
                allowed_origins: None,
                server_name: "ollama-test".to_owned(),
                rate_limit_rpm: 10_000,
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
                ollama: OllamaServerConfig {
                    enabled: target.is_some(),
                    target: target.map(str::to_owned),
                },
                tls: None,
                preflight: Default::default(),
                semantic_cache: Default::default(),
                guardrails: Default::default(),
            },
            auth: Default::default(),
            storage: None,
            replica: None,
            mcp: None,
        };
        let build = BuildInfo {
            name: "test",
            version: "0.0.0",
            target: "test",
            git_sha: "test",
        };
        AppState::new_with_catalog_dir(
            config,
            registry,
            ProviderAdapterRegistry::builtin(),
            ProxyClient::try_new().expect("client"),
            build,
            catalog_dir,
        )
        .expect("app state")
    }

    /// A state with `[server.ollama]` pointing at `target` (off when
    /// `None`).
    fn ollama_state(registry: ProviderRegistry, target: Option<&str>) -> AppState {
        ollama_state_with_catalog_dir(registry, target, None)
    }

    /// `provider` with `aliases` as its model aliases.
    fn with_aliases(mut provider: ProviderConfig, aliases: &[(&str, &str)]) -> ProviderConfig {
        provider.model_aliases = aliases
            .iter()
            .map(|(alias, upstream)| ((*alias).to_owned(), (*upstream).to_owned()))
            .collect();
        provider
    }

    fn client_auth_for(key_id: &str, token: &str) -> ClientAuth {
        use argon2::{Algorithm, Argon2, CustomizedPasswordHasher, Params, Version};
        let params = Params::new(8, 1, 1, None).expect("valid test params");
        let hasher = Argon2::new(Algorithm::Argon2id, Version::V0x13, params.clone());
        let phc = hasher
            .hash_password_customized(
                token.as_bytes(),
                b"0123456789abcdef",
                Some(&argon2::ARGON2ID_IDENT),
                None,
                params,
            )
            .expect("hash token")
            .to_string();
        let mut clients = HashMap::new();
        clients.insert(
            key_id.to_owned(),
            llm_proxy_core::ClientKeySpec::Verifier(secrecy::SecretString::from(phc)),
        );
        ClientAuth::from_config(&llm_proxy_core::AuthConfig {
            mode: llm_proxy_core::AuthMode::ClientKeys,
            clients,
            admin: None,
            legacy_bare_tokens: false,
        })
        .expect("valid client auth")
    }

    fn request(method: Method, uri: &str, body: Option<&Value>) -> Request<Body> {
        let mut builder = Request::builder().method(method).uri(uri);
        let body = match body {
            Some(value) => {
                builder = builder.header(header::CONTENT_TYPE, "application/json");
                Body::from(value.to_string())
            }
            None => Body::empty(),
        };
        builder.body(body).expect("request")
    }

    /// A chat request (or generate, with `prompt`) without `stream` when it
    /// is `None`.
    fn generation_body(model: &str, prompt: Option<&str>, stream: Option<bool>) -> Value {
        let mut body = if let Some(prompt) = prompt {
            json!({"model": model, "prompt": prompt})
        } else {
            json!({
                "model": model,
                "messages": [{"role": "user", "content": "weather in SF?"}],
            })
        };
        if let Some(stream) = stream {
            body["stream"] = json!(stream);
        }
        body
    }

    /// What Zed's Ollama provider puts on the wire
    /// (crates/language_models/src/provider/ollama.rs at f02fe65): tools in
    /// Ollama's wrapped shape, `keep_alive` -1 (keep the model loaded),
    /// `options.num_ctx` (always set) with `temperature` 1.0, and `think`
    /// null for a model that reports no thinking.
    fn zed_request(model: &str) -> Value {
        json!({
            "model": model,
            "messages": [
                {"role": "system", "content": "you are terse"},
                {"role": "user", "content": "weather in SF?"}
            ],
            "stream": true,
            "keep_alive": -1,
            "options": {"num_ctx": 4096, "temperature": 1.0},
            "tools": [{
                "type": "function",
                "function": {
                    "name": "get_weather",
                    "description": "The weather in a city",
                    "parameters": {
                        "type": "object",
                        "properties": {"city": {"type": "string"}}
                    }
                }
            }],
            "think": null
        })
    }

    /// One request per root route: (method, path, body).
    fn one_request_per_route(model: &str) -> Vec<(Method, &'static str, Option<Value>)> {
        vec![
            (Method::GET, "/api/version", None),
            (Method::GET, "/api/tags", None),
            (Method::POST, "/api/show", Some(json!({"model": model}))),
            (
                Method::POST,
                "/api/chat",
                Some(generation_body(model, None, Some(true))),
            ),
            (
                Method::POST,
                "/api/generate",
                Some(generation_body(model, Some("weather?"), None)),
            ),
        ]
    }

    async fn body_text(response: axum::http::Response<Body>) -> String {
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("read body");
        String::from_utf8(bytes.to_vec()).expect("utf-8 body")
    }

    async fn body_json(response: axum::http::Response<Body>) -> Value {
        serde_json::from_str(&body_text(response).await).expect("json body")
    }

    /// Every line of an NDJSON answer, each parsed.
    async fn ndjson(response: axum::http::Response<Body>) -> Vec<Value> {
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok()),
            Some("application/x-ndjson")
        );
        body_text(response)
            .await
            .lines()
            .map(|line| serde_json::from_str(line).expect("ndjson line"))
            .collect()
    }

    /// The `/api/show` answer for `model`, sent under `key`: the status and
    /// the parsed body.
    async fn show(app: &Router, model: &str, key: &str) -> (StatusCode, Value) {
        let response = app
            .clone()
            .oneshot(request(
                Method::POST,
                "/api/show",
                Some(&json!({key: model})),
            ))
            .await
            .expect("served");
        let status = response.status();
        (status, body_json(response).await)
    }

    /// What a client requires of a `/api/tags` entry (Zed's listing shape):
    /// every field is required, so one missing fails the parse.
    #[derive(serde::Deserialize)]
    struct ListedModel {
        name: String,
        model: String,
        modified_at: String,
        size: u64,
        digest: String,
        details: ListedDetails,
    }

    #[derive(serde::Deserialize)]
    struct ListedDetails {
        parent_model: String,
        format: String,
        family: String,
        families: Vec<String>,
        parameter_size: String,
        quantization_level: String,
    }

    async fn tags(app: &Router) -> Vec<ListedModel> {
        let response = app
            .clone()
            .oneshot(request(Method::GET, "/api/tags", None))
            .await
            .expect("served");
        assert_eq!(response.status(), StatusCode::OK);
        let value = body_json(response).await;
        serde_json::from_value(value["models"].clone())
            .expect("every entry carries the fields a client requires")
    }

    /// What Zed requires of a chat stream line.
    #[derive(Debug, serde::Deserialize)]
    struct ChatLine {
        model: String,
        created_at: String,
        message: ChatMessageLine,
        done: bool,
    }

    #[derive(Debug, serde::Deserialize)]
    struct ChatMessageLine {
        role: String,
        content: String,
        tool_calls: Option<Vec<ToolCallLine>>,
    }

    #[derive(Debug, serde::Deserialize)]
    struct ToolCallLine {
        id: String,
        function: FunctionCallLine,
    }

    #[derive(Debug, serde::Deserialize)]
    struct FunctionCallLine {
        name: String,
        arguments: Value,
    }

    /// The text of an OpenAI `content`, a string or a list of parts.
    fn text_of(content: &Value) -> String {
        match content {
            Value::String(text) => text.clone(),
            Value::Array(parts) => parts
                .iter()
                .filter_map(|part| part["text"].as_str())
                .collect(),
            _ => String::new(),
        }
    }

    /// Everything this test binary logs, through one process-wide subscriber.
    /// A thread-local one is not enough: when a parallel test registers a
    /// callsite, `tracing` recomputes every callsite's interest from the
    /// calling thread's default subscriber and drops the events of other
    /// threads.
    struct TraceCapture {
        buffer: Arc<std::sync::Mutex<Vec<u8>>>,
    }

    static CAPTURE_BUFFER: std::sync::OnceLock<Arc<std::sync::Mutex<Vec<u8>>>> =
        std::sync::OnceLock::new();
    static CAPTURE_INSTALLED: std::sync::OnceLock<()> = std::sync::OnceLock::new();

    impl TraceCapture {
        fn install() -> Self {
            use tracing_subscriber::layer::SubscriberExt;
            let buffer = CAPTURE_BUFFER.get_or_init(|| Arc::new(std::sync::Mutex::new(Vec::new())));
            CAPTURE_INSTALLED.get_or_init(|| {
                let layer = tracing_subscriber::fmt::layer()
                    .with_writer(BufferWriter(Arc::clone(buffer)))
                    .with_ansi(false);
                tracing::subscriber::set_global_default(tracing_subscriber::registry().with(layer))
                    .expect("the global capture subscriber installs exactly once");
            });
            Self {
                buffer: Arc::clone(buffer),
            }
        }

        fn text(&self) -> String {
            let bytes = self.buffer.lock().expect("buffer lock").clone();
            String::from_utf8_lossy(&bytes).into_owned()
        }
    }

    #[derive(Clone)]
    struct BufferWriter(Arc<std::sync::Mutex<Vec<u8>>>);

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BufferWriter {
        type Writer = BufferWriterGuard<'a>;

        fn make_writer(&'a self) -> Self::Writer {
            BufferWriterGuard(self.0.lock().expect("buffer lock"))
        }
    }

    struct BufferWriterGuard<'a>(std::sync::MutexGuard<'a, Vec<u8>>);

    impl std::io::Write for BufferWriterGuard<'_> {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn ollama_root_routes_404_while_the_section_is_off() {
        let upstream = spawn_fake_upstream(false).await;
        let app = build_router(ollama_state(
            single_provider(&upstream, false, catalog()),
            None,
        ));

        for (method, path, body) in one_request_per_route("qwen:7b") {
            let response = app
                .clone()
                .oneshot(request(method.clone(), path, body.as_ref()))
                .await
                .expect("served");
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{method} {path}");
            let error = body_json(response).await;
            assert!(error["error"].is_string(), "{method} {path}: {error}");
        }
        assert!(
            upstream.requests.lock().expect("capture lock").is_empty(),
            "nothing reaches the upstream while the section is off"
        );
    }

    #[tokio::test]
    async fn ollama_root_tags_carry_what_a_client_requires() {
        let upstream = spawn_fake_upstream(false).await;
        let app = build_router(ollama_state(
            single_provider(&upstream, false, catalog()),
            Some(PROVIDER),
        ));

        let first = tags(&app).await;
        let mut names: Vec<&str> = first.iter().map(|model| model.name.as_str()).collect();
        names.sort_unstable();
        assert_eq!(
            names,
            ["llama3:latest", "qwen:7b"],
            "every catalog model is listed"
        );

        let second = tags(&app).await;
        for (model, again) in first.iter().zip(&second) {
            assert_eq!(
                model.name, model.model,
                "the client sends the name back as model"
            );
            assert_eq!(
                model.digest, again.digest,
                "the same model answers the same digest"
            );
            assert!(
                model.digest.len() == 64
                    && model
                        .digest
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || byte.is_ascii_lowercase()),
                "a sha256 hex digest: {}",
                model.digest
            );
            assert_eq!(model.size, 0);
            assert_eq!(
                model.details.families.as_slice(),
                std::slice::from_ref(&model.details.family)
            );
            // `2025-01-01T00:00:00Z`: the date-time shape clients parse.
            let stamp = model.modified_at.as_bytes();
            assert!(
                stamp.len() == 20
                    && stamp.get(4) == Some(&b'-')
                    && stamp.get(10) == Some(&b'T')
                    && stamp.get(19) == Some(&b'Z'),
                "{}",
                model.modified_at
            );
            // Nothing was pulled, so no format, size or quantization is
            // claimed.
            assert_eq!(
                (
                    model.details.parent_model.as_str(),
                    model.details.format.as_str(),
                    model.details.parameter_size.as_str(),
                    model.details.quantization_level.as_str(),
                ),
                ("", "", "", "")
            );
        }
        assert_ne!(first[0].digest, first[1].digest, "two models, two digests");
        assert!(
            upstream.requests.lock().expect("capture lock").is_empty(),
            "a listing reads the catalog, not the upstream"
        );
    }

    #[tokio::test]
    async fn ollama_root_show_describes_a_listed_model_and_refuses_the_rest() {
        let upstream = spawn_fake_upstream(false).await;
        let app = build_router(ollama_state(
            single_provider(&upstream, false, catalog()),
            Some(PROVIDER),
        ));

        let (status, shown) = show(&app, "qwen:7b", "model").await;
        assert_eq!(status, StatusCode::OK);
        assert!(
            shown["capabilities"]
                .as_array()
                .is_some_and(|capabilities| capabilities.contains(&json!("completion")))
        );
        let info = &shown["model_info"];
        let architecture = info["general.architecture"]
            .as_str()
            .expect("an architecture names the window key");
        assert_eq!(info["general.basename"], "qwen:7b");
        assert_eq!(info["general.parameter_count"], 0);
        assert_eq!(
            info[format!("{architecture}.context_length")],
            32768,
            "the catalog's window is what the client reads"
        );

        // No recorded window: none is reported rather than an invented one.
        let (status, shown) = show(&app, "llama3:latest", "model").await;
        assert_eq!(status, StatusCode::OK);
        assert!(
            shown["model_info"]
                .as_object()
                .expect("model_info is an object")
                .keys()
                .all(|key| !key.ends_with(".context_length")),
            "{}",
            shown["model_info"]
        );

        // The ollama CLI asks for an untagged model as `name:latest`.
        let (status, shown) = show(&app, "qwen:7b:latest", "model").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(shown["model_info"]["general.basename"], "qwen:7b");

        // `name` is the key clients before Ollama 0.5 send.
        assert_eq!(show(&app, "qwen:7b", "name").await.0, StatusCode::OK);

        let (status, error) = show(&app, "ghost", "model").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(
            error["error"]
                .as_str()
                .is_some_and(|message| message.contains("ghost")),
            "the error names the model: {error}"
        );

        for body in [
            String::new(),
            "{not json".to_owned(),
            json!({}).to_string(),
            json!({"model": "  "}).to_string(),
            json!({"model": 7}).to_string(),
        ] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri("/api/show")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(body.clone()))
                        .expect("request"),
                )
                .await
                .expect("served");
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{body}");
            assert!(body_json(response).await["error"].is_string());
        }
    }

    #[tokio::test]
    async fn ollama_root_chat_serves_a_zed_request_and_keeps_tool_call_ids() {
        let upstream = spawn_fake_upstream(true).await;
        let app = build_router(ollama_state(
            single_provider(&upstream, true, catalog()),
            Some(PROVIDER),
        ));

        let response = app
            .oneshot(request(
                Method::POST,
                "/api/chat",
                Some(&zed_request("qwen:7b")),
            ))
            .await
            .expect("served");
        assert_eq!(response.status(), StatusCode::OK);
        let lines: Vec<ChatLine> = ndjson(response)
            .await
            .into_iter()
            .map(|line| serde_json::from_value(line).expect("a chat object on every line"))
            .collect();
        for line in &lines {
            assert_eq!(
                line.model, "qwen:7b",
                "every line names the model asked for"
            );
            assert!(!line.created_at.is_empty());
            assert_eq!(line.message.role, "assistant");
        }
        assert!(lines.iter().any(|line| !line.done), "{lines:?}");
        assert!(lines.last().is_some_and(|line| line.done), "{lines:?}");
        let tool_lines: Vec<&ChatLine> = lines
            .iter()
            .filter(|line| line.message.tool_calls.is_some())
            .collect();
        assert_eq!(tool_lines.len(), 1, "{lines:?}");
        assert!(
            tool_lines[0].message.content.is_empty(),
            "a tool-call line carries its call and no text"
        );
        let call = &tool_lines[0]
            .message
            .tool_calls
            .as_ref()
            .expect("tool calls")[0];
        assert_eq!(
            call.id, "call_abc123",
            "the upstream's call id reaches the client"
        );
        assert_eq!(call.function.name, "get_weather");
        assert_eq!(call.function.arguments["city"], "SF");

        // The upstream got it as Chat Completions: the option the adapter
        // maps is there, and nothing it cannot map is.
        let sent = upstream.requests.lock().expect("capture lock");
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0]["model"], "qwen:7b");
        assert_eq!(sent[0]["stream"], true);
        assert_eq!(sent[0]["temperature"], 1.0);
        assert_eq!(sent[0]["tools"][0]["type"], "function");
        assert_eq!(sent[0]["tools"][0]["function"]["name"], "get_weather");
        assert_eq!(
            sent[0]["tools"][0]["function"]["parameters"]["properties"]["city"]["type"],
            "string"
        );
        assert_eq!(sent[0]["messages"][0]["role"], "system");
        assert_eq!(
            text_of(&sent[0]["messages"][1]["content"]),
            "weather in SF?"
        );
        for unmapped in ["keep_alive", "options", "num_ctx"] {
            assert!(
                sent[0].get(unmapped).is_none(),
                "{unmapped} has no equivalent upstream and was dropped: {}",
                sent[0]
            );
        }
    }

    #[tokio::test]
    async fn ollama_root_chat_names_zeds_unmappable_fields_on_a_strict_route() {
        // Zed always sends `keep_alive` and `options.num_ctx`, Ollama-engine
        // settings no other protocol has: a strict route refuses the request
        // naming each, and the route's lossy opt-in is what lets such a
        // client through.
        let upstream = spawn_fake_upstream(false).await;
        let app = build_router(ollama_state(
            single_provider(&upstream, false, catalog()),
            Some(PROVIDER),
        ));
        let response = app
            .clone()
            .oneshot(request(
                Method::POST,
                "/api/chat",
                Some(&zed_request("qwen:7b")),
            ))
            .await
            .expect("served");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let error = body_json(response).await;
        let message = error["error"].as_str().expect("an error string");
        for field in ["keep_alive", "options.num_ctx"] {
            assert!(
                message.contains(field),
                "the refusal names {field}: {error}"
            );
        }
        assert!(upstream.requests.lock().expect("capture lock").is_empty());

        // An option the adapter maps still crosses the strict route.
        let mut mapped_only = zed_request("qwen:7b");
        mapped_only
            .as_object_mut()
            .expect("a request object")
            .remove("keep_alive");
        mapped_only["options"] = json!({"temperature": 1.0});
        let response = app
            .oneshot(request(Method::POST, "/api/chat", Some(&mapped_only)))
            .await
            .expect("served");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            upstream
                .requests
                .lock()
                .expect("capture lock")
                .last()
                .expect("the upstream received a request")["temperature"],
            1.0
        );
    }

    #[tokio::test]
    async fn ollama_provider_routes_settle_an_unmapped_option_the_same_way() {
        // A lossy provider route used to answer 400 for an unmapped option
        // and now drops it; a strict one still refuses.
        let body = json!({
            "model": "qwen:7b",
            "messages": [{"role": "user", "content": "hi"}],
            "stream": false,
            "options": {"num_ctx": 4096, "temperature": 0.2}
        });

        let upstream = spawn_fake_upstream(false).await;
        let strict = build_router(ollama_state(
            single_provider(&upstream, false, catalog()),
            Some(PROVIDER),
        ));
        let response = strict
            .oneshot(request(
                Method::POST,
                "/providers/ollama-target/api/chat",
                Some(&body),
            ))
            .await
            .expect("served");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let error = body_json(response).await;
        assert!(
            error["error"]
                .as_str()
                .is_some_and(|message| message.contains("options.num_ctx")),
            "{error}"
        );
        assert!(upstream.requests.lock().expect("capture lock").is_empty());

        let upstream = spawn_fake_upstream(false).await;
        let lossy = build_router(ollama_state(
            single_provider(&upstream, true, catalog()),
            Some(PROVIDER),
        ));
        let response = lossy
            .oneshot(request(
                Method::POST,
                "/providers/ollama-target/api/chat",
                Some(&body),
            ))
            .await
            .expect("served");
        assert_eq!(response.status(), StatusCode::OK);
        let sent = upstream.requests.lock().expect("capture lock");
        let sent = sent.last().expect("the upstream received a request");
        assert_eq!(sent["temperature"], 0.2, "{sent}");
        assert!(
            sent.get("num_ctx").is_none() && sent.get("options").is_none(),
            "{sent}"
        );
    }

    #[tokio::test]
    async fn a_lossy_route_logs_what_it_dropped_by_name_and_route_only() {
        // The route is this test's own, so its warnings are the only lines
        // in the shared capture that name it.
        let route = "lossy-log-probe";
        let upstream = spawn_fake_upstream(false).await;
        let chat = format!("{}/v1/chat/completions", upstream.base_url);
        let registry =
            ProviderRegistry::from_providers(vec![provider(route, chat, true, catalog())])
                .expect("registry");
        let app = build_router(ollama_state(registry, Some(route)));
        let capture = TraceCapture::install();
        // A value no other log line could carry by accident.
        let mut body = zed_request("qwen:7b");
        body["options"]["num_ctx"] = json!(987_654_321);
        let response = app
            .oneshot(request(Method::POST, "/api/chat", Some(&body)))
            .await
            .expect("served");
        assert_eq!(response.status(), StatusCode::OK);

        let logs = capture.text();
        for field in ["keep_alive", "options.num_ctx"] {
            let line = logs
                .lines()
                .find(|line| {
                    line.contains(&format!("field=\"{field}\""))
                        && line.contains(&format!("route=\"{route}\""))
                })
                .unwrap_or_else(|| panic!("a warning names {field} and the route: {logs}"));
            assert!(line.contains("WARN"), "{line}");
        }
        assert!(
            !logs.contains("987654321"),
            "a dropped field's value is never logged: {logs}"
        );
    }

    #[tokio::test]
    async fn ollama_chat_streams_unless_told_not_to_on_both_routes() {
        let upstream = spawn_fake_upstream(false).await;
        let app = build_router(ollama_state(
            single_provider(&upstream, false, catalog()),
            Some(PROVIDER),
        ));
        for (uri, body) in [
            ("/api/chat", generation_body("qwen:7b", None, None)),
            (
                "/api/generate",
                generation_body("qwen:7b", Some("why?"), None),
            ),
            (
                "/providers/ollama-target/api/chat",
                generation_body("qwen:7b", None, None),
            ),
            (
                "/providers/ollama-target/api/generate",
                generation_body("qwen:7b", Some("why?"), None),
            ),
        ] {
            // No `stream` key: Ollama answers a stream.
            let response = app
                .clone()
                .oneshot(request(Method::POST, uri, Some(&body)))
                .await
                .expect("served");
            assert_eq!(response.status(), StatusCode::OK, "{uri}");
            let lines = ndjson(response).await;
            assert!(
                lines.len() > 1 && lines.last().is_some_and(|line| line["done"] == true),
                "{uri}"
            );

            // `stream: false`: one JSON object.
            let mut off = body.clone();
            off["stream"] = json!(false);
            let response = app
                .clone()
                .oneshot(request(Method::POST, uri, Some(&off)))
                .await
                .expect("served");
            assert_eq!(response.status(), StatusCode::OK, "{uri}");
            assert_eq!(
                response.headers().get(header::CONTENT_TYPE).unwrap(),
                "application/json"
            );
            let value = body_json(response).await;
            assert_eq!(value["done"], true, "{uri}");
            assert!(value.is_object(), "{uri}");
        }
    }

    #[tokio::test]
    async fn ollama_root_chat_serves_an_untagged_model_asked_as_latest() {
        let upstream = spawn_fake_upstream(false).await;
        let app = build_router(ollama_state(
            single_provider(&upstream, false, catalog()),
            Some(PROVIDER),
        ));
        for (asked, served) in [
            ("qwen:7b:latest", "qwen:7b"),
            ("llama3:latest", "llama3:latest"),
            ("ghost:latest", "ghost:latest"),
        ] {
            let response = app
                .clone()
                .oneshot(request(
                    Method::POST,
                    "/api/chat",
                    Some(&generation_body(asked, None, Some(false))),
                ))
                .await
                .expect("served");
            assert_eq!(response.status(), StatusCode::OK, "{asked}");
            assert_eq!(
                upstream
                    .requests
                    .lock()
                    .expect("capture lock")
                    .last()
                    .expect("the upstream received a request")["model"],
                served,
                "{asked}"
            );
        }
    }

    #[tokio::test]
    async fn ollama_root_show_and_chat_agree_on_what_an_alias_serves() {
        // Two aliases on the target: `mistral`, so `mistral:latest` stands
        // for it, and the tagged `qwen:7b:latest` itself, so that name is
        // served as asked although the catalog lists `qwen:7b`.
        let upstream = spawn_fake_upstream(false).await;
        let chat = format!("{}/v1/chat/completions", upstream.base_url);
        let target = with_aliases(
            provider(PROVIDER, chat, false, catalog()),
            &[
                ("mistral", "mistral-small-upstream"),
                ("qwen:7b:latest", "qwen-7b-upstream"),
            ],
        );
        let app = build_router(ollama_state(
            ProviderRegistry::from_providers(vec![target]).expect("registry"),
            Some(PROVIDER),
        ));

        let (status, shown) = show(&app, "mistral:latest", "model").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            shown["model_info"]["general.basename"], "mistral",
            "`mistral:latest` stands for the alias it is asked as"
        );
        assert!(
            shown["model_info"]
                .as_object()
                .expect("model_info is an object")
                .keys()
                .all(|key| !key.ends_with(".context_length")),
            "an alias records no window: {}",
            shown["model_info"]
        );
        let (status, shown) = show(&app, "qwen:7b:latest", "model").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            shown["model_info"]["general.basename"], "qwen:7b:latest",
            "a tagged name the target serves is not rewritten"
        );
        let (status, error) = show(&app, "ghost:latest", "model").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(
            error["error"]
                .as_str()
                .is_some_and(|message| message.contains("ghost:latest")),
            "the error names the model as asked: {error}"
        );

        for (asked, served) in [
            ("mistral:latest", "mistral-small-upstream"),
            ("qwen:7b:latest", "qwen-7b-upstream"),
        ] {
            let response = app
                .clone()
                .oneshot(request(
                    Method::POST,
                    "/api/chat",
                    Some(&generation_body(asked, None, Some(false))),
                ))
                .await
                .expect("served");
            assert_eq!(response.status(), StatusCode::OK, "{asked}");
            assert_eq!(
                upstream
                    .requests
                    .lock()
                    .expect("capture lock")
                    .last()
                    .expect("the upstream received a request")["model"],
                served,
                "{asked}"
            );
        }
    }

    #[tokio::test]
    async fn ollama_root_chat_goes_on_when_the_catalog_cannot_be_read() {
        // The `name:latest` rewrite needs the catalog. When the catalog
        // cannot be read, the chat still runs and the name goes upstream as
        // asked: a readable catalog would have rewritten this one.
        let upstream = spawn_fake_upstream(false).await;
        let catalog_dir = tempfile::tempdir().expect("catalog dir");
        std::fs::write(
            catalog_dir.path().join(format!("{PROVIDER}.toml")),
            "not a catalog {{{{",
        )
        .expect("cache file");
        let app = build_router(ollama_state_with_catalog_dir(
            single_provider(&upstream, false, catalog()),
            Some(PROVIDER),
            Some(catalog_dir.path().to_path_buf()),
        ));

        let response = app
            .oneshot(request(
                Method::POST,
                "/api/chat",
                Some(&generation_body("qwen:7b:latest", None, Some(false))),
            ))
            .await
            .expect("served");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            upstream
                .requests
                .lock()
                .expect("capture lock")
                .last()
                .expect("the upstream received a request")["model"],
            "qwen:7b:latest"
        );
    }

    #[tokio::test]
    async fn ollama_root_version_answers_the_one_field_a_client_compares() {
        let upstream = spawn_fake_upstream(false).await;
        let app = build_router(ollama_state(
            single_provider(&upstream, false, catalog()),
            Some(PROVIDER),
        ));
        let response = app
            .oneshot(request(Method::GET, "/api/version", None))
            .await
            .expect("served");
        assert_eq!(response.status(), StatusCode::OK);
        let version = body_json(response).await;
        assert_eq!(
            version.as_object().map(serde_json::Map::len),
            Some(1),
            "{version}"
        );
        assert!(
            version["version"]
                .as_str()
                .is_some_and(|release| !release.is_empty()),
            "{version}"
        );
    }

    #[tokio::test]
    async fn ollama_root_routes_write_the_ledger_rows_every_route_writes() {
        use llm_proxy_storage::{ProxyEvent, RecordingBus};

        let upstream = spawn_fake_upstream(false).await;
        let bus = Arc::new(RecordingBus::new());
        let state = ollama_state(single_provider(&upstream, false, catalog()), Some(PROVIDER))
            .with_event_bus(Arc::<RecordingBus>::clone(&bus));
        let app = build_router(state);

        let response = app
            .clone()
            .oneshot(request(
                Method::POST,
                "/api/chat",
                Some(&generation_body("qwen:7b", None, Some(false))),
            ))
            .await
            .expect("served");
        assert_eq!(response.status(), StatusCode::OK);
        drop(body_text(response).await);
        let (status, _) = show(&app, "ghost", "model").await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let events = bus.snapshot();
        let received = events
            .iter()
            .find_map(|event| match event {
                ProxyEvent::RequestReceived(row) => Some(row),
                _ => None,
            })
            .expect("the chat is recorded as received");
        assert_eq!(received.provider, PROVIDER);
        assert_eq!(received.model.requested, "qwen:7b");
        let completed = events
            .iter()
            .find_map(|event| match event {
                ProxyEvent::ResponseCompleted(row) => Some(row),
                _ => None,
            })
            .expect("the chat is recorded as completed");
        assert_eq!(completed.request_id, received.request_id);
        assert_eq!(completed.provider, PROVIDER);
        assert_eq!(
            completed.usage.input_tokens, 21,
            "the upstream's usage is the ledger's"
        );
        let failed = events
            .iter()
            .find_map(|event| match event {
                ProxyEvent::ResponseFailed(row) => Some(row),
                _ => None,
            })
            .expect("the refused show is recorded as failed");
        assert_eq!(failed.provider.as_deref(), Some(PROVIDER));
        assert_eq!(failed.error_kind, "UnknownModel");
        assert_eq!(failed.http_status, 404);
    }

    #[tokio::test]
    async fn ollama_root_routes_ask_for_the_client_key_like_every_route() {
        let upstream = spawn_fake_upstream(false).await;
        let state = ollama_state(single_provider(&upstream, false, catalog()), Some(PROVIDER))
            .with_client_auth(Arc::new(client_auth_for("laptop", "sekrit-token")));
        let app = build_router(state);

        for (method, path, body) in one_request_per_route("qwen:7b") {
            let response = app
                .clone()
                .oneshot(request(method.clone(), path, body.as_ref()))
                .await
                .expect("served");
            assert_eq!(
                response.status(),
                StatusCode::UNAUTHORIZED,
                "{method} {path}"
            );
            assert!(body_json(response).await["error"].is_string(), "{path}");

            let mut authorized = request(method.clone(), path, body.as_ref());
            authorized.headers_mut().insert(
                header::AUTHORIZATION,
                "Bearer laptop.sekrit-token".parse().expect("header"),
            );
            let response = app.clone().oneshot(authorized).await.expect("served");
            assert_eq!(response.status(), StatusCode::OK, "{method} {path}");
        }
        assert_eq!(
            upstream.requests.lock().expect("capture lock").len(),
            2,
            "only the authenticated chat and generate reach the upstream"
        );
    }

    #[tokio::test]
    async fn ollama_root_routes_answer_from_a_pool_target() {
        let upstream = spawn_fake_upstream(false).await;
        let chat = format!("{}/v1/chat/completions", upstream.base_url);
        let registry = ProviderRegistry::from_parts(
            [
                provider("member-a", chat.clone(), false, vec![entry("from-a", None)]),
                provider("member-b", chat, false, vec![entry("from-b", Some(4096))]),
            ],
            [PoolConfig {
                name: "ollama-pool".to_owned(),
                members: vec!["member-a".to_owned(), "member-b".to_owned()],
                strategy: Default::default(),
                weights: Default::default(),
                retry: llm_proxy_core::RetryConfig {
                    max_attempts: 1,
                    backoff: Duration::from_millis(5),
                    cooldown: Duration::from_secs(30),
                    total_timeout: Duration::ZERO,
                    hold: Duration::ZERO,
                },
                affinity: Default::default(),
                health: Default::default(),
            }],
        )
        .expect("registry with a pool");
        let app = build_router(ollama_state(registry, Some("ollama-pool")));

        let mut names: Vec<String> = tags(&app)
            .await
            .into_iter()
            .map(|model| model.name)
            .collect();
        names.sort();
        assert_eq!(
            names,
            ["from-a", "from-b"],
            "a pool lists every member's models"
        );
        let (status, shown) = show(&app, "from-b", "model").await;
        assert_eq!(status, StatusCode::OK);
        let architecture = shown["model_info"]["general.architecture"]
            .as_str()
            .expect("architecture")
            .to_owned();
        assert_eq!(
            shown["model_info"][format!("{architecture}.context_length")],
            4096
        );

        let response = app
            .oneshot(request(
                Method::POST,
                "/api/chat",
                Some(&generation_body("from-a", None, Some(false))),
            ))
            .await
            .expect("served");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(body_json(response).await["done"], true);
    }

    #[tokio::test]
    async fn ollama_tags_emits_one_failure_row_and_parses_refresh_query() {
        use llm_proxy_storage::{ProxyEvent, RecordingBus};

        let upstream = spawn_fake_upstream(false).await;
        let bus = Arc::new(RecordingBus::new());
        let catalog_dir = tempfile::tempdir().expect("catalog dir");
        std::fs::write(
            catalog_dir.path().join(format!("{PROVIDER}.toml")),
            "not a catalog {{{{",
        )
        .expect("cache file");
        let state = ollama_state_with_catalog_dir(
            single_provider(&upstream, false, catalog()),
            Some(PROVIDER),
            Some(catalog_dir.path().to_path_buf()),
        )
        .with_event_bus(Arc::<RecordingBus>::clone(&bus));
        let app = build_router(state);

        // Root /api/tags failure is attributed to the configured target.
        let response = app
            .clone()
            .oneshot(request(Method::GET, "/api/tags", None))
            .await
            .expect("served");
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);

        // Malformed refresh query string is rejected with 400 and attributed.
        let response = app
            .clone()
            .oneshot(request(
                Method::GET,
                "/api/tags?refresh=live&refresh=live",
                None,
            ))
            .await
            .expect("served");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        // Invalid provider name emits exactly one ResponseFailed row.
        let response = app
            .oneshot(request(Method::GET, "/providers/bad$name/api/tags", None))
            .await
            .expect("served");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let events = bus.snapshot();
        let failed: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                ProxyEvent::ResponseFailed(row) => Some(row),
                _ => None,
            })
            .collect();
        assert_eq!(
            failed.len(),
            3,
            "one ResponseFailed row per failed request, no double emission: {failed:?}"
        );
        assert_eq!(failed[0].provider.as_deref(), Some(PROVIDER));
        assert_eq!(failed[1].provider.as_deref(), Some(PROVIDER));
        assert_eq!(failed[1].http_status, 400);
        assert_eq!(failed[2].provider.as_deref(), Some("bad$name"));
        assert_eq!(failed[2].http_status, 400);
    }

    #[tokio::test]
    async fn ollama_root_tags_only_refreshes_on_exact_refresh_live_param() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let discovery_hits = Arc::new(AtomicUsize::new(0));
        let hits = Arc::clone(&discovery_hits);
        let discovery_app = Router::new().route(
            "/v1/models",
            axum::routing::get(move || {
                let hits = Arc::clone(&hits);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "application/json")],
                        r#"{"data":[{"id":"discovered-model"}]}"#,
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind discovery");
        let addr = listener.local_addr().expect("discovery addr");
        tokio::spawn(async move {
            if let Err(error) = axum::serve(listener, discovery_app).await {
                eprintln!("discovery server stopped: {error}");
            }
        });

        let upstream = spawn_fake_upstream(false).await;
        let mut p = provider(
            PROVIDER,
            format!("{}/v1/chat/completions", upstream.base_url),
            false,
            catalog(),
        );
        p.catalog.as_mut().expect("catalog").mode = llm_proxy_core::ProviderCatalogMode::Hybrid;
        p.discovery = Some(llm_proxy_core::ProviderDiscoveryConfig {
            kind: llm_proxy_core::ProviderDiscoveryKind::OpenAiModels,
            endpoint: format!("http://{addr}/v1/models"),
            headers: HashMap::new(),
            max_pages: 10,
            max_models: 1000,
            max_response_bytes: 1024 * 1024,
        });
        let registry = ProviderRegistry::from_providers(vec![p]).expect("registry");
        let app = build_router(ollama_state(registry, Some(PROVIDER)));

        // Prime cache with the first request (1 hit), then check non-matching query
        // strings that contain the substring "refresh=live" do not force a live refresh.
        let _ = app
            .clone()
            .oneshot(request(Method::GET, "/api/tags", None))
            .await
            .expect("served");
        let after_prime = discovery_hits.load(Ordering::SeqCst);

        for uri in ["/api/tags?q=refresh=live", "/api/tags?refresh=live2"] {
            let response = app
                .clone()
                .oneshot(request(Method::GET, uri, None))
                .await
                .expect("served");
            assert_eq!(response.status(), StatusCode::OK, "{uri}");
            assert_eq!(
                discovery_hits.load(Ordering::SeqCst),
                after_prime,
                "{uri} must not trigger live discovery"
            );
        }

        let response = app
            .oneshot(request(Method::GET, "/api/tags?refresh=live", None))
            .await
            .expect("served");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            discovery_hits.load(Ordering::SeqCst),
            after_prime + 1,
            "exact ?refresh=live triggers live discovery"
        );
    }

    #[tokio::test]
    async fn ollama_root_chat_skips_catalog_when_latest_appears_only_in_prompt() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let discovery_hits = Arc::new(AtomicUsize::new(0));
        let hits = Arc::clone(&discovery_hits);
        let discovery_app = Router::new().route(
            "/v1/models",
            axum::routing::get(move || {
                let hits = Arc::clone(&hits);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "application/json")],
                        r#"{"data":[{"id":"qwen:7b"}]}"#,
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind discovery");
        let addr = listener.local_addr().expect("discovery addr");
        tokio::spawn(async move {
            if let Err(error) = axum::serve(listener, discovery_app).await {
                eprintln!("discovery server stopped: {error}");
            }
        });

        let upstream = spawn_fake_upstream(false).await;
        let mut p = provider(
            PROVIDER,
            format!("{}/v1/chat/completions", upstream.base_url),
            false,
            catalog(),
        );
        p.catalog.as_mut().expect("catalog").mode = llm_proxy_core::ProviderCatalogMode::Discovered;
        p.discovery = Some(llm_proxy_core::ProviderDiscoveryConfig {
            kind: llm_proxy_core::ProviderDiscoveryKind::OpenAiModels,
            endpoint: format!("http://{addr}/v1/models"),
            headers: HashMap::new(),
            max_pages: 10,
            max_models: 1000,
            max_response_bytes: 1024 * 1024,
        });
        let registry = ProviderRegistry::from_providers(vec![p]).expect("registry");
        let app = build_router(ollama_state(registry, Some(PROVIDER)));

        let body = serde_json::json!({
            "model": "qwen:7b",
            "messages": [{"role": "user", "content": "docker pull alpine:latest"}],
            "stream": false
        });
        let response = app
            .oneshot(request(Method::POST, "/api/chat", Some(&body)))
            .await
            .expect("served");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            discovery_hits.load(Ordering::SeqCst),
            0,
            "prompt containing :latest must not read the catalog when model does not end with :latest"
        );
    }
}
