//! Host/Origin guard integration tests (plan 07 step 1, backlog 11): under
//! anonymous auth a request with a foreign `Host`, `Origin`, or hostile
//! `Sec-Fetch-Site` is refused, while loopback callers pass.

use std::collections::HashMap;
use std::time::Duration;

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use llm_proxy_adapters::ProviderAdapterRegistry;
use llm_proxy_core::{
    AppConfig, AuthConfig, AuthMode, AuthStyle, ProviderAdapterConfig, ProviderConfig,
    ProviderRegistry, ProviderRoutesConfig, ServerConfig,
};
use llm_proxy_server::{AppState, BuildInfo, build_router};
use llm_proxy_transport::ProxyClient;
use serde_json::{Value, json};
use tower::ServiceExt;

#[cfg(test)]
mod tests {
    use super::*;

    fn app_config(allowed_origins: Option<Vec<String>>, auth: AuthConfig) -> AppConfig {
        AppConfig {
            server: ServerConfig {
                bind: "127.0.0.1:3456".parse().unwrap(),
                request_timeout: Duration::from_secs(300),
                shutdown_timeout: Duration::from_secs(30),
                log_level: "info".to_owned(),
                hot_reload: false,
                allowed_origins,
                server_name: "host-guard-test".to_owned(),
                rate_limit_rpm: 100,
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
            auth,
            storage: None,
            replica: None,
            mcp: None,
        }
    }

    fn state(allowed_origins: Option<Vec<String>>, auth: AuthConfig) -> AppState {
        app_state(app_config(allowed_origins, auth))
    }

    /// The same state with `[server.tls]` configured (the paths are never
    /// read: only the guard's same-origin scheme derivation consults them).
    fn state_with_tls(allowed_origins: Option<Vec<String>>, auth: AuthConfig) -> AppState {
        let mut config = app_config(allowed_origins, auth);
        config.server.tls = Some(llm_proxy_core::TlsConfig {
            cert: std::path::PathBuf::from("cert.pem"),
            key: std::path::PathBuf::from("key.pem"),
        });
        app_state(config)
    }

    fn app_state(config: AppConfig) -> AppState {
        let provider = ProviderConfig {
            name: "mock".to_owned(),
            api_key: secrecy::SecretString::from("test-key"),
            auth_style: AuthStyle::XApiKey,
            passthrough_auth: false,
            api_keys: None,
            retry: None,
            egress: None,
            adapters: HashMap::from([(
                "messages".to_owned(),
                ProviderAdapterConfig {
                    protocol: "anthropic_messages".to_owned(),
                    // An unreachable loopback upstream: the handler's own error
                    // (a 5xx) proves the request passed the guard and reached
                    // the engine.
                    endpoint: "https://127.0.0.1:9/v1/messages".to_owned(),
                    headers: std::sync::Arc::new(HashMap::new()),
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
        };
        let registry = ProviderRegistry::from_providers(vec![provider]).expect("registry");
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
    }

    fn post_messages(extra: &[(&'static str, &'static str)]) -> Request<Body> {
        let mut builder = Request::builder()
            .method("POST")
            .uri("/providers/mock/v1/messages")
            .header("content-type", "application/json");
        for (name, value) in extra {
            builder = builder.header(*name, *value);
        }
        builder
            .body(Body::from(
                json!({
                    "model": "claude-sonnet-4-6",
                    "messages": [{ "role": "user", "content": "hi" }],
                    "max_tokens": 8
                })
                .to_string(),
            ))
            .unwrap()
    }

    fn get_with_host(path: &'static str, host: &'static str) -> Request<Body> {
        Request::builder()
            .method("GET")
            .uri(path)
            .header("host", host)
            .body(Body::empty())
            .unwrap()
    }

    async fn body_json(response: axum::response::Response) -> Value {
        let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    }

    #[tokio::test]
    async fn a_request_without_origin_passes_under_anonymous_auth() {
        let app = build_router(state(None, AuthConfig::default()));
        let response = app.oneshot(post_messages(&[])).await.unwrap();
        assert_ne!(
            response.status(),
            StatusCode::FORBIDDEN,
            "a non-browser loopback caller must not be refused by the host guard"
        );
    }

    #[tokio::test]
    async fn a_rebound_host_is_refused_under_anonymous_auth() {
        let app = build_router(state(None, AuthConfig::default()));
        let response = app
            .clone()
            .oneshot(post_messages(&[("host", "rebind.attacker.example:3456")]))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let body = body_json(response).await;
        assert_eq!(
            body["error"]["type"], "forbidden_request_source",
            "the refusal must identify itself: {body}"
        );
        assert!(
            body["error"]["message"]
                .as_str()
                .is_some_and(|message| message.contains("Host")),
            "the refusal must name the refused header: {body}"
        );
    }

    /// The host guard's inline 403 body is rendered before any route handler,
    /// so it must still carry the policy table's `x-should-retry` row (plan 05
    /// step 1): the proxy does not want the same foreign-host request retried.
    #[tokio::test]
    async fn a_foreign_host_refusal_carries_the_retry_policy() {
        let app = build_router(state(None, AuthConfig::default()));
        let response = app
            .oneshot(post_messages(&[("host", "evil.example")]))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert_eq!(
            response
                .headers()
                .get("x-should-retry")
                .and_then(|value| value.to_str().ok()),
            Some("false"),
            "the 403 foreign-host refusal must carry the table's x-should-retry"
        );
    }

    #[tokio::test]
    async fn a_browser_request_with_a_foreign_origin_is_refused() {
        let app = build_router(state(None, AuthConfig::default()));
        // A browser scripted request carries Fetch Metadata alongside Origin.
        let response = app
            .clone()
            .oneshot(post_messages(&[
                ("host", "127.0.0.1:3456"),
                ("origin", "https://app.attacker.example"),
                ("sec-fetch-site", "same-site"),
                ("sec-fetch-mode", "cors"),
            ]))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let body = body_json(response).await;
        assert!(
            body["error"]["message"]
                .as_str()
                .is_some_and(|message| message.contains("Origin")),
            "the refusal must name the refused header: {body}"
        );
    }

    /// Captured CLI traffic (the contract-replay fixtures) carries an `Origin`
    /// header with no browser markers; the guard must not refuse it.
    #[tokio::test]
    async fn a_non_browser_request_with_an_origin_header_passes() {
        let app = build_router(state(None, AuthConfig::default()));
        let response = app
            .oneshot(post_messages(&[("origin", "https://evil.example")]))
            .await
            .unwrap();
        assert_ne!(
            response.status(),
            StatusCode::FORBIDDEN,
            "a non-browser client's stray Origin header must not be refused (the \
             Host check already pinned it to this listener)"
        );
    }

    #[tokio::test]
    async fn a_cross_site_fetch_metadata_request_is_refused() {
        let app = build_router(state(None, AuthConfig::default()));
        for site in ["cross-site", "same-site"] {
            let response = app
                .clone()
                .oneshot(post_messages(&[
                    ("host", "127.0.0.1:3456"),
                    ("sec-fetch-site", site),
                ]))
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::FORBIDDEN,
                "Sec-Fetch-Site: {site} is another site's script"
            );
        }
        // The proxy's own page and user navigations pass.
        for site in ["same-origin", "none"] {
            let response = app
                .clone()
                .oneshot(post_messages(&[
                    ("host", "127.0.0.1:3456"),
                    ("sec-fetch-site", site),
                ]))
                .await
                .unwrap();
            assert_ne!(
                response.status(),
                StatusCode::FORBIDDEN,
                "Sec-Fetch-Site: {site} must be admitted"
            );
        }
    }

    #[tokio::test]
    async fn the_operators_listed_origin_is_admitted_for_browser_requests() {
        let app = build_router(state(
            Some(vec!["https://app.mycompany.example".to_owned()]),
            AuthConfig::default(),
        ));
        let response = app
            .clone()
            .oneshot(post_messages(&[
                ("host", "127.0.0.1:3456"),
                ("origin", "https://app.mycompany.example"),
                ("sec-fetch-site", "cross-site"),
            ]))
            .await
            .unwrap();
        assert_ne!(
            response.status(),
            StatusCode::FORBIDDEN,
            "an origin the operator listed in server.allowed_origins must pass"
        );

        // Any other origin still refuses.
        let response = app
            .oneshot(post_messages(&[
                ("host", "127.0.0.1:3456"),
                ("origin", "https://other.example"),
                ("sec-fetch-site", "cross-site"),
            ]))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }

    /// The client-keys fixture: a mode under which the host guard stands
    /// down because a browser page holds no credential.
    fn client_keys_auth() -> AuthConfig {
        AuthConfig {
            mode: AuthMode::ClientKeys,
            clients: std::collections::HashMap::from([(
                "laptop".to_owned(),
                llm_proxy_core::ClientKeySpec::Verifier(secrecy::SecretString::from(
                    "$argon2id$v=19$m=8,t=1,p=1$c2FsdA$aGFzaA",
                )),
            )]),
            admin: None,
            legacy_bare_tokens: false,
        }
    }

    /// Client-keys mode carries a credential a browser page does not hold, so the
    /// guard stands down there: the request reaches the auth middleware instead.
    #[tokio::test]
    async fn the_guard_stands_down_under_client_keys_auth() {
        let app = build_router(state(None, client_keys_auth()));
        let response = app
            .oneshot(post_messages(&[
                ("host", "rebind.attacker.example:3456"),
                ("origin", "https://app.attacker.example"),
            ]))
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::UNAUTHORIZED,
            "under client keys the auth middleware answers, not the host guard"
        );
    }

    /// The lightweight routes (`/health`, `/ready`, `/version`) sit behind
    /// the same host guard as the API surface (plan 07 step 8): a rebound
    /// Host must not read the build info or server name. Probes stay
    /// unauthenticated — the guard stands down under client-keys auth — and
    /// a loopback Host still serves the routes.
    #[tokio::test]
    async fn lightweight_routes_refuse_a_rebound_host_under_anonymous_auth() {
        let app = build_router(state(None, AuthConfig::default()));
        for path in ["/version", "/health", "/ready"] {
            let response = app
                .clone()
                .oneshot(get_with_host(path, "rebind.attacker.example:3456"))
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::FORBIDDEN,
                "GET {path} on a rebound host must be refused"
            );
            let body = body_json(response).await;
            assert_eq!(
                body["error"]["type"], "forbidden_request_source",
                "the refusal must identify itself: {body}"
            );
        }

        let response = app
            .clone()
            .oneshot(get_with_host("/version", "127.0.0.1:3456"))
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "a loopback Host still serves the lightweight routes"
        );

        // Client-keys mode: the guard stands down (see
        // `the_guard_stands_down_under_client_keys_auth`), so unauthenticated
        // load-balancer probes keep working even with a foreign Host.
        let app = build_router(state(None, client_keys_auth()));
        let response = app
            .oneshot(get_with_host("/health", "rebind.attacker.example:3456"))
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "health probes must stay unauthenticated under client-keys auth"
        );
    }

    /// The guard must not break the plain HTTP plumbing axum depends on: a
    /// default Host header (loopback, set by every HTTP client) passes.
    #[tokio::test]
    async fn a_loopback_host_header_passes() {
        let app = build_router(state(None, AuthConfig::default()));
        for host in ["127.0.0.1:3456", "localhost:3456", "[::1]:3456"] {
            let response = app
                .clone()
                .oneshot(post_messages(&[("host", host)]))
                .await
                .unwrap();
            assert_ne!(
                response.status(),
                StatusCode::FORBIDDEN,
                "Host {host} names this listener and must pass"
            );
        }
    }

    fn get_http2_with_host(uri: &str, host: &str) -> Request<Body> {
        Request::builder()
            .method("GET")
            .version(axum::http::Version::HTTP_2)
            .uri(uri)
            .header("host", host)
            .body(Body::empty())
            .unwrap()
    }

    // The synthetic HTTP/2 requests below (Version::HTTP_2 + absolute URI,
    // no Host header) mirror h2's server-side conversion: hyper 1.x serves
    // HTTP/2 through h2 0.4, whose server translation copies the
    // :authority pseudo-header into req.uri() and sets Version::HTTP_2
    // without synthesizing a Host header. The h2c prior-knowledge test
    // below proves that conversion through the real server; the synthetic
    // shape stays for cases a live connection cannot easily express.
    fn post_http2(uri: &str) -> Request<Body> {
        Request::builder()
            .method("POST")
            .version(axum::http::Version::HTTP_2)
            .uri(uri)
            .header("content-type", "application/json")
            .body(Body::from(
                json!({
                    "model": "claude-sonnet-4-6",
                    "messages": [{ "role": "user", "content": "hi" }],
                    "max_tokens": 8
                })
                .to_string(),
            ))
            .unwrap()
    }

    /// One real h2c prior-knowledge exchange against a served router:
    /// connects to `addr` over TCP and sends `GET uri` as HTTP/2, so the
    /// authority under test travels as the `:authority` pseudo-header.
    async fn h2c_get_status(addr: std::net::SocketAddr, uri: &str) -> StatusCode {
        let uri = uri.to_owned();
        let exchange = async move {
            let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            let (sender, connection) = h2::client::handshake(stream).await.unwrap();
            tokio::spawn(async move {
                if let Err(error) = connection.await {
                    eprintln!("h2 client connection ended: {error}");
                }
            });
            let mut sender = sender.ready().await.unwrap();
            let request = Request::builder()
                .method("GET")
                .uri(uri.as_str())
                .body(())
                .unwrap();
            let (response, _stream) = sender.send_request(request, true).unwrap();
            response.await.unwrap().status()
        };
        tokio::time::timeout(Duration::from_secs(10), exchange)
            .await
            .expect("the h2c exchange completes within 10s")
    }

    /// End to end over a real connection: `axum::serve` (hyper's auto
    /// server) sniffs the h2 prior-knowledge preface, h2 puts the
    /// `:authority` into the request URI, and the guard judges it -- a
    /// loopback authority reaches `/version`, a rebound one is refused.
    #[tokio::test]
    async fn h2c_prior_knowledge_requests_are_judged_by_their_authority() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = build_router(state(None, AuthConfig::default()));
        tokio::spawn(async move {
            if let Err(error) = axum::serve(listener, app).await {
                eprintln!("host-guard test server stopped: {error}");
            }
        });

        let admitted = h2c_get_status(addr, &format!("http://{addr}/version")).await;
        assert_eq!(
            admitted,
            StatusCode::OK,
            "an h2c request whose :authority names this listener must be admitted"
        );
        let refused = h2c_get_status(
            addr,
            &format!("http://rebind.attacker.example:{}/version", addr.port()),
        )
        .await;
        assert_eq!(
            refused,
            StatusCode::FORBIDDEN,
            "an h2c request whose :authority is a rebound name must be refused"
        );
    }

    /// Under HTTP/2 the authority travels as `:authority`, which axum
    /// surfaces as the URI authority with no `Host` header at all: the
    /// guard must judge that authority or a rebound name walks past it.
    #[tokio::test]
    async fn http2_requests_are_judged_by_their_authority_without_a_host_header() {
        let app = build_router(state(None, AuthConfig::default()));
        let refused = app
            .clone()
            .oneshot(post_http2(
                "http://rebind.attacker.example:3456/providers/mock/v1/messages",
            ))
            .await
            .unwrap();
        assert_eq!(
            refused.status(),
            StatusCode::FORBIDDEN,
            "an HTTP/2 request whose :authority is a rebound name must be refused"
        );
        let body = body_json(refused).await;
        assert!(
            body["error"]["message"]
                .as_str()
                .is_some_and(|message| message.contains("Host")),
            "the refusal must name the refused host: {body}"
        );

        let admitted = app
            .oneshot(post_http2(
                "http://127.0.0.1:3456/providers/mock/v1/messages",
            ))
            .await
            .unwrap();
        assert_ne!(
            admitted.status(),
            StatusCode::FORBIDDEN,
            "an HTTP/2 request whose :authority names this listener must pass"
        );
    }

    /// When both a `Host` header and a URI authority are present, both
    /// are judged: neither may be foreign, and the two must agree on the
    /// parsed host and the effective port (a bare `Host: localhost` and
    /// `:authority: localhost:80` on a plain-HTTP listener are the same).
    #[tokio::test]
    async fn a_disagreeing_host_and_authority_pair_is_refused() {
        let app = build_router(state(None, AuthConfig::default()));
        for (host, uri) in [
            ("127.0.0.1:3456", "http://127.0.0.1:9999/version"),
            ("localhost:3456", "http://127.0.0.1:3456/version"),
            ("localhost", "http://localhost:3456/version"),
        ] {
            let response = app
                .clone()
                .oneshot(get_http2_with_host(uri, host))
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::FORBIDDEN,
                "Host {host:?} with authority in {uri:?} disagree and must be refused"
            );
        }
    }

    #[tokio::test]
    async fn a_foreign_host_or_authority_is_refused_when_both_are_present() {
        let app = build_router(state(None, AuthConfig::default()));
        for (host, uri) in [
            (
                "127.0.0.1:3456",
                "http://rebind.attacker.example:3456/version",
            ),
            (
                "rebind.attacker.example:3456",
                "http://127.0.0.1:3456/version",
            ),
        ] {
            let response = app
                .clone()
                .oneshot(get_http2_with_host(uri, host))
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::FORBIDDEN,
                "Host {host:?} with authority in {uri:?} has a foreign side and must be refused"
            );
        }
    }

    #[tokio::test]
    async fn an_agreeing_host_and_authority_pair_is_admitted() {
        let app = build_router(state(None, AuthConfig::default()));
        for (host, uri) in [
            ("localhost", "http://localhost:80/version"),
            ("127.0.0.1:3456", "http://127.0.0.1:3456/version"),
            ("LOCALHOST:3456", "http://localhost:3456/version"),
            ("[::1]:3456", "http://[::1]:3456/version"),
        ] {
            let response = app
                .clone()
                .oneshot(get_http2_with_host(uri, host))
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::OK,
                "Host {host:?} with authority in {uri:?} agree and must be admitted"
            );
        }
    }

    /// An HTTP/2 request carries no `Host` header to fall back on, so one
    /// with neither `:authority` nor a `Host` header has no host
    /// information at all and must fail closed.
    #[tokio::test]
    async fn an_http2_request_without_any_host_information_is_refused() {
        let app = build_router(state(None, AuthConfig::default()));
        let response = app
            .oneshot(post_http2("/providers/mock/v1/messages"))
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::FORBIDDEN,
            "missing host information under anonymous auth must fail closed"
        );
    }

    /// A browser-shaped request (a `Sec-Fetch-Site` attached) whose host
    /// information was stripped entirely must fail closed too, even when
    /// its `Sec-Fetch-Site` value on its own would be admitted.
    #[tokio::test]
    async fn a_browser_request_without_any_host_information_is_refused() {
        let app = build_router(state(None, AuthConfig::default()));
        let response = app
            .oneshot(post_messages(&[("sec-fetch-site", "same-origin")]))
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::FORBIDDEN,
            "a Sec-Fetch-Site request with no Host and no authority must fail closed"
        );
    }

    /// With `[server.tls]` on, this proxy's own origin is `https://…`: a
    /// same-origin browser request over TLS must be admitted, and the
    /// same request against a plain-HTTP listener must still be foreign.
    #[tokio::test]
    async fn an_https_same_origin_is_admitted_only_when_tls_is_configured() {
        let browser = [
            ("host", "127.0.0.1:3456"),
            ("origin", "https://localhost:3456"),
            ("sec-fetch-site", "same-origin"),
        ];
        let tls_app = build_router(state_with_tls(None, AuthConfig::default()));
        let admitted = tls_app.oneshot(post_messages(&browser)).await.unwrap();
        assert_ne!(
            admitted.status(),
            StatusCode::FORBIDDEN,
            "an https same-origin request must pass when TLS is configured"
        );

        let plain_app = build_router(state(None, AuthConfig::default()));
        let refused = plain_app.oneshot(post_messages(&browser)).await.unwrap();
        assert_eq!(
            refused.status(),
            StatusCode::FORBIDDEN,
            "an https origin is foreign to a plain-HTTP listener"
        );
    }

    /// A non-UTF-8 `Host` value cannot name this listener; it must be
    /// refused, never skipped as if the header were absent.
    #[tokio::test]
    async fn a_non_utf8_host_is_refused() {
        let app = build_router(state(None, AuthConfig::default()));
        let request = Request::builder()
            .method("POST")
            .uri("/providers/mock/v1/messages")
            .header("content-type", "application/json")
            .header(
                "host",
                axum::http::HeaderValue::from_bytes(&[0xff, 0xfe]).unwrap(),
            )
            .body(Body::from(
                json!({
                    "model": "claude-sonnet-4-6",
                    "messages": [{ "role": "user", "content": "hi" }],
                    "max_tokens": 8
                })
                .to_string(),
            ))
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(
            response.status(),
            StatusCode::FORBIDDEN,
            "a non-UTF-8 Host must fail closed"
        );
    }

    /// A non-UTF-8 `Origin` on a browser request is present-but-foreign,
    /// never absent: with a benign `Sec-Fetch-Site` it must still refuse.
    #[tokio::test]
    async fn a_non_utf8_origin_is_refused_for_a_browser_request() {
        let app = build_router(state(None, AuthConfig::default()));
        let request = Request::builder()
            .method("POST")
            .uri("/providers/mock/v1/messages")
            .header("content-type", "application/json")
            .header("host", "127.0.0.1:3456")
            .header(
                "origin",
                axum::http::HeaderValue::from_bytes(&[0xff, 0xfe]).unwrap(),
            )
            .header("sec-fetch-site", "same-origin")
            .body(Body::from(
                json!({
                    "model": "claude-sonnet-4-6",
                    "messages": [{ "role": "user", "content": "hi" }],
                    "max_tokens": 8
                })
                .to_string(),
            ))
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(
            response.status(),
            StatusCode::FORBIDDEN,
            "a non-UTF-8 Origin must be treated as present but not allowed"
        );
    }

    /// A non-UTF-8 `Sec-Fetch-Site` likewise cannot be read as the benign
    /// `same-origin`/`none` or as absent.
    #[tokio::test]
    async fn a_non_utf8_sec_fetch_site_is_refused() {
        let app = build_router(state(None, AuthConfig::default()));
        let request = Request::builder()
            .method("POST")
            .uri("/providers/mock/v1/messages")
            .header("content-type", "application/json")
            .header("host", "127.0.0.1:3456")
            .header(
                "sec-fetch-site",
                axum::http::HeaderValue::from_bytes(&[0xff, 0xfe]).unwrap(),
            )
            .body(Body::from(
                json!({
                    "model": "claude-sonnet-4-6",
                    "messages": [{ "role": "user", "content": "hi" }],
                    "max_tokens": 8
                })
                .to_string(),
            ))
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(
            response.status(),
            StatusCode::FORBIDDEN,
            "a non-UTF-8 Sec-Fetch-Site must be treated as present but not allowed"
        );
    }
    /// Sanity for the "reaches the engine" claims above: without any guard
    /// headers the same request's status comes from the engine (an upstream
    /// error), proving 403 responses were produced by the guard and nothing else.
    #[tokio::test]
    async fn unguarded_requests_reach_the_engine_and_fail_upstream() {
        let app = build_router(state(None, AuthConfig::default()));
        let response = app.oneshot(post_messages(&[])).await.unwrap();
        assert!(
            response.status().is_server_error(),
            "the unreachable upstream must produce a 5xx from the engine, got {}",
            response.status()
        );
    }
}

#[cfg(test)]
mod loop_guard_tests {
    use super::*;
    use llm_proxy_core::HOP_HEADER;

    fn plain_state() -> AppState {
        let provider = ProviderConfig {
            name: "mock".to_owned(),
            api_key: secrecy::SecretString::from("test-key"),
            auth_style: AuthStyle::XApiKey,
            passthrough_auth: false,
            api_keys: None,
            retry: None,
            egress: None,
            adapters: HashMap::from([(
                "messages".to_owned(),
                ProviderAdapterConfig {
                    protocol: "anthropic_messages".to_owned(),
                    endpoint: "https://127.0.0.1:9/v1/messages".to_owned(),
                    headers: std::sync::Arc::new(HashMap::new()),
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
        };
        let registry = ProviderRegistry::from_providers(vec![provider]).expect("registry");
        AppState::new(
            AppConfig {
                server: ServerConfig {
                    bind: "127.0.0.1:3456".parse().unwrap(),
                    request_timeout: Duration::from_secs(300),
                    shutdown_timeout: Duration::from_secs(30),
                    log_level: "info".to_owned(),
                    hot_reload: false,
                    allowed_origins: None,
                    server_name: "loop-guard-test".to_owned(),
                    rate_limit_rpm: 100,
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
                auth: AuthConfig::default(),
                storage: None,
                replica: None,
                mcp: None,
            },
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
    }

    fn post(path: &str, hop: bool) -> Request<Body> {
        let mut builder = Request::builder()
            .method("POST")
            .uri(path)
            .header("content-type", "application/json");
        if hop {
            builder = builder.header(HOP_HEADER, "1");
        }
        builder
            .body(Body::from(
                serde_json::json!({
                    "model": "claude-sonnet-4-6",
                    "messages": [{ "role": "user", "content": "hi" }],
                    "max_tokens": 8
                })
                .to_string(),
            ))
            .unwrap()
    }

    /// Backlog 32: a request already carrying this proxy's egress hop marker
    /// is inside a forwarding loop; it is answered 508, not forwarded.
    #[tokio::test]
    async fn a_request_carrying_the_hop_marker_is_refused_with_508() {
        let app = build_router(plain_state());
        let response = app
            .oneshot(post("/providers/mock/v1/messages", true))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::LOOP_DETECTED);
        // The policy table's row governs the header on every error response,
        // including this guard's inline body (plan 05 step 1): a retry loops
        // again, so the table must say false.
        assert_eq!(
            response
                .headers()
                .get("x-should-retry")
                .and_then(|value| value.to_str().ok()),
            Some("false"),
            "the 508 loop refusal must carry the table's x-should-retry"
        );
        let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["type"], "proxy_loop_detected");
        assert!(
            body["error"]["message"]
                .as_str()
                .is_some_and(|m| m.contains("x-llm-proxy-hop")),
            "the refusal must name the marker so the operator can find the loop: {body}"
        );
    }

    /// The same request without the marker passes the loop guard and reaches
    /// the engine (its upstream error is the observable proof).
    #[tokio::test]
    async fn the_same_request_without_the_marker_is_not_refused() {
        let app = build_router(plain_state());
        let response = app
            .oneshot(post("/providers/mock/v1/messages", false))
            .await
            .unwrap();
        assert_ne!(
            response.status(),
            StatusCode::LOOP_DETECTED,
            "only looped requests are refused"
        );
    }
}
