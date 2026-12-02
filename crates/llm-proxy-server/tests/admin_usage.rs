//! Router-level tests for the admin `/usage` surface on both mounts: the
//! dedicated admin listener router and the opt-in main-listener mount.

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use axum::body::Body;
    use axum::http::Method;
    use axum::http::Request;
    use axum::http::StatusCode;
    use llm_proxy_core::{AppConfig, ServerConfig, StorageConfig};
    use llm_proxy_server::{
        AppState, BuildInfo, admin_router_with_ingest, build_router, read_only_admin_router,
    };
    use llm_proxy_storage::{EventBus, SqliteEventBus};
    use tower::ServiceExt;

    const ADMIN_TOKEN: &str = "integration-admin-token";

    async fn seeded_ledger_path(dir: &tempfile::TempDir) -> std::path::PathBuf {
        let path = dir.path().join("usage.db");
        let bus = SqliteEventBus::open(
            &path,
            llm_proxy_storage::RetentionPolicy {
                max_age: None,
                max_rows: None,
                prune_every: Duration::from_secs(3600),
            },
        )
        .expect("open ledger");
        bus.emit(&llm_proxy_storage::ProxyEvent::RequestReceived(
            llm_proxy_storage::RequestReceived {
                request_id: "srv-1".to_owned(),
                timestamp: time::OffsetDateTime::now_utc(),
                caller: "laptop".to_owned(),
                provider: "prov-a".to_owned(),
                route_kind: "messages".to_owned(),
                client_protocol: "anthropic".to_owned(),
                model: llm_proxy_protocol::core::ModelRef {
                    requested: "claude-3".to_owned(),
                    upstream: None,
                },
                streaming: false,
                body_hash: "digest".to_owned(),
                session_id: None,
            },
        ));
        let closer = std::sync::Arc::new(bus);
        tokio::task::spawn_blocking(move || closer.close())
            .await
            .expect("close joined");
        path
    }

    fn make_config(
        db_path: std::path::PathBuf,
        admin: Option<llm_proxy_core::AdminAuthConfig>,
        on_main_listener: bool,
    ) -> AppConfig {
        AppConfig {
            server: ServerConfig {
                bind: "127.0.0.1:3456".parse().unwrap(),
                request_timeout: Duration::from_secs(300),
                shutdown_timeout: Duration::from_secs(30),
                log_level: "info".to_owned(),
                hot_reload: false,
                allowed_origins: None,
                server_name: "admin-usage-test".to_owned(),
                rate_limit_rpm: 100,
                trust_forwarded_headers: false,
                cache: Default::default(),
                idempotency: Default::default(),
                metrics: Default::default(),
                log_format: Default::default(),
                admin_bind: None,
                admin_on_main_listener: on_main_listener,
                endpoint_families: Default::default(),
                upstream_timeouts: Default::default(),
                bare_v1: Default::default(),
                ollama: Default::default(),
                tls: None,
                preflight: Default::default(),
                semantic_cache: Default::default(),
                guardrails: Default::default(),
            },
            auth: llm_proxy_core::AuthConfig {
                mode: llm_proxy_core::AuthMode::None,
                clients: std::collections::HashMap::new(),
                admin,
                legacy_bare_tokens: false,
            },
            storage: Some(StorageConfig {
                path: db_path,
                max_age: None,
                max_rows: None,
                prune_interval: Duration::from_secs(3600),
            }),
            replica: None,
            mcp: None,
        }
    }

    fn make_state(config: AppConfig) -> AppState {
        AppState::new(
            config,
            llm_proxy_core::ProviderRegistry::from_providers(vec![]).expect("empty registry"),
            llm_proxy_adapters::ProviderAdapterRegistry::builtin(),
            llm_proxy_transport::ProxyClient::try_new().expect("client"),
            BuildInfo {
                name: "test",
                version: "0.0.0",
                target: "test",
                git_sha: "test",
            },
        )
        .expect("app state")
    }

    async fn send(
        app: axum::Router,
        method: Method,
        uri: &str,
        token: Option<&str>,
    ) -> (StatusCode, String) {
        let mut builder = Request::builder().method(method).uri(uri);
        if let Some(token) = token {
            builder = builder.header("authorization", format!("Bearer {token}"));
        }
        let response = app
            .oneshot(builder.body(Body::empty()).expect("request builds"))
            .await
            .expect("oneshot");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        (status, String::from_utf8_lossy(&bytes).into_owned())
    }

    async fn get(app: axum::Router, uri: &str, token: Option<&str>) -> (StatusCode, String) {
        send(app, Method::GET, uri, token).await
    }

    async fn post(
        app: axum::Router,
        uri: &str,
        token: Option<&str>,
        body: &str,
    ) -> (StatusCode, String) {
        let mut builder = Request::builder()
            .method("POST")
            .uri(uri)
            .header("content-type", "application/json");
        if let Some(token) = token {
            builder = builder.header("authorization", format!("Bearer {token}"));
        }
        let response = app
            .oneshot(
                builder
                    .body(Body::from(body.to_owned()))
                    .expect("request builds"),
            )
            .await
            .expect("oneshot");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        (status, String::from_utf8_lossy(&bytes).into_owned())
    }

    #[tokio::test]
    async fn main_listener_has_no_usage_surface_by_default() {
        let dir = tempfile::tempdir().unwrap();
        let path = seeded_ledger_path(&dir).await;
        let state = make_state(make_config(
            path,
            Some(llm_proxy_core::AdminAuthConfig {
                token: secrecy::SecretString::from(ADMIN_TOKEN),
                key_store: None,
            }),
            false,
        ));
        let (status, _) = get(
            build_router(state.clone()),
            "/usage/summary",
            Some(ADMIN_TOKEN),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "without the opt-in, the main listener must not serve /usage even to the admin token"
        );
        let (status, _) = post(
            build_router(state),
            "/usage/requests",
            Some(ADMIN_TOKEN),
            REPORTED,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "nor the ingest under it");
    }

    #[cfg(feature = "admin")]
    #[tokio::test]
    async fn main_listener_optin_serves_usage_behind_the_admin_token() {
        let dir = tempfile::tempdir().unwrap();
        let path = seeded_ledger_path(&dir).await;
        let state = make_state(make_config(
            path,
            Some(llm_proxy_core::AdminAuthConfig {
                token: secrecy::SecretString::from(ADMIN_TOKEN),
                key_store: None,
            }),
            true,
        ));

        let (status, body) = get(build_router(state.clone()), "/usage/summary", None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(
            !body.contains(ADMIN_TOKEN),
            "401 must not echo the configured token"
        );

        let (status, body) = get(
            build_router(state.clone()),
            "/usage/summary",
            Some("wrong-token"),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(
            !body.contains("wrong-token") && !body.contains(ADMIN_TOKEN),
            "401 must not echo any token: {body}"
        );

        let (status, body) = get(build_router(state), "/usage/summary", Some(ADMIN_TOKEN)).await;
        assert_eq!(status, StatusCode::OK);
        assert!(
            body.contains("prov-a"),
            "the seeded provider group is served: {body}"
        );
    }

    #[cfg(feature = "admin")]
    #[tokio::test]
    async fn dedicated_admin_router_serves_usage_behind_the_admin_token() {
        let dir = tempfile::tempdir().unwrap();
        let path = seeded_ledger_path(&dir).await;
        let state = make_state(make_config(
            path,
            Some(llm_proxy_core::AdminAuthConfig {
                token: secrecy::SecretString::from(ADMIN_TOKEN),
                key_store: None,
            }),
            false,
        ));

        let admin = admin_router_with_ingest(&state).expect("admin router with [auth.admin]");
        let (status, _) = get(admin.clone(), "/usage/keys", None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let (status, body) = get(admin, "/usage/keys", Some(ADMIN_TOKEN)).await;
        assert_eq!(status, StatusCode::OK);
        assert!(
            body.contains("laptop"),
            "the seeded caller is listed: {body}"
        );
    }

    /// `/usage/cooldowns` reads the state's cooldown store, the one its
    /// engines rest members in, on both mounts.
    #[cfg(feature = "admin")]
    #[tokio::test]
    async fn cooldowns_on_both_mounts_come_from_the_states_store() {
        use llm_proxy_engine::CooldownReason;

        let dir = tempfile::tempdir().unwrap();
        let path = seeded_ledger_path(&dir).await;
        let state = make_state(make_config(
            path,
            Some(llm_proxy_core::AdminAuthConfig {
                token: secrecy::SecretString::from(ADMIN_TOKEN),
                key_store: None,
            }),
            true,
        ));
        let until = time::OffsetDateTime::now_utc() + Duration::from_secs(30);
        state
            .cooldowns()
            .cooldown_provider("prov-a", until, CooldownReason::RateLimited)
            .await;

        let main = build_router(state.clone());
        let (status, _) = get(main, "/usage/cooldowns", None).await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "the main-listener mount keeps the admin token"
        );
        let dedicated = admin_router_with_ingest(&state).expect("admin router with [auth.admin]");
        for (mount, app) in [("main", build_router(state)), ("dedicated", dedicated)] {
            let (status, body) = get(app, "/usage/cooldowns", Some(ADMIN_TOKEN)).await;
            assert_eq!(status, StatusCode::OK, "{mount}: {body}");
            let body: serde_json::Value = serde_json::from_str(&body).expect("JSON body");
            assert_eq!(
                body["resting"].as_array().expect("resting array").len(),
                1,
                "{mount}: {}",
                body["resting"]
            );
            assert_eq!(body["resting"][0]["provider"], "prov-a", "{mount}");
            assert_eq!(body["resting"][0]["reason"], "rate_limited", "{mount}");
        }
    }

    /// A well-formed reported record.
    const REPORTED: &str = r#"{"records":[{"request_id":"rep-1","provider":"anthropic","model":"claude-3","received_at":"2026-11-01T10:00:00Z","completed_at":"2026-11-01T10:00:01Z","tokens":{"input_tokens":10,"output_tokens":2}}]}"#;

    /// A daemon with the admin token over a seeded ledger, `/usage` on the
    /// main listener only when `on_main_listener`.
    async fn admin_state(on_main_listener: bool) -> (tempfile::TempDir, AppState) {
        let dir = tempfile::tempdir().unwrap();
        let path = seeded_ledger_path(&dir).await;
        let state = make_state(make_config(
            path,
            Some(llm_proxy_core::AdminAuthConfig {
                token: secrecy::SecretString::from(ADMIN_TOKEN),
                key_store: None,
            }),
            on_main_listener,
        ));
        (dir, state)
    }

    /// What a router lists over the ledger, with the admin token.
    async fn listed(app: axum::Router, uri: &str) -> (StatusCode, String) {
        get(app, uri, Some(ADMIN_TOKEN)).await
    }

    /// `admin_on_main_listener = true`: the main listener answers the usage
    /// queries and refuses the post, and nothing of it reaches the ledger.
    #[cfg(feature = "admin")]
    #[tokio::test]
    async fn the_main_listener_serves_the_usage_queries_and_refuses_the_post() {
        let (_dir, state) = admin_state(true).await;
        let main = build_router(state);
        let (status, body) = get(main.clone(), "/usage/summary", Some(ADMIN_TOKEN)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(body.contains("prov-a"), "the queries are served: {body}");

        let (status, refused) =
            post(main.clone(), "/usage/requests", Some(ADMIN_TOKEN), REPORTED).await;
        assert_eq!(
            status,
            StatusCode::METHOD_NOT_ALLOWED,
            "the main listener does not take the post: {refused}"
        );
        let (status, page) = get(main, "/usage/requests?source=all", Some(ADMIN_TOKEN)).await;
        assert_eq!(status, StatusCode::OK, "{page}");
        assert!(
            !page.contains("rep-1"),
            "and nothing of the refused post is in the ledger: {page}"
        );
    }

    /// The dedicated admin listener takes the post: a reported call is
    /// stored once, a replay answers `duplicate`, a post without the token
    /// or with a wrong one is refused, and an invalid or an oversized batch
    /// is rejected with nothing stored.
    #[cfg(feature = "admin")]
    #[tokio::test]
    async fn the_dedicated_admin_listener_takes_the_post() {
        let (_dir, state) = admin_state(false).await;
        let admin = admin_router_with_ingest(&state).expect("admin router with [auth.admin]");
        for token in [None, Some("wrong-token")] {
            let (status, body) = post(admin.clone(), "/usage/requests", token, REPORTED).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{token:?}: {body}");
            assert!(
                !body.contains(ADMIN_TOKEN) && !body.contains("wrong-token"),
                "401 must not echo a token: {body}"
            );
        }

        let (status, body) = post(
            admin.clone(),
            "/usage/requests",
            Some(ADMIN_TOKEN),
            REPORTED,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(body.contains(r#""status":"stored""#), "{body}");
        let (status, body) = post(
            admin.clone(),
            "/usage/requests",
            Some(ADMIN_TOKEN),
            REPORTED,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(body.contains(r#""status":"duplicate""#), "{body}");

        let smuggled = "xX-smuggled-prompt-text-Xx";
        let invalid = format!(
            r#"{{"records":[{{"request_id":"rep-2","provider":"anthropic","model":"claude-3","prompt":"{smuggled}"}}]}}"#
        );
        let (status, body) = post(
            admin.clone(),
            "/usage/requests",
            Some(ADMIN_TOKEN),
            &invalid,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(!body.contains(smuggled), "{body}");

        let oversized = " ".repeat(llm_proxy_storage::MAX_REPORTED_BODY_BYTES + 1);
        let (status, body) = post(
            admin.clone(),
            "/usage/requests",
            Some(ADMIN_TOKEN),
            &oversized,
        )
        .await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{body}");

        let (status, page) = listed(admin, "/usage/requests?source=all&limit=1000").await;
        assert_eq!(status, StatusCode::OK, "{page}");
        assert!(
            page.contains("rep-1") && page.contains("rep-1") && page.matches("rep-1").count() == 1,
            "one reported row, stored once: {page}"
        );
        assert!(
            !page.contains("rep-2"),
            "the invalid and the oversized posts stored nothing: {page}"
        );
    }

    /// A reported call is posted on the admin listener, lands in the
    /// ledger, and is listed from both mounts. The main-listener mount
    /// refuses the post and writes nothing.
    #[cfg(feature = "admin")]
    #[tokio::test]
    async fn a_reported_call_posted_on_the_admin_listener_reaches_the_ledger_both_mounts_read() {
        let (_dir, state) = admin_state(true).await;
        let main = build_router(state.clone());
        let (status, body) =
            post(main.clone(), "/usage/requests", Some(ADMIN_TOKEN), REPORTED).await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{body}");

        let dedicated = admin_router_with_ingest(&state).expect("admin router with [auth.admin]");
        let (status, body) = post(
            dedicated.clone(),
            "/usage/requests",
            Some(ADMIN_TOKEN),
            REPORTED,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(body.contains(r#""status":"stored""#), "{body}");
        let (_, replay) = post(
            dedicated.clone(),
            "/usage/requests",
            Some(ADMIN_TOKEN),
            REPORTED,
        )
        .await;
        assert!(replay.contains(r#""status":"duplicate""#), "{replay}");

        for (mount, app) in [("main", main), ("dedicated", dedicated)] {
            let (status, page) = listed(app.clone(), "/usage/requests?source=reported").await;
            assert_eq!(status, StatusCode::OK, "{mount}: {page}");
            assert!(
                page.contains("rep-1"),
                "{mount}: the row the admin listener took is listed: {page}"
            );
            let (status, page) = listed(app, "/usage/requests").await;
            assert_eq!(status, StatusCode::OK, "{mount}: {page}");
            assert!(
                !page.contains("rep-1"),
                "{mount}: the default listing stays without it: {page}"
            );
        }
    }

    #[tokio::test]
    async fn both_admin_routers_are_none_without_admin_config() {
        let dir = tempfile::tempdir().unwrap();
        let path = seeded_ledger_path(&dir).await;
        let state = make_state(make_config(path, None, false));
        assert!(
            admin_router_with_ingest(&state).is_none() && read_only_admin_router(&state).is_none(),
            "no [auth.admin] means no admin surface anywhere"
        );
    }

    // Plan 09-14: the full admin surface belongs to the dedicated admin
    // listener only. Even with the `admin_on_main_listener` opt-in, the main
    // router mounts the read-only `/usage` API and nothing else.
    #[tokio::test]
    async fn the_main_router_never_serves_keys_config_or_mcp() {
        let dir = tempfile::tempdir().unwrap();
        let path = seeded_ledger_path(&dir).await;
        let state = make_state(make_config(
            path,
            Some(llm_proxy_core::AdminAuthConfig {
                token: secrecy::SecretString::from(ADMIN_TOKEN),
                key_store: None,
            }),
            true,
        ));

        for (method, uri) in [
            (Method::GET, "/keys"),
            (Method::GET, "/config"),
            (Method::POST, "/mcp"),
            (Method::GET, "/"),
        ] {
            let (status, _) = send(
                build_router(state.clone()),
                method.clone(),
                uri,
                Some(ADMIN_TOKEN),
            )
            .await;
            assert_eq!(
                status,
                StatusCode::NOT_FOUND,
                "the main listener must 404 {method} {uri} even for the admin token"
            );
        }

        #[cfg(feature = "admin")]
        {
            let (status, body) = get(
                build_router(state.clone()),
                "/usage/summary",
                Some(ADMIN_TOKEN),
            )
            .await;
            assert_eq!(
                status,
                StatusCode::OK,
                "the read-only usage API is the only admin mount on the main listener: {body}"
            );
        }

        let dir_off = tempfile::tempdir().unwrap();
        let path_off = seeded_ledger_path(&dir_off).await;
        let state_off = make_state(make_config(
            path_off,
            Some(llm_proxy_core::AdminAuthConfig {
                token: secrecy::SecretString::from(ADMIN_TOKEN),
                key_store: None,
            }),
            false,
        ));
        for uri in ["/usage/summary", "/usage/requests", "/usage/keys"] {
            let (status, _) = get(build_router(state_off.clone()), uri, Some(ADMIN_TOKEN)).await;
            assert_eq!(
                status,
                StatusCode::NOT_FOUND,
                "without the opt-in the main listener must 404 {uri} even for the admin token"
            );
        }
    }
}
