//! The admin surface end to end (plan 09 steps 2 and 3): the REST routes
//! behind the admin token, key lifecycle through HTTP, the sanitized
//! config view, and the MCP tools endpoint speaking protocol revision
//! 2026-07-28 — same auth, same handlers.

#![cfg(test)]

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use llm_proxy_admin::{AdminSurface, KeyPolicyInput, ManagedKeys};
use llm_proxy_engine::{CooldownReason, Cooldowns};
use std::time::Duration;
use time::OffsetDateTime;
use tower::ServiceExt;

const ADMIN_TOKEN: &str = "admin-secret";

fn surface() -> Router {
    let keys = Arc::new(ManagedKeys::in_memory().expect("key store"));
    let usage = llm_proxy_storage::UsageReader::new(":memory:");
    AdminSurface::new(ADMIN_TOKEN)
        .keys(keys)
        .usage(usage)
        .router()
}

fn get(path: &str) -> Request<Body> {
    request(axum::http::Method::GET, path, None)
}

fn post(path: &str, body: Option<String>) -> Request<Body> {
    request(axum::http::Method::POST, path, body)
}

fn request(method: axum::http::Method, path: &str, body: Option<String>) -> Request<Body> {
    let builder = Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {ADMIN_TOKEN}"));
    if let Some(body) = body {
        builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .expect("request builds")
    } else {
        builder.body(Body::empty()).expect("request builds")
    }
}

async fn json_body(response: axum::response::Response) -> serde_json::Value {
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .expect("body");
    serde_json::from_slice(&bytes).expect("json body")
}

#[tokio::test]
async fn every_route_requires_the_admin_token() {
    let app = surface();
    for path in ["/keys", "/config", "/usage/summary", "/"] {
        let unauthenticated = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(axum::http::Method::GET)
                    .uri(path)
                    .body(Body::empty())
                    .expect("request builds"),
            )
            .await
            .expect("response");
        assert_eq!(
            unauthenticated.status(),
            StatusCode::UNAUTHORIZED,
            "{path} must sit behind the admin token"
        );
    }
    // A wrong token is refused too.
    let wrong = app
        .oneshot(
            Request::builder()
                .method(axum::http::Method::GET)
                .uri("/keys")
                .header("authorization", "Bearer wrong")
                .body(Body::empty())
                .expect("request builds"),
        )
        .await
        .expect("response");
    assert_eq!(wrong.status(), StatusCode::UNAUTHORIZED);
}

/// A cooldown store resting `prov-a` for 30 seconds and one of `prov-b`'s
/// keys for 10, from the instant it hands back.
async fn rested_store() -> (Arc<dyn Cooldowns>, OffsetDateTime) {
    let store: Arc<dyn Cooldowns> = Arc::new(llm_proxy_engine::CooldownStore::new());
    let written = OffsetDateTime::now_utc();
    let second = Duration::from_secs(1);
    store
        .cooldown_provider("prov-a", written + 30 * second, CooldownReason::RateLimited)
        .await;
    store
        .cooldown_credential(
            "prov-b",
            "key-1",
            written + 10 * second,
            CooldownReason::AuthRejected,
        )
        .await;
    (store, written)
}

/// `/usage/cooldowns` answers the `/usage` API's JSON over the cooldown
/// store attached to the surface: what it is resting, the reason and the
/// moment it recovers, behind the same admin token.
#[tokio::test]
async fn usage_cooldowns_lists_what_the_store_is_resting() {
    let (store, written) = rested_store().await;
    let second = Duration::from_secs(1);
    let app = AdminSurface::new(ADMIN_TOKEN)
        .usage(llm_proxy_storage::UsageReader::new(":memory:"))
        .cooldowns(Arc::clone(&store))
        .router();

    let refused = app
        .clone()
        .oneshot(
            Request::builder()
                .method(axum::http::Method::GET)
                .uri("/usage/cooldowns")
                .body(Body::empty())
                .expect("request builds"),
        )
        .await
        .expect("response");
    assert_eq!(
        refused.status(),
        StatusCode::UNAUTHORIZED,
        "/usage/cooldowns must sit behind the admin token"
    );

    let response = app
        .oneshot(get("/usage/cooldowns"))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|value| value.to_str().ok()),
        Some("no-store")
    );
    let body = json_body(response).await;
    let mut top: Vec<&str> = body
        .as_object()
        .expect("an object")
        .keys()
        .map(String::as_str)
        .collect();
    top.sort_unstable();
    assert_eq!(top, ["now_ms", "resting"], "{body}");
    let now_ms = body["now_ms"].as_i64().expect("now_ms");
    let rows = body["resting"].as_array().expect("resting array");
    assert_eq!(rows.len(), 2, "earliest recovery first: {body}");
    let unix_millis = |at: OffsetDateTime| {
        at.unix_timestamp()
            .saturating_mul(1000)
            .saturating_add(i64::from(at.millisecond()))
    };
    for (row, provider, credential, reason, waits) in [
        (
            &rows[0],
            "prov-b",
            Some("key-1"),
            "auth_rejected",
            10 * second,
        ),
        (&rows[1], "prov-a", None, "rate_limited", 30 * second),
    ] {
        let mut keys: Vec<&str> = row
            .as_object()
            .expect("a row")
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "credential_id",
                "provider",
                "reason",
                "remaining_ms",
                "until_ms"
            ],
            "the same row as the /usage API: {row}"
        );
        assert_eq!(row["provider"], provider, "{row}");
        assert_eq!(row["credential_id"].as_str(), credential, "{row}");
        assert_eq!(row["reason"], reason, "{row}");
        let until_ms = row["until_ms"].as_i64().expect("until_ms");
        assert_eq!(until_ms, unix_millis(written + waits), "{row}");
        assert_eq!(
            row["remaining_ms"].as_i64().expect("remaining_ms"),
            until_ms - now_ms
        );
    }
}

/// Without a cooldown store attached, the surface has no route to serve.
#[tokio::test]
async fn without_a_cooldown_store_the_admin_surface_has_no_cooldowns_route() {
    let bare = AdminSurface::new(ADMIN_TOKEN).router();
    let response = bare
        .oneshot(get("/usage/cooldowns"))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

/// A surface whose ledger is a real file under `dir`.
fn surface_over(dir: &tempfile::TempDir) -> Router {
    AdminSurface::new(ADMIN_TOKEN)
        .usage(llm_proxy_storage::UsageReader::new(
            dir.path().join("usage.db"),
        ))
        .router()
}

/// One well-formed reported record.
const REPORTED: &str = r#"{"records":[{"request_id":"rep-1","provider":"anthropic","model":"claude-3","received_at":"2026-11-01T10:00:00Z","completed_at":"2026-11-01T10:00:01Z","tokens":{"input_tokens":10,"output_tokens":2}}]}"#;

async fn body_of(app: Router, request: Request<Body>) -> (StatusCode, serde_json::Value) {
    let response = app.oneshot(request).await.expect("response");
    let status = response.status();
    (status, json_body(response).await)
}

/// `POST /usage/requests` answers what the `/usage` API's route answers on
/// the admin-ui surface too: a reported call is stored once, a replay
/// answers `duplicate` with the stored row, the default listing stays
/// without it and `source` brings it out. It sits behind the admin token.
#[tokio::test]
async fn usage_ingest_stores_a_reported_call_and_lists_it_only_when_asked() {
    let dir = tempfile::tempdir().expect("tempdir");
    let app = surface_over(&dir);
    let unauthenticated = Request::builder()
        .method(axum::http::Method::POST)
        .uri("/usage/requests")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(REPORTED))
        .expect("request builds");
    let (status, _) = body_of(app.clone(), unauthenticated).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let response = app
        .clone()
        .oneshot(post("/usage/requests", Some(REPORTED.to_owned())))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|value| value.to_str().ok()),
        Some("no-store")
    );
    assert_eq!(
        json_body(response).await,
        serde_json::json!({ "results": [{ "status": "stored", "request_id": "rep-1" }] })
    );
    let (_, replay) = body_of(
        app.clone(),
        post("/usage/requests", Some(REPORTED.to_owned())),
    )
    .await;
    assert_eq!(replay["results"][0]["status"], "duplicate");
    assert_eq!(replay["results"][0]["existing"]["source"], "reported");
    assert_eq!(replay["results"][0]["existing"]["tokens"]["input"], 10);

    let (_, default) = body_of(app.clone(), get("/usage/requests")).await;
    assert_eq!(
        default["rows"].as_array().expect("rows").len(),
        0,
        "the default listing holds the proxy's rows only: {default}"
    );
    for source in ["reported", "all"] {
        let (_, page) = body_of(
            app.clone(),
            get(&format!("/usage/requests?source={source}")),
        )
        .await;
        assert_eq!(page["rows"].as_array().expect("rows").len(), 1, "{source}");
        assert_eq!(page["rows"][0]["source"], "reported");
    }
    let (_, keys) = body_of(app.clone(), get("/usage/keys?source=reported")).await;
    assert_eq!(keys["callers"].as_array().expect("callers").len(), 0);
    let (status, _) = body_of(app, get("/usage/requests?source=both")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// A reported call from ten minutes ago, inside a default summary window.
fn recent_reported() -> String {
    let rfc3339 = time::format_description::well_known::Rfc3339;
    let received = OffsetDateTime::now_utc() - Duration::from_secs(600);
    format!(
        r#"{{"records":[{{"request_id":"rep-1","provider":"anthropic","model":"claude-3","received_at":"{}","completed_at":"{}","tokens":{{"input_tokens":10,"output_tokens":2}}}}]}}"#,
        received.format(&rfc3339).expect("RFC 3339"),
        (received + Duration::from_secs(1))
            .format(&rfc3339)
            .expect("RFC 3339")
    )
}

async fn provider_keys(app: Router, uri: &str) -> Vec<String> {
    let (status, body) = body_of(app, get(uri)).await;
    assert_eq!(status, StatusCode::OK, "GET {uri}: {body}");
    body["groups"]
        .as_array()
        .expect("groups")
        .iter()
        .map(|group| group["key"].as_str().unwrap_or_default().to_owned())
        .collect()
}

/// `/usage/summary` on this surface takes `source` as the `/usage` API's
/// does, and without it leaves out what an app reported. The MCP tool
/// `usage_summary` has no argument for it and never lists a reported row.
#[tokio::test]
async fn usage_summary_takes_a_source_and_by_default_leaves_reported_rows_out() {
    let dir = tempfile::tempdir().expect("tempdir");
    let app = surface_over(&dir);
    let (_, stored) = body_of(
        app.clone(),
        post("/usage/requests", Some(recent_reported())),
    )
    .await;
    assert_eq!(stored["results"][0]["status"], "stored", "{stored}");

    let default = provider_keys(app.clone(), "/usage/summary?group_by=provider").await;
    assert!(
        default.is_empty(),
        "nothing of the proxy's own was written here: {default:?}"
    );
    for uri in [
        "/usage/summary?group_by=provider&source=reported",
        "/usage/summary?group_by=provider&source=all",
    ] {
        assert_eq!(
            provider_keys(app.clone(), uri).await,
            ["anthropic"],
            "{uri}"
        );
    }
    let (status, body) = body_of(app, get("/usage/summary?source=both")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("source")
    );

    let called = surface_over(&dir)
        .oneshot(mcp_post(
            r#"{"jsonrpc":"2.0","id":21,"method":"tools/call","params":{"name":"usage_summary","arguments":{"window":"24h","group_by":"provider","source":"reported"}}}"#.to_owned(),
            Some("tools/call"),
            Some("usage_summary"),
        ))
        .await
        .expect("response");
    let body = json_body(called).await;
    let text = body["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or_default();
    assert!(
        !text.contains("anthropic"),
        "the tool lists the proxy's rows only: {text}"
    );
}

/// A post that is not JSON, too large or carrying a bad record is refused
/// with the admin error shape, and the refusal names the record and its
/// field and nothing the app sent.
#[tokio::test]
async fn usage_ingest_refuses_what_the_usage_api_refuses() {
    let dir = tempfile::tempdir().expect("tempdir");
    let app = surface_over(&dir);
    let smuggled = "xX-smuggled-prompt-text-Xx";

    let plain = Request::builder()
        .method(axum::http::Method::POST)
        .uri("/usage/requests")
        .header("authorization", format!("Bearer {ADMIN_TOKEN}"))
        .header(header::CONTENT_TYPE, "text/plain")
        .body(Body::from(REPORTED))
        .expect("request builds");
    let (status, body) = body_of(app.clone(), plain).await;
    assert_eq!(
        (status, body["error"]["type"].as_str()),
        (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Some("unsupported_media_type")
        )
    );

    let too_big = " ".repeat(llm_proxy_storage::MAX_REPORTED_BODY_BYTES + 1);
    let (status, body) = body_of(app.clone(), post("/usage/requests", Some(too_big))).await;
    assert_eq!(
        (status, body["error"]["type"].as_str()),
        (StatusCode::PAYLOAD_TOO_LARGE, Some("payload_too_large"))
    );

    let bad = format!(
        r#"{{"records":[{{"request_id":"rep-1","provider":"anthropic","model":"claude-3","received_at":"2026-11-01T10:00:00Z","completed_at":"2026-11-01T10:00:01Z","tokens":{{"input_tokens":10,"output_tokens":2}},"prompt":"{smuggled}"}}]}}"#
    );
    let (status, body) = body_of(app, post("/usage/requests", Some(bad))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let message = body["error"]["message"].as_str().unwrap_or_default();
    assert!(message.contains("records[0]"), "{message}");
    assert!(!message.contains(smuggled), "{message}");
    assert!(
        !dir.path().join("usage.db").exists(),
        "nothing was stored: a refused post never opens the ledger"
    );
}

#[tokio::test]
async fn responses_are_never_cacheable() {
    let app = surface();
    let response = app.oneshot(get("/keys")).await.expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|value| value.to_str().ok()),
        Some("no-store"),
        "authenticated admin data must never be cached (backlog 37)"
    );
}

#[tokio::test]
async fn a_key_lives_a_full_lifecycle_through_http() {
    let app = surface();
    // Create.
    let created = app
        .clone()
        .oneshot(post(
            "/keys",
            Some(r#"{"rpm": 60, "usd_per_day": "5.00"}"#.to_owned()),
        ))
        .await
        .expect("response");
    assert_eq!(created.status(), StatusCode::CREATED);
    let body = json_body(created).await;
    let key_id = body["key_id"].as_str().expect("key id").to_owned();
    let token = body["token"].as_str().expect("one-time token").to_owned();
    assert!(token.starts_with(&key_id), "tokens are key-id-prefixed");

    // List shows the record, never the verifier or secret.
    let listed = json_body(app.clone().oneshot(get("/keys")).await.expect("response")).await;
    let records = listed["keys"].as_array().expect("array");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["id"].as_str(), Some(key_id.as_str()));
    let listed_text = listed.to_string();
    assert!(!listed_text.contains(&token), "secrets never come back");

    // Revoke, then the record shows it.
    let revoked = app
        .clone()
        .oneshot(post(&format!("/keys/{key_id}/revoke"), None))
        .await
        .expect("response");
    assert_eq!(revoked.status(), StatusCode::OK);
    let listed = json_body(app.clone().oneshot(get("/keys")).await.expect("response")).await;
    assert!(
        listed["keys"][0]["revoked_at"].is_string(),
        "the record carries the revocation"
    );
}

/// An issued token must authenticate through the daemon's own
/// `ClientAuth` built from `client_specs()` — the exact path a restart
/// takes. `create()` used to hash the whole `<key-id>.<secret>` token
/// while `ClientAuth` verifies only the part after the first `.`, so
/// every issued key was a 401.
#[tokio::test]
async fn an_issued_token_authenticates_through_client_auth() {
    use llm_proxy_core::{AuthConfig, AuthMode};
    use secrecy::ExposeSecret;

    let keys = Arc::new(ManagedKeys::in_memory().expect("key store"));
    let issued = keys
        .create(&KeyPolicyInput {
            rpm: Some(60),
            ..KeyPolicyInput::default()
        })
        .expect("issued");
    let mut auth = AuthConfig {
        mode: AuthMode::ClientKeys,
        ..AuthConfig::default()
    };
    for (id, spec) in keys.client_specs().expect("specs") {
        auth.clients.insert(id, spec);
    }
    let client_auth = llm_proxy_server::ClientAuth::from_config(&auth).expect("client auth");

    assert_eq!(
        client_auth
            .authenticate(issued.token.expose_secret())
            .await
            .as_deref(),
        Some(issued.key_id.as_str()),
        "the once-shown token authenticates as its key id"
    );
    assert!(
        client_auth
            .authenticate(&format!("{}.not-the-secret", issued.key_id))
            .await
            .is_none(),
        "a wrong secret is refused"
    );
    assert!(
        client_auth
            .authenticate("unknown-key.anything")
            .await
            .is_none(),
        "an unknown key id is refused"
    );
}

/// A `usd_per_day` typo used to be stored unvalidated and silently became
/// a 0 USD/day budget after the next restart. Creation must answer 400
/// and store nothing.
#[tokio::test]
async fn a_malformed_usd_per_day_answers_400_and_stores_nothing() {
    let app = surface();
    let refused = app
        .clone()
        .oneshot(post("/keys", Some(r#"{"usd_per_day": "five"}"#.to_owned())))
        .await
        .expect("response");
    assert_eq!(refused.status(), StatusCode::BAD_REQUEST);
    let body = json_body(refused).await;
    let message = body["error"]["message"].as_str().unwrap_or_default();
    assert!(
        message.contains("usd_per_day"),
        "the refusal names the field: {message}"
    );
    let listed = json_body(app.oneshot(get("/keys")).await.expect("response")).await;
    assert!(
        listed["keys"]
            .as_array()
            .is_some_and(std::vec::Vec::is_empty),
        "no key was stored for the refused policy"
    );
}

#[tokio::test]
async fn the_web_ui_serves_and_names_the_surface() {
    let app = surface();
    let response = app.oneshot(get("/")).await.expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.starts_with("text/html"))
    );
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .expect("body");
    let html = String::from_utf8_lossy(&bytes);
    assert!(html.contains("llm-proxy admin"));
    assert!(html.contains("/keys"), "the UI calls the JSON API");
}

/// The MCP tools endpoint (protocol revision 2026-07-28): one POST per
/// message, single-JSON responses, notifications acknowledged with 202,
/// header validation with `-32020`, unknown methods 404 with `-32601`.
#[tokio::test]
async fn mcp_tools_list_and_call_behind_the_same_token() {
    let app = surface();

    let listed = app
        .clone()
        .oneshot(mcp_post(
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#.to_owned(),
            Some("tools/list"),
            None,
        ))
        .await
        .expect("response");
    assert_eq!(listed.status(), StatusCode::OK);
    let body = json_body(listed).await;
    let tools: Vec<String> = body["result"]["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .map(|tool| tool["name"].as_str().unwrap_or_default().to_owned())
        .collect();
    for expected in [
        "usage_summary",
        "list_keys",
        "create_key",
        "revoke_key",
        "get_config",
    ] {
        assert!(
            tools.iter().any(|name| name == expected),
            "tools/list must expose {expected}, got {tools:?}"
        );
    }

    // A tool call through the same handlers as the REST routes.
    let called = app
        .clone()
        .oneshot(mcp_post(
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"list_keys","arguments":{}}}"#.to_owned(),
            Some("tools/call"),
            Some("list_keys"),
        ))
        .await
        .expect("response");
    assert_eq!(called.status(), StatusCode::OK);
    let body = json_body(called).await;
    let text = body["result"]["content"][0]["text"]
        .as_str()
        .expect("text content block");
    assert!(text.contains("\"keys\""), "the tool returns the key list");
}

#[tokio::test]
async fn mcp_protocol_rules_are_enforced() {
    let app = surface();

    // Missing protocol-version header.
    let missing = app
        .clone()
        .oneshot(
            Request::builder()
                .method(axum::http::Method::POST)
                .uri("/mcp")
                .header("authorization", format!("Bearer {ADMIN_TOKEN}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#,
                ))
                .expect("request builds"),
        )
        .await
        .expect("response");
    assert_eq!(missing.status(), StatusCode::BAD_REQUEST);
    let body = json_body(missing).await;
    assert_eq!(body["error"]["code"].as_i64(), Some(-32020));

    // Unsupported version.
    let old_version = app
        .clone()
        .oneshot(
            Request::builder()
                .method(axum::http::Method::POST)
                .uri("/mcp")
                .header("authorization", format!("Bearer {ADMIN_TOKEN}"))
                .header("mcp-protocol-version", "2025-03-26")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#,
                ))
                .expect("request builds"),
        )
        .await
        .expect("response");
    assert_eq!(old_version.status(), StatusCode::BAD_REQUEST);
    let body = json_body(old_version).await;
    assert!(
        body["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("2026-07-28")),
        "the refusal names the supported revision"
    );

    // Method-header mismatch.
    let mismatched = app
        .clone()
        .oneshot(mcp_post(
            r#"{"jsonrpc":"2.0","id":3,"method":"ping"}"#.to_owned(),
            Some("tools/list"),
            None,
        ))
        .await
        .expect("response");
    assert_eq!(mismatched.status(), StatusCode::BAD_REQUEST);
    let body = json_body(mismatched).await;
    assert_eq!(body["error"]["code"].as_i64(), Some(-32020));

    // Unknown method: 404 with -32601.
    let unknown = app
        .clone()
        .oneshot(mcp_post(
            r#"{"jsonrpc":"2.0","id":4,"method":"resources/list"}"#.to_owned(),
            Some("resources/list"),
            None,
        ))
        .await
        .expect("response");
    assert_eq!(unknown.status(), StatusCode::NOT_FOUND);
    let body = json_body(unknown).await;
    assert_eq!(body["error"]["code"].as_i64(), Some(-32601));

    // A notification: 202, no body.
    let notification = app
        .clone()
        .oneshot(mcp_post(
            r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#.to_owned(),
            Some("notifications/initialized"),
            None,
        ))
        .await
        .expect("response");
    assert_eq!(notification.status(), StatusCode::ACCEPTED);

    // initialize is answered for older-era clients.
    let initialize = app
        .oneshot(mcp_post(
            r#"{"jsonrpc":"2.0","id":5,"method":"initialize"}"#.to_owned(),
            Some("initialize"),
            None,
        ))
        .await
        .expect("response");
    assert_eq!(initialize.status(), StatusCode::OK);
    let body = json_body(initialize).await;
    assert_eq!(
        body["result"]["protocolVersion"].as_str(),
        Some("2026-07-28")
    );
}

#[tokio::test]
async fn mcp_create_key_tool_issues_a_working_token() {
    let app = surface();
    let called = app
        .oneshot(mcp_post(
            r#"{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"create_key","arguments":{"rpm":10}}}"#.to_owned(),
            Some("tools/call"),
            Some("create_key"),
        ))
        .await
        .expect("response");
    assert_eq!(called.status(), StatusCode::OK);
    let body = json_body(called).await;
    let text = body["result"]["content"][0]["text"].as_str().expect("text");
    let payload: serde_json::Value = serde_json::from_str(text).expect("tool payload is JSON");
    let token = payload["token"].as_str().expect("one-time token");
    assert!(token.contains('.'), "the tool returns the prefixed token");
}

/// Tool failures carry the JSON-RPC code of their blame, never "method
/// not found": a client mistake (a malformed budget) answers -32602
/// invalid params, a server-side failure (no key store attached to the
/// surface) answers -32603 internal error.
#[tokio::test]
async fn mcp_tool_failures_map_client_and_server_blame() {
    let app = surface();
    let invalid = app
        .oneshot(mcp_post(
            r#"{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"create_key","arguments":{"usd_per_day":"five"}}}"#.to_owned(),
            Some("tools/call"),
            Some("create_key"),
        ))
        .await
        .expect("response");
    assert_eq!(invalid.status(), StatusCode::OK);
    let body = json_body(invalid).await;
    assert_eq!(
        body["error"]["code"].as_i64(),
        Some(-32602),
        "a client mistake is invalid params, got {body}"
    );
    let message = body["error"]["message"].as_str().unwrap_or_default();
    assert!(
        message.contains("usd_per_day"),
        "the refusal names the field: {message}"
    );

    // A surface with no key store attached cannot run the tool at all:
    // the server's failure, not the client's.
    let bare = AdminSurface::new(ADMIN_TOKEN).router();
    let server_failure = bare
        .oneshot(mcp_post(
            r#"{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"create_key","arguments":{}}}"#.to_owned(),
            Some("tools/call"),
            Some("create_key"),
        ))
        .await
        .expect("response");
    assert_eq!(server_failure.status(), StatusCode::OK);
    let body = json_body(server_failure).await;
    assert_eq!(
        body["error"]["code"].as_i64(),
        Some(-32603),
        "a store failure is an internal error, got {body}"
    );
}

fn mcp_post(body: String, header_method: Option<&str>, header_name: Option<&str>) -> Request<Body> {
    let mut builder = Request::builder()
        .method(axum::http::Method::POST)
        .uri("/mcp")
        .header("authorization", format!("Bearer {ADMIN_TOKEN}"))
        .header(header::CONTENT_TYPE, "application/json")
        .header("mcp-protocol-version", "2026-07-28");
    if let Some(value) = header_method {
        builder = builder.header("mcp-method", value);
    }
    if let Some(value) = header_name {
        builder = builder.header("mcp-name", value);
    }
    builder.body(Body::from(body)).expect("request builds")
}
