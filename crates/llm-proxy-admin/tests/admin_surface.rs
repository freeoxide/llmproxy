//! The admin surface end to end (plan 09 steps 2 and 3): the REST routes
//! behind the admin token, key lifecycle through HTTP, the sanitized
//! config view, and the MCP tools endpoint speaking protocol revision
//! 2026-07-28 — same auth, same handlers.

#![cfg(test)]

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use llm_proxy_admin::{AdminSurface, KeyPolicyInput, ManagedKeys};
use llm_proxy_engine::{CooldownReason, Cooldowns};
use llm_proxy_protocol::core::{ModelRef, StopReason, Usage, UsageProvenance};
use llm_proxy_storage::{
    EventBus, ProxyEvent, RequestReceived, ResponseCompleted, RetentionPolicy, SqliteEventBus,
    UsageReader,
};
use time::OffsetDateTime;
use tower::ServiceExt;

const ADMIN_TOKEN: &str = "admin-secret";

/// Unbounded retention (the `sqlite.rs` test-helper shape): nothing prunes
/// the seeded rows out from under the reader.
fn unbounded_retention() -> RetentionPolicy {
    RetentionPolicy {
        max_age: None,
        max_rows: None,
        prune_every: Duration::from_secs(3600),
    }
}

/// One request/complete pair written into the ledger: a completed
/// `chat_completions` request with reported usage and no computed cost.
fn emit_pair(
    bus: &SqliteEventBus,
    id: &str,
    caller: &str,
    provider: &str,
    received_at: OffsetDateTime,
) {
    bus.emit(&ProxyEvent::RequestReceived(RequestReceived {
        request_id: id.to_owned(),
        timestamp: received_at,
        caller: caller.to_owned(),
        provider: provider.to_owned(),
        route_kind: "chat_completions".to_owned(),
        client_protocol: "openai_chat".to_owned(),
        model: ModelRef {
            requested: "claude-3".to_owned(),
            upstream: None,
        },
        streaming: false,
        body_hash: "sha256-digest-only".to_owned(),
        session_id: None,
    }));
    bus.emit(&ProxyEvent::ResponseCompleted(ResponseCompleted {
        request_id: id.to_owned(),
        timestamp: received_at + Duration::from_secs(1),
        provider: provider.to_owned(),
        upstream_message_id: None,
        model: ModelRef {
            requested: "claude-3".to_owned(),
            upstream: None,
        },
        usage: Usage {
            input_tokens: 100,
            output_tokens: 10,
            provenance: UsageProvenance::ProviderReported,
            ..Usage::default()
        },
        cost: None,
        stop_reason: StopReason::EndTurn,
        latency_ms: 12,
        ttft_ms: None,
        credential_id: None,
        cache_hit: false,
    }));
}

/// Flush and stop the ledger's background writer. `SqliteEventBus` writes
/// on a separate task, so the reader must only open after this.
async fn drain_ledger(bus: SqliteEventBus) {
    tokio::task::spawn_blocking(move || EventBus::close(&bus))
        .await
        .expect("the ledger writer drains");
}

/// The admin surface over a real (empty) SQLite ledger, so an
/// authenticated usage route answers 200 with empty data instead of the
/// 500 envelope a broken reader produces. The caller keeps the `TempDir`
/// alive for as long as the router lives: the reader opens the ledger
/// file by path per query, so dropping the directory silently breaks
/// every view.
async fn surface() -> (Router, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let ledger = dir.path().join("usage.db");
    let bus = SqliteEventBus::open(&ledger, unbounded_retention()).expect("ledger opens");
    drain_ledger(bus).await;
    let app = AdminSurface::new(ADMIN_TOKEN)
        .keys(Arc::new(ManagedKeys::in_memory().expect("key store")))
        .usage(UsageReader::new(&ledger))
        .router();
    (app, dir)
}

/// The usage surface over a seeded ledger: two completed requests for
/// caller `key-a` on provider `p1` and one for `key-b` on `p2`, with
/// staggered timestamps so `(received_at, request_id)` ordering is
/// deterministic (`req-b1` is the newest row).
async fn surface_with_usage() -> (Router, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let ledger = dir.path().join("usage.db");
    let bus = SqliteEventBus::open(&ledger, unbounded_retention()).expect("ledger opens");
    let base = OffsetDateTime::now_utc();
    emit_pair(
        &bus,
        "req-a1",
        "key-a",
        "p1",
        base - Duration::from_secs(20),
    );
    emit_pair(
        &bus,
        "req-a2",
        "key-a",
        "p1",
        base - Duration::from_secs(10),
    );
    emit_pair(&bus, "req-b1", "key-b", "p2", base);
    drain_ledger(bus).await;
    let app = AdminSurface::new(ADMIN_TOKEN)
        .usage(UsageReader::new(&ledger))
        .router();
    (app, dir)
}

/// The usage surface over a seeded ledger, with the ledger path and the
/// seeding instant handed back: `req-a1` at `base - 20s`, `req-a2` at
/// `base - 10s`, `req-b1` at `base` (received timestamps), so cursor and
/// `since`/`until` bounds have known answers.
async fn seeded_surface() -> (
    Router,
    tempfile::TempDir,
    std::path::PathBuf,
    OffsetDateTime,
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let ledger = dir.path().join("usage.db");
    let bus = SqliteEventBus::open(&ledger, unbounded_retention()).expect("ledger opens");
    let base = OffsetDateTime::now_utc();
    emit_pair(
        &bus,
        "req-a1",
        "key-a",
        "p1",
        base - Duration::from_secs(20),
    );
    emit_pair(
        &bus,
        "req-a2",
        "key-a",
        "p1",
        base - Duration::from_secs(10),
    );
    emit_pair(&bus, "req-b1", "key-b", "p2", base);
    drain_ledger(bus).await;
    let app = AdminSurface::new(ADMIN_TOKEN)
        .usage(UsageReader::new(&ledger))
        .router();
    (app, dir, ledger, base)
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
    let (app, _ledger) = surface().await;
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
    let (app, _ledger) = surface().await;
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

/// The 401 refusals and the unknown-path answers must forbid caching too:
/// the header layers wrap `require_admin` and (via `Router::layer`) the
/// fallback, so a CDN can never cache an error in place of authenticated
/// admin data (backlog 37, plan 07 Done 3: "all admin API responses").
#[tokio::test]
async fn error_responses_are_never_cacheable() {
    let (app, _ledger) = surface().await;
    for (token, path, expected) in [
        (None, "/keys", StatusCode::UNAUTHORIZED),
        (Some("wrong"), "/keys", StatusCode::UNAUTHORIZED),
        (None, "/nope", StatusCode::UNAUTHORIZED),
        (Some(ADMIN_TOKEN), "/nope", StatusCode::NOT_FOUND),
    ] {
        let mut builder = Request::builder().method(axum::http::Method::GET).uri(path);
        if let Some(token) = token {
            builder = builder.header("authorization", format!("Bearer {token}"));
        }
        let response = app
            .clone()
            .oneshot(builder.body(Body::empty()).expect("request builds"))
            .await
            .expect("response");
        assert_eq!(response.status(), expected, "{path} with {token:?}");
        let cache_control = response
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default();
        assert_eq!(
            cache_control, "no-store",
            "{path} with {token:?} ({expected}) must carry Cache-Control: no-store, got {cache_control:?}"
        );
        let pragma = response
            .headers()
            .get(header::PRAGMA)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default();
        assert_eq!(
            pragma, "no-cache",
            "{path} with {token:?} ({expected}) must carry Pragma: no-cache, got {pragma:?}"
        );
    }
}

#[tokio::test]
async fn a_key_lives_a_full_lifecycle_through_http() {
    let (app, _ledger) = surface().await;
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
    let (app, _ledger) = surface().await;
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

/// A negative daily budget is a client mistake like a malformed one:
/// 400, and nothing is stored.
#[tokio::test]
async fn a_negative_usd_per_day_answers_400_and_stores_nothing() {
    let (app, _ledger) = surface().await;
    let refused = app
        .clone()
        .oneshot(post(
            "/keys",
            Some(r#"{"usd_per_day": "-5.00"}"#.to_owned()),
        ))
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
    let (app, _ledger) = surface().await;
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
    let (app, _ledger) = surface().await;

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
    let (app, _ledger) = surface().await;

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
    let (app, _ledger) = surface().await;
    let called = app
        .clone()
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

    // The revoke tool answers through the same blocking-pool path.
    let key_id = payload["key_id"].as_str().expect("issued key id");
    let revoke_body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 10,
        "method": "tools/call",
        "params": {"name": "revoke_key", "arguments": {"key_id": key_id}},
    })
    .to_string();
    let revoked = app
        .oneshot(mcp_post(
            revoke_body,
            Some("tools/call"),
            Some("revoke_key"),
        ))
        .await
        .expect("response");
    assert_eq!(revoked.status(), StatusCode::OK);
    let body = json_body(revoked).await;
    assert_eq!(body["result"]["isError"], false, "got {body}");
    let text = body["result"]["content"][0]["text"].as_str().expect("text");
    let payload: serde_json::Value = serde_json::from_str(text).expect("tool payload is JSON");
    assert_eq!(
        payload["revoked"], key_id,
        "the tool confirms the revoked key"
    );
}

/// Tool failures carry the JSON-RPC code of their blame, never "method
/// not found": a client mistake (a malformed budget) answers -32602
/// invalid params, a server-side failure (no key store attached to the
/// surface) answers -32603 internal error.
#[tokio::test]
async fn mcp_tool_failures_map_client_and_server_blame() {
    let (app, _ledger) = surface().await;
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

/// The token-gated `/metrics` route (plan 07 step 7): the Prometheus
/// exposition of the live runtime counters, behind the same admin token
/// as every other route on the surface, answering a scraper's
/// `text/plain` content type and never cacheable.
#[tokio::test]
async fn metrics_route_serves_prometheus_text_behind_the_admin_token() {
    let metrics = Arc::new(llm_proxy_core::Metrics::new());
    metrics.record_request(false);
    metrics.record_failure();
    let app = AdminSurface::new(ADMIN_TOKEN)
        .metrics(Arc::clone(&metrics))
        .router();

    // No or wrong token: the same 401 as every other admin route.
    for token in [None, Some("wrong-token")] {
        let mut builder = Request::builder().uri("/metrics");
        if let Some(token) = token {
            builder = builder.header("authorization", format!("Bearer {token}"));
        }
        let response = app
            .clone()
            .oneshot(builder.body(Body::empty()).expect("request builds"))
            .await
            .expect("response");
        assert_eq!(
            response.status(),
            StatusCode::UNAUTHORIZED,
            "/metrics must sit behind the admin token"
        );
    }

    let response = app.oneshot(get("/metrics")).await.expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("text/plain; version=0.0.4; charset=utf-8"),
        "the exposition answers a scraper's content type"
    );
    assert_eq!(
        response
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|value| value.to_str().ok()),
        Some("no-store"),
        "authenticated metrics are never cacheable (backlog 37)"
    );
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .expect("body");
    let text = String::from_utf8_lossy(&bytes);
    assert!(
        text.contains("llm_proxy_requests_total 1"),
        "the scraped exposition carries the live request counter: {text}"
    );
    assert!(
        text.contains("llm_proxy_requests_failed_total 1"),
        "the scraped exposition carries the live failure counter: {text}"
    );
}

/// Without the metrics registry attached the surface keeps its exact
/// shape: `/metrics` is not a route at all, like `/keys` without a key
/// store.
#[tokio::test]
async fn without_metrics_attached_the_route_does_not_exist() {
    let (app, _ledger) = surface().await;
    let response = app.oneshot(get("/metrics")).await.expect("response");
    assert_eq!(
        response.status(),
        StatusCode::NOT_FOUND,
        "/metrics must not exist unless the metrics registry is attached"
    );
}

/// The read-only usage views over a seeded ledger, asserted at the HTTP
/// body level (plan 09-10): the grouped summary, the validation refusals,
/// request-row paging, and the per-caller list.
#[tokio::test]
async fn usage_summary_returns_grouped_counts() {
    let (app, _ledger) = surface_with_usage().await;
    let body = json_body(
        app.oneshot(get("/usage/summary?window=24h&group_by=provider"))
            .await
            .expect("response"),
    )
    .await;
    assert_eq!(body["group_by"].as_str(), Some("provider"), "got {body}");
    let groups = body["groups"].as_array().expect("groups array");
    assert_eq!(groups.len(), 2, "one group per provider, got {body}");
    assert_eq!(groups[0]["key"].as_str(), Some("p1"), "got {body}");
    assert_eq!(
        groups[0]["requests"].as_i64(),
        Some(2),
        "p1 served both key-a requests, got {body}"
    );
    assert_eq!(groups[1]["key"].as_str(), Some("p2"), "got {body}");
    assert_eq!(
        groups[1]["requests"].as_i64(),
        Some(1),
        "p2 served key-b's single request, got {body}"
    );
}

#[tokio::test]
async fn usage_summary_rejects_a_bad_window_and_group() {
    let (app, _ledger) = surface_with_usage().await;
    for (query, blame) in [
        ("window=nope", "window"),
        ("window=0s", "positive"),
        ("group_by=team", "group_by"),
    ] {
        let refused = app
            .clone()
            .oneshot(get(&format!("/usage/summary?{query}")))
            .await
            .expect("response");
        assert_eq!(
            refused.status(),
            StatusCode::BAD_REQUEST,
            "{query} is a client mistake and must answer 400"
        );
        let body = json_body(refused).await;
        assert_eq!(
            body["error"]["type"].as_str(),
            Some("invalid_request_error"),
            "{query} must use the invalid-request envelope, got {body}"
        );
        let message = body["error"]["message"].as_str().unwrap_or_default();
        assert!(
            message.contains(blame),
            "the refusal names its blame ({blame}): {message}"
        );
    }
}

#[tokio::test]
async fn usage_requests_pages_and_filters() {
    let (app, _ledger) = surface_with_usage().await;
    let page = json_body(
        app.clone()
            .oneshot(get("/usage/requests?limit=1"))
            .await
            .expect("response"),
    )
    .await;
    let rows = page["rows"].as_array().expect("rows array");
    assert_eq!(rows.len(), 1, "the limit caps the page: {page}");
    assert_eq!(
        rows[0]["request_id"].as_str(),
        Some("req-b1"),
        "rows order newest-first: {page}"
    );
    assert!(
        page["next_cursor"].as_str().is_some(),
        "a fuller ledger hands back a cursor: {page}"
    );

    let filtered = json_body(
        app.clone()
            .oneshot(get("/usage/requests?provider=p2"))
            .await
            .expect("response"),
    )
    .await;
    let rows = filtered["rows"].as_array().expect("rows array");
    assert_eq!(rows.len(), 1, "the provider filter narrows to one row");
    assert_eq!(rows[0]["provider"].as_str(), Some("p2"));
    assert!(
        filtered["next_cursor"].is_null(),
        "a single matching row is the whole page: {filtered}"
    );

    for bad in ["limit=0", "limit=1001"] {
        let refused = app
            .clone()
            .oneshot(get(&format!("/usage/requests?{bad}")))
            .await
            .expect("response");
        assert_eq!(
            refused.status(),
            StatusCode::BAD_REQUEST,
            "{bad} is a client mistake, not a server failure"
        );
        let body = json_body(refused).await;
        assert_eq!(
            body["error"]["type"].as_str(),
            Some("invalid_request_error"),
            "{bad} must use the invalid-request envelope, got {body}"
        );
    }
}

/// A non-integer `limit` is a client mistake like an out-of-range one:
/// 400 in the invalid-request envelope, never a 500 or a silently
/// defaulted page.
#[tokio::test]
async fn usage_requests_rejects_a_non_integer_limit() {
    let (app, _ledger) = surface_with_usage().await;
    let refused = app
        .clone()
        .oneshot(get("/usage/requests?limit=abc"))
        .await
        .expect("response");
    assert_eq!(
        refused.status(),
        StatusCode::BAD_REQUEST,
        "a non-integer limit must answer 400"
    );
    let body = json_body(refused).await;
    assert_eq!(
        body["error"]["type"].as_str(),
        Some("invalid_request_error"),
        "the refusal uses the invalid-request envelope, got {body}"
    );
}

/// Following `next_cursor` must walk the whole ledger exactly once, in
/// the same newest-first order the `/usage` API yields for the same rows.
#[tokio::test]
async fn usage_requests_follows_the_cursor_through_every_page() {
    let (app, _dir, ledger, _base) = seeded_surface().await;

    async fn walk_ids(app: Router) -> Vec<String> {
        let mut ids = Vec::new();
        let mut cursor: Option<String> = None;
        // Bounded: a cursor that never advances must fail the test, not hang it.
        for _ in 0..16 {
            let uri = match &cursor {
                Some(cursor) => format!("/usage/requests?limit=1&cursor={cursor}"),
                None => "/usage/requests?limit=1".to_owned(),
            };
            let (status, page) = body_of(app.clone(), get(&uri)).await;
            assert_eq!(status, StatusCode::OK, "{uri}: {page}");
            for row in page["rows"].as_array().expect("rows array") {
                ids.push(row["request_id"].as_str().expect("request id").to_owned());
            }
            cursor = page["next_cursor"].as_str().map(ToOwned::to_owned);
            if cursor.is_none() {
                let distinct: std::collections::HashSet<&String> = ids.iter().collect();
                assert_eq!(
                    distinct.len(),
                    ids.len(),
                    "pages must be disjoint, got {ids:?}"
                );
                return ids;
            }
        }
        panic!("cursor paging did not terminate: {ids:?}");
    }

    let admin_ids = walk_ids(app).await;
    assert_eq!(
        admin_ids,
        ["req-b1", "req-a2", "req-a1"],
        "every row exactly once, newest first"
    );

    let api_app = llm_proxy_api::UsageApi::new(&ledger, ADMIN_TOKEN).read_only_router();
    let api_ids = walk_ids(api_app).await;
    assert_eq!(
        api_ids, admin_ids,
        "the admin route and the /usage API must page identically over one ledger"
    );
}

/// `since` is inclusive and `until` exclusive on the ledger time axis,
/// exactly as on the `/usage` API.
#[tokio::test]
async fn usage_requests_honors_since_and_until() {
    let (app, _dir, _ledger, base) = seeded_surface().await;
    let rfc3339 = |at: OffsetDateTime| {
        at.format(&time::format_description::well_known::Rfc3339)
            .expect("rfc3339")
    };
    let ids_of = |page: &serde_json::Value| {
        page["rows"]
            .as_array()
            .expect("rows array")
            .iter()
            .filter_map(|row| row["request_id"].as_str().map(ToOwned::to_owned))
            .collect::<Vec<_>>()
    };

    let until = rfc3339(base - Duration::from_secs(5));
    let (status, page) = body_of(app.clone(), get(&format!("/usage/requests?until={until}"))).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(
        ids_of(&page),
        ["req-a2", "req-a1"],
        "until excludes req-b1 at base"
    );

    let since = rfc3339(base - Duration::from_secs(15));
    let (status, page) = body_of(app.clone(), get(&format!("/usage/requests?since={since}"))).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(
        ids_of(&page),
        ["req-b1", "req-a2"],
        "since excludes req-a1 at base - 20s"
    );

    let (status, page) = body_of(
        app,
        get(&format!("/usage/requests?since={since}&until={until}")),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(ids_of(&page), ["req-a2"], "both bounds together");
}

/// A malformed cursor or bound is the client's 400 in the admin envelope,
/// the same answers the `/usage` API gives — never a silently first page.
#[tokio::test]
async fn usage_requests_rejects_a_bad_cursor_and_bounds() {
    let (app, _ledger) = surface_with_usage().await;
    for (query, blame) in [
        ("cursor=garbage", "cursor"),
        ("cursor=123:", "cursor"),
        ("since=not-a-time", "since"),
        ("until=not-a-time", "until"),
        (
            "since=2026-01-02T03:04:05Z&until=2026-01-01T00:00:00Z",
            "since must be before until",
        ),
    ] {
        let (status, body) = body_of(app.clone(), get(&format!("/usage/requests?{query}"))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}: {body}");
        assert_eq!(
            body["error"]["type"].as_str(),
            Some("invalid_request_error"),
            "{query} must use the invalid-request envelope, got {body}"
        );
        let message = body["error"]["message"].as_str().unwrap_or_default();
        assert!(
            message.contains(blame),
            "{query}: the refusal names its blame ({blame}): {message}"
        );
    }
}
#[tokio::test]
async fn usage_keys_lists_the_callers() {
    let (app, _ledger) = surface_with_usage().await;
    let body = json_body(app.oneshot(get("/usage/keys")).await.expect("response")).await;
    let callers: Vec<&str> = body["callers"]
        .as_array()
        .expect("callers array")
        .iter()
        .map(|entry| entry["caller"].as_str().unwrap_or_default())
        .collect();
    assert_eq!(callers.len(), 2, "one entry per caller, got {body}");
    assert!(
        callers.contains(&"key-a") && callers.contains(&"key-b"),
        "both seeded callers are listed, got {callers:?}"
    );
}

/// The MCP `usage_summary` tool and the REST route share
/// `usage_summary_json` verbatim, so their payloads must agree. The
/// `since_ms`/`until_ms` bounds are sampled per request, so only their
/// presence is compared.
#[tokio::test]
async fn the_mcp_usage_summary_tool_matches_the_rest_route() {
    let (app, _ledger) = surface_with_usage().await;
    let rest = json_body(
        app.clone()
            .oneshot(get("/usage/summary?window=24h&group_by=provider"))
            .await
            .expect("response"),
    )
    .await;
    let called = app
        .oneshot(mcp_post(
            r#"{"jsonrpc":"2.0","id":21,"method":"tools/call","params":{"name":"usage_summary","arguments":{"window":"24h","group_by":"provider"}}}"#.to_owned(),
            Some("tools/call"),
            Some("usage_summary"),
        ))
        .await
        .expect("response");
    assert_eq!(called.status(), StatusCode::OK);
    let body = json_body(called).await;
    let text = body["result"]["content"][0]["text"]
        .as_str()
        .expect("text content block");
    let tool_payload: serde_json::Value = serde_json::from_str(text).expect("tool payload is JSON");
    assert_eq!(
        tool_payload["group_by"], rest["group_by"],
        "same arguments, same grouping"
    );
    assert_eq!(
        tool_payload["groups"], rest["groups"],
        "the MCP tool and the REST route must return the same groups"
    );
    assert!(
        tool_payload["since_ms"].is_i64() && tool_payload["until_ms"].is_i64(),
        "the window bounds are present: {tool_payload}"
    );
}

/// A surface built without `.usage(...)` answers the handler's own
/// internal-error envelope — not a panic, not a route loss.
#[tokio::test]
async fn a_surface_without_usage_reports_an_error_not_a_panic() {
    let bare = AdminSurface::new(ADMIN_TOKEN).router();
    let response = bare.oneshot(get("/usage/summary")).await.expect("response");
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let body = json_body(response).await;
    assert_eq!(body["error"]["type"].as_str(), Some("internal_error"));
    let message = body["error"]["message"].as_str().unwrap_or_default();
    assert!(
        message.contains("no usage views were attached"),
        "the envelope explains the missing attachment: {message}"
    );
}
