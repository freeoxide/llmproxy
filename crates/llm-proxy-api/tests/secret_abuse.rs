//! Secret-abuse checks for the `/usage` surface: no credential reaches the
//! captured tracing output or the raw ledger bytes, and every negative scan
//! first asserts seeded ledger content is findable.

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex, MutexGuard};
    use std::time::Duration;

    use axum::Router;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use llm_proxy_storage::{EventBus, ProxyEvent, RequestReceived, SqliteEventBus};
    use tower::ServiceExt;

    const ADMIN_TOKEN: &str = "prx6-api-admin-token-0a3f5e91";
    const WRONG_TOKEN: &str = "prx6-api-attacker-guess-2c4d";
    const CLIENT_TOKEN: &str = "prx6-api-client-token-7e8f";
    const CALLER_MARKER: &str = "prx6-seeded-caller-marker-4451";

    async fn seeded_ledger(dir: &tempfile::TempDir) -> PathBuf {
        let path = dir.path().join("usage.db");
        let bus = SqliteEventBus::open(
            &path,
            llm_proxy_storage::RetentionPolicy {
                max_age: None,
                max_rows: None,
                prune_every: Duration::from_secs(3600),
            },
        )
        .expect("ledger opens");
        bus.emit(&ProxyEvent::RequestReceived(RequestReceived {
            request_id: "prx6-seed".to_owned(),
            timestamp: time::OffsetDateTime::now_utc(),
            caller: CALLER_MARKER.to_owned(),
            provider: "prov-seed".to_owned(),
            route_kind: "messages".to_owned(),
            client_protocol: "anthropic".to_owned(),
            model: llm_proxy_protocol::core::ModelRef {
                requested: "claude-3".to_owned(),
                upstream: None,
            },
            streaming: false,
            body_hash: "prx6-seed-digest".to_owned(),
            session_id: None,
        }));
        let closer = Arc::new(bus);
        tokio::task::spawn_blocking(move || closer.close())
            .await
            .expect("close joins");
        path
    }

    fn usage_app(path: &Path) -> Router {
        llm_proxy_api::UsageApi::new(path.to_owned(), ADMIN_TOKEN).router_with_ingest()
    }

    fn get(uri: &str, token: Option<&str>) -> Request<Body> {
        let mut builder = Request::builder().uri(uri);
        if let Some(token) = token {
            builder = builder.header("authorization", format!("Bearer {token}"));
        }
        builder.body(Body::empty()).expect("request builds")
    }

    /// A post of `body` as JSON to the surface's one route that writes.
    fn post(token: Option<&str>, body: &str) -> Request<Body> {
        let mut builder = Request::builder()
            .method("POST")
            .uri("/usage/requests")
            .header("content-type", "application/json");
        if let Some(token) = token {
            builder = builder.header("authorization", format!("Bearer {token}"));
        }
        builder
            .body(Body::from(body.to_owned()))
            .expect("request builds")
    }

    async fn drive_all_outcomes(path: &Path) {
        for uri in ["/usage/summary", "/usage/requests", "/usage/keys"] {
            for token in [
                Some(ADMIN_TOKEN),
                Some(WRONG_TOKEN),
                Some(CLIENT_TOKEN),
                None,
            ] {
                let (status, body) = send(usage_app(path).clone(), get(uri, token)).await;
                let expected = if token == Some(ADMIN_TOKEN) {
                    StatusCode::OK
                } else {
                    StatusCode::UNAUTHORIZED
                };
                assert_eq!(status, expected, "{uri} with {token:?}: {body}");
            }
        }
        // The write sits behind the same token: with it an empty batch is
        // the client's 400, without it nobody gets as far as finding that out.
        for token in [
            Some(ADMIN_TOKEN),
            Some(WRONG_TOKEN),
            Some(CLIENT_TOKEN),
            None,
        ] {
            let (status, body) =
                send(usage_app(path).clone(), post(token, r#"{"records":[]}"#)).await;
            let expected = if token == Some(ADMIN_TOKEN) {
                StatusCode::BAD_REQUEST
            } else {
                StatusCode::UNAUTHORIZED
            };
            assert_eq!(
                status, expected,
                "POST /usage/requests with {token:?}: {body}"
            );
        }
    }

    async fn send(app: Router, request: Request<Body>) -> (StatusCode, String) {
        let response = app.oneshot(request).await.expect("oneshot completes");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body reads");
        (status, String::from_utf8_lossy(&bytes).into_owned())
    }

    fn ledger_bytes(db: &Path) -> Vec<u8> {
        let mut all = Vec::new();
        for suffix in ["", "-wal", "-shm"] {
            let sidecar = PathBuf::from(format!("{}{suffix}", db.display()));
            if let Ok(bytes) = std::fs::read(&sidecar) {
                all.extend_from_slice(&bytes);
            }
        }
        all
    }

    struct TraceCapture {
        buffer: Arc<Mutex<Vec<u8>>>,
    }

    static CAPTURE_BUFFER: std::sync::OnceLock<Arc<Mutex<Vec<u8>>>> = std::sync::OnceLock::new();
    static CAPTURE_INSTALLED: std::sync::OnceLock<()> = std::sync::OnceLock::new();

    impl TraceCapture {
        fn install() -> Self {
            use tracing_subscriber::layer::SubscriberExt;
            let buffer = CAPTURE_BUFFER.get_or_init(|| Arc::new(Mutex::new(Vec::<u8>::new())));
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
    struct BufferWriter(Arc<Mutex<Vec<u8>>>);

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BufferWriter {
        type Writer = BufferWriterGuard<'a>;

        fn make_writer(&'a self) -> Self::Writer {
            BufferWriterGuard(self.0.lock().expect("buffer lock"))
        }
    }

    struct BufferWriterGuard<'a>(MutexGuard<'a, Vec<u8>>);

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
    async fn no_credential_ever_lands_in_the_raw_ledger_file_bytes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = seeded_ledger(&dir).await;
        drive_all_outcomes(&path).await;

        let bytes = ledger_bytes(&path);
        let text = String::from_utf8_lossy(&bytes);
        assert!(
            text.contains(CALLER_MARKER) && text.contains("prx6-seed-digest"),
            "control: seeded persisted values must be findable in the ledger bytes"
        );
        for secret in [ADMIN_TOKEN, WRONG_TOKEN, CLIENT_TOKEN] {
            assert!(
                !text.contains(secret),
                "credential {secret} leaked into the raw ledger file bytes"
            );
        }
    }

    #[tokio::test]
    async fn admin_token_never_appears_in_captured_usage_tracing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = seeded_ledger(&dir).await;

        let capture = TraceCapture::install();
        drive_all_outcomes(&path).await;
        let captured = capture.text();
        assert!(
            captured.contains("started processing request"),
            "control: usage request traffic must land in the capture, got: {captured}"
        );
        for secret in [ADMIN_TOKEN, WRONG_TOKEN, CLIENT_TOKEN] {
            assert!(
                !captured.contains(secret),
                "credential {secret} leaked into tracing output: {captured}"
            );
        }
    }

    /// When the proxy's own request takes an id a report held, the ledger
    /// writer says so once, naming the id and nothing else from the report.
    #[tokio::test]
    async fn a_displaced_report_is_logged_once_by_its_id_and_nothing_else() {
        const ID: &str = "displaced-7f3a9c";
        const PROVIDER: &str = "displaced-provider-5c1d";
        const MODEL: &str = "displaced-model-9e2b";
        const CALLER: &str = "displaced-caller-c4a8";
        const TOTAL: &str = "0.123451";
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("usage.db");
        let capture = TraceCapture::install();
        let body = serde_json::json!({ "records": [{
            "request_id": ID,
            "provider": PROVIDER,
            "model": MODEL,
            "caller": CALLER,
            "received_at": "2026-11-01T10:00:00Z",
            "completed_at": "2026-11-01T10:00:01Z",
            "tokens": { "input_tokens": 10, "output_tokens": 2 },
            "cost": { "input": TOTAL, "total": TOTAL },
        }] })
        .to_string();
        let (status, stored) = send(usage_app(&path), post(Some(ADMIN_TOKEN), &body)).await;
        assert_eq!(status, StatusCode::OK, "{stored}");
        assert!(stored.contains(r#""status":"stored""#), "{stored}");

        // The proxy's own request, under the id the report holds.
        let bus = SqliteEventBus::open(
            &path,
            llm_proxy_storage::RetentionPolicy {
                max_age: None,
                max_rows: None,
                prune_every: Duration::from_secs(3600),
            },
        )
        .expect("ledger opens");
        bus.emit(&ProxyEvent::RequestReceived(RequestReceived {
            request_id: ID.to_owned(),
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
            body_hash: "sha256-digest-only".to_owned(),
            session_id: None,
        }));
        let closer = Arc::new(bus);
        tokio::task::spawn_blocking(move || closer.close())
            .await
            .expect("close joins");

        let captured = capture.text();
        let lines: Vec<&str> = captured.lines().filter(|line| line.contains(ID)).collect();
        assert!(
            !lines.is_empty(),
            "control: the displacement is logged, got: {captured}"
        );
        assert_eq!(lines.len(), 1, "once for the id: {lines:?}");
        assert!(
            lines[0].contains("a reported usage row gave way to the proxy's own request"),
            "{}",
            lines[0]
        );
        for text in [PROVIDER, MODEL, CALLER, TOTAL] {
            assert!(
                !captured.contains(text),
                "the report's {text} reached the log"
            );
        }
    }

    /// Prompt text an app might try to post along with a record.
    const SMUGGLED: &str = "xX-smuggled-prompt-text-Xx";

    /// A well-formed record with one more thing added, each of them content
    /// the ledger must never hold: under a key the record does not take,
    /// under `messages`, under a key of its own, or where a count or a
    /// timestamp belongs.
    fn smuggled_records() -> Vec<(&'static str, serde_json::Value)> {
        let record = serde_json::json!({
            "request_id": "rep-1",
            "provider": "anthropic",
            "model": "claude-3",
            "received_at": "2026-11-01T10:00:00Z",
            "completed_at": "2026-11-01T10:00:01Z",
            "tokens": { "input_tokens": 10, "output_tokens": 2 },
        });
        let mut prompt = record.clone();
        prompt["prompt"] = serde_json::json!(SMUGGLED);
        let mut messages = record.clone();
        messages["messages"] = serde_json::json!([{ "role": "user", "content": SMUGGLED }]);
        let mut own_key = record.clone();
        own_key[SMUGGLED] = serde_json::json!("x");
        let mut count = record.clone();
        count["tokens"]["input_tokens"] = serde_json::json!(SMUGGLED);
        let mut at = record;
        at["received_at"] = serde_json::json!(SMUGGLED);
        vec![
            ("a prompt", prompt),
            ("messages", messages),
            ("a key of its own", own_key),
            ("a token count", count),
            ("a timestamp", at),
        ]
    }

    #[tokio::test]
    async fn a_post_leaves_nothing_a_record_may_not_hold_in_the_ledger_the_answer_or_the_log() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = seeded_ledger(&dir).await;
        let capture = TraceCapture::install();
        let app = usage_app(&path);

        for (what, record) in smuggled_records() {
            let body = serde_json::json!({ "records": [record] }).to_string();
            let (status, answer) = send(app.clone(), post(Some(ADMIN_TOKEN), &body)).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{what}: {answer}");
            assert!(
                !answer.contains(SMUGGLED),
                "{what}: the refusal repeats the body: {answer}"
            );
            assert!(
                answer.contains("records[0]"),
                "{what}: the refusal names the record: {answer}"
            );
        }

        let text = String::from_utf8_lossy(&ledger_bytes(&path)).into_owned();
        assert!(
            text.contains(CALLER_MARKER),
            "control: the seeded row is findable in the ledger bytes"
        );
        assert!(
            !text.contains(SMUGGLED),
            "posted content reached the raw ledger file bytes"
        );
        let captured = capture.text();
        assert!(
            captured.contains("started processing request"),
            "control: usage request traffic must land in the capture, got: {captured}"
        );
        assert!(
            !captured.contains(SMUGGLED),
            "posted content reached tracing output: {captured}"
        );
    }
}
