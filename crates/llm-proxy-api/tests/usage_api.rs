//! Integration tests for the `/usage` query surface over a real SQLite
//! ledger seeded through `SqliteEventBus`.

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use axum::http::Request;
    use axum::http::StatusCode;
    use llm_proxy_protocol::core::{Cost, ModelRef, StopReason, Usage, UsageProvenance};
    use llm_proxy_storage::{
        EventBus, ProxyEvent, RequestReceived, ResponseCompleted, ResponseFailed, SqliteEventBus,
    };
    use rust_decimal::Decimal;
    use serde_json::Value;
    use time::OffsetDateTime;
    use tower::ServiceExt;

    pub(super) const ADMIN_TOKEN: &str = "test-admin-token";

    pub(super) struct Ledger {
        _dir: tempfile::TempDir,
        pub(super) path: std::path::PathBuf,
        t0: OffsetDateTime,
    }

    pub(super) fn received_event(
        id: &str,
        caller: &str,
        provider: &str,
        model: &str,
        ts: OffsetDateTime,
    ) -> ProxyEvent {
        ProxyEvent::RequestReceived(RequestReceived {
            request_id: id.to_owned(),
            timestamp: ts,
            caller: caller.to_owned(),
            provider: provider.to_owned(),
            route_kind: "messages".to_owned(),
            client_protocol: "anthropic".to_owned(),
            model: ModelRef {
                requested: model.to_owned(),
                upstream: None,
            },
            streaming: true,
            body_hash: format!("sha256-digest-{id}"),
            session_id: None,
        })
    }

    pub(super) fn completed_event(
        id: &str,
        provider: &str,
        model: &str,
        ts: OffsetDateTime,
        total: &str,
    ) -> ProxyEvent {
        ProxyEvent::ResponseCompleted(ResponseCompleted {
            request_id: id.to_owned(),
            timestamp: ts,
            provider: provider.to_owned(),
            upstream_message_id: None,
            model: ModelRef {
                requested: model.to_owned(),
                upstream: None,
            },
            usage: Usage {
                input_tokens: 100,
                output_tokens: 50,
                reasoning_tokens: Some(7),
                cache_creation_input_tokens: Some(30),
                // 12 of the 30 cache writes went to 1-hour entries.
                cache_creation_1h_input_tokens: Some(12),
                cache_read_input_tokens: Some(200),
                provenance: UsageProvenance::ProviderReported,
            },
            cost: Some(Cost {
                input: Decimal::from_str_exact(total).expect("decimal fixture"),
                output: Decimal::ZERO,
                cache_creation: Decimal::ZERO,
                cache_read: Decimal::ZERO,
                reasoning: Decimal::ZERO,
                total: Decimal::from_str_exact(total).expect("decimal fixture"),
            }),
            stop_reason: StopReason::EndTurn,
            latency_ms: 4321,
            ttft_ms: Some(432),
            credential_id: None,
            cache_hit: false,
        })
    }

    fn completed_event_without_cost(
        id: &str,
        provider: &str,
        model: &str,
        ts: OffsetDateTime,
    ) -> ProxyEvent {
        let mut event = completed_event(id, provider, model, ts, "0");
        if let ProxyEvent::ResponseCompleted(done) = &mut event {
            done.cost = None;
        }
        event
    }

    pub(super) fn failed_event(id: &str, provider: Option<&str>, ts: OffsetDateTime) -> ProxyEvent {
        ProxyEvent::ResponseFailed(ResponseFailed {
            request_id: id.to_owned(),
            timestamp: ts,
            provider: provider.map(str::to_owned),
            model: None,
            error_kind: "UpstreamError".to_owned(),
            message: "sanitized failure text".to_owned(),
            http_status: 502,
            latency_ms: 99,
            usage: None,
            cost: None,
        })
    }

    pub(super) async fn seed() -> Ledger {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("usage.db");
        let bus = SqliteEventBus::open(
            &path,
            llm_proxy_storage::RetentionPolicy {
                max_age: None,
                max_rows: None,
                prune_every: std::time::Duration::from_secs(3600),
            },
        )
        .expect("open ledger");

        let t0 = OffsetDateTime::now_utc().saturating_sub(time::Duration::seconds(60));
        let second = std::time::Duration::from_secs(1);
        let events = [
            received_event("req-1", "laptop", "prov-a", "claude-3", t0),
            completed_event(
                "req-1",
                "prov-a",
                "claude-3",
                t0 + second * 4,
                "0.1000000000000000000000001",
            ),
            received_event("req-2", "laptop", "prov-a", "gpt-4", t0 + second),
            completed_event(
                "req-2",
                "prov-a",
                "gpt-4",
                t0 + second * 5,
                "0.2000000000000000000000002",
            ),
            received_event("req-3", "phone", "prov-b", "claude-3", t0 + second * 2),
            failed_event("req-3", Some("prov-b"), t0 + second * 6),
            // prov-free serves usage with no pricing entry: unpriced.
            received_event(
                "req-4",
                "tablet",
                "prov-free",
                "free-model",
                t0 + second / 2,
            ),
            completed_event_without_cost("req-4", "prov-free", "free-model", t0 + second / 2),
            failed_event("orphan-1", None, t0 + second * 3),
            received_event(
                "old-1",
                "laptop",
                "prov-old",
                "claude-3",
                t0.saturating_sub(time::Duration::seconds(7200)),
            ),
            completed_event(
                "old-1",
                "prov-old",
                "claude-3",
                t0.saturating_sub(time::Duration::seconds(7190)),
                "0.5",
            ),
        ];
        for event in &events {
            bus.emit(event);
        }
        let closer = std::sync::Arc::new(bus);
        tokio::task::spawn_blocking(move || closer.close())
            .await
            .expect("close joined");
        Ledger {
            _dir: dir,
            path,
            t0,
        }
    }

    pub(super) fn app_for(path: &std::path::Path) -> axum::Router {
        llm_proxy_api::UsageApi::new(path.to_owned(), ADMIN_TOKEN).router_with_ingest()
    }

    /// Seeds a ledger with one priced completion and two served copies of it
    /// (cache hits: usage kept for the record, no cost), for the summary's
    /// served-copy accounting.
    async fn seed_with_served_copies() -> Ledger {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("usage.db");
        let bus = SqliteEventBus::open(
            &path,
            llm_proxy_storage::RetentionPolicy {
                max_age: None,
                max_rows: None,
                prune_every: std::time::Duration::from_secs(3600),
            },
        )
        .expect("open ledger");
        let t0 = OffsetDateTime::now_utc();
        let second = std::time::Duration::from_secs(1);
        let mut events = vec![
            received_event("orig", "laptop", "prov-a", "claude-3", t0),
            completed_event(
                "orig",
                "prov-a",
                "claude-3",
                t0 + second,
                "0.1000000000000000000000001",
            ),
        ];
        for (id, offset) in [("copy-1", 2), ("copy-2", 3)] {
            events.push(received_event(
                id,
                "laptop",
                "prov-a",
                "claude-3",
                t0 + second * offset,
            ));
            let mut served = completed_event(id, "prov-a", "claude-3", t0 + second * offset, "0");
            if let ProxyEvent::ResponseCompleted(done) = &mut served {
                done.cost = None;
                done.cache_hit = true;
            }
            events.push(served);
        }
        for event in &events {
            bus.emit(event);
        }
        let closer = std::sync::Arc::new(bus);
        tokio::task::spawn_blocking(move || closer.close())
            .await
            .expect("close joined");
        Ledger {
            _dir: dir,
            path,
            t0,
        }
    }

    #[tokio::test]
    async fn served_copies_never_inflate_tokens_cost_or_unpriced_counts() {
        // Plan 05 step 6: cache hits charge nothing and are recorded as
        // hits. One upstream call served to three requests must show one
        // call's tokens and cost, two hits, and no unpriced completions.
        let ledger = seed_with_served_copies().await;
        let (status, body) = get_json(
            app_for(&ledger.path),
            "/usage/summary?group_by=provider",
            Some(ADMIN_TOKEN),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let group = &body["groups"][0];
        assert_eq!(group["requests"], 3, "every served request is a request");
        assert_eq!(group["cache_hits"], 2);
        assert_eq!(
            group["tokens"]["input"], 100,
            "one upstream call's tokens, not three"
        );
        assert_eq!(group["tokens"]["output"], 50);
        assert_eq!(
            group["tokens"]["cache_creation_1h"], 12,
            "a served copy's 1-hour share is not its own either"
        );
        assert_eq!(
            group["cost"]["total"], "0.1000000000000000000000001",
            "one upstream call's cost, not three"
        );
        assert_eq!(
            group["unpriced"], 0,
            "a served copy has no cost by design; it is not an unpriced completion"
        );
    }

    /// Seeds one ledger with three provider groups: all priced (prov-a),
    /// all unpriced (prov-free), and prov-mixed — one priced completion and
    /// one unpriced completion — for the summary's `cost_partial` flag.
    async fn seed_with_mixed_pricing_group() -> Ledger {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("usage.db");
        let bus = SqliteEventBus::open(
            &path,
            llm_proxy_storage::RetentionPolicy {
                max_age: None,
                max_rows: None,
                prune_every: std::time::Duration::from_secs(3600),
            },
        )
        .expect("open ledger");
        let t0 = OffsetDateTime::now_utc();
        let second = std::time::Duration::from_secs(1);
        let events = [
            received_event("mix-a", "laptop", "prov-a", "claude-3", t0),
            completed_event(
                "mix-a",
                "prov-a",
                "claude-3",
                t0 + second,
                "0.1000000000000000000000001",
            ),
            received_event(
                "mix-free",
                "tablet",
                "prov-free",
                "free-model",
                t0 + second * 2,
            ),
            completed_event_without_cost("mix-free", "prov-free", "free-model", t0 + second * 2),
            received_event(
                "mix-priced",
                "phone",
                "prov-mixed",
                "claude-3",
                t0 + second * 3,
            ),
            completed_event(
                "mix-priced",
                "prov-mixed",
                "claude-3",
                t0 + second * 4,
                "0.0400000000000000000000004",
            ),
            received_event(
                "mix-unpriced",
                "phone",
                "prov-mixed",
                "free-model",
                t0 + second * 5,
            ),
            completed_event_without_cost(
                "mix-unpriced",
                "prov-mixed",
                "free-model",
                t0 + second * 6,
            ),
        ];
        for event in &events {
            bus.emit(event);
        }
        let closer = std::sync::Arc::new(bus);
        tokio::task::spawn_blocking(move || closer.close())
            .await
            .expect("close joined");
        Ledger {
            _dir: dir,
            path,
            t0,
        }
    }

    /// Plan 05 step 9: a group mixing priced and unpriced completions must
    /// not present its priced-only sum as the full cost.
    #[tokio::test]
    async fn a_group_mixing_priced_and_unpriced_rows_flags_its_cost_partial() {
        let ledger = seed_with_mixed_pricing_group().await;
        let (status, body) = get_json(
            app_for(&ledger.path),
            "/usage/summary?group_by=provider",
            Some(ADMIN_TOKEN),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let groups = body["groups"].as_array().expect("groups array");
        let find = |key: &str| {
            groups
                .iter()
                .find(|g| g["key"] == key)
                .unwrap_or_else(|| panic!("group {key} missing: {groups:?}"))
        };

        let mixed = find("prov-mixed");
        assert_eq!(mixed["requests"], 2);
        assert_eq!(
            mixed["cost"]["total"], "0.0400000000000000000000004",
            "cost covers only the priced row's exact decimal"
        );
        assert_eq!(mixed["unpriced"], 1);
        assert_eq!(
            mixed["cost_partial"], true,
            "a priced-only sum next to an unpriced completion is partial"
        );

        let prov_a = find("prov-a");
        assert_eq!(prov_a["unpriced"], 0);
        assert_eq!(
            prov_a["cost_partial"], false,
            "a fully priced group's sum is complete"
        );

        let prov_free = find("prov-free");
        assert!(
            prov_free["cost"].is_null(),
            "an all-unpriced group keeps null cost, got {}",
            prov_free["cost"]
        );
        assert_eq!(prov_free["unpriced"], 1);
        assert_eq!(
            prov_free["cost_partial"], false,
            "null cost has nothing to be partial about"
        );
    }

    async fn get_json(app: axum::Router, uri: &str, token: Option<&str>) -> (StatusCode, Value) {
        let mut builder = Request::builder().uri(uri);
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
        let json = serde_json::from_slice(&bytes).expect("body is JSON");
        (status, json)
    }

    #[tokio::test]
    async fn usage_routes_refuse_missing_and_wrong_tokens_without_echoing_them() {
        let ledger = seed().await;
        for path in ["/usage/summary", "/usage/requests", "/usage/keys"] {
            let (status, body) = get_json(app_for(&ledger.path), path, None).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{path} without token");
            assert_eq!(
                body["error"]["message"], "missing or invalid admin token",
                "uniform 401 body for {path}"
            );

            let (status, body_text) = {
                let (status, body) =
                    get_json(app_for(&ledger.path), path, Some("wrong-token")).await;
                (status, body.to_string())
            };
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{path} with wrong token");
            assert!(
                !body_text.contains("wrong-token") && !body_text.contains(ADMIN_TOKEN),
                "the 401 body must not echo any presented or configured token: {body_text}"
            );

            let (status, _) = get_json(app_for(&ledger.path), path, Some(ADMIN_TOKEN)).await;
            assert_eq!(status, StatusCode::OK, "{path} with the admin token");
        }
    }

    /// Backlog 37: every admin API response — successes and the 401 refusal
    /// alike — must forbid intermediary caching. A CDN that caches an
    /// authenticated response turns the token check into a one-time check.
    #[tokio::test]
    async fn every_admin_response_forbids_caching() {
        let ledger = seed().await;
        for path in ["/usage/summary", "/usage/requests", "/usage/keys"] {
            for token in [Some(ADMIN_TOKEN), Some("wrong-token"), None] {
                let app = app_for(&ledger.path);
                let builder = Request::builder().uri(path);
                let builder = match token {
                    Some(token) => builder.header("authorization", format!("Bearer {token}")),
                    None => builder,
                };
                let response = app
                    .oneshot(builder.body(Body::empty()).expect("request builds"))
                    .await
                    .expect("oneshot");
                let status = response.status();
                let cache_control = response
                    .headers()
                    .get("cache-control")
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or_default();
                let pragma = response
                    .headers()
                    .get("pragma")
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or_default();
                assert!(
                    status.is_success() || status == StatusCode::UNAUTHORIZED,
                    "{path}: unexpected status {status}"
                );
                assert_eq!(
                    cache_control, "no-store",
                    "{path} ({status}) must carry Cache-Control: no-store, got {cache_control:?}"
                );
                assert_eq!(
                    pragma, "no-cache",
                    "{path} ({status}) must carry Pragma: no-cache, got {pragma:?}"
                );
            }
        }
    }

    /// The 401 refusals and the unknown-path answers (axum's default 404
    /// fallback) must forbid caching too: the header layers wrap
    /// `require_admin` and (via `Router::layer`) the fallback, so a CDN can
    /// never cache an error in place of authenticated usage data
    /// (backlog 37, plan 07 Done 3: "all admin API responses").
    #[tokio::test]
    async fn error_responses_are_never_cacheable() {
        let ledger = seed().await;
        for (token, path, expected) in [
            (None, "/keys", StatusCode::UNAUTHORIZED),
            (Some("wrong-token"), "/keys", StatusCode::UNAUTHORIZED),
            (None, "/nope", StatusCode::UNAUTHORIZED),
            (Some(ADMIN_TOKEN), "/nope", StatusCode::NOT_FOUND),
        ] {
            let app = app_for(&ledger.path);
            let mut builder = Request::builder().uri(path);
            if let Some(token) = token {
                builder = builder.header("authorization", format!("Bearer {token}"));
            }
            let response = app
                .oneshot(builder.body(Body::empty()).expect("request builds"))
                .await
                .expect("oneshot");
            let status = response.status();
            assert_eq!(status, expected, "{path} with {token:?}");
            let cache_control = response
                .headers()
                .get("cache-control")
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default();
            assert_eq!(
                cache_control, "no-store",
                "{path} with {token:?} ({status}) must carry Cache-Control: no-store, got {cache_control:?}"
            );
            let pragma = response
                .headers()
                .get("pragma")
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default();
            assert_eq!(
                pragma, "no-cache",
                "{path} with {token:?} ({status}) must carry Pragma: no-cache, got {pragma:?}"
            );
        }
    }

    #[tokio::test]
    async fn summary_groups_by_provider_with_exact_decimal_costs() {
        let ledger = seed().await;
        let (status, body) = get_json(
            app_for(&ledger.path),
            "/usage/summary?group_by=provider",
            Some(ADMIN_TOKEN),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let groups = body["groups"].as_array().expect("groups array");
        let find = |key: &str| {
            groups
                .iter()
                .find(|g| g["key"] == key)
                .unwrap_or_else(|| panic!("group {key} missing: {groups:?}"))
        };

        let prov_a = find("prov-a");
        assert_eq!(prov_a["requests"], 2);
        assert_eq!(prov_a["errors"], 0, "both prov-a requests completed");
        assert_eq!(
            prov_a["tokens"]["input"], 200,
            "100 input tokens per request"
        );
        assert_eq!(prov_a["tokens"]["output"], 100);
        assert_eq!(prov_a["tokens"]["reasoning"], 14);
        assert_eq!(prov_a["tokens"]["cache_read"], 400);
        assert_eq!(prov_a["tokens"]["cache_creation"], 60);
        assert_eq!(
            prov_a["cost"]["total"], "0.3000000000000000000000003",
            "cost sums must be exact decimals — a float sum of these two values \
             yields 0.30000000000000004"
        );
        assert_eq!(
            prov_a["cost"]["input"], "0.3000000000000000000000003",
            "input-cost column sums exactly too"
        );

        let prov_b = find("prov-b");
        assert_eq!(prov_b["requests"], 1);
        assert_eq!(prov_b["errors"], 1);

        // BUG-24: usage on an unpriced model is an explicit unpriced state,
        // never a silent $0.
        let prov_free = find("prov-free");
        assert_eq!(prov_free["requests"], 1);
        assert!(
            prov_free["cost"].is_null(),
            "a group of unpriced rows must report null cost, got {}",
            prov_free["cost"]
        );
        assert_eq!(prov_free["unpriced"], 1);
        assert_eq!(prov_free["cache_hits"], 0);
        // Priced groups stay priced, with the same exact decimals as before.
        assert_eq!(prov_a["unpriced"], 0);

        let null_group = groups
            .iter()
            .find(|g| g["key"].is_null())
            .expect("failure-only rows group under a null provider");
        assert_eq!(null_group["requests"], 1);
        assert_eq!(null_group["errors"], 1);

        assert_eq!(body["group_by"], "provider");
    }

    #[tokio::test]
    async fn rows_carry_the_ttft_and_the_1h_cache_share_and_groups_sum_the_share() {
        let ledger = seed().await;
        let (_, body) = get_json(app_for(&ledger.path), "/usage/requests", Some(ADMIN_TOKEN)).await;
        let rows = body["rows"].as_array().expect("rows");
        let row = |id: &str| {
            rows.iter()
                .find(|row| row["request_id"] == id)
                .unwrap_or_else(|| panic!("{id} missing: {rows:?}"))
        };
        let completed = row("req-1");
        assert_eq!(completed["ttft_ms"], 432, "a completed row shows its ttft");
        assert_eq!(completed["tokens"]["cache_creation"], 30);
        assert_eq!(
            completed["tokens"]["cache_creation_1h"], 12,
            "beside the total, as the share of it that went to 1-hour entries"
        );
        assert_eq!(
            row("req-3")["ttft_ms"],
            Value::Null,
            "a request that failed before any token has none"
        );
        assert!(row("req-3")["tokens"].is_null(), "nor any tokens");

        let (_, body) = get_json(
            app_for(&ledger.path),
            "/usage/summary?group_by=provider",
            Some(ADMIN_TOKEN),
        )
        .await;
        let groups = body["groups"].as_array().expect("groups");
        let group = |key: &str| {
            groups
                .iter()
                .find(|g| g["key"] == key)
                .unwrap_or_else(|| panic!("group {key} missing: {groups:?}"))
        };
        assert_eq!(
            group("prov-a")["tokens"]["cache_creation_1h"],
            24,
            "req-1 and req-2 reported 12 each"
        );
        assert_eq!(group("prov-free")["tokens"]["cache_creation_1h"], 12);
        assert_eq!(
            group("prov-b")["tokens"]["cache_creation_1h"],
            Value::Null,
            "a group whose only row is a failure reports no share"
        );
    }

    #[tokio::test]
    async fn summary_groups_by_caller_and_model() {
        let ledger = seed().await;
        let (_, body) = get_json(
            app_for(&ledger.path),
            "/usage/summary?group_by=caller",
            Some(ADMIN_TOKEN),
        )
        .await;
        let groups = &body["groups"];
        let laptop = groups
            .as_array()
            .expect("groups")
            .iter()
            .find(|g| g["key"] == "laptop")
            .expect("laptop group");
        assert_eq!(
            laptop["requests"], 3,
            "req-1, req-2 and the two-hour-old row"
        );
        assert_eq!(laptop["errors"], 0);

        let (_, body) = get_json(
            app_for(&ledger.path),
            "/usage/summary?group_by=model",
            Some(ADMIN_TOKEN),
        )
        .await;
        let model_groups = body["groups"].as_array().expect("groups");
        let claude = model_groups
            .iter()
            .find(|g| g["key"] == "claude-3")
            .expect("claude-3 group");
        assert_eq!(claude["requests"], 3, "req-1, req-3 and old-1");
        let gpt = model_groups
            .iter()
            .find(|g| g["key"] == "gpt-4")
            .expect("gpt-4 group");
        assert_eq!(gpt["requests"], 1);
    }

    #[tokio::test]
    async fn summary_window_excludes_rows_older_than_it() {
        let ledger = seed().await;
        let (_, body) = get_json(
            app_for(&ledger.path),
            "/usage/summary?window=1h",
            Some(ADMIN_TOKEN),
        )
        .await;
        let groups = body["groups"].as_array().expect("groups");
        assert!(
            groups.iter().all(|g| g["key"] != "prov-old"),
            "the two-hour-old row must fall outside a 1h window: {groups:?}"
        );
        let (_, body) = get_json(
            app_for(&ledger.path),
            "/usage/summary?window=4h",
            Some(ADMIN_TOKEN),
        )
        .await;
        let groups = body["groups"].as_array().expect("groups");
        assert!(
            groups.iter().any(|g| g["key"] == "prov-old"),
            "a 4h window covers the two-hour-old row"
        );

        let (status, _) = get_json(
            app_for(&ledger.path),
            "/usage/summary?window=7d",
            Some(ADMIN_TOKEN),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "\"7d\" must be an accepted window");
    }

    #[tokio::test]
    async fn summary_rejects_bad_window_and_group_by() {
        let ledger = seed().await;
        let (status, body) = get_json(
            app_for(&ledger.path),
            "/usage/summary?window=abc",
            Some(ADMIN_TOKEN),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body["error"]["message"].to_string().contains("window"));

        let (status, _) = get_json(
            app_for(&ledger.path),
            "/usage/summary?window=0s",
            Some(ADMIN_TOKEN),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "zero window is not a window"
        );

        let (status, body) = get_json(
            app_for(&ledger.path),
            "/usage/summary?group_by=team",
            Some(ADMIN_TOKEN),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body["error"]["message"].to_string().contains("group_by"));
    }

    #[tokio::test]
    async fn requests_pages_newest_first_with_cursor_and_provider_filter() {
        let ledger = seed().await;
        let (status, page1) = get_json(
            app_for(&ledger.path),
            "/usage/requests?limit=2",
            Some(ADMIN_TOKEN),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let rows1 = page1["rows"].as_array().expect("rows");
        assert_eq!(rows1.len(), 2, "limit is honored");
        let first_id = rows1[0]["request_id"].as_str().expect("id");
        assert_eq!(
            first_id, "orphan-1",
            "newest first: orphan-1 completed latest among the seeded rows"
        );
        let cursor = page1["next_cursor"].as_str().expect("cursor present");
        assert_eq!(rows1[1]["request_id"], "req-3");

        let (status, page2) = get_json(
            app_for(&ledger.path),
            &format!("/usage/requests?limit=10&cursor={cursor}"),
            Some(ADMIN_TOKEN),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let rows2 = page2["rows"].as_array().expect("rows");
        assert!(
            rows2
                .iter()
                .all(|r| r["request_id"] != "orphan-1" && r["request_id"] != "req-3"),
            "cursor paging must not repeat rows: {rows2:?}"
        );

        let (_, filtered) = get_json(
            app_for(&ledger.path),
            "/usage/requests?provider=prov-a",
            Some(ADMIN_TOKEN),
        )
        .await;
        let filtered_rows = filtered["rows"].as_array().expect("rows");
        assert!(
            !filtered_rows.is_empty() && filtered_rows.iter().all(|r| r["provider"] == "prov-a"),
            "provider filter: {filtered_rows:?}"
        );
    }

    #[tokio::test]
    async fn requests_honors_since_and_until_bounds() {
        let ledger = seed().await;
        let until = (ledger.t0 + std::time::Duration::from_secs(3))
            .format(&time::format_description::well_known::Rfc3339)
            .expect("rfc3339");
        let (_, body) = get_json(
            app_for(&ledger.path),
            &format!("/usage/requests?until={until}"),
            Some(ADMIN_TOKEN),
        )
        .await;
        let ids: Vec<&str> = body["rows"]
            .as_array()
            .expect("rows")
            .iter()
            .filter_map(|r| r["request_id"].as_str())
            .collect();
        assert_eq!(
            ids,
            vec!["req-3", "req-2", "req-4", "req-1", "old-1"],
            "until is exclusive on the ledger time axis (orphan-1 at t0+3s is out)"
        );

        let since = (ledger.t0 + std::time::Duration::from_secs(1))
            .format(&time::format_description::well_known::Rfc3339)
            .expect("rfc3339");
        let (_, body) = get_json(
            app_for(&ledger.path),
            &format!("/usage/requests?since={since}"),
            Some(ADMIN_TOKEN),
        )
        .await;
        let ids: Vec<&str> = body["rows"]
            .as_array()
            .expect("rows")
            .iter()
            .filter_map(|r| r["request_id"].as_str())
            .collect();
        assert_eq!(
            ids,
            vec!["orphan-1", "req-3", "req-2"],
            "since is inclusive"
        );
    }

    #[tokio::test]
    async fn requests_rejects_invalid_parameters() {
        let ledger = seed().await;
        let cases = [
            "/usage/requests?limit=0",
            "/usage/requests?limit=1001",
            "/usage/requests?limit=-5",
            "/usage/requests?since=not-a-time",
            "/usage/requests?until=not-a-time",
            "/usage/requests?cursor=garbage",
            "/usage/requests?cursor=123:",
            "/usage/requests?since=2026-01-02T03:04:05Z&until=2026-01-01T00:00:00Z",
        ];
        for uri in cases {
            let (status, body) = get_json(app_for(&ledger.path), uri, Some(ADMIN_TOKEN)).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
        }
    }

    #[tokio::test]
    async fn requests_rows_carry_digests_but_never_bodies() {
        let ledger = seed().await;
        let (_, body) = get_json(app_for(&ledger.path), "/usage/requests", Some(ADMIN_TOKEN)).await;
        let text = body.to_string();
        assert!(
            text.contains("sha256-digest-"),
            "rows expose the body digest for correlation"
        );
        for row in body["rows"].as_array().expect("rows") {
            let keys: Vec<&str> = row
                .as_object()
                .expect("row object")
                .keys()
                .map(String::as_str)
                .collect();
            assert!(
                !keys
                    .iter()
                    .any(|k| *k == "body" || *k == "request_body" || *k == "message"),
                "raw rows must never carry request bodies or sanitized messages: {keys:?}"
            );
        }
    }

    #[tokio::test]
    async fn keys_lists_callers_with_counts_and_last_seen() {
        let ledger = seed().await;
        let (status, body) =
            get_json(app_for(&ledger.path), "/usage/keys", Some(ADMIN_TOKEN)).await;
        assert_eq!(status, StatusCode::OK);
        let callers = body["callers"].as_array().expect("callers");
        let find = |name: &str| {
            callers
                .iter()
                .find(|c| c["caller"] == name)
                .unwrap_or_else(|| panic!("caller {name} missing: {callers:?}"))
        };
        let laptop = find("laptop");
        assert_eq!(laptop["requests"], 3, "req-1, req-2, old-1");
        assert_eq!(laptop["errors"], 0);
        let phone = find("phone");
        assert_eq!(phone["requests"], 1);
        assert_eq!(phone["errors"], 1);
        assert!(laptop["last_seen_ms"].is_u64(), "last_seen_ms is populated");

        let dated: Vec<i64> = callers
            .iter()
            .filter_map(|c| c["last_seen_ms"].as_i64())
            .collect();
        assert!(
            !dated.is_empty(),
            "callers with ledger activity must carry last_seen_ms: {callers:?}"
        );
        assert_eq!(
            dated,
            {
                let mut sorted = dated.clone();
                sorted.sort_by(|a, b| b.cmp(a));
                sorted
            },
            "callers appear most-recently-seen first"
        );
        let order: Vec<&str> = callers
            .iter()
            .map(|c| c["caller"].as_str().unwrap_or("<null>"))
            .collect();
        assert_eq!(
            order,
            vec!["<null>", "phone", "laptop", "tablet"],
            "caller ordering follows last-seen timestamps, null caller included"
        );
    }

    #[tokio::test]
    async fn summary_serves_while_the_ledger_writer_is_active() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("usage.db");
        let bus = std::sync::Arc::new(
            SqliteEventBus::open(
                &path,
                llm_proxy_storage::RetentionPolicy {
                    max_age: None,
                    max_rows: None,
                    prune_every: std::time::Duration::from_secs(3600),
                },
            )
            .expect("open ledger"),
        );
        bus.emit(&received_event(
            "live-1",
            "laptop",
            "prov-live",
            "claude-3",
            OffsetDateTime::now_utc(),
        ));

        let mut seen = false;
        for _ in 0..200 {
            let (status, body) = get_json(
                app_for(&path),
                "/usage/summary?group_by=provider",
                Some(ADMIN_TOKEN),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "query against live writer");
            let found = body["groups"]
                .as_array()
                .is_some_and(|g| g.iter().any(|x| x["key"] == "prov-live"));
            if found {
                seen = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(
            seen,
            "the row must become visible while the writer is active"
        );
        let closer = std::sync::Arc::clone(&bus);
        tokio::task::spawn_blocking(move || closer.close())
            .await
            .expect("close joined");
    }
}

#[cfg(test)]
mod metrics_route {
    use super::tests::ADMIN_TOKEN;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use llm_proxy_core::Metrics;
    use std::sync::Arc;
    use std::time::Duration;
    use tower::ServiceExt;

    /// Backlog 21: the admin surface serves the runtime counters as
    /// Prometheus text, behind the admin token like every other route.
    #[tokio::test]
    async fn metrics_serves_prometheus_text_behind_the_admin_token() {
        let ledger = super::tests::seed().await;
        let metrics = Arc::new(Metrics::new());
        metrics.record_request(false);
        metrics.record_failure();
        metrics.record_success("prov-a", "gpt-4o", Duration::from_millis(5));
        let app = llm_proxy_api::UsageApi::new(ledger.path.clone(), ADMIN_TOKEN)
            .with_metrics(Arc::clone(&metrics))
            .read_only_router();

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
                .expect("oneshot");
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        }

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .header("authorization", format!("Bearer {ADMIN_TOKEN}"))
                    .body(Body::empty())
                    .expect("request builds"),
            )
            .await
            .expect("oneshot");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get("content-type").unwrap(),
            "text/plain; version=0.0.4; charset=utf-8"
        );
        // no-store applies here like everywhere on the admin surface.
        assert_eq!(response.headers().get("cache-control").unwrap(), "no-store");
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let text = String::from_utf8_lossy(&bytes).into_owned();
        assert!(
            text.contains("llm_proxy_requests_total 1"),
            "the scraped exposition carries the live counter: {text}"
        );
        assert!(
            text.contains("llm_proxy_requests_failed_total 1"),
            "the scraped exposition carries the live counter: {text}"
        );
        assert!(
            text.contains(r#"llm_proxy_model_requests_total{provider="prov-a",model="gpt-4o"} 1"#),
            "the scraped exposition carries per-model counts: {text}"
        );
    }

    /// Without metrics attached there is no /metrics route at all: the
    /// surface keeps its exact shape unless the operator's server wired one.
    #[tokio::test]
    async fn without_metrics_attached_the_route_does_not_exist() {
        let ledger = super::tests::seed().await;
        let app = llm_proxy_api::UsageApi::new(ledger.path, ADMIN_TOKEN).read_only_router();
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .header("authorization", format!("Bearer {ADMIN_TOKEN}"))
                    .body(Body::empty())
                    .expect("request builds"),
            )
            .await
            .expect("oneshot");
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
}

#[cfg(test)]
mod in_flight_visibility {
    use super::tests::{ADMIN_TOKEN, app_for, completed_event, failed_event, received_event};
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use llm_proxy_storage::{EventBus, RetentionPolicy, SqliteEventBus};
    use serde_json::Value;
    use std::time::Duration;
    use time::OffsetDateTime;
    use tower::ServiceExt;

    /// Backlog 27: /usage/requests already returns rows written at
    /// RequestReceived; now each row says which state it is in, and
    /// in-flight rows carry elapsed time measured at query time.
    #[tokio::test]
    async fn request_rows_report_state_and_in_flight_elapsed_time() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("usage.db");
        let bus = SqliteEventBus::open(
            &path,
            RetentionPolicy {
                max_age: None,
                max_rows: None,
                prune_every: Duration::from_secs(3600),
            },
        )
        .expect("open ledger");
        let t0 = OffsetDateTime::now_utc();
        let second = Duration::from_secs(1);

        // A request whose received row exists and never completed: in flight.
        bus.emit(&received_event(
            "live-1", "laptop", "prov-a", "claude-3", t0,
        ));
        // One that completed.
        bus.emit(&received_event(
            "done-1",
            "laptop",
            "prov-a",
            "claude-3",
            t0 + second,
        ));
        bus.emit(&completed_event(
            "done-1",
            "prov-a",
            "claude-3",
            t0 + 2 * second,
            "0.5",
        ));
        // One that failed.
        bus.emit(&received_event(
            "sad-1",
            "laptop",
            "prov-a",
            "claude-3",
            t0 + 3 * second,
        ));
        bus.emit(&failed_event("sad-1", Some("prov-a"), t0 + 4 * second));
        let closer = std::sync::Arc::new(bus);
        tokio::task::spawn_blocking(move || closer.close())
            .await
            .expect("close joined");

        let app = app_for(&path);
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/usage/requests")
                    .header("authorization", format!("Bearer {ADMIN_TOKEN}"))
                    .body(Body::empty())
                    .expect("request builds"),
            )
            .await
            .expect("oneshot");
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body: Value = serde_json::from_slice(&bytes).expect("body is JSON");

        let find = |id: &str| {
            body["rows"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["request_id"] == id)
                .unwrap_or_else(|| panic!("{id} missing from rows: {body}"))
                .clone()
        };
        let live = find("live-1");
        assert_eq!(live["state"], "in_flight", "row: {live}");
        let elapsed = live["elapsed_ms"].as_i64().expect("elapsed is present");
        assert!(
            elapsed >= 0,
            "elapsed time is measured at query time: {live}"
        );
        let done = find("done-1");
        assert_eq!(done["state"], "completed", "row: {done}");
        assert!(
            done["elapsed_ms"].is_null(),
            "settled rows carry latency_ms, not elapsed: {done}"
        );
        let sad = find("sad-1");
        assert_eq!(sad["state"], "failed", "row: {sad}");
        assert!(sad["elapsed_ms"].is_null(), "row: {sad}");
    }
}

#[cfg(test)]
mod reported_ingest {
    use super::tests::{ADMIN_TOKEN, app_for, seed};
    use axum::body::Body;
    use axum::http::{Request, StatusCode, header};
    use serde_json::{Value, json};
    use tower::ServiceExt;

    const ALL: &str = "/usage/requests?source=all&limit=1000";

    /// One reported call for `id`: from `reported-app` to `anthropic`,
    /// costing 0.0076 in all, received at `received` and done four seconds
    /// later.
    fn record_at(id: &str, received: time::OffsetDateTime) -> Value {
        let rfc3339 = time::format_description::well_known::Rfc3339;
        json!({
            "request_id": id,
            "provider": "anthropic",
            "model": "claude-sonnet-4-6",
            "caller": "reported-app",
            "streaming": true,
            "received_at": received.format(&rfc3339).expect("RFC 3339"),
            "completed_at": (received + time::Duration::seconds(4))
                .format(&rfc3339)
                .expect("RFC 3339"),
            "tokens": {
                "input_tokens": 1200,
                "output_tokens": 300,
                "cache_read_tokens": 1000,
            },
            "cost": {
                "input": "0.003",
                "output": "0.0045",
                "cache_read": "0.0001",
                "total": "0.0076",
            },
        })
    }

    /// A reported call from long before the ledger's rows: it lists after
    /// every row the proxy wrote.
    fn record(id: &str) -> Value {
        record_at(id, old())
    }

    fn old() -> time::OffsetDateTime {
        time::OffsetDateTime::parse(
            "2026-11-01T10:00:00Z",
            &time::format_description::well_known::Rfc3339,
        )
        .expect("a fixed instant")
    }

    /// A reported call from ten minutes ago, inside a default summary window.
    fn recent(id: &str) -> Value {
        record_at(
            id,
            time::OffsetDateTime::now_utc() - time::Duration::minutes(10),
        )
    }

    fn post_body(records: &[Value]) -> Vec<u8> {
        serde_json::to_vec(&json!({ "records": records })).expect("serializes")
    }

    fn admin_get(uri: &str) -> Request<Body> {
        Request::builder()
            .uri(uri)
            .header("authorization", format!("Bearer {ADMIN_TOKEN}"))
            .body(Body::empty())
            .expect("request builds")
    }

    async fn send(app: axum::Router, request: Request<Body>) -> (StatusCode, Value) {
        let response = app.oneshot(request).await.expect("oneshot");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let json = serde_json::from_slice(&bytes).expect("every answer is JSON");
        (status, json)
    }

    /// A post of `body` to `/usage/requests` with the admin token.
    fn post(content_type: Option<&str>, body: Vec<u8>) -> Request<Body> {
        let mut builder = Request::builder()
            .method("POST")
            .uri("/usage/requests")
            .header("authorization", format!("Bearer {ADMIN_TOKEN}"));
        if let Some(content_type) = content_type {
            builder = builder.header(header::CONTENT_TYPE, content_type);
        }
        builder.body(Body::from(body)).expect("request builds")
    }

    /// Posts `records` as JSON and returns the status and the answer.
    async fn post_json(app: axum::Router, records: &[Value]) -> (StatusCode, Value) {
        let request = post(Some("application/json"), post_body(records));
        send(app, request).await
    }

    async fn get(app: axum::Router, uri: &str) -> Value {
        let (status, body) = send(app, admin_get(uri)).await;
        assert_eq!(status, StatusCode::OK, "GET {uri}: {body}");
        body
    }

    /// The request ids a `/usage/requests` page lists, in its order.
    fn ids(page: &Value) -> Vec<String> {
        page["rows"]
            .as_array()
            .expect("rows")
            .iter()
            .map(|row| row["request_id"].as_str().expect("an id").to_owned())
            .collect()
    }

    /// The row a `/usage/requests` page lists for `id`.
    fn row<'a>(page: &'a Value, id: &str) -> &'a Value {
        page["rows"]
            .as_array()
            .expect("rows")
            .iter()
            .find(|row| row["request_id"] == id)
            .unwrap_or_else(|| panic!("{id} is not listed: {page}"))
    }

    #[tokio::test]
    async fn a_reported_call_is_stored_and_the_default_views_answer_as_they_did() {
        let ledger = seed().await;
        let app = app_for(&ledger.path);
        let requests_before = get(app.clone(), "/usage/requests?limit=1000").await;
        let summary_before = get(app.clone(), "/usage/summary?group_by=provider").await;
        let keys_before = get(app.clone(), "/usage/keys").await;
        let observed = ids(&requests_before);

        let request = post(
            Some("application/json; charset=utf-8"),
            post_body(&[record("rep-1"), record("rep-2")]),
        );
        let (status, body) = send(app.clone(), request).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            body,
            json!({ "results": [
                { "status": "stored", "request_id": "rep-1" },
                { "status": "stored", "request_id": "rep-2" },
            ] })
        );

        assert_eq!(
            get(app.clone(), "/usage/requests?limit=1000").await,
            requests_before,
            "the default listing is what it was"
        );
        assert_eq!(
            get(app.clone(), "/usage/summary?group_by=provider").await["groups"],
            summary_before["groups"],
            "and so is the default summary"
        );
        assert_eq!(
            get(app.clone(), "/usage/keys").await,
            keys_before,
            "/usage/keys lists keys only: a reported caller is a label"
        );
        assert_eq!(
            get(app.clone(), "/usage/keys?source=reported").await,
            keys_before,
            "and takes no source parameter"
        );

        let reported = get(app.clone(), "/usage/requests?source=reported").await;
        assert_eq!(ids(&reported), ["rep-2", "rep-1"]);
        for row in reported["rows"].as_array().expect("rows") {
            assert_eq!(row["source"], "reported");
            assert_eq!(row["route_kind"], "reported");
            assert_eq!(row["caller"], "reported-app");
            assert_eq!(
                row["body_hash"],
                Value::Null,
                "no digest: there was no body"
            );
            assert_eq!(row["tokens"]["input"], 1200);
            assert_eq!(row["cost"]["total"], "0.0076");
        }
        let mut every = observed;
        every.extend(["rep-2".to_owned(), "rep-1".to_owned()]);
        assert_eq!(
            ids(&get(app, ALL).await),
            every,
            "`all` lists both kinds, the proxy's own rows first as the newer"
        );
    }

    #[tokio::test]
    async fn the_summary_takes_a_source_and_a_replay_answers_duplicate() {
        let ledger = seed().await;
        let app = app_for(&ledger.path);
        let groups_before = get(app.clone(), "/usage/summary?group_by=provider").await;
        let (status, body) = post_json(app.clone(), &[recent("rep-1"), recent("rep-2")]).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            get(app.clone(), "/usage/summary?group_by=provider").await["groups"],
            groups_before["groups"],
            "the default summary is what it was, with the reported rows inside its window"
        );
        let rows_before = ids(&get(app.clone(), ALL).await);

        let groups = &get(
            app.clone(),
            "/usage/summary?source=reported&group_by=provider",
        )
        .await["groups"];
        assert_eq!(groups.as_array().expect("groups").len(), 1);
        assert_eq!(groups[0]["key"], "anthropic");
        assert_eq!(groups[0]["requests"], 2);
        assert_eq!(groups[0]["tokens"]["input"], 2400);
        assert_eq!(groups[0]["cost"]["total"], "0.0152");
        let every = get(app.clone(), "/usage/summary?source=all").await;
        assert_eq!(
            every["groups"].as_array().expect("groups").len(),
            groups_before["groups"].as_array().expect("groups").len() + 1,
            "`all` adds the reported provider's group to the rest"
        );

        let (status, replay) = post_json(app.clone(), &[recent("rep-1")]).await;
        assert_eq!(status, StatusCode::OK, "{replay}");
        assert_eq!(replay["results"][0]["status"], "duplicate");
        assert_eq!(replay["results"][0]["existing"]["source"], "reported");
        assert_eq!(replay["results"][0]["existing"]["tokens"]["input"], 1200);
        assert_eq!(
            ids(&get(app, ALL).await),
            rows_before,
            "a replay adds no row"
        );
    }

    /// The read-only router serves the queries and does not take the post:
    /// the main listener mounts it, and the ingest belongs to the admin
    /// listener alone.
    #[tokio::test]
    async fn the_read_only_router_serves_the_queries_and_refuses_the_post() {
        let ledger = seed().await;
        let app = llm_proxy_api::UsageApi::new(ledger.path.clone(), ADMIN_TOKEN).read_only_router();
        let rows_before = get(app.clone(), ALL).await;
        let (status, summary) = send(app.clone(), admin_get("/usage/summary")).await;
        assert_eq!(
            (status.as_u16(), summary["group_by"].as_str()),
            (200, Some("provider"))
        );

        let request = post(Some("application/json"), post_body(&[record("rep-1")]));
        let response = app.clone().oneshot(request).await.expect("oneshot");
        assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
        let refused = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        assert!(
            !refused.windows(5).any(|window| window == b"rep-1"),
            "the refusal carries nothing of the post"
        );
        assert_eq!(
            get(app, ALL).await,
            rows_before,
            "and nothing of the refused post is in the ledger"
        );
    }

    #[tokio::test]
    async fn a_source_that_is_not_one_of_the_three_is_refused() {
        let ledger = seed().await;
        let app = app_for(&ledger.path);
        for uri in [
            "/usage/requests?source=both",
            "/usage/summary?source=reported,observed",
        ] {
            let (status, body) = send(app.clone(), admin_get(uri)).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
            let message = body["error"]["message"].as_str().unwrap_or_default();
            assert!(message.contains("source"), "{message}");
        }
    }

    #[tokio::test]
    async fn two_posts_of_one_new_id_at_the_same_time_store_it_once() {
        let ledger = seed().await;
        let app = app_for(&ledger.path);
        let shared = [record("shared")];
        let (first, second) = tokio::join!(
            post_json(app.clone(), &shared),
            post_json(app.clone(), &shared),
        );
        assert_eq!((first.0, second.0), (StatusCode::OK, StatusCode::OK));
        let mut statuses = [
            first.1["results"][0]["status"].as_str().expect("a status"),
            second.1["results"][0]["status"].as_str().expect("a status"),
        ];
        statuses.sort_unstable();
        assert_eq!(statuses, ["duplicate", "stored"]);
        assert_eq!(
            ids(&get(app, "/usage/requests?source=reported").await),
            ["shared"]
        );
    }

    #[tokio::test]
    async fn an_id_the_proxy_already_wrote_is_a_conflict_and_the_row_stays_the_proxys() {
        let ledger = seed().await;
        let app = app_for(&ledger.path);
        let (status, body) = post_json(app.clone(), &[record("req-1")]).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["results"][0]["status"], "conflict");
        assert_eq!(body["results"][0]["existing"]["source"], "observed");
        assert_eq!(body["results"][0]["existing"]["provider"], "prov-a");
        let after = get(app, "/usage/requests?provider=prov-a").await;
        assert_eq!(row(&after, "req-1")["source"], "observed");
        assert_eq!(row(&after, "req-1")["tokens"]["input"], 100);
    }

    #[tokio::test]
    async fn one_bad_record_refuses_the_whole_post_and_nothing_is_stored() {
        let ledger = seed().await;
        let app = app_for(&ledger.path);
        let rows_before = ids(&get(app.clone(), ALL).await);
        let mut float_cost = record("bad");
        float_cost["cost"]["total"] = json!(0.0076);
        let mut short_total = record("bad");
        short_total["cost"]["total"] = json!("0.0075");
        // Long enough to overflow a 2 MiB stack if it reached the parser.
        let mut long_zero = record("bad");
        long_zero["cost"]["input"] = json!("0".repeat(200_000));
        let mut early = record("bad");
        early["completed_at"] = json!("2026-11-01T09:59:59Z");
        let mut over = record("bad");
        over["tokens"]["input_tokens"] = json!(2_147_483_648_i64);
        let full: Vec<Value> = (0..501)
            .map(|index| record(&format!("r-{index}")))
            .collect();
        let cases = [
            (
                vec![record("good"), float_cost],
                "records[1].cost.total: must be a non-negative decimal string",
            ),
            (
                vec![record("good"), short_total],
                "records[1].cost.total: must equal the sum of the cost's parts",
            ),
            (
                vec![record("good"), long_zero],
                "records[1].cost.input: must be a non-negative decimal string",
            ),
            (
                vec![record("good"), early],
                "records[1].completed_at: is before received_at",
            ),
            (
                vec![record("good"), over],
                "records[1].tokens.input_tokens: must be at most 2147483647",
            ),
            (full, "records: has more than 500 records"),
        ];
        for (records, expected) in cases {
            let (status, answer) = post_json(app.clone(), &records).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{answer}");
            assert_eq!(answer["error"]["type"], "invalid_request");
            let message = answer["error"]["message"].as_str().unwrap_or_default();
            assert!(message.contains(expected), "{message}");
        }
        assert_eq!(
            ids(&get(app.clone(), ALL).await),
            rows_before,
            "the good records in front of the bad ones were not stored either"
        );
        let (status, stored) = post_json(app, &[record("good")]).await;
        assert_eq!(
            (status, stored["results"][0]["status"].as_str()),
            (StatusCode::OK, Some("stored")),
            "the ledger still takes what is well formed"
        );
    }

    #[tokio::test]
    async fn a_post_that_is_not_json_or_too_big_is_refused_before_it_is_read() {
        let ledger = seed().await;
        let app = app_for(&ledger.path);
        let too_big = vec![b' '; llm_proxy_storage::MAX_REPORTED_BODY_BYTES + 1];
        let cases = [
            (
                Some("text/plain"),
                b"{}".to_vec(),
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "unsupported_media_type",
            ),
            (
                None,
                b"{}".to_vec(),
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "unsupported_media_type",
            ),
            (
                Some("application/json"),
                too_big,
                StatusCode::PAYLOAD_TOO_LARGE,
                "payload_too_large",
            ),
            (
                Some("application/json"),
                Vec::new(),
                StatusCode::BAD_REQUEST,
                "invalid_request",
            ),
        ];
        for (content_type, body, status, kind) in cases {
            let request = post(content_type, body);
            let (got, answer) = send(app.clone(), request).await;
            assert_eq!(got, status, "{answer}");
            assert_eq!(answer["error"]["type"], kind, "{answer}");
        }
        let empty = send(app, post(Some("application/json"), Vec::new()))
            .await
            .1;
        assert_eq!(empty["error"]["message"], "body: is not JSON");
    }
}

#[cfg(test)]
mod cooldowns_route {
    use super::tests::{ADMIN_TOKEN, app_for, seed};
    use axum::body::Body;
    use axum::http::{HeaderMap, Request, StatusCode, header};
    use llm_proxy_engine::{CooldownReason, CooldownStore, Cooldowns};
    use serde_json::Value;
    use std::sync::Arc;
    use std::time::Duration;
    use time::OffsetDateTime;
    use tower::ServiceExt;

    const SECOND: Duration = Duration::from_secs(1);

    fn app_for_cooldowns(path: &std::path::Path, store: Arc<CooldownStore>) -> axum::Router {
        llm_proxy_api::UsageApi::new(path.to_owned(), ADMIN_TOKEN)
            .with_cooldowns(store)
            .read_only_router()
    }

    async fn get(app: axum::Router, token: Option<&str>) -> (StatusCode, HeaderMap, Value) {
        let mut builder = Request::builder().uri("/usage/cooldowns");
        if let Some(token) = token {
            builder = builder.header("authorization", format!("Bearer {token}"));
        }
        let response = app
            .oneshot(builder.body(Body::empty()).expect("request builds"))
            .await
            .expect("oneshot");
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let json = serde_json::from_slice(&bytes).expect("body is JSON");
        (status, headers, json)
    }

    fn unix_millis(at: OffsetDateTime) -> i64 {
        at.unix_timestamp()
            .saturating_mul(1000)
            .saturating_add(i64::from(at.millisecond()))
    }

    /// Who rests, in order: provider, credential and the reason's spelling.
    fn listed(body: &Value) -> Vec<(String, Option<String>, Option<String>)> {
        body["resting"]
            .as_array()
            .expect("resting is an array")
            .iter()
            .map(|row| {
                (
                    row["provider"].as_str().expect("provider").to_owned(),
                    row["credential_id"].as_str().map(str::to_owned),
                    row["reason"].as_str().map(str::to_owned),
                )
            })
            .collect()
    }

    /// A row's `until_ms` and `remaining_ms`, after checking it carries the
    /// keys every row of this route carries.
    fn times(row: &Value) -> (i64, i64) {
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
            "{row}"
        );
        (
            row["until_ms"].as_i64().expect("until_ms"),
            row["remaining_ms"].as_i64().expect("remaining_ms"),
        )
    }

    /// A store resting `prov-a` for 30 seconds, one of `prov-b`'s keys for
    /// 10 and another for 1, all from the instant it hands back.
    async fn rested_store() -> (Arc<CooldownStore>, OffsetDateTime) {
        let store = Arc::new(CooldownStore::new());
        let written = OffsetDateTime::now_utc();
        store
            .cooldown_provider("prov-a", written + 30 * SECOND, CooldownReason::RateLimited)
            .await;
        store
            .cooldown_credential(
                "prov-b",
                "key-1",
                written + 10 * SECOND,
                CooldownReason::AuthRejected,
            )
            .await;
        store
            .cooldown_credential(
                "prov-b",
                "key-2",
                written + SECOND,
                CooldownReason::UpstreamError,
            )
            .await;
        (store, written)
    }

    /// `/usage/cooldowns` lists what the store rests with the reason and the
    /// moment it recovers, earliest first, behind the admin token.
    #[tokio::test]
    async fn cooldowns_list_what_is_resting_with_its_reason_and_recovery() {
        let ledger = seed().await;
        let (store, written) = rested_store().await;
        let app = app_for_cooldowns(&ledger.path, Arc::clone(&store));

        // No or wrong token: the same 401 as every other admin route, and
        // no token echoed.
        for token in [None, Some("wrong-token")] {
            let (status, _, body) = get(app.clone(), token).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
            assert_eq!(body["error"]["message"], "missing or invalid admin token");
            let text = body.to_string();
            assert!(!text.contains("wrong-token") && !text.contains(ADMIN_TOKEN));
        }

        let (status, headers, body) = get(app, Some(ADMIN_TOKEN)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            headers
                .get(header::CACHE_CONTROL)
                .and_then(|value| value.to_str().ok()),
            Some("no-store")
        );
        let mut top: Vec<&str> = body
            .as_object()
            .expect("an object")
            .keys()
            .map(String::as_str)
            .collect();
        top.sort_unstable();
        assert_eq!(top, ["now_ms", "resting"], "{body}");
        let now_ms = body["now_ms"].as_i64().expect("now_ms");
        assert!(
            now_ms >= unix_millis(written),
            "now_ms is read after the cooldowns were written: {now_ms}"
        );
        // prov-free served the ledger and never cooled: it is not listed.
        assert_eq!(
            listed(&body),
            [
                (
                    "prov-b".to_owned(),
                    Some("key-2".to_owned()),
                    Some("upstream_error".to_owned())
                ),
                (
                    "prov-b".to_owned(),
                    Some("key-1".to_owned()),
                    Some("auth_rejected".to_owned())
                ),
                ("prov-a".to_owned(), None, Some("rate_limited".to_owned())),
            ],
            "earliest recovery first; a provider's own cooldown has no credential: {body}"
        );
        let rows = body["resting"].as_array().expect("resting is an array");
        for (row, waits) in
            [&rows[0], &rows[1], &rows[2]]
                .into_iter()
                .zip([SECOND, 10 * SECOND, 30 * SECOND])
        {
            let (until_ms, remaining_ms) = times(row);
            assert_eq!(until_ms, unix_millis(written + waits), "{row}");
            assert_eq!(remaining_ms, until_ms - now_ms, "{row}");
            let length = i64::try_from(waits.as_millis()).expect("a count of milliseconds");
            assert!(
                remaining_ms > 0 && remaining_ms <= length,
                "inside (0, the cooldown's length): {row}"
            );
        }
    }

    /// A reset that has passed is no longer listed, and a store with nothing
    /// resting answers an empty list.
    #[tokio::test]
    async fn cooldowns_leave_out_a_reset_that_has_passed() {
        let ledger = seed().await;
        let (store, written) = rested_store().await;
        let brief = Arc::new(CooldownStore::new());
        brief
            .cooldown_provider("prov-c", written + SECOND, CooldownReason::RateLimited)
            .await;
        let app = app_for_cooldowns(&ledger.path, Arc::clone(&store));
        tokio::time::sleep(Duration::from_millis(1300)).await;

        let (status, _, later) = get(app, Some(ADMIN_TOKEN)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            listed(&later),
            [
                (
                    "prov-b".to_owned(),
                    Some("key-1".to_owned()),
                    Some("auth_rejected".to_owned())
                ),
                ("prov-a".to_owned(), None, Some("rate_limited".to_owned())),
            ],
            "a reset that has passed is no longer listed: {later}"
        );
        let (status, _, empty) =
            get(app_for_cooldowns(&ledger.path, brief), Some(ADMIN_TOKEN)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            listed(&empty),
            Vec::new(),
            "nothing rests once every reset has passed: {empty}"
        );
    }

    /// Without a cooldown store attached there is no `/usage/cooldowns`
    /// route: the surface keeps its exact shape unless a store was wired.
    #[tokio::test]
    async fn without_a_cooldown_store_attached_the_route_does_not_exist() {
        let ledger = seed().await;
        let app = app_for(&ledger.path);
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/usage/cooldowns")
                    .header("authorization", format!("Bearer {ADMIN_TOKEN}"))
                    .body(Body::empty())
                    .expect("request builds"),
            )
            .await
            .expect("oneshot");
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
}
