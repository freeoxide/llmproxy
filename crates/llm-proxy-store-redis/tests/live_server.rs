//! Plan 09 step 1's done-when against a **real** Redis server: two
//! instances sharing the store enforce one budget between them, windows
//! and cooldowns are shared, and usage events land in the stream.
//!
//! These tests need a live Redis and are `#[ignore]`d. Run them with:
//!
//! ```text
//! LLM_PROXY_TEST_REDIS=redis://localhost:6399 \
//!     cargo test -p llm-proxy-store-redis --test live_server -- --ignored
//! ```
//!
//! The default test run uses the in-repo minimal RESP server
//! (`tests/support/`); these live tests are the same properties checked
//! against the real thing, so wire-level divergences surface here.

#![cfg(test)]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use llm_proxy_core::{
    KeyBudgetConfig, KeyWindowLimits, ModelPricing, UnestimatableCostPolicy, WindowMetric,
};
use llm_proxy_engine::{
    Admission, AdmissionBackend, AdmissionClaim, AdmissionOutcome, CooldownReason, Cooldowns,
    EngineError, KeyPolicy, LeaseId, LimitWindow, Settlement, WindowDemand, WindowRule,
};
use llm_proxy_protocol::core::ModelRef;
use llm_proxy_storage::{EventBus, ProxyEvent, RequestReceived};
use llm_proxy_store_redis::{
    RedisAdmissionBackend, RedisCooldowns, RedisEventBus, RedisStore, replica_admission,
};
use time::OffsetDateTime;

fn live_url() -> Option<String> {
    std::env::var("LLM_PROXY_TEST_REDIS").ok()
}

/// A unique caller per run so repeated runs never inherit counters.
fn fresh_caller(prefix: &str) -> String {
    format!(
        "{prefix}-{}",
        OffsetDateTime::now_utc().unix_timestamp_nanos() % 1_000_000_000_000
    )
}

fn claim<'a>(caller: &'a str) -> AdmissionClaim<'a> {
    AdmissionClaim {
        caller,
        provider: "p",
        member: "p",
        model: "m",
        requested_model: "m",
        body_hash: "h",
        estimated_input_tokens: 500,
        max_output_tokens: Some(500),
    }
}

fn pricing() -> HashMap<(String, String), ModelPricing> {
    let price = ModelPricing {
        input: "0.001".parse().expect("decimal"),
        output: "0.001".parse().expect("decimal"),
        ..ModelPricing::default()
    };
    HashMap::from([(("p".to_owned(), "m".to_owned()), price)])
}

fn budgeted_keys(caller: &str, usd: &str) -> HashMap<String, KeyPolicy> {
    HashMap::from([(
        caller.to_owned(),
        KeyPolicy {
            budget: Some(KeyBudgetConfig {
                usd_per_day: usd.parse().expect("decimal"),
                unestimatable: UnestimatableCostPolicy::Reject,
                assumed_max_output_tokens: 100,
            }),
            ..KeyPolicy::default()
        },
    )])
}

async fn store() -> RedisStore {
    let url = live_url().expect("LLM_PROXY_TEST_REDIS must be set");
    RedisStore::connect(&url, "livesrv").await.expect("connect")
}

/// The done-when of plan 09 step 1, against the real server: two
/// replica admissions over one store enforce one budget between them —
/// concurrently — and a refund on one replica releases budget for the
/// other once the fire-and-forget settlement lands.
#[tokio::test]
#[ignore = "needs a live Redis; set LLM_PROXY_TEST_REDIS"]
async fn two_instances_sharing_a_real_redis_enforce_one_budget_between_them() {
    let store = store().await;
    let caller = fresh_caller("budget");
    let keys = budgeted_keys(&caller, "2.5");
    let replica_a = Arc::new(replica_admission(
        keys.clone(),
        pricing(),
        HashMap::new(),
        store.clone(),
    ));
    let replica_b = Arc::new(replica_admission(keys, pricing(), HashMap::new(), store));

    let mut handles = Vec::new();
    for index in 0..5 {
        let admission = if index % 2 == 0 {
            Arc::clone(&replica_a)
        } else {
            Arc::clone(&replica_b)
        };
        let caller = caller.clone();
        handles.push(tokio::spawn(async move {
            admission.reserve(&claim(&caller)).await.ok()
        }));
    }
    let mut tickets = Vec::new();
    for handle in handles {
        if let Some(ticket) = handle.await.expect("task") {
            tickets.push(ticket);
        }
    }
    assert_eq!(
        tickets.len(),
        2,
        "the real server bounds both replicas to the one budget"
    );

    replica_a.settle(
        &tickets.remove(0),
        &AdmissionOutcome {
            succeeded: false,
            usage: None,
            cost: None,
        },
    );
    let released = async {
        loop {
            if replica_b.reserve(&claim(&caller)).await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), released)
        .await
        .expect("a refund on one replica releases budget on the other (real server)");
}

#[tokio::test]
#[ignore = "needs a live Redis; set LLM_PROXY_TEST_REDIS"]
async fn rate_windows_and_cooldowns_are_shared_through_the_real_server() {
    let store = store().await;
    let caller = fresh_caller("win");
    let keys = HashMap::from([(
        caller.clone(),
        KeyPolicy {
            limits: KeyWindowLimits {
                rpm: Some(2),
                tpm: None,
                rpd: None,
            },
            ..KeyPolicy::default()
        },
    )]);
    let replica_a = replica_admission(keys.clone(), pricing(), HashMap::new(), store.clone());
    let replica_b = replica_admission(keys, pricing(), HashMap::new(), store.clone());

    replica_a
        .reserve(&claim(&caller))
        .await
        .expect("1/2 rpm on replica a");
    replica_b
        .reserve(&claim(&caller))
        .await
        .expect("2/2 rpm across both");
    match replica_a.reserve(&claim(&caller)).await {
        Err(EngineError::RateLimited {
            message,
            retry_after,
        }) => {
            assert!(message.contains("rpm"), "got {message}");
            let wait = retry_after.expect("window reset advised");
            assert!(wait.as_secs() >= 1 && wait.as_secs() <= 60, "got {wait:?}");
        }
        other => panic!("the shared window must refuse the third, got {other:?}"),
    }

    // Cooldowns cross replicas through the real server.
    let a = RedisCooldowns::new(store.clone());
    let b = RedisCooldowns::new(store);
    let now = OffsetDateTime::now_utc();
    let member = fresh_caller("member");
    a.cooldown_provider(
        &member,
        now + Duration::from_secs(30),
        CooldownReason::RateLimited,
    )
    .await;
    assert!(
        !b.provider_available(&member, now).await,
        "the other replica sees the cooldown"
    );
    a.cooldown_credential(
        &member,
        "key-0",
        now + Duration::from_secs(10),
        CooldownReason::AuthRejected,
    )
    .await;
    assert_eq!(
        b.cooling_credentials(&member, now).await,
        vec!["key-0".to_owned()],
        "credential cooldowns cross replicas too"
    );
}

#[tokio::test]
#[ignore = "needs a live Redis; set LLM_PROXY_TEST_REDIS"]
async fn usage_events_reach_the_real_stream() {
    let store = store().await;
    let mut conn = conn_of().await;
    let before: i64 = {
        use redis::AsyncCommands;
        conn.xlen("livesrv:usage:check").await.unwrap_or(0)
    };
    let bus = Arc::new(RedisEventBus::new(store, "livesrv:usage:check"));
    let request_id = fresh_caller("req");
    bus.emit(&ProxyEvent::RequestReceived(RequestReceived {
        request_id: request_id.clone(),
        timestamp: OffsetDateTime::now_utc(),
        caller: "key".to_owned(),
        provider: "p".to_owned(),
        route_kind: "messages".to_owned(),
        client_protocol: "anthropic".to_owned(),
        model: ModelRef {
            requested: "m".to_owned(),
            upstream: None,
        },
        streaming: false,
        body_hash: "abc".to_owned(),
        session_id: None,
    }));
    let closer = Arc::clone(&bus);
    tokio::task::spawn_blocking(move || closer.close())
        .await
        .expect("close");
    let after: i64 = {
        use redis::AsyncCommands;
        conn.xlen("livesrv:usage:check").await.expect("XLEN")
    };
    assert_eq!(
        after,
        before + 1,
        "close returned only after the event landed in the real stream"
    );
}

/// R8 on the real server: close returns only after every queued
/// event is in the stream, a second close is harmless, and a
/// configured MAXLEN trims the stream (approximately, as Redis
/// trims with the marker the store sends).
#[tokio::test]
#[ignore = "needs a live Redis; set LLM_PROXY_TEST_REDIS"]
async fn event_bus_close_flushes_and_maxlen_trims_on_the_real_server() {
    use redis::AsyncCommands;
    let store = store().await;
    let mut conn = conn_of().await;
    let event = |request_id: String| {
        ProxyEvent::RequestReceived(RequestReceived {
            request_id,
            timestamp: OffsetDateTime::now_utc(),
            caller: "key".to_owned(),
            provider: "p".to_owned(),
            route_kind: "messages".to_owned(),
            client_protocol: "anthropic".to_owned(),
            model: ModelRef {
                requested: "m".to_owned(),
                upstream: None,
            },
            streaming: false,
            body_hash: "abc".to_owned(),
            session_id: None,
        })
    };

    let stream = format!("livesrv:usage:{}", fresh_caller("flush"));
    let bus = Arc::new(RedisEventBus::new(store.clone(), &stream));
    for i in 0..10 {
        bus.emit(&event(format!("flush-{i}")));
    }
    let closer = Arc::clone(&bus);
    tokio::task::spawn_blocking(move || closer.close())
        .await
        .expect("close");
    let len: i64 = conn.xlen(&stream).await.expect("XLEN");
    assert_eq!(len, 10, "close flushed every queued event");
    assert_eq!(bus.dropped_events(), 0);
    let closer = Arc::clone(&bus);
    tokio::task::spawn_blocking(move || closer.close())
        .await
        .expect("a second close is harmless");
    let len: i64 = conn.xlen(&stream).await.expect("XLEN");
    assert_eq!(len, 10);

    let trimmed = format!("livesrv:usage:{}", fresh_caller("trim"));
    let capped = Arc::new(RedisEventBus::with_capacity_and_maxlen(
        store, &trimmed, 64, 5,
    ));
    for i in 0..30 {
        capped.emit(&event(format!("trim-{i}")));
    }
    let closer = Arc::clone(&capped);
    tokio::task::spawn_blocking(move || closer.close())
        .await
        .expect("close");
    let len: i64 = conn.xlen(&trimmed).await.expect("XLEN");
    assert!(
        len < 30,
        "MAXLEN trimmed the real stream below the 30 appended, got {len}"
    );
    assert_eq!(capped.dropped_events(), 0);
}
async fn conn_of() -> redis::aio::ConnectionManager {
    let url = live_url().expect("LLM_PROXY_TEST_REDIS must be set");
    let client = redis::Client::open(url).expect("client");
    client.get_connection_manager().await.expect("conn")
}

/// Fix 09-3 against the real server: the Lua set-if-greater script keeps
/// concurrent cooldown writes monotonic — sixteen writers over two
/// replicas in shuffled order leave the longest reset stored, and the
/// real server's own script engine (not the in-repo stand-in) is what
/// made it so.
#[tokio::test]
#[ignore = "needs a live Redis; set LLM_PROXY_TEST_REDIS"]
async fn live_cooldown_script_is_monotonic() {
    let store_a = store().await;
    let store_b = store().await;
    let a = Arc::new(RedisCooldowns::new(store_a));
    let b = Arc::new(RedisCooldowns::new(store_b));

    let member = fresh_caller("cdmono");
    let now = OffsetDateTime::now_utc();
    let untils: Vec<OffsetDateTime> = (1..=16_u64)
        .map(|offset| now + Duration::from_secs(offset))
        .collect();
    let longest = *untils.iter().max().expect("sixteen resets");

    let order = [3, 11, 7, 0, 14, 5, 9, 2, 15, 6, 12, 1, 8, 13, 4, 10];
    let mut handles = Vec::new();
    for (slot, index) in order.iter().enumerate() {
        let cooldowns = if slot % 2 == 0 {
            Arc::clone(&a)
        } else {
            Arc::clone(&b)
        };
        let member = member.clone();
        let until = untils[*index];
        handles.push(tokio::spawn(async move {
            cooldowns
                .cooldown_provider(&member, until, CooldownReason::RateLimited)
                .await;
        }));
    }
    for handle in handles {
        handle.await.expect("writer task");
    }

    let key = format!("livesrv:cd:p:{member}");
    let stored: Option<String> = {
        use redis::AsyncCommands;
        let mut conn = conn_of().await;
        conn.get(&key).await.expect("read the cooldown key")
    };
    let stored_ms: i64 = stored
        .expect("the longest cooldown is stored")
        .parse()
        .expect("the stored reset is unix ms");
    assert_eq!(
        Some(stored_ms),
        i64::try_from(longest.unix_timestamp_nanos().div_euclid(1_000_000)).ok(),
        "the real script stored the longest of the sixteen resets"
    );
    assert!(
        !b.provider_available(&member, now + Duration::from_secs(8))
            .await,
        "the other replica still sees the provider cooling"
    );
}

/// The budget-window script against the real server's script engine: a
/// tokens window is taken by one replica in one script and refused to
/// the other, with the refusal naming the live hold. This is the
/// syntax check for the Lua the in-repo test server only runs natively.
#[tokio::test]
#[ignore = "needs a live Redis; set LLM_PROXY_TEST_REDIS"]
async fn a_budget_window_script_is_valid_on_the_real_server() {
    let store = store().await;
    let caller = fresh_caller("winlua");
    let keys = HashMap::from([(
        caller.clone(),
        KeyPolicy {
            windows: vec![WindowRule::new(
                LimitWindow::Week,
                WindowMetric::Tokens,
                1_000,
                Vec::new(),
            )],
            ..KeyPolicy::default()
        },
    )]);
    let replica_a = replica_admission(keys.clone(), pricing(), HashMap::new(), store.clone());
    let replica_b = replica_admission(keys, pricing(), HashMap::new(), store);

    replica_a
        .reserve(&claim(&caller))
        .await
        .expect("the first claim takes the week's 1,000 tokens on the real server");
    match replica_b.reserve(&claim(&caller)).await {
        Err(EngineError::RateLimited { message, .. }) => {
            assert!(
                message.contains("tokens limit 1000 per week")
                    && message.contains("(held 1000, this request 1000)"),
                "the real script refused against the live hold: {message}"
            );
        }
        other => panic!("the second claim must refuse on the shared window, got {other:?}"),
    }
}

/// R1 against the real server: lease A holds a full tokens window and
/// most of a cost window, and its settlement charges more than it held.
/// Admissions racing that settlement must never be granted against
/// exposure that already exceeds the caps — the settle-vs-admit race
/// the one-script settlement closes.
#[tokio::test]
#[ignore = "needs a live Redis; set LLM_PROXY_TEST_REDIS"]
async fn admissions_racing_a_settlement_on_the_real_server_never_exceed_the_caps() {
    let store = store().await;
    let caller = fresh_caller("settlerace");
    let keys = HashMap::from([(
        caller.clone(),
        KeyPolicy {
            windows: vec![
                WindowRule::new(LimitWindow::Week, WindowMetric::Tokens, 1_000, Vec::new()),
                WindowRule::new(LimitWindow::Week, WindowMetric::Cost, 2_500_000, Vec::new()),
            ],
            ..KeyPolicy::default()
        },
    )]);
    let admission = Arc::new(replica_admission(
        keys,
        pricing(),
        HashMap::new(),
        store.clone(),
    ));
    let held = admission
        .reserve(&claim(&caller))
        .await
        .expect("A holds the tokens window and 1 USD of cost on the real server");
    let lease = held
        .lease
        .clone()
        .expect("the redis backend issues a lease");
    let backend = RedisAdmissionBackend::new(store);
    let now = OffsetDateTime::now_utc();

    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let settle_task = {
        let backend = backend.clone();
        let lease = lease.clone();
        let barrier = Arc::clone(&barrier);
        tokio::spawn(async move {
            barrier.wait().await;
            backend
                .settle_async(
                    &lease,
                    &Settlement {
                        now,
                        succeeded: true,
                        usage_tokens: Some(1_000),
                        charged_usd: Some(1_600_000),
                    },
                )
                .await
                .expect("settle A on the real server");
        })
    };
    let racing = {
        let admission = Arc::clone(&admission);
        let caller = caller.clone();
        let barrier = Arc::clone(&barrier);
        tokio::spawn(async move {
            barrier.wait().await;
            let mut admitted = false;
            let mut attempts = 0;
            while attempts < 200 && !admitted {
                admitted = admission.reserve(&claim(&caller)).await.is_ok();
                attempts += 1;
            }
            admitted
        })
    };
    settle_task.await.expect("settle task");
    let admitted_during_settle = racing.await.expect("racing task");
    assert!(
        !admitted_during_settle,
        "no admission granted against exposure already over the caps on the real server"
    );
}

/// R3 against the real server: a settlement racing a rekey of the same
/// lease never resurrects it, and the slots end released exactly once
/// however the two interleave.
#[tokio::test]
#[ignore = "needs a live Redis; set LLM_PROXY_TEST_REDIS"]
async fn a_settle_racing_a_rekey_on_the_real_server_never_resurrects_the_lease() {
    let store = store().await;
    let caller = fresh_caller("rekeyrace");
    let caps: HashMap<String, (Option<u32>, HashMap<String, u32>)> = HashMap::from([(
        "p".to_owned(),
        (Some(2), HashMap::from([("m".to_owned(), 2)])),
    )]);
    let backend = Arc::new(RedisAdmissionBackend::new(store.clone()));
    let admission = Arc::new(llm_proxy_engine::PolicyAdmission::over_backend(
        HashMap::from([(caller.clone(), KeyPolicy::default())]),
        pricing(),
        caps,
        Arc::clone(&backend) as Arc<dyn llm_proxy_engine::AdmissionBackend>,
    ));
    let mut raw = conn_of().await;

    for iteration in 0..10 {
        let ticket = admission
            .reserve(&claim(&caller))
            .await
            .expect("the lease to race over");
        let lease = ticket
            .lease
            .clone()
            .expect("the redis backend issues a lease");
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let settle_task = {
            let backend = Arc::clone(&backend);
            let lease = lease.clone();
            let barrier = Arc::clone(&barrier);
            tokio::spawn(async move {
                barrier.wait().await;
                backend
                    .settle_async(
                        &lease,
                        &Settlement {
                            now: OffsetDateTime::now_utc(),
                            succeeded: false,
                            usage_tokens: None,
                            charged_usd: None,
                        },
                    )
                    .await
                    .expect("settle wins or loses cleanly");
            })
        };
        let rekey_task = {
            let backend = Arc::clone(&backend);
            let lease = lease.clone();
            let barrier = Arc::clone(&barrier);
            tokio::spawn(async move {
                barrier.wait().await;
                backend
                    .rekey(&lease, "b", "m", Some(2), Some(2), None, None)
                    .await
            })
        };
        settle_task.await.expect("settle task");
        let _rekey_outcome = rekey_task.await.expect("rekey task");

        let lease_key = format!("livesrv:lease:{}", lease.as_str());
        let surviving: Option<String> = {
            use redis::AsyncCommands;
            raw.get(&lease_key).await.expect("read the lease key")
        };
        assert_eq!(
            surviving, None,
            "iteration {iteration}: no lease key survives on the real server"
        );
        for slot in [
            "livesrv:ad:infl:m:p",
            "livesrv:ad:infl:mm:p:m",
            "livesrv:ad:infl:m:b",
            "livesrv:ad:infl:mm:b:m",
        ] {
            let value: Option<String> = {
                use redis::AsyncCommands;
                raw.get(slot).await.expect("read the slot")
            };
            assert!(
                value.is_none() || value.as_deref() == Some("0"),
                "iteration {iteration}: slot {slot} ends released, got {value:?}"
            );
        }
    }
}

async fn raw_get(raw: &mut redis::aio::ConnectionManager, key: &str) -> Option<String> {
    use redis::AsyncCommands;
    raw.get(key).await.expect("read key")
}

async fn assert_slot_held(raw: &mut redis::aio::ConnectionManager, key: &str) {
    assert_eq!(
        raw_get(raw, key).await.as_deref(),
        Some("1"),
        "slot {key} is held"
    );
}

async fn assert_slot_released(raw: &mut redis::aio::ConnectionManager, key: &str) {
    let value = raw_get(raw, key).await;
    assert!(
        value.is_none() || value.as_deref() == Some("0"),
        "slot {key} ended released, got {value:?}"
    );
}

fn priced(member: &str, model: &str) -> HashMap<(String, String), ModelPricing> {
    HashMap::from([(
        (member.to_owned(), model.to_owned()),
        ModelPricing {
            input: "0.001".parse().expect("decimal"),
            output: "0.001".parse().expect("decimal"),
            ..ModelPricing::default()
        },
    )])
}
/// R9 live: a successful rekey moves the in-flight slots — the old
/// member/model slots end released, the new ones are held, the
/// record names the new pair, and settling the rekeyed lease
/// releases the new slots (never the old ones twice).
#[tokio::test]
#[ignore = "needs a live Redis; set LLM_PROXY_TEST_REDIS"]
async fn rekey_moves_the_slots_on_the_real_server() {
    let store = store().await;
    let caller = fresh_caller("rekeymove");
    let member_a = fresh_caller("mova");
    let model_a = fresh_caller("modya");
    let member_b = fresh_caller("movb");
    let model_b = fresh_caller("modyb");
    let pricing_map = priced(&member_a, &model_a);
    let caps: HashMap<String, (Option<u32>, HashMap<String, u32>)> = HashMap::from([
        (
            member_a.clone(),
            (Some(1), HashMap::from([(model_a.clone(), 1)])),
        ),
        (
            member_b.clone(),
            (Some(1), HashMap::from([(model_b.clone(), 1)])),
        ),
    ]);
    let backend = Arc::new(RedisAdmissionBackend::new(store.clone()));
    let admission = llm_proxy_engine::PolicyAdmission::over_backend(
        HashMap::from([(caller.clone(), KeyPolicy::default())]),
        pricing_map,
        caps,
        Arc::clone(&backend) as Arc<dyn llm_proxy_engine::AdmissionBackend>,
    );
    let claim_a = AdmissionClaim {
        caller: &caller,
        provider: &member_a,
        member: &member_a,
        model: &model_a,
        requested_model: &model_a,
        body_hash: "h",
        estimated_input_tokens: 500,
        max_output_tokens: Some(500),
    };
    let mut raw = conn_of().await;
    let slot = |member: &str, model: Option<&str>| match model {
        Some(model) => format!("livesrv:ad:infl:mm:{member}:{model}"),
        None => format!("livesrv:ad:infl:m:{member}"),
    };

    let ticket = admission
        .reserve(&claim_a)
        .await
        .expect("the lease to rekey on the real server");
    let lease = ticket.lease.clone().expect("a lease");
    assert_slot_held(&mut raw, &slot(&member_a, None)).await;
    assert_slot_held(&mut raw, &slot(&member_a, Some(&model_a))).await;

    backend
        .rekey(&lease, &member_b, &model_b, Some(1), Some(1), None, None)
        .await
        .expect("the rekey lands on the real server");

    assert_slot_released(&mut raw, &slot(&member_a, None)).await;
    assert_slot_released(&mut raw, &slot(&member_a, Some(&model_a))).await;
    assert_slot_held(&mut raw, &slot(&member_b, None)).await;
    assert_slot_held(&mut raw, &slot(&member_b, Some(&model_b))).await;
    let record = raw_get(&mut raw, &format!("livesrv:lease:{}", lease.as_str()))
        .await
        .expect("the lease record stands");
    assert!(
        record.contains(&format!("\"member\":\"{member_b}\""))
            && record.contains(&format!("\"model\":\"{model_b}\"")),
        "the record names the new pair: {record}"
    );

    backend
        .settle_async(
            &lease,
            &Settlement {
                now: OffsetDateTime::now_utc(),
                succeeded: true,
                usage_tokens: None,
                charged_usd: None,
            },
        )
        .await
        .expect("settle the rekeyed lease");
    assert_slot_released(&mut raw, &slot(&member_b, None)).await;
    assert_slot_released(&mut raw, &slot(&member_b, Some(&model_b))).await;
}

/// R9 live: a Redis error mid-admission rolls back through the one
/// undo log on the real server. The model slot key is seeded with a
/// hash, so its increment fails WRONGTYPE after the member slot and
/// the window counters were already taken; every one of those
/// counters must end at zero and the lease must be gone. Unique
/// member and model names keep the seeded key out of other tests.
#[tokio::test]
#[ignore = "needs a live Redis; set LLM_PROXY_TEST_REDIS"]
async fn an_error_mid_admission_rolls_back_every_counter_on_the_real_server() {
    use redis::AsyncCommands;
    let store = store().await;
    let caller = fresh_caller("rollback");
    let member = fresh_caller("rbm");
    let model = fresh_caller("rbx");
    let keys = HashMap::from([(
        caller.clone(),
        KeyPolicy {
            windows: vec![
                WindowRule::new(
                    LimitWindow::Week,
                    WindowMetric::Tokens,
                    1_000_000,
                    Vec::new(),
                ),
                WindowRule::new(
                    LimitWindow::Week,
                    WindowMetric::Cost,
                    100_000_000,
                    Vec::new(),
                ),
            ],
            limits: KeyWindowLimits {
                rpm: Some(100),
                tpm: Some(1_000_000),
                rpd: None,
            },
            budget: Some(KeyBudgetConfig {
                usd_per_day: "10".parse().expect("decimal"),
                unestimatable: UnestimatableCostPolicy::Reject,
                assumed_max_output_tokens: 100,
            }),
            ..KeyPolicy::default()
        },
    )]);
    let pricing_map = HashMap::from([(
        (member.clone(), model.clone()),
        ModelPricing {
            input: "0.001".parse().expect("decimal"),
            output: "0.001".parse().expect("decimal"),
            ..ModelPricing::default()
        },
    )]);
    let caps: HashMap<String, (Option<u32>, HashMap<String, u32>)> = HashMap::from([(
        member.clone(),
        (Some(1), HashMap::from([(model.clone(), 1)])),
    )]);
    let admission = replica_admission(keys, pricing_map, caps, store);
    let claim_rb = AdmissionClaim {
        caller: &caller,
        provider: &member,
        member: &member,
        model: &model,
        requested_model: &model,
        body_hash: "h",
        estimated_input_tokens: 500,
        max_output_tokens: Some(500),
    };
    let mut raw = conn_of().await;
    let model_slot = format!("livesrv:ad:infl:mm:{member}:{model}");
    let _: () = raw.hset(&model_slot, "seed", "1").await.expect("seed HSET");

    let error = admission
        .reserve(&claim_rb)
        .await
        .expect_err("the wrong-type model slot fails the admission");
    let _: i64 = raw.del(&model_slot).await.expect("remove the seed");
    assert!(
        matches!(error, EngineError::Internal(_)),
        "a Redis failure surfaces as Internal, got {error:?}"
    );

    let member_slot: Option<String> = raw
        .get(format!("livesrv:ad:infl:m:{member}"))
        .await
        .expect("read the member slot");
    assert!(
        member_slot.is_none() || member_slot.as_deref() == Some("0"),
        "the member slot taken before the failure was rolled back, got {member_slot:?}"
    );
    let mut seen = 0_usize;
    for pattern in [
        format!("livesrv:ad:rq:*:{caller}:*"),
        format!("livesrv:ad:win:{caller}:*"),
        format!("livesrv:ad:tok:{caller}:*"),
        format!("livesrv:ad:resv:{caller}:*"),
    ] {
        let counter_keys: Vec<String> = raw.keys(&pattern).await.expect("scan counters");
        for key in counter_keys {
            seen += 1;
            let value: Option<String> = raw.get(&key).await.expect("read counter");
            assert!(
                value.is_none() || value.as_deref() == Some("0"),
                "counter {key} was rolled back, got {value:?}"
            );
        }
    }
    assert!(
        seen > 0,
        "the admission had moved counters before it failed"
    );
}

/// R9 live: the conditional expired-cooldown delete on the real
/// server — an expired record is available and deleted by the read;
/// a fresh record read repeatedly stands (and a non-numeric stored
/// reset is overwritten by the next write, never an error). The
/// interleave itself — a fresh write landing between the reader's
/// GET and its conditional delete — is pinned deterministically by
/// the mirror test of the same invariant.
#[tokio::test]
#[ignore = "needs a live Redis; set LLM_PROXY_TEST_REDIS"]
async fn expired_cooldowns_delete_conditionally_on_the_real_server() {
    use redis::AsyncCommands;
    let store = store().await;
    let cooldowns = RedisCooldowns::new(store);
    let now = OffsetDateTime::now_utc();
    let mut raw = conn_of().await;

    let member = fresh_caller("cdcond");
    cooldowns
        .cooldown_provider(
            &member,
            now - Duration::from_secs(10),
            CooldownReason::RateLimited,
        )
        .await;
    assert!(
        cooldowns.provider_available(&member, now).await,
        "an expired reset reads as available"
    );
    let gone: Option<String> = raw
        .get(format!("livesrv:cd:p:{member}"))
        .await
        .expect("read the expired key");
    assert_eq!(gone, None, "the expired record was deleted by the read");

    cooldowns
        .cooldown_provider(
            &member,
            now + Duration::from_secs(60),
            CooldownReason::RateLimited,
        )
        .await;
    for _ in 0..3 {
        assert!(
            !cooldowns.provider_available(&member, now).await,
            "a fresh reset reads as cooling"
        );
    }
    let standing: Option<String> = raw
        .get(format!("livesrv:cd:p:{member}"))
        .await
        .expect("read the fresh key");
    assert!(standing.is_some(), "the fresh record was not deleted");

    let legacy = fresh_caller("cdlegacy");
    let _: () = raw
        .set(format!("livesrv:cd:p:{legacy}"), "not-a-number")
        .await
        .expect("seed a non-numeric reset");
    cooldowns
        .cooldown_provider(
            &legacy,
            now + Duration::from_secs(60),
            CooldownReason::RateLimited,
        )
        .await;
    assert!(
        !cooldowns.provider_available(&legacy, now).await,
        "the write landed over the non-numeric stored value on the real server"
    );
    let stored: Option<String> = raw
        .get(format!("livesrv:cd:p:{legacy}"))
        .await
        .expect("read the rewritten key");
    assert!(
        stored
            .as_ref()
            .is_some_and(|value| value.parse::<i64>().is_ok()),
        "the stored reset is numeric again, got {stored:?}"
    );
}
fn rw_live_demand(metric: WindowMetric, max: u64, reserved: u64) -> WindowDemand {
    WindowDemand {
        window: LimitWindow::Week,
        scope: Arc::from(""),
        metric,
        max,
        reserved,
    }
}

async fn live_counter_key(
    raw: &mut redis::aio::ConnectionManager,
    prefix: &str,
    caller: &str,
    suffix: &str,
) -> Option<String> {
    use redis::AsyncCommands;
    let keys: Vec<String> = raw
        .keys(format!("{prefix}:ad:win:{caller}:*"))
        .await
        .expect("scan window counters");
    for key in keys {
        if key.ends_with(suffix) {
            return Some(key);
        }
    }
    None
}

async fn live_counter_value(
    raw: &mut redis::aio::ConnectionManager,
    prefix: &str,
    caller: &str,
    suffix: &str,
) -> Option<String> {
    use redis::AsyncCommands;
    let key = live_counter_key(raw, prefix, caller, suffix).await?;
    raw.get(&key).await.expect("read window counter")
}

async fn live_rw_settle_failed(backend: &RedisAdmissionBackend, lease: &LeaseId) {
    backend
        .settle_async(
            lease,
            &Settlement {
                now: OffsetDateTime::now_utc(),
                succeeded: false,
                usage_tokens: None,
                charged_usd: None,
            },
        )
        .await
        .expect("settle");
}

fn live_rw_keys(caller: &str) -> HashMap<String, KeyPolicy> {
    HashMap::from([(
        caller.to_owned(),
        KeyPolicy {
            windows: vec![
                WindowRule::new(LimitWindow::Week, WindowMetric::Tokens, 100_000, Vec::new()),
                WindowRule::new(LimitWindow::Week, WindowMetric::Cost, 2_500_000, Vec::new()),
            ],
            ..KeyPolicy::default()
        },
    )])
}

/// Follow-up R Step 1 live, shared by both servers: growth within the
/// caps moves the tokens and cost holds, and settlement releases the
/// new amounts.
async fn live_rekey_windows_growth(store: RedisStore, url: &str, prefix: &str) {
    let caller = fresh_caller("rwlive");
    let admission = replica_admission(
        live_rw_keys(&caller),
        pricing(),
        HashMap::new(),
        store.clone(),
    );
    let ticket = admission
        .reserve(&claim(&caller))
        .await
        .expect("reserve on the real server");
    let lease = ticket.lease.clone().expect("a lease");
    let mut raw = conn_of_url(url).await;
    assert_eq!(
        live_counter_value(&mut raw, prefix, &caller, ":tok")
            .await
            .as_deref(),
        Some("1000")
    );
    assert_eq!(
        live_counter_value(&mut raw, prefix, &caller, ":resv")
            .await
            .as_deref(),
        Some("1000000")
    );

    let backend = RedisAdmissionBackend::new(store);
    backend
        .rekey_windows(
            &lease,
            &[
                rw_live_demand(WindowMetric::Tokens, 100_000, 1_600),
                rw_live_demand(WindowMetric::Cost, 2_500_000, 1_600_000),
            ],
        )
        .await
        .expect("growth within both caps succeeds on the real server");
    assert_eq!(
        live_counter_value(&mut raw, prefix, &caller, ":tok")
            .await
            .as_deref(),
        Some("1600")
    );
    assert_eq!(
        live_counter_value(&mut raw, prefix, &caller, ":resv")
            .await
            .as_deref(),
        Some("1600000")
    );

    live_rw_settle_failed(&backend, &lease).await;
    assert!(matches!(
        live_counter_value(&mut raw, prefix, &caller, ":tok")
            .await
            .as_deref(),
        None | Some("0")
    ));
    assert!(matches!(
        live_counter_value(&mut raw, prefix, &caller, ":resv")
            .await
            .as_deref(),
        None | Some("0")
    ));
}

/// Follow-up R Step 1 live, shared by both servers: an overflowing
/// multi-window move moves nothing, shrink/restore succeed, and a
/// wrong-typed counter aborts before any mutation with the record
/// intact.
async fn live_rekey_windows_refusals(store: RedisStore, url: &str, prefix: &str) {
    live_rekey_windows_overflow(store.clone(), url, prefix).await;
    live_rekey_windows_shrink_and_wrongtype(store, url, prefix).await;
}

async fn live_rekey_windows_overflow(store: RedisStore, url: &str, prefix: &str) {
    let backend = RedisAdmissionBackend::new(store.clone());
    let mut raw = conn_of_url(url).await;

    let caller = fresh_caller("rwrefuse");
    let admission = replica_admission(
        live_rw_keys(&caller),
        pricing(),
        HashMap::new(),
        store.clone(),
    );
    let ticket = admission
        .reserve(&claim(&caller))
        .await
        .expect("reserve for the refusal scenario");
    let lease = ticket.lease.clone().expect("a lease");
    let refused = backend
        .rekey_windows(
            &lease,
            &[
                rw_live_demand(WindowMetric::Tokens, 100_000, 5_000),
                rw_live_demand(WindowMetric::Cost, 2_500_000, 3_000_000),
            ],
        )
        .await
        .expect_err("the cost overflow refuses the whole move");
    assert!(matches!(refused, EngineError::BudgetExhausted { .. }));
    assert_eq!(
        live_counter_value(&mut raw, prefix, &caller, ":tok")
            .await
            .as_deref(),
        Some("1000"),
        "tokens unmoved after the refusal"
    );
    assert_eq!(
        live_counter_value(&mut raw, prefix, &caller, ":resv")
            .await
            .as_deref(),
        Some("1000000"),
        "cost unmoved after the refusal"
    );
    live_rw_settle_failed(&backend, &lease).await;
}

/// Shrink/restore and wrong-type scenarios of the live re-price checks.
async fn live_rekey_windows_shrink_and_wrongtype(store: RedisStore, url: &str, prefix: &str) {
    use redis::AsyncCommands;
    let backend = RedisAdmissionBackend::new(store.clone());
    let mut raw = conn_of_url(url).await;

    let caller = fresh_caller("rwshrink");
    let admission = replica_admission(
        live_rw_keys(&caller),
        pricing(),
        HashMap::new(),
        store.clone(),
    );
    let ticket = admission
        .reserve(&claim(&caller))
        .await
        .expect("reserve for the shrink scenario");
    let lease = ticket.lease.clone().expect("a lease");
    backend
        .rekey_windows(
            &lease,
            &[rw_live_demand(WindowMetric::Cost, 2_500_000, 400_000)],
        )
        .await
        .expect("a shrink succeeds on the real server");
    assert_eq!(
        live_counter_value(&mut raw, prefix, &caller, ":resv")
            .await
            .as_deref(),
        Some("400000")
    );
    backend
        .rekey_windows(
            &lease,
            &[rw_live_demand(WindowMetric::Cost, 2_500_000, 1_000_000)],
        )
        .await
        .expect("restoring the original amount succeeds on the real server");
    assert_eq!(
        live_counter_value(&mut raw, prefix, &caller, ":resv")
            .await
            .as_deref(),
        Some("1000000")
    );
    live_rw_settle_failed(&backend, &lease).await;

    let caller = fresh_caller("rwwrong");
    let admission = replica_admission(live_rw_keys(&caller), pricing(), HashMap::new(), store);
    let ticket = admission
        .reserve(&claim(&caller))
        .await
        .expect("reserve for the wrong-type scenario");
    let lease = ticket.lease.clone().expect("a lease");
    let cost_key = live_counter_key(&mut raw, prefix, &caller, ":resv")
        .await
        .expect("the cost counter key");
    let lease_key = format!("{prefix}:lease:{}", lease.as_str());
    let record_before: Option<String> = raw.get(&lease_key).await.expect("read record");
    let _: i64 = raw.del(&cost_key).await.expect("clear the counter");
    let _: usize = raw.hset(&cost_key, "seed", "1").await.expect("seed a hash");
    let error = backend
        .rekey_windows(
            &lease,
            &[
                rw_live_demand(WindowMetric::Tokens, 100_000, 1_600),
                rw_live_demand(WindowMetric::Cost, 2_500_000, 1_600_000),
            ],
        )
        .await
        .expect_err("a wrong-typed counter aborts the move");
    assert!(
        matches!(error, EngineError::Internal(_)) && error.to_string().contains(&cost_key),
        "the error names the offending key, got {error:?}"
    );
    assert_eq!(
        live_counter_value(&mut raw, prefix, &caller, ":tok")
            .await
            .as_deref(),
        Some("1000"),
        "tokens unmoved after the abort"
    );
    let record_after: Option<String> = raw.get(&lease_key).await.expect("read record");
    assert_eq!(record_after, record_before, "the record is untouched");
    let _: i64 = raw.del(&cost_key).await.expect("remove the seed");
    live_rw_settle_failed(&backend, &lease).await;
}

/// Follow-up R Step 1 on the real single-node server.
#[tokio::test]
#[ignore = "needs a live Redis; set LLM_PROXY_TEST_REDIS"]
async fn rekey_windows_on_the_real_server() {
    let url = live_url().expect("LLM_PROXY_TEST_REDIS must be set");
    let store = store().await;
    live_rekey_windows_growth(store.clone(), &url, "livesrv").await;
    live_rekey_windows_refusals(store, &url, "livesrv").await;
}

/// Follow-up R Step 1 on the real cluster: the tagged prefix puts
/// every key the script declares in the one slot, so the same
/// scenarios pass with no CROSSSLOT.
#[tokio::test]
#[ignore = "needs a live Redis cluster; set LLM_PROXY_TEST_REDIS_CLUSTER"]
async fn rekey_windows_on_the_real_cluster() {
    let Some(url) = cluster_url() else {
        return;
    };
    let store = RedisStore::connect(&url, "{llm-proxy-test}")
        .await
        .expect("a tagged prefix connects on the cluster");
    live_rekey_windows_growth(store.clone(), &url, "{llm-proxy-test}").await;
    live_rekey_windows_refusals(store, &url, "{llm-proxy-test}").await;
}
/// Follow-up R Step 2.1 live: a wrong-typed spent counter aborts
/// settlement before the claim with WrongKeyType naming the key; the
/// record and day reservation stand, and the retried settlement
/// lands in full once the seed is removed.
#[tokio::test]
#[ignore = "needs a live Redis; set LLM_PROXY_TEST_REDIS"]
async fn settlement_aborts_before_the_claim_on_a_wrong_type_counter_on_the_real_server() {
    use redis::AsyncCommands;
    let store = store().await;
    let caller = fresh_caller("settype");
    let admission = replica_admission(
        budgeted_keys(&caller, "3"),
        pricing(),
        HashMap::new(),
        store.clone(),
    );
    let ticket = admission.reserve(&claim(&caller)).await.expect("reserve");
    let lease = ticket.lease.clone().expect("a lease");
    let now = OffsetDateTime::now_utc();
    let day = format!(
        "{:04}{:02}{:02}",
        now.year(),
        u8::from(now.month()),
        now.day()
    );
    let spent_key = format!("livesrv:ad:spent:{caller}:{day}");
    let resv_key = format!("livesrv:ad:resv:{caller}:{day}");
    let mut raw = conn_of().await;
    let resv_before: Option<String> = raw.get(&resv_key).await.expect("read reservation");
    assert!(resv_before.is_some(), "the day reservation stands");

    let _: usize = raw
        .hset(&spent_key, "seed", "1")
        .await
        .expect("seed a hash");
    let backend = RedisAdmissionBackend::new(store);
    let settlement = Settlement {
        now,
        succeeded: true,
        usage_tokens: Some(400),
        charged_usd: Some(600_000),
    };
    let error = backend
        .settle_async(&lease, &settlement)
        .await
        .expect_err("a wrong-typed spent key aborts the settlement");
    assert!(
        matches!(
            error,
            llm_proxy_store_redis::RedisStoreError::WrongKeyType { .. }
        ) && error.to_string().contains(&spent_key),
        "the error names the offending key, got {error:?}"
    );
    let record: Option<String> = raw
        .get(format!("livesrv:lease:{}", lease.as_str()))
        .await
        .expect("read the record");
    assert!(record.is_some(), "the lease record is intact for a retry");
    let resv_after: Option<String> = raw.get(&resv_key).await.expect("read reservation");
    assert_eq!(resv_after, resv_before, "the day reservation is untouched");

    let _: i64 = raw.del(&spent_key).await.expect("remove the seed");
    backend
        .settle_async(&lease, &settlement)
        .await
        .expect("the retried settlement lands in full");
    let spent: Option<String> = raw.get(&spent_key).await.expect("read spent");
    assert_eq!(spent.as_deref(), Some("600000"));
    let record: Option<String> = raw
        .get(format!("livesrv:lease:{}", lease.as_str()))
        .await
        .expect("read the record");
    assert_eq!(record, None);
}
fn cluster_url() -> Option<String> {
    std::env::var("LLM_PROXY_TEST_REDIS_CLUSTER").ok()
}

async fn conn_of_url(url: &str) -> redis::aio::ConnectionManager {
    let client = redis::Client::open(url).expect("client");
    client.get_connection_manager().await.expect("conn")
}

async fn tagged_get(raw: &mut redis::aio::ConnectionManager, key: &str) -> String {
    use redis::AsyncCommands;
    raw.get(key).await.expect("tagged get")
}

async fn cluster_rekey_and_settle(store: &RedisStore, raw: &mut redis::aio::ConnectionManager) {
    let rekey_caller = fresh_caller("clusterrekey");
    let rekey_keys = HashMap::from([(rekey_caller.clone(), KeyPolicy::default())]);
    let rekey_admission = replica_admission(rekey_keys, pricing(), HashMap::new(), store.clone());
    let ticket = rekey_admission
        .reserve(&claim(&rekey_caller))
        .await
        .expect("a tagged claim to rekey");
    let rekey_lease = ticket.lease.clone().expect("a lease");
    let member_b = fresh_caller("clustermovb");
    RedisAdmissionBackend::new(store.clone())
        .rekey(&rekey_lease, &member_b, "m", Some(2), Some(2), None, None)
        .await
        .expect("a tagged rekey runs on the cluster");
    let record = tagged_get(
        raw,
        &format!("{{llm-proxy-test}}:lease:{}", rekey_lease.as_str()),
    )
    .await;
    assert!(
        record.contains(&format!("\"member\":\"{member_b}\"")),
        "the record names the new member: {record}"
    );
    RedisAdmissionBackend::new(store.clone())
        .settle_async(
            &rekey_lease,
            &Settlement {
                now: OffsetDateTime::now_utc(),
                succeeded: true,
                usage_tokens: None,
                charged_usd: None,
            },
        )
        .await
        .expect("settling the rekeyed lease releases its slots");
}
/// R7 on a real cluster: an untagged prefix is refused at connect with
/// the hash-tag remedy named, and a tagged deployment runs a budget
/// window admission, a settlement, a rekey and a cooldown write with
/// no CROSSSLOT. Skipped cleanly when LLM_PROXY_TEST_REDIS_CLUSTER is
/// unset.
#[tokio::test]
#[ignore = "needs a live Redis cluster; set LLM_PROXY_TEST_REDIS_CLUSTER"]
async fn cluster_mode_requires_a_hash_tag_and_tagged_keys_never_crossslot() {
    let Some(url) = cluster_url() else {
        return;
    };
    let refused = RedisStore::connect(&url, "untagged-cluster").await;
    match refused {
        Err(llm_proxy_store_redis::RedisStoreError::ClusterNeedsHashTag { .. }) => {}
        other => panic!("an untagged prefix must be refused on a cluster, got {other:?}"),
    }
    let message = RedisStore::connect(&url, "untagged-cluster")
        .await
        .expect_err("refused again for the message")
        .to_string();
    assert!(
        message.contains("{llm-proxy}"),
        "the refusal names the remedy: {message}"
    );

    let store = RedisStore::connect(&url, "{llm-proxy-test}")
        .await
        .expect("a tagged prefix connects on the cluster");
    let mut raw = conn_of_url(&url).await;

    // Budget window admission + atomic settlement on the cluster.
    let caller = fresh_caller("clusterwin");
    let keys = HashMap::from([(
        caller.clone(),
        KeyPolicy {
            windows: vec![
                WindowRule::new(LimitWindow::Week, WindowMetric::Tokens, 1_000, Vec::new()),
                WindowRule::new(LimitWindow::Week, WindowMetric::Cost, 2_500_000, Vec::new()),
            ],
            ..KeyPolicy::default()
        },
    )]);
    let admission = replica_admission(keys, pricing(), HashMap::new(), store.clone());
    let held = admission
        .reserve(&claim(&caller))
        .await
        .expect("a tagged budget-window admission runs on the cluster");
    let lease = held
        .lease
        .clone()
        .expect("the redis backend issues a lease");
    RedisAdmissionBackend::new(store.clone())
        .settle_async(
            &lease,
            &Settlement {
                now: OffsetDateTime::now_utc(),
                succeeded: true,
                usage_tokens: Some(1_000),
                charged_usd: Some(1_600_000),
            },
        )
        .await
        .expect("a tagged settlement runs on the cluster");
    match admission.reserve(&claim(&caller)).await {
        Err(EngineError::RateLimited { .. }) => {}
        other => panic!("the settled usage still fills the windows, got {other:?}"),
    }

    cluster_rekey_and_settle(&store, &mut raw).await;

    // Cooldown write on the cluster.
    let cooldowns = RedisCooldowns::new(store);
    let now = OffsetDateTime::now_utc();
    let member = fresh_caller("clustercd");
    cooldowns
        .cooldown_provider(
            &member,
            now + Duration::from_secs(60),
            CooldownReason::RateLimited,
        )
        .await;
    assert!(
        !cooldowns.provider_available(&member, now).await,
        "a tagged cooldown write runs on the cluster"
    );
}
