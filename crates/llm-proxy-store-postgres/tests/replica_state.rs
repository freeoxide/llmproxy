//! Plan 09 step 1's done-when against a live Postgres: two instances
//! sharing the replica stores enforce one budget between them, share rate
//! windows and cooldowns, and append to one usage table.
//!
//! These tests need a Postgres server and are `#[ignore]`d. Run them with:
//!
//! ```text
//! LLM_PROXY_TEST_POSTGRES=postgres://localhost/llm_proxy_test \
//!     cargo test -p llm-proxy-store-postgres --test replica_state -- \
//!     --ignored --test-threads=1
//! ```
//!
//! One at a time: they share the database, a purge run deletes the window
//! rows of any test whose clock is pinned to a date more than 48 h back,
//! and two schemas being ensured while admissions run deadlock.

#![cfg(test)]
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use llm_proxy_core::{
    AffinityConfig, KeyBudgetConfig, KeyWindowLimits, ModelPricing, UnestimatableCostPolicy,
    WindowMetric,
};
use llm_proxy_engine::{
    Admission, AdmissionBackend, AdmissionClaim, AdmissionOutcome, Affinity, CooldownReason,
    Cooldowns, EngineError, KeyPolicy, LeaseId, LimitWindow, ReservationDemand, RestingCooldown,
    Settlement, WindowDemand, WindowRule,
};
use llm_proxy_protocol::core::ModelRef;
use llm_proxy_storage::{EventBus, ProxyEvent, RequestReceived};
use llm_proxy_store_postgres::{
    PostgresAdmissionBackend, PostgresAffinity, PostgresCooldowns, PostgresEventBus, PostgresStore,
    replica_admission,
};
use time::OffsetDateTime;

fn test_url() -> Option<String> {
    std::env::var("LLM_PROXY_TEST_POSTGRES").ok()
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

/// The same claim, addressed to a named pool member: the rekey tests
/// price members "a" and "b" separately, so their reserves must claim
/// member "a" before failing over.
fn claim_on<'a>(caller: &'a str, member: &'a str) -> AdmissionClaim<'a> {
    AdmissionClaim {
        caller,
        provider: member,
        member,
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

async fn store() -> PostgresStore {
    let url = test_url().expect("LLM_PROXY_TEST_POSTGRES must be set");
    PostgresStore::connect(&url)
        .await
        .expect("connect to test Postgres")
}

fn window(period: LimitWindow, metric: WindowMetric, max: u64) -> WindowRule {
    WindowRule::new(period, metric, max, Vec::new())
}

fn with_windows(caller: &str, windows: Vec<WindowRule>) -> HashMap<String, KeyPolicy> {
    HashMap::from([(
        caller.to_owned(),
        KeyPolicy {
            windows,
            ..KeyPolicy::default()
        },
    )])
}

/// A policy clock several admissions share, reading Sunday 2026-11-22
/// 12:00:00 UTC until the test moves it.
fn sunday_clock() -> (
    Arc<AtomicI64>,
    Arc<dyn Fn() -> OffsetDateTime + Send + Sync>,
) {
    let now = Arc::new(AtomicI64::new(
        OffsetDateTime::parse(
            "2026-11-22T12:00:00Z",
            &time::format_description::well_known::Rfc3339,
        )
        .expect("rfc 3339 instant")
        .unix_timestamp(),
    ));
    let reader = Arc::clone(&now);
    let clock: Arc<dyn Fn() -> OffsetDateTime + Send + Sync> = Arc::new(move || {
        OffsetDateTime::from_unix_timestamp(reader.load(Ordering::SeqCst)).expect("timestamp")
    });
    (now, clock)
}

/// A refusal's message and advised wait.
fn refusal_of(
    result: Result<llm_proxy_engine::AdmissionTicket, EngineError>,
) -> (String, Option<Duration>) {
    let error = result.expect_err("the request must be refused");
    match &error {
        EngineError::RateLimited {
            message,
            retry_after,
            ..
        }
        | EngineError::BudgetExhausted {
            message,
            retry_after,
            ..
        } => (message.clone(), *retry_after),
        other => panic!("expected a window refusal, got {other:?}"),
    }
}

/// The done-when of plan 09 step 1: two replica admissions over one
/// shared database enforce one budget between them.
#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn two_instances_sharing_the_store_enforce_one_budget_between_them() {
    let store = store().await;
    let caller = format!(
        "budget-{}",
        OffsetDateTime::now_utc().unix_timestamp_nanos()
    );
    let keys = HashMap::from([(
        caller.clone(),
        llm_proxy_engine::KeyPolicy {
            budget: Some(KeyBudgetConfig {
                usd_per_day: "2.5".parse().expect("decimal"),
                unestimatable: UnestimatableCostPolicy::Reject,
                assumed_max_output_tokens: 100,
            }),
            ..llm_proxy_engine::KeyPolicy::default()
        },
    )]);
    let replica_a = std::sync::Arc::new(replica_admission(
        keys.clone(),
        pricing(),
        HashMap::new(),
        store.clone(),
    ));
    let replica_b = std::sync::Arc::new(replica_admission(keys, pricing(), HashMap::new(), store));

    let mut handles = Vec::new();
    for index in 0..5 {
        let admission = if index % 2 == 0 {
            std::sync::Arc::clone(&replica_a)
        } else {
            std::sync::Arc::clone(&replica_b)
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
    assert_eq!(tickets.len(), 2, "the shared budget bounds both replicas");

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
        .expect("a refund on one replica releases budget on the other");
}

#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn rate_windows_are_shared_across_instances() {
    let store = store().await;
    let caller = format!("win-{}", OffsetDateTime::now_utc().unix_timestamp_nanos());
    let keys = HashMap::from([(
        caller.clone(),
        llm_proxy_engine::KeyPolicy {
            limits: llm_proxy_core::KeyWindowLimits {
                rpm: Some(2),
                tpm: None,
                rpd: None,
            },
            ..llm_proxy_engine::KeyPolicy::default()
        },
    )]);
    let replica_a = replica_admission(keys.clone(), pricing(), HashMap::new(), store.clone());
    let replica_b = replica_admission(keys, pricing(), HashMap::new(), store);

    replica_a
        .reserve(&claim(&caller))
        .await
        .expect("1/2 rpm on replica a");
    replica_b
        .reserve(&claim(&caller))
        .await
        .expect("2/2 rpm across both");
    assert!(
        matches!(
            replica_a.reserve(&claim(&caller)).await,
            Err(EngineError::RateLimited { .. })
        ),
        "the shared window refuses the third request"
    );
}

#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn purging_expired_leases_releases_their_inflight_slots_and_reserved_budget() {
    // A crashed replica leaves leases that are never settled. The TTL purge
    // must release what those leases held — the in-flight concurrency slot
    // and the day's reserved budget — not merely delete the rows, or `cap`
    // crashed leases park the member at its cap forever and the budget
    // stays reserved until the day row itself is purged.
    let store = store().await;
    // A fresh caller AND member per run: the in-flight counters live in the
    // shared database, so reusing a member would inherit earlier runs'
    // slots.
    let nonce = OffsetDateTime::now_utc().unix_timestamp_nanos();
    let caller = format!("purge-{nonce}");
    let member = format!("purge-member-{nonce}");
    let keys = HashMap::from([(
        caller.clone(),
        llm_proxy_engine::KeyPolicy {
            budget: Some(KeyBudgetConfig {
                usd_per_day: "1.0".parse().expect("decimal"),
                unestimatable: UnestimatableCostPolicy::Reject,
                assumed_max_output_tokens: 100,
            }),
            ..llm_proxy_engine::KeyPolicy::default()
        },
    )]);
    let price = ModelPricing {
        input: "0.001".parse().expect("decimal"),
        output: "0.001".parse().expect("decimal"),
        ..ModelPricing::default()
    };
    let pricing = HashMap::from([((member.clone(), "m".to_owned()), price)]);
    let caps = HashMap::from([(member.clone(), (Some(1_u32), HashMap::new()))]);
    let admission = replica_admission(keys, pricing, caps, store.clone());
    let claim = AdmissionClaim {
        caller: &caller,
        provider: &member,
        member: &member,
        model: "m",
        requested_model: "m",
        body_hash: "h",
        estimated_input_tokens: 500,
        max_output_tokens: Some(500),
    };

    // One admitted, never-settled lease: the whole budget reserved, the
    // only member slot held.
    admission
        .reserve(&claim)
        .await
        .expect("the first reservation takes the slot and the budget");

    // Age that lease past the TTL, exactly as a crashed replica's lease
    // looks when the purge runs (scoped to this caller so parallel tests'
    // live leases are untouched).
    let url = test_url().expect("LLM_PROXY_TEST_POSTGRES must be set");
    let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
        .await
        .expect("raw connect");
    tokio::spawn(async move {
        if let Err(error) = connection.await {
            tracing::warn!(%error, "raw test connection ended");
        }
    });
    let rows = client
        .execute(
            "UPDATE admission_leases SET created_at = now() - interval '2 hours' \
             WHERE caller = $1",
            &[&caller],
        )
        .await
        .expect("age the lease");
    assert_eq!(rows, 1, "exactly this caller's lease was aged");
    drop(client);

    store.purge_expired().await.expect("the purge runs");

    admission
        .reserve(&claim)
        .await
        .expect("the purged lease must have released its slot and budget");
}

/// A route with no token estimator reserves nothing; over the shared
/// tables too, the window refuses it once the reported tokens have taken it
/// over.
#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn a_request_reserving_no_tokens_is_refused_once_the_tokens_window_is_over() {
    let store = store().await;
    let caller = format!(
        "winzero-{}",
        OffsetDateTime::now_utc().unix_timestamp_nanos()
    );
    let (_now, clock) = sunday_clock();
    let keys = with_windows(
        &caller,
        vec![window(
            LimitWindow::Cycle { seconds: 5 * 3_600 },
            WindowMetric::Tokens,
            100,
        )],
    );
    let admission = replica_admission(keys, pricing(), HashMap::new(), store).with_clock({
        let clock = Arc::clone(&clock);
        move || clock()
    });
    let full = AdmissionClaim {
        estimated_input_tokens: 50,
        max_output_tokens: Some(50),
        ..claim(&caller)
    };
    let held = admission
        .reserve(&full)
        .await
        .expect("100 of 100 tokens estimated");
    let nothing = AdmissionClaim {
        estimated_input_tokens: 0,
        max_output_tokens: None,
        ..claim(&caller)
    };
    admission
        .reserve(&nothing)
        .await
        .expect("nothing is over while the hold is exactly at the cap");
    let billed = llm_proxy_protocol::core::Usage {
        input_tokens: 150,
        output_tokens: 0,
        ..llm_proxy_protocol::core::Usage::default()
    };
    admission.settle(
        &held,
        &AdmissionOutcome {
            succeeded: true,
            usage: Some(&billed),
            cost: None,
        },
    );
    let settled = async {
        loop {
            if let Err(error) = admission.reserve(&nothing).await {
                return error;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let error = tokio::time::timeout(Duration::from_secs(10), settled)
        .await
        .expect("the reported 150 tokens take the window over");
    let (message, _) = refusal_of(Err(error));
    assert!(
        message.contains("tokens limit 100 per 5-hour cycle"),
        "got {message}"
    );
}

/// Two replica admissions over one database enforce one week window
/// between them, and it starts again on Monday 00:00 UTC.
#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn windows_are_shared_across_instances_and_roll_over() {
    let store = store().await;
    let caller = format!(
        "winweek-{}",
        OffsetDateTime::now_utc().unix_timestamp_nanos()
    );
    let (now, clock) = sunday_clock();
    let keys = with_windows(
        &caller,
        vec![window(LimitWindow::Week, WindowMetric::Requests, 2)],
    );
    let over = |store: PostgresStore| {
        replica_admission(keys.clone(), pricing(), HashMap::new(), store).with_clock({
            let clock = Arc::clone(&clock);
            move || clock()
        })
    };
    let replica_a = over(store.clone());
    let replica_b = over(store);
    let request = claim(&caller);

    replica_a
        .reserve(&request)
        .await
        .expect("1/2 this week on replica a");
    replica_b
        .reserve(&request)
        .await
        .expect("2/2 this week on replica b");
    let (message, wait) = refusal_of(replica_a.reserve(&request).await);
    assert!(
        message.contains("requests limit 2 per week"),
        "got {message}"
    );
    assert_eq!(wait, Some(Duration::from_secs(12 * 3_600)));

    now.store(
        OffsetDateTime::parse(
            "2026-11-23T00:00:00Z",
            &time::format_description::well_known::Rfc3339,
        )
        .expect("rfc 3339 instant")
        .unix_timestamp(),
        Ordering::SeqCst,
    );
    replica_a
        .reserve(&request)
        .await
        .expect("the new week's first request");
    replica_b
        .reserve(&request)
        .await
        .expect("the new week's second request");
    refusal_of(replica_b.reserve(&request).await);
}

/// A request the tokens window refuses has already been counted by the
/// requests window before it; the refused request's transaction must leave
/// neither count behind.
#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn a_window_refusal_leaves_no_counter_behind() {
    let store = store().await;
    let caller = format!(
        "winroll-{}",
        OffsetDateTime::now_utc().unix_timestamp_nanos()
    );
    let (_now, clock) = sunday_clock();
    let keys = HashMap::from([(
        caller.clone(),
        KeyPolicy {
            limits: KeyWindowLimits {
                rpd: Some(3),
                ..KeyWindowLimits::default()
            },
            windows: vec![
                window(LimitWindow::Day, WindowMetric::Requests, 2),
                window(
                    LimitWindow::Cycle { seconds: 5 * 3_600 },
                    WindowMetric::Tokens,
                    100,
                ),
            ],
            ..KeyPolicy::default()
        },
    )]);
    let admission = replica_admission(keys, pricing(), HashMap::new(), store).with_clock({
        let clock = Arc::clone(&clock);
        move || clock()
    });
    let small = AdmissionClaim {
        estimated_input_tokens: 10,
        max_output_tokens: None,
        ..claim(&caller)
    };

    // Three oversized requests: each counted by rpd and by the day window
    // before the tokens window refuses it.
    for _ in 0..3 {
        let (message, _) = refusal_of(admission.reserve(&claim(&caller)).await);
        assert!(
            message.contains("tokens limit 100"),
            "a leaked count would have named a window before it: {message}"
        );
    }
    // Had any stayed counted (three would fill rpd, one the day window),
    // the second of these would be refused.
    admission.reserve(&small).await.expect("1/2 of the day");
    admission.reserve(&small).await.expect("2/2 of the day");
    let (message, _) = refusal_of(admission.reserve(&small).await);
    assert!(
        message.contains("requests limit 2 per day"),
        "exactly the two admitted requests were counted: {message}"
    );
}

/// A crashed replica's lease holds its budget-window reservations until
/// the TTL purge; the purge must release them, not merely delete the rows.
#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn purging_expired_leases_releases_their_window_holds() {
    let store = store().await;
    let caller = format!(
        "winpurge-{}",
        OffsetDateTime::now_utc().unix_timestamp_nanos()
    );
    // The policy clock is the real one here. The purge also deletes window
    // rows whose bucket ended more than 48 h ago, so a hold in a bucket that
    // old would vanish with its row whether or not the purge released it.
    let started = OffsetDateTime::now_utc();
    let clock: Arc<dyn Fn() -> OffsetDateTime + Send + Sync> = Arc::new(move || started);
    // 0.0001 USD a token: one claim (500 in, 500 out) takes the cycle's
    // 1,000 tokens and 0.1 of the week's 0.15 USD.
    let price = ModelPricing {
        input: "0.0001".parse().expect("decimal"),
        output: "0.0001".parse().expect("decimal"),
        ..ModelPricing::default()
    };
    let keys = with_windows(
        &caller,
        vec![
            window(
                LimitWindow::Cycle { seconds: 5 * 3_600 },
                WindowMetric::Tokens,
                1_000,
            ),
            window(LimitWindow::Week, WindowMetric::Cost, 150_000),
        ],
    );
    let admission = replica_admission(
        keys,
        HashMap::from([(("p".to_owned(), "m".to_owned()), price)]),
        HashMap::new(),
        store.clone(),
    )
    .with_clock({
        let clock = Arc::clone(&clock);
        move || clock()
    });
    let request = claim(&caller);

    admission
        .reserve(&request)
        .await
        .expect("the first reservation takes the cycle's tokens");
    let (message, _) = refusal_of(admission.reserve(&request).await);
    assert!(
        message.contains("tokens limit 1000"),
        "the unsettled lease still holds them: {message}"
    );

    // Age that lease past the TTL, scoped to this caller so parallel
    // tests' live leases are untouched.
    let url = test_url().expect("LLM_PROXY_TEST_POSTGRES must be set");
    let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
        .await
        .expect("raw connect");
    tokio::spawn(async move {
        if let Err(error) = connection.await {
            tracing::warn!(%error, "raw test connection ended");
        }
    });
    client
        .execute(
            "UPDATE admission_leases SET created_at = now() - interval '2 hours' \
             WHERE caller = $1",
            &[&caller],
        )
        .await
        .expect("age the lease");
    drop(client);
    store.purge_expired().await.expect("the purge runs");

    admission
        .reserve(&request)
        .await
        .expect("the purge released the tokens and the cost reservation");
}

/// Multiple expired leases in the same window bucket and member slot all
/// release their holds during one purge (regression for unaggregated
/// `UPDATE ... FROM` dropping all but one matching expired lease).
#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn purging_multiple_expired_leases_releases_every_window_hold_and_slot() {
    let store = store().await;
    let nonce = OffsetDateTime::now_utc().unix_timestamp_nanos();
    let caller = format!("winpurge-multi-{nonce}");
    let member = format!("winpurge-member-{nonce}");
    let started = OffsetDateTime::now_utc();
    let clock: Arc<dyn Fn() -> OffsetDateTime + Send + Sync> = Arc::new(move || started);
    let price = ModelPricing {
        input: "0.0001".parse().expect("decimal"),
        output: "0.0001".parse().expect("decimal"),
        ..ModelPricing::default()
    };
    // Three claims of 1,000 tokens and 0.1 USD each fill all three caps.
    let keys = with_windows(
        &caller,
        vec![
            window(
                LimitWindow::Cycle { seconds: 5 * 3_600 },
                WindowMetric::Tokens,
                3_000,
            ),
            window(LimitWindow::Week, WindowMetric::Cost, 300_000),
        ],
    );
    let admission = replica_admission(
        keys,
        HashMap::from([((member.clone(), "m".to_owned()), price)]),
        HashMap::from([(member.clone(), (Some(3_u32), HashMap::new()))]),
        store.clone(),
    )
    .with_clock({
        let clock = Arc::clone(&clock);
        move || clock()
    });
    let request = AdmissionClaim {
        caller: &caller,
        provider: &member,
        member: &member,
        model: "m",
        requested_model: "m",
        body_hash: "h",
        estimated_input_tokens: 500,
        max_output_tokens: Some(500),
    };

    for i in 1..=3 {
        admission
            .reserve(&request)
            .await
            .unwrap_or_else(|e| panic!("reservation {i}/3 must succeed: {e:?}"));
    }
    assert!(
        admission.reserve(&request).await.is_err(),
        "all three window holds and slots are occupied"
    );

    let url = test_url().expect("LLM_PROXY_TEST_POSTGRES must be set");
    let client = raw_client(&url).await;
    let aged = client
        .execute(
            "UPDATE admission_leases SET created_at = now() - interval '2 hours' \
             WHERE caller = $1",
            &[&caller],
        )
        .await
        .expect("age all three leases");
    assert_eq!(aged, 3);
    drop(client);

    store.purge_expired().await.expect("the purge runs");

    for i in 1..=3 {
        admission
            .reserve(&request)
            .await
            .unwrap_or_else(|e| panic!("purged hold {i}/3 must be released: {e:?}"));
    }
}

/// A claim of 100 in and 100 out tokens by `caller`, served on `member`.
fn small_claim<'a>(caller: &'a str, member: &'a str) -> AdmissionClaim<'a> {
    AdmissionClaim {
        caller,
        provider: member,
        member,
        model: "m",
        requested_model: "m",
        body_hash: "h",
        estimated_input_tokens: 100,
        max_output_tokens: Some(100),
    }
}

/// A settlement charging 50 tokens and 50 micro-USD, made now.
fn charging_settlement() -> Settlement {
    Settlement {
        now: OffsetDateTime::now_utc(),
        succeeded: true,
        usage_tokens: Some(50),
        charged_usd: Some(50),
    }
}

/// Ages one lease past the purge TTL.
async fn age_lease(client: &tokio_postgres::Client, lease: &str) {
    client
        .execute(
            "UPDATE admission_leases SET created_at = now() - interval '2 hours' \
             WHERE id = CAST($1::text AS uuid)",
            &[&lease],
        )
        .await
        .expect("age the lease");
}

/// Holds one `admission_windows` row of `caller` open in a transaction until
/// the returned transaction is committed.
async fn hold_window<'a>(
    client: &'a mut tokio_postgres::Client,
    caller: &str,
    window_name: &str,
) -> tokio_postgres::Transaction<'a> {
    let held = client.transaction().await.expect("holder transaction");
    held.execute(
        "SELECT reserved_usd FROM admission_windows \
         WHERE caller = $1 AND window_name = $2 FOR UPDATE",
        &[&caller, &window_name],
    )
    .await
    .expect("hold the window row");
    held
}

/// Waits for a spawned database task to finish inside its deadline.
async fn finishes<T>(what: &'static str, task: tokio::task::JoinHandle<T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .unwrap_or_else(|_| panic!("{what} never finished: it deadlocked"))
        .expect("task")
}

/// A multi-window key configured out of lock order (`week` before `day`):
/// `admit`, `settle` and the purge all touch the same two window rows, so
/// they must take them in one order. The holder pins `week` only, so the
/// first transaction in takes `day` and stops; a transaction that took
/// `week` first would be holding it while wanting `day`, and the two would
/// deadlock instead of queueing.
#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn multi_window_admit_settle_and_purge_do_not_deadlock() {
    let store = store().await;
    let nonce = OffsetDateTime::now_utc().unix_timestamp_nanos();
    let caller = format!("multiwin-lock-{nonce}");
    let member = format!("multiwin-member-{nonce}");
    let keys = with_windows(
        &caller,
        vec![
            window(LimitWindow::Week, WindowMetric::Cost, 100_000_000),
            window(LimitWindow::Day, WindowMetric::Tokens, 100_000_000),
        ],
    );
    let price = ModelPricing {
        input: "0.000001".parse().expect("decimal"),
        output: "0.000001".parse().expect("decimal"),
        ..ModelPricing::default()
    };
    let admission = Arc::new(replica_admission(
        keys,
        HashMap::from([((member.clone(), "m".to_owned()), price)]),
        HashMap::new(),
        store.clone(),
    ));
    let claim = small_claim(&caller, &member);
    let expiring = admission.reserve(&claim).await.expect("first lease");
    let settling = admission.reserve(&claim).await.expect("second lease");

    let url = test_url().expect("LLM_PROXY_TEST_POSTGRES must be set");
    let mut holder = raw_client(&url).await;
    age_lease(&holder, expiring.lease.as_ref().expect("a lease").as_str()).await;
    let held = hold_window(&mut holder, &caller, "week").await;
    let observer = raw_client(&url).await;

    let purging = tokio::spawn({
        let store = store.clone();
        async move { store.purge_expired().await }
    });
    wait_for_blocked(&observer, 1).await;
    let settling = tokio::spawn({
        let backend = PostgresAdmissionBackend::new(store);
        let lease = settling.lease.clone().expect("a lease");
        async move { backend.settle_async(&lease, &charging_settlement()).await }
    });
    wait_for_blocked(&observer, 2).await;
    let admitting = tokio::spawn({
        let admission = Arc::clone(&admission);
        let caller = caller.clone();
        let member = member.clone();
        async move { admission.reserve(&small_claim(&caller, &member)).await }
    });
    wait_for_blocked(&observer, 3).await;
    held.commit().await.expect("release the week window row");

    finishes("purge", purging)
        .await
        .expect("the purge completes");
    finishes("settle", settling)
        .await
        .expect("the settlement completes");
    finishes("admit", admitting)
        .await
        .expect("the admission completes");
}

/// A raw connection to the test Postgres, its driver spawned.
async fn raw_client(url: &str) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(url, tokio_postgres::NoTls)
        .await
        .expect("raw connect");
    tokio::spawn(async move {
        if let Err(error) = connection.await {
            tracing::warn!(%error, "raw test connection ended");
        }
    });
    client
}

/// Waits until `want` transactions are waiting for a lock somewhere in the
/// database.
async fn wait_for_blocked(observer: &tokio_postgres::Client, want: i64) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let row = observer
                .query_one("SELECT count(*) FROM pg_locks WHERE NOT granted", &[])
                .await
                .expect("read pg_locks");
            if row.get::<_, i64>(0) >= want {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{want} transactions never blocked on the lock holder"));
}

/// The purge takes its row locks in the order `admit` and `settle` do,
/// window rows before in-flight slots. An expired lease that holds both,
/// purged while another lease of the same caller settles on the same
/// member, must not deadlock against that settlement: with the slots taken
/// first, each ends up holding the row the other needs next.
#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn purging_an_expired_lease_does_not_deadlock_against_a_settlement() {
    let store = store().await;
    let nonce = OffsetDateTime::now_utc().unix_timestamp_nanos();
    let caller = format!("lockorder-{nonce}");
    let member = format!("lockorder-member-{nonce}");
    // One month cost window, so both leases hold in one row. A tokenless
    // claim reserves the assumed 4096 output tokens, at a micro-dollar each.
    let keys = with_windows(
        &caller,
        vec![window(LimitWindow::Month, WindowMetric::Cost, 100_000_000)],
    );
    let price = ModelPricing {
        input: "0.000001".parse().expect("decimal"),
        output: "0.000001".parse().expect("decimal"),
        ..ModelPricing::default()
    };
    let admission = replica_admission(
        keys,
        HashMap::from([((member.clone(), "m".to_owned()), price)]),
        HashMap::from([(member.clone(), (Some(2_u32), HashMap::new()))]),
        store.clone(),
    );
    let request = AdmissionClaim {
        caller: &caller,
        provider: &member,
        member: &member,
        model: "m",
        requested_model: "m",
        body_hash: "h",
        estimated_input_tokens: 0,
        max_output_tokens: None,
    };
    let expiring = admission
        .reserve(&request)
        .await
        .expect("the first lease holds the window and a slot");
    let settling = admission
        .reserve(&request)
        .await
        .expect("the second lease holds them too");
    assert!(
        admission.reserve(&request).await.is_err(),
        "both member slots are held"
    );

    let url = test_url().expect("LLM_PROXY_TEST_POSTGRES must be set");
    let mut holder = raw_client(&url).await;
    let first = expiring.lease.as_ref().expect("a lease").as_str();
    holder
        .execute(
            "UPDATE admission_leases SET created_at = now() - interval '2 hours' \
             WHERE id = CAST($1::text AS uuid)",
            &[&first],
        )
        .await
        .expect("age the first lease");
    // A third transaction holds the member's slot row, so the purge and the
    // settlement each stop one row short of finishing.
    let held = holder.transaction().await.expect("holder transaction");
    held.execute(
        "SELECT count FROM admission_inflight_members WHERE member = $1 FOR UPDATE",
        &[&member],
    )
    .await
    .expect("hold the slot row");
    let observer = raw_client(&url).await;

    let purging = tokio::spawn({
        let store = store.clone();
        async move { store.purge_expired().await }
    });
    wait_for_blocked(&observer, 1).await;
    let settling = tokio::spawn({
        let backend = PostgresAdmissionBackend::new(store);
        let lease = settling.lease.clone().expect("a lease");
        async move {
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
        }
    });
    wait_for_blocked(&observer, 2).await;
    held.commit().await.expect("let them continue");

    tokio::time::timeout(Duration::from_secs(10), purging)
        .await
        .expect("the purge finishes")
        .expect("purge task")
        .expect("the purge completes");
    tokio::time::timeout(Duration::from_secs(10), settling)
        .await
        .expect("the settlement finishes")
        .expect("settle task")
        .expect("the settlement completes");
}

#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn cooldowns_written_by_one_replica_are_seen_by_the_other() {
    let store = store().await;
    let a = PostgresCooldowns::new(store.clone());
    let b = PostgresCooldowns::new(store);
    let now = OffsetDateTime::now_utc();
    let name = format!("member-{}", now.unix_timestamp_nanos());
    a.cooldown_provider(
        &name,
        now + Duration::from_secs(30),
        CooldownReason::RateLimited,
    )
    .await;
    assert!(!b.provider_available(&name, now).await);
    assert!(
        b.provider_available(&name, now + Duration::from_secs(31))
            .await
    );
}

/// `soonest_reset` skips a member with no cooldown row and answers with
/// the cooling member's remaining time: the never-cooled member is
/// simply absent from the table, not a reset at the epoch.
#[tokio::test]
#[ignore = "requires LLM_PROXY_TEST_POSTGRES"]
async fn soonest_reset_skips_a_member_with_no_cooldown_row() {
    let store = store().await;
    let a = PostgresCooldowns::new(store.clone());
    let b = PostgresCooldowns::new(store);
    let now = OffsetDateTime::now_utc();
    let stamp = now.unix_timestamp_nanos();
    let never_cooled = format!("never-cooled-{stamp}");
    let cooling = format!("cooling-{stamp}");
    a.cooldown_provider(
        &cooling,
        now + Duration::from_secs(42),
        CooldownReason::RateLimited,
    )
    .await;

    assert_eq!(
        b.soonest_reset(&[&never_cooled], now).await,
        None,
        "a member with no cooldown row has no reset"
    );
    let reset = b
        .soonest_reset(&[&never_cooled, &cooling], now)
        .await
        .expect("the cooling member's reset is reported");
    // The stored instant is truncated to microseconds on its way in,
    // so the remaining time is 42 s up to that truncation.
    assert!(
        reset > Duration::from_secs(41) && reset <= Duration::from_secs(42),
        "the reset is the cooling member's remaining time, got {reset:?}"
    );
}

/// The instant as Postgres hands it back: a `TIMESTAMPTZ` keeps the whole
/// microseconds of what was written.
fn at_micros(at: OffsetDateTime) -> i128 {
    at.unix_timestamp_nanos().div_euclid(1_000)
}

/// What one replica rests, the other lists with the reason, earliest
/// recovery first. An earlier reset leaves the later one and its reason
/// standing; a reset that has passed is not listed.
#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn resting_cooldowns_cross_replicas_with_their_reason() {
    let store = store().await;
    let a = PostgresCooldowns::new(store.clone());
    let b = PostgresCooldowns::new(store);
    let now = OffsetDateTime::now_utc();
    let second = Duration::from_secs(1);
    let name = format!("member-{}", now.unix_timestamp_nanos());
    // The database is shared with every other test's rows: read this
    // member's alone.
    let ours = |resting: Vec<RestingCooldown>| -> Vec<RestingCooldown> {
        resting
            .into_iter()
            .filter(|entry| entry.provider == name)
            .collect()
    };
    let pairs = |rows: &[RestingCooldown]| -> Vec<(Option<String>, Option<CooldownReason>)> {
        rows.iter()
            .map(|entry| (entry.credential_id.clone(), entry.reason))
            .collect()
    };
    let key_first = [
        (Some("key-0".to_owned()), Some(CooldownReason::AuthRejected)),
        (None, Some(CooldownReason::RateLimited)),
    ];

    a.cooldown_provider(&name, now + 30 * second, CooldownReason::RateLimited)
        .await;
    a.cooldown_credential(
        &name,
        "key-0",
        now + 10 * second,
        CooldownReason::AuthRejected,
    )
    .await;
    let listed = ours(b.resting(now).await);
    assert_eq!(
        pairs(&listed),
        key_first,
        "the key recovers first, each with the reason of its failure"
    );
    assert_eq!(
        listed
            .iter()
            .map(|entry| at_micros(entry.until))
            .collect::<Vec<_>>(),
        [at_micros(now + 10 * second), at_micros(now + 30 * second)]
    );

    a.cooldown_provider(&name, now + 5 * second, CooldownReason::UpstreamError)
        .await;
    assert_eq!(
        pairs(&ours(b.resting(now).await)),
        key_first,
        "an earlier reset replaces neither the later one nor its reason"
    );

    assert!(
        ours(b.resting(now + 31 * second).await).is_empty(),
        "nothing of the member rests once every reset has passed"
    );
}

#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn a_pin_recorded_by_one_replica_holds_on_another_until_the_purge_drops_it() {
    // Two pools over one database: another replica, or this one after a
    // restart.
    let db = store().await;
    let a = PostgresAffinity::new(db.clone());
    let b = PostgresAffinity::new(store().await);
    let now = OffsetDateTime::now_utc();
    let stamp = now.unix_timestamp_nanos();
    let session = format!("sess-{stamp}");
    let stale = format!("sess-stale-{stamp}");
    let worth = AffinityConfig {
        sticky: true,
        pin_after_cache_tokens: Some(1024),
        ..Default::default()
    };
    let forever = AffinityConfig {
        sticky: true,
        ..Default::default()
    };

    assert_eq!(b.pinned(&session, &worth, now).await, None);
    a.record(&session, "member", 2000, now).await;
    assert_eq!(
        b.pinned(&session, &worth, now).await.as_deref(),
        Some("member"),
        "the other replica holds the session to the member"
    );
    b.record(&session, "other", 10, now).await;
    assert_eq!(
        a.pinned(&session, &worth, now).await,
        None,
        "the later record replaced the pin: ten cache tokens are not worth one"
    );
    a.record(&session, "member", 2000, now).await;

    // A pin whose member last served two days ago is gone after a purge;
    // the fresh one stays.
    a.record(&stale, "member", 0, now - Duration::from_secs(48 * 3600))
        .await;
    assert_eq!(
        b.pinned(&stale, &forever, now).await.as_deref(),
        Some("member")
    );
    db.purge_expired().await.expect("the purge runs");
    assert_eq!(
        b.pinned(&stale, &forever, now).await,
        None,
        "the purge dropped the stale pin"
    );
    assert_eq!(
        b.pinned(&session, &worth, now).await.as_deref(),
        Some("member"),
        "a fresh pin stays"
    );
}

#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn usage_events_append_to_the_shared_table() {
    let store = store().await;
    let bus = Arc::new(PostgresEventBus::new(store.clone()));
    let marker = format!(
        "req-close-{}",
        OffsetDateTime::now_utc().unix_timestamp_nanos()
    );
    let event = |request_id: String| {
        ProxyEvent::RequestReceived(RequestReceived {
            request_id,
            timestamp: OffsetDateTime::now_utc(),
            caller: marker.clone(),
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
    for index in 0..20 {
        bus.emit(&event(format!("{marker}-{index}")));
    }
    // close is a blocking flush (the production shutdown wraps it in
    // spawn_blocking the same way): when it returns, everything queued
    // is in the table, with no polling.
    let closing = Arc::clone(&bus);
    tokio::task::spawn_blocking(move || closing.close())
        .await
        .expect("close task");
    assert_eq!(
        store
            .count_usage_events_where("caller", &marker)
            .await
            .expect("count the flushed events"),
        20,
        "close flushed every queued event before returning"
    );

    // A second close is harmless.
    let closing = Arc::clone(&bus);
    tokio::task::spawn_blocking(move || closing.close())
        .await
        .expect("second close task");

    // Emitting after close drops the event and counts it: the writer is
    // gone, so nothing can land later.
    let dropped = bus.dropped_events();
    bus.emit(&event(format!("{marker}-late")));
    assert_eq!(
        bus.dropped_events(),
        dropped + 1,
        "an event emitted after close is counted as dropped"
    );
    assert_eq!(
        store
            .count_usage_events_where("request_id", &format!("{marker}-late"))
            .await
            .expect("count the late event"),
        0,
        "an event emitted after close never reaches the table"
    );
}

/// Two concurrent `close` calls wait for the same drain: while the
/// writer is blocked on the usage table, neither caller may return,
/// because the queue is not yet flushed. The second caller used to
/// find the done receiver already taken by the first and return at
/// once, while events were still only in the channel.
#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn concurrent_close_calls_wait_for_the_same_drain_on_postgres() {
    let store = store().await;
    let bus = Arc::new(PostgresEventBus::new(store.clone()));
    let marker = format!(
        "req-concurrent-close-{}",
        OffsetDateTime::now_utc().unix_timestamp_nanos()
    );

    // Hold the usage table so the writer cannot land its batch: any
    // close returning now would be returning before the drain.
    let url = test_url().expect("LLM_PROXY_TEST_POSTGRES must be set");
    let mut holder = raw_client(&url).await;
    let held = holder.transaction().await.expect("holder transaction");
    held.execute("LOCK TABLE usage_events IN SHARE ROW EXCLUSIVE MODE", &[])
        .await
        .expect("lock the usage table");

    let event = |index: usize| {
        ProxyEvent::RequestReceived(RequestReceived {
            request_id: format!("{marker}-{index}"),
            timestamp: OffsetDateTime::now_utc(),
            caller: marker.clone(),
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
    for index in 0..20 {
        bus.emit(&event(index));
    }

    let observer = raw_client(&url).await;
    let first = {
        let closing = Arc::clone(&bus);
        tokio::task::spawn_blocking(move || closing.close())
    };
    wait_for_blocked(&observer, 1).await;
    let second = {
        let closing = Arc::clone(&bus);
        tokio::task::spawn_blocking(move || closing.close())
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !first.is_finished(),
        "the first concurrent close returned before the queue drained"
    );
    assert!(
        !second.is_finished(),
        "the second concurrent close returned before the queue drained"
    );

    held.commit().await.expect("release the usage table");
    finishes("first close", first).await;
    finishes("second close", second).await;
    assert_eq!(
        store
            .count_usage_events_where("caller", &marker)
            .await
            .expect("count the flushed events"),
        20,
        "both closes returned only after every queued event landed"
    );
}
/// Per-member output prices in USD per token, for the rekey-repricing
/// mirror of the in-process backend (fix 05-7).
fn reprice_pricing(a_output: &str, b_output: &str) -> HashMap<(String, String), ModelPricing> {
    HashMap::from([
        (
            ("a".to_owned(), "m".to_owned()),
            ModelPricing {
                input: "0".parse().expect("decimal"),
                output: a_output.parse().expect("decimal"),
                ..ModelPricing::default()
            },
        ),
        (
            ("b".to_owned(), "m".to_owned()),
            ModelPricing {
                input: "0".parse().expect("decimal"),
                output: b_output.parse().expect("decimal"),
                ..ModelPricing::default()
            },
        ),
    ])
}

/// The shared database mirrors the in-process reference: a failover to a
/// pricier member grows the day reservation to the new member's estimate,
/// and a reservation that alone would exceed the budget refuses, leaving
/// the lease on its original estimate.
#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn a_rekey_to_a_pricier_member_moves_the_shared_day_reservation() {
    let store = store().await;
    let caller = format!("rekey-{}", OffsetDateTime::now_utc().unix_timestamp_nanos());
    let keys = HashMap::from([(
        caller.clone(),
        llm_proxy_engine::KeyPolicy {
            budget: Some(KeyBudgetConfig {
                usd_per_day: "0.011".parse().expect("decimal"),
                unestimatable: UnestimatableCostPolicy::Reject,
                assumed_max_output_tokens: 100,
            }),
            ..llm_proxy_engine::KeyPolicy::default()
        },
    )]);
    let admission = std::sync::Arc::new(replica_admission(
        keys,
        reprice_pricing("0.000002", "0.00002"),
        HashMap::new(),
        store,
    ));

    // a's estimate (0.001) fits twice; the lease then fails over to b,
    // whose estimate (0.01) fills the budget exactly.
    let first = admission
        .reserve(&claim_on(&caller, "a"))
        .await
        .expect("a's estimate fits");
    admission
        .reserve(&claim_on(&caller, "a"))
        .await
        .expect("a's estimate fits twice");

    admission
        .rekey(&first, "b", "m")
        .await
        .expect("b's pricier estimate still fits once");

    let refused = admission
        .reserve(&claim_on(&caller, "a"))
        .await
        .expect_err("a's estimate no longer fits beside b's");
    assert_eq!(refused.status_code(), 402);

    // Settlement releases what the lease now holds: b's estimate. The
    // settlement write is fire-and-forget, so poll until the refund lands.
    admission.settle(
        &first,
        &AdmissionOutcome {
            succeeded: false,
            usage: None,
            cost: None,
        },
    );
    let released = async {
        loop {
            if admission.reserve(&claim_on(&caller, "a")).await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), released)
        .await
        .expect("the refund released b's re-priced estimate");
}

#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn a_rekey_that_would_exceed_the_shared_budget_is_refused() {
    let store = store().await;
    let caller = format!(
        "rekey-refused-{}",
        OffsetDateTime::now_utc().unix_timestamp_nanos()
    );
    let keys = HashMap::from([(
        caller.clone(),
        llm_proxy_engine::KeyPolicy {
            budget: Some(KeyBudgetConfig {
                usd_per_day: "0.01".parse().expect("decimal"),
                unestimatable: UnestimatableCostPolicy::Reject,
                assumed_max_output_tokens: 100,
            }),
            ..llm_proxy_engine::KeyPolicy::default()
        },
    )]);
    let admission = std::sync::Arc::new(replica_admission(
        keys,
        reprice_pricing("0.000002", "0.00004"),
        HashMap::new(),
        store,
    ));

    let ticket = admission
        .reserve(&claim_on(&caller, "a"))
        .await
        .expect("a's estimate fits");
    let refused = admission
        .rekey(&ticket, "b", "m")
        .await
        .expect_err("b's estimate alone would exceed the budget");
    assert!(matches!(refused, EngineError::BudgetExhausted { .. }));

    // Nothing moved: a's estimate still fits beside the untouched
    // reservation.
    admission
        .reserve(&claim_on(&caller, "a"))
        .await
        .expect("a's estimate still fits beside the untouched reservation");

    // Settlement releases the original estimate, not b's; poll until the
    // fire-and-forget write lands.
    admission.settle(
        &ticket,
        &AdmissionOutcome {
            succeeded: false,
            usage: None,
            cost: None,
        },
    );
    let released = async {
        loop {
            if admission.reserve(&claim_on(&caller, "a")).await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), released)
        .await
        .expect("the refund released the original estimate");
}

/// Two callers failing over in opposite directions at the same moment
/// (A -> B and B -> A) must never deadlock each other: the member and
/// model slot rows a rekey touches are taken in one deterministic order,
/// so the two transactions queue instead of waiting in a cycle. The
/// advisory caller lock cannot help here - it serialises only
/// transactions of the same caller - so fresh callers and members per
/// round keep every round a genuine cross-caller race. On the old
/// argument-order code Postgres aborts one rekey with a deadlock
/// (SQLSTATE 40P01), surfacing as an Internal engine error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn concurrent_cross_caller_rekeys_never_deadlock() {
    let store = store().await;
    let nonce = OffsetDateTime::now_utc().unix_timestamp_nanos();
    for round in 0..50 {
        let caller_a = format!("rekey-race-a-{nonce}-{round}");
        let caller_b = format!("rekey-race-b-{nonce}-{round}");
        let member_a = format!("rekey-race-member-a-{nonce}-{round}");
        let member_b = format!("rekey-race-member-b-{nonce}-{round}");
        let price = || ModelPricing {
            input: "0.001".parse().expect("decimal"),
            output: "0.001".parse().expect("decimal"),
            ..ModelPricing::default()
        };
        let pricing = HashMap::from([
            ((member_a.clone(), "m".to_owned()), price()),
            ((member_b.clone(), "m".to_owned()), price()),
        ]);
        let caps = HashMap::from([
            (
                member_a.clone(),
                (Some(10_u32), HashMap::from([("m".to_owned(), 10_u32)])),
            ),
            (
                member_b.clone(),
                (Some(10_u32), HashMap::from([("m".to_owned(), 10_u32)])),
            ),
        ]);
        let keys = HashMap::from([
            (caller_a.clone(), KeyPolicy::default()),
            (caller_b.clone(), KeyPolicy::default()),
        ]);
        let admission = Arc::new(replica_admission(keys, pricing, caps, store.clone()));
        let ticket_a = admission
            .reserve(&claim_on(&caller_a, &member_a))
            .await
            .expect("caller A holds a lease on member A");
        let ticket_b = admission
            .reserve(&claim_on(&caller_b, &member_b))
            .await
            .expect("caller B holds a lease on member B");

        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let to_b = {
            let admission = Arc::clone(&admission);
            let barrier = Arc::clone(&barrier);
            let member_b = member_b.clone();
            tokio::spawn(async move {
                barrier.wait().await;
                admission.rekey(&ticket_a, &member_b, "m").await
            })
        };
        let to_a = {
            let admission = Arc::clone(&admission);
            let member_a = member_a.clone();
            tokio::spawn(async move {
                barrier.wait().await;
                admission.rekey(&ticket_b, &member_a, "m").await
            })
        };
        for (what, handle) in [("A->B", to_b), ("B->A", to_a)] {
            let result = tokio::time::timeout(Duration::from_secs(30), handle)
                .await
                .unwrap_or_else(|_| panic!("round {round}: rekey {what} never finished"))
                .expect("rekey task");
            assert!(
                result.is_ok(),
                "round {round}: concurrent cross-caller rekey {what} must succeed, got {result:?}"
            );
        }
    }
}
/// Parity with the Redis store: a lease reserved under a policy with no
/// `tpm` limit never added its estimate to the minute's token counter,
/// so settling it must not subtract that estimate either - doing so eats
/// tokens another same-minute lease reserved under a `tpm` limit. The
/// policy changes between reserve and settle here (two replicas over one
/// store, the second carrying the limit), which is the case the Redis
/// store zeroes `reserved_tokens` for unless the key had `tpm`.
#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn settling_a_lease_without_tpm_does_not_eat_another_leases_tokens() {
    let store = store().await;
    let backend = PostgresAdmissionBackend::new(store.clone());
    let caller = format!(
        "tpm-parity-{}",
        OffsetDateTime::now_utc().unix_timestamp_nanos()
    );
    let (_now, clock) = sunday_clock();
    let with_clock = |admission: llm_proxy_engine::PolicyAdmission| {
        admission.with_clock({
            let clock = Arc::clone(&clock);
            move || clock()
        })
    };
    let no_tpm = with_clock(replica_admission(
        HashMap::from([(caller.clone(), KeyPolicy::default())]),
        pricing(),
        HashMap::new(),
        store.clone(),
    ));
    let with_tpm = with_clock(replica_admission(
        HashMap::from([(
            caller.clone(),
            KeyPolicy {
                limits: KeyWindowLimits {
                    tpm: Some(150),
                    ..KeyWindowLimits::default()
                },
                ..KeyPolicy::default()
            },
        )]),
        pricing(),
        HashMap::new(),
        store.clone(),
    ));
    // 50 in + 50 out = 100 reserved tokens per claim.
    let full = AdmissionClaim {
        estimated_input_tokens: 50,
        max_output_tokens: Some(50),
        ..claim(&caller)
    };

    let untracked = no_tpm
        .reserve(&full)
        .await
        .expect("a lease under the policy with no tpm limit");
    let tracked = with_tpm
        .reserve(&full)
        .await
        .expect("100 of the 150 tpm reserved by the tracked lease");
    drop(tracked);

    // Settle the untracked lease with no usage: it reserved nothing in
    // the minute counter, so the tracked lease's 100 must still stand.
    backend
        .settle_async(
            untracked.lease.as_ref().expect("a lease"),
            &Settlement {
                now: clock(),
                succeeded: false,
                usage_tokens: None,
                charged_usd: None,
            },
        )
        .await
        .expect("settle the untracked lease");

    let (message, _) = refusal_of(with_tpm.reserve(&full).await);
    assert!(
        message.contains("tpm limit 150"),
        "the tracked lease's tokens must survive the untracked settle: {message}"
    );
}

/// When the bucket current at settlement cannot be placed (here: a hold
/// whose window name this build does not know, as a mixed-version fleet
/// can hold), settlement still releases the hold into the bucket it was
/// taken in - the lease rows are already deleted, so nothing else ever
/// releases it. The usage itself is not charged to any window.
#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn settling_with_an_unplaceable_bucket_releases_the_hold_it_took() {
    let store = store().await;
    let backend = PostgresAdmissionBackend::new(store.clone());
    let caller = format!(
        "unplaced-{}",
        OffsetDateTime::now_utc().unix_timestamp_nanos()
    );
    let started = OffsetDateTime::now_utc();
    let clock: Arc<dyn Fn() -> OffsetDateTime + Send + Sync> = Arc::new(move || started);
    let admission = replica_admission(
        with_windows(
            &caller,
            vec![window(
                LimitWindow::Cycle { seconds: 5 * 3_600 },
                WindowMetric::Tokens,
                100,
            )],
        ),
        pricing(),
        HashMap::new(),
        store.clone(),
    )
    .with_clock({
        let clock = Arc::clone(&clock);
        move || clock()
    });
    let full = AdmissionClaim {
        estimated_input_tokens: 50,
        max_output_tokens: Some(50),
        ..claim(&caller)
    };
    let ticket = admission
        .reserve(&full)
        .await
        .expect("100 of 100 window tokens held");
    let lease = ticket.lease.as_ref().expect("a lease").as_str().to_owned();

    // Rename this hold and its counter row to a window name this build
    // cannot place, as a lease written by another build would look.
    let url = test_url().expect("LLM_PROXY_TEST_POSTGRES must be set");
    let client = raw_client(&url).await;
    let renamed = client
        .execute(
            "UPDATE admission_lease_windows SET window_name = 'cycle-unplaceable' \
             WHERE lease_id = CAST($1::text AS uuid)",
            &[&lease],
        )
        .await
        .expect("rename the lease hold");
    assert_eq!(renamed, 1, "exactly this lease's hold was renamed");
    let renamed = client
        .execute(
            "UPDATE admission_windows SET window_name = 'cycle-unplaceable' \
             WHERE caller = $1 AND window_name = 'cycle-18000'",
            &[&caller],
        )
        .await
        .expect("rename the counter row");
    assert_eq!(renamed, 1, "exactly this caller's bucket was renamed");

    backend
        .settle_async(
            ticket.lease.as_ref().expect("a lease"),
            &Settlement {
                now: started,
                succeeded: true,
                usage_tokens: Some(10),
                charged_usd: None,
            },
        )
        .await
        .expect("settle succeeds despite the unplaceable bucket");

    let row = client
        .query_one(
            "SELECT tokens FROM admission_windows \
             WHERE caller = $1 AND window_name = 'cycle-unplaceable'",
            &[&caller],
        )
        .await
        .expect("read the bucket the hold was taken in");
    assert_eq!(
        row.get::<_, i64>(0),
        0,
        "the hold is released into its own bucket and the unplaceable usage is not charged"
    );
}

/// A failover that changes only the model on the same member must not
/// be refused at the member cap: the lease already holds that
/// member's sole slot, its net in-flight count does not change, and
/// taking the same row twice (acquire then release) would read as a
/// second slot briefly held.
#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn a_same_member_rekey_at_the_member_cap_succeeds_on_postgres() {
    let store = store().await;
    let backend = PostgresAdmissionBackend::new(store.clone());
    let nonce = OffsetDateTime::now_utc().unix_timestamp_nanos();
    let caller = format!("rekey-same-member-{nonce}");
    let member = format!("rekey-same-member-owner-{nonce}");
    let price = || ModelPricing {
        input: "0.001".parse().expect("decimal"),
        output: "0.001".parse().expect("decimal"),
        ..ModelPricing::default()
    };
    let pricing = HashMap::from([
        ((member.clone(), "m".to_owned()), price()),
        ((member.clone(), "m2".to_owned()), price()),
    ]);
    let caps = HashMap::from([(member.clone(), (Some(1_u32), HashMap::new()))]);
    let admission = Arc::new(replica_admission(
        HashMap::from([(caller.clone(), KeyPolicy::default())]),
        pricing,
        caps,
        store,
    ));

    let ticket = admission
        .reserve(&claim_on(&caller, &member))
        .await
        .expect("the lease holds the member's only slot");
    admission
        .rekey(&ticket, &member, "m2")
        .await
        .expect("a same-member rekey at the cap is a no-op for the member slot");

    // The slot is still held exactly once: a second reserve on the
    // member is refused at the cap.
    let refused = admission
        .reserve(&claim_on(&caller, &member))
        .await
        .expect_err("the member slot is still held after the rekey");
    assert!(matches!(refused, EngineError::Overloaded { .. }));

    // Settling releases it, and the member can be reserved again.
    backend
        .settle_async(
            ticket.lease.as_ref().expect("a lease"),
            &Settlement {
                now: OffsetDateTime::now_utc(),
                succeeded: false,
                usage_tokens: None,
                charged_usd: None,
            },
        )
        .await
        .expect("settle the rekeyed lease");
    admission
        .reserve(&claim_on(&caller, &member))
        .await
        .expect("settlement released the member slot");
}
/// One budget-window demand over the whole key, in the backend's units.
fn window_demand(
    window: LimitWindow,
    metric: WindowMetric,
    max: u64,
    reserved: u64,
) -> WindowDemand {
    WindowDemand {
        window,
        scope: Arc::from(""),
        metric,
        max,
        reserved,
    }
}

fn cost_day(max: u64, reserved: u64) -> WindowDemand {
    window_demand(LimitWindow::Day, WindowMetric::Cost, max, reserved)
}

fn cost_week(max: u64, reserved: u64) -> WindowDemand {
    window_demand(LimitWindow::Week, WindowMetric::Cost, max, reserved)
}

fn tokens_day(max: u64, reserved: u64) -> WindowDemand {
    window_demand(LimitWindow::Day, WindowMetric::Tokens, max, reserved)
}

/// One backend reservation on the given member and model "m", carrying
/// only the given budget windows.
fn backend_demand<'a>(
    now: OffsetDateTime,
    caller: &'a str,
    member: &'a str,
    windows: &'a [WindowDemand],
) -> ReservationDemand<'a> {
    ReservationDemand {
        now,
        caller,
        member,
        model: "m",
        rpm: None,
        tpm: None,
        rpd: None,
        budget_usd_per_day: None,
        estimate_usd: None,
        reserved_tokens: 0,
        member_cap: None,
        model_cap: None,
        windows,
    }
}

/// Settles a lease as a failed request that charged nothing, without
/// waiting on the fire-and-forget trait method.
async fn settle_failed_backend(
    backend: &PostgresAdmissionBackend,
    lease: &LeaseId,
    now: OffsetDateTime,
) {
    backend
        .settle_async(
            lease,
            &Settlement {
                now,
                succeeded: false,
                usage_tokens: None,
                charged_usd: None,
            },
        )
        .await
        .expect("settle the lease");
}

/// The Postgres mirror of the in-memory backend's re-pricing contract: a
/// growth past the cap is refused with nothing moved, a shrink and the
/// restore of the original amount always succeed, and a growth within
/// the cap is released in full by a later settlement.
#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn rekey_windows_growth_refusal_shrink_and_restore_are_atomic_on_postgres() {
    let backend = PostgresAdmissionBackend::new(store().await);
    let caller = format!(
        "rekeywin-{}",
        OffsetDateTime::now_utc().unix_timestamp_nanos()
    );
    let now = OffsetDateTime::now_utc();
    let held = cost_day(100_000, 10_000);
    let lease = backend
        .admit(&backend_demand(
            now,
            &caller,
            "a",
            std::slice::from_ref(&held),
        ))
        .await
        .expect("the first hold fits");

    let refused = backend
        .rekey_windows(&lease, &[cost_day(100_000, 200_000)])
        .await
        .expect_err("growth past the cap must refuse");
    assert!(matches!(refused, EngineError::BudgetExhausted { .. }));
    let probe = backend
        .admit(&backend_demand(
            now,
            &caller,
            "a",
            &[cost_day(100_000, 90_000)],
        ))
        .await
        .expect("the refused growth left the original hold unchanged");
    settle_failed_backend(&backend, &probe, now).await;

    backend
        .rekey_windows(&lease, &[cost_day(100_000, 5_000)])
        .await
        .expect("a shrink always succeeds");
    let probe = backend
        .admit(&backend_demand(
            now,
            &caller,
            "a",
            &[cost_day(100_000, 95_000)],
        ))
        .await
        .expect("the shrunk hold leaves the full remainder");
    settle_failed_backend(&backend, &probe, now).await;
    backend
        .rekey_windows(&lease, std::slice::from_ref(&held))
        .await
        .expect("restoring the original hold succeeds");

    backend
        .rekey_windows(&lease, &[cost_day(100_000, 30_000)])
        .await
        .expect("growth within the cap succeeds");
    settle_failed_backend(&backend, &lease, now).await;
    let probe = backend
        .admit(&backend_demand(
            now,
            &caller,
            "a",
            &[cost_day(100_000, 100_000)],
        ))
        .await
        .expect("settlement released the re-priced hold in full");
    settle_failed_backend(&backend, &probe, now).await;
}

/// A tokens hold re-prices against the window's combined used-plus-held
/// counter exactly as a cost hold does against spent plus reserved: a
/// growth past the cap is refused (as the rate refusal tokens admit
/// returns), and a growth within it is released in full at settlement.
#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn rekey_windows_grows_a_tokens_hold_and_settle_releases_it_on_postgres() {
    let backend = PostgresAdmissionBackend::new(store().await);
    let caller = format!(
        "rekeywin-tokens-{}",
        OffsetDateTime::now_utc().unix_timestamp_nanos()
    );
    let now = OffsetDateTime::now_utc();
    let held = tokens_day(100_000, 10_000);
    let lease = backend
        .admit(&backend_demand(
            now,
            &caller,
            "a",
            std::slice::from_ref(&held),
        ))
        .await
        .expect("the first hold fits");

    let refused = backend
        .rekey_windows(&lease, &[tokens_day(100_000, 200_000)])
        .await
        .expect_err("growth past the cap must refuse");
    assert!(matches!(refused, EngineError::RateLimited { .. }));

    backend
        .rekey_windows(&lease, &[tokens_day(100_000, 30_000)])
        .await
        .expect("growth within the cap succeeds");
    settle_failed_backend(&backend, &lease, now).await;
    let probe = backend
        .admit(&backend_demand(
            now,
            &caller,
            "a",
            &[tokens_day(100_000, 100_000)],
        ))
        .await
        .expect("settlement released the re-priced tokens hold in full");
    settle_failed_backend(&backend, &probe, now).await;
}

/// The whole move is refused when any one window would overflow: the
/// day growth, which fits its own window, must not move either.
#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn rekey_windows_refuses_the_whole_move_when_any_window_would_overflow_on_postgres() {
    let backend = PostgresAdmissionBackend::new(store().await);
    let caller = format!(
        "rekeywin-multi-{}",
        OffsetDateTime::now_utc().unix_timestamp_nanos()
    );
    let now = OffsetDateTime::now_utc();
    let day = cost_day(100_000, 10_000);
    let week = cost_week(50_000, 10_000);
    let lease = backend
        .admit(&backend_demand(now, &caller, "a", &[day, week]))
        .await
        .expect("both holds fit");

    let refused = backend
        .rekey_windows(
            &lease,
            &[cost_day(100_000, 90_000), cost_week(50_000, 60_000)],
        )
        .await
        .expect_err("the week window refuses the move");
    assert!(matches!(refused, EngineError::BudgetExhausted { .. }));

    let probe = backend
        .admit(&backend_demand(
            now,
            &caller,
            "a",
            &[cost_day(100_000, 20_000), cost_week(50_000, 40_000)],
        ))
        .await
        .expect("no hold moved");
    settle_failed_backend(&backend, &probe, now).await;
    settle_failed_backend(&backend, &lease, now).await;
}

/// An unknown lease is logged and ignored, exactly as rekey treats
/// one: the call the failover ladder makes on a purged lease must not
/// surface as a failure.
#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn rekey_windows_for_an_unknown_lease_is_a_noop_on_postgres() {
    let backend = PostgresAdmissionBackend::new(store().await);
    let unknown = LeaseId::new("00000000-0000-0000-0000-000000000001");
    backend
        .rekey_windows(&unknown, &[cost_day(100_000, 10_000)])
        .await
        .expect("an unknown lease is a no-op");
}

/// The sequence a failover drives, end to end on the shared store:
/// admit on the first member, re-price the cost hold, move the slots
/// to the second member, then settle - after which the window holds
/// nothing, the slots are released on the new member, and the whole
/// window can be held again.
#[tokio::test]
#[ignore = "needs a live Postgres; set LLM_PROXY_TEST_POSTGRES"]
async fn admit_rekey_windows_rekey_settle_leaves_no_held_counters_on_postgres() {
    let store = store().await;
    let backend = PostgresAdmissionBackend::new(store.clone());
    let nonce = OffsetDateTime::now_utc().unix_timestamp_nanos();
    let caller = format!("rekeywin-seq-{nonce}");
    let member_a = format!("rekeywin-seq-a-{nonce}");
    let member_b = format!("rekeywin-seq-b-{nonce}");
    let now = OffsetDateTime::now_utc();

    let held = cost_day(100_000, 10_000);
    let mut demand = backend_demand(now, &caller, &member_a, std::slice::from_ref(&held));
    demand.member_cap = Some(10);
    demand.model_cap = Some(10);
    let lease = backend.admit(&demand).await.expect("the first hold fits");

    backend
        .rekey_windows(&lease, &[cost_day(100_000, 25_000)])
        .await
        .expect("growth within the cap succeeds");
    backend
        .rekey(&lease, &member_b, "m", Some(10), Some(10), None, None)
        .await
        .expect("the slot move succeeds");
    settle_failed_backend(&backend, &lease, now).await;

    let url = test_url().expect("LLM_PROXY_TEST_POSTGRES must be set");
    let client = raw_client(&url).await;
    let row = client
        .query_one(
            "SELECT spent_usd, reserved_usd FROM admission_windows WHERE caller = $1 AND window_name = 'day'",
            &[&caller],
        )
        .await
        .expect("read the window the hold was taken in");
    assert_eq!(
        (row.get::<_, i64>(0), row.get::<_, i64>(1)),
        (0, 0),
        "settlement released the re-priced hold and charged nothing"
    );
    for member in [&member_a, &member_b] {
        let row = client
            .query_one(
                "SELECT count FROM admission_inflight_members WHERE member = $1",
                &[member],
            )
            .await
            .expect("read the member slot");
        assert_eq!(
            row.get::<_, i64>(0),
            0,
            "no in-flight slot remains on {member}"
        );
    }
    let remaining = client
        .query_one(
            "SELECT count(*) FROM admission_leases WHERE caller = $1",
            &[&caller],
        )
        .await
        .expect("count the caller's leases");
    assert_eq!(remaining.get::<_, i64>(0), 0, "the lease is settled away");

    let probe = backend
        .admit(&backend_demand(
            now,
            &caller,
            &member_b,
            &[cost_day(100_000, 100_000)],
        ))
        .await
        .expect("settlement released the re-priced hold in full");
    settle_failed_backend(&backend, &probe, now).await;
}
