//! Plan 09 step 1's done-when, run against the real RESP wire protocol:
//! two instances sharing the replica stores enforce one budget between
//! them, share rate windows and cooldowns, and append to one usage
//! stream. The server on the other side of the socket is the in-repo
//! minimal one in `support/` (no Redis binary exists in this
//! environment).

#![cfg(test)]

mod support;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use redis::AsyncCommands;

use llm_proxy_core::{
    AffinityConfig, KeyBudgetConfig, KeyWindowLimits, ModelPricing, UnestimatableCostPolicy,
    WindowMetric,
};
use llm_proxy_engine::{
    Admission, AdmissionBackend, AdmissionClaim, AdmissionOutcome, Affinity, CooldownReason,
    Cooldowns, EngineError, KeyPolicy, LeaseId, LimitWindow, PolicyAdmission, RestingCooldown,
    Settlement, WindowDemand, WindowRule,
};
use llm_proxy_storage::{EventBus, ProxyEvent};
use llm_proxy_store_redis::{
    RedisAdmissionBackend, RedisAffinity, RedisCooldowns, RedisEventBus, RedisStore,
    replica_admission,
};
use support::TestRedis;
use time::OffsetDateTime;

fn claim<'a>(caller: &'a str, member: &'a str, model: &'a str) -> AdmissionClaim<'a> {
    AdmissionClaim {
        caller,
        provider: member,
        member,
        model,
        requested_model: model,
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

fn budgeted(usd: &str) -> HashMap<String, KeyPolicy> {
    HashMap::from([(
        "key".to_owned(),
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

fn windowed(rpm: u32, tpm: u64) -> HashMap<String, KeyPolicy> {
    HashMap::from([(
        "key".to_owned(),
        KeyPolicy {
            limits: KeyWindowLimits {
                rpm: Some(rpm),
                tpm: Some(tpm),
                rpd: None,
            },
            ..KeyPolicy::default()
        },
    )])
}

fn caps(total: u32) -> HashMap<String, (Option<u32>, HashMap<String, u32>)> {
    HashMap::from([("p".to_owned(), (Some(total), HashMap::new()))])
}

fn budgeted_with_tpm(usd: &str, tpm: u64) -> HashMap<String, KeyPolicy> {
    HashMap::from([(
        "key".to_owned(),
        KeyPolicy {
            limits: KeyWindowLimits {
                rpm: None,
                tpm: Some(tpm),
                rpd: None,
            },
            budget: Some(KeyBudgetConfig {
                usd_per_day: usd.parse().expect("decimal"),
                unestimatable: UnestimatableCostPolicy::Reject,
                assumed_max_output_tokens: 100,
            }),
            ..KeyPolicy::default()
        },
    )])
}

fn day_stamp(now: OffsetDateTime) -> String {
    format!(
        "{:04}{:02}{:02}",
        now.year(),
        u8::from(now.month()),
        now.day()
    )
}

/// Unix-ms exactly as the cooldown store serializes a reset.
fn unix_ms_of(at: OffsetDateTime) -> i64 {
    i64::try_from(at.unix_timestamp_nanos().div_euclid(1_000_000)).expect("unix ms fits i64")
}

/// Polls until `key` reads `value`, or the wait runs out.
async fn wait_for_value(server: &TestRedis, key: &str, value: &str) {
    let landed = async {
        loop {
            if server.get(key).as_deref() == Some(value) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), landed)
        .await
        .unwrap_or_else(|_| panic!("counter {key} becomes {value}"));
}

/// Settles `ticket` billed at `total` USD for 50 in / 50 out, the shape
/// the cost-window tests share.
fn settle_billed(
    admission: &PolicyAdmission,
    ticket: &llm_proxy_engine::AdmissionTicket,
    total: &str,
) {
    let usage = llm_proxy_protocol::core::Usage {
        input_tokens: 50,
        output_tokens: 50,
        ..llm_proxy_protocol::core::Usage::default()
    };
    let cost = llm_proxy_protocol::core::Cost {
        input: "0".parse().expect("decimal"),
        output: "0".parse().expect("decimal"),
        cache_creation: "0".parse().expect("decimal"),
        cache_read: "0".parse().expect("decimal"),
        reasoning: "0".parse().expect("decimal"),
        total: total.parse().expect("decimal"),
    };
    admission.settle(
        ticket,
        &AdmissionOutcome {
            succeeded: true,
            usage: Some(&usage),
            cost: Some(&cost),
        },
    );
}

/// What a refused cost-window claim must leave behind: the spent and
/// reserved counters as they stood, `holds` live holds listed, and a
/// refusal message naming every part of `message_parts`.
struct RefusalExpectation<'a> {
    spent: &'a str,
    reserved: &'a str,
    holds: usize,
    message_parts: &'a [&'a str],
}

/// Asserts one claim of `request` is refused by the cost window in a
/// single `EVAL`, naming what it counted, and taking and listing
/// nothing: both counters and the hold list are as they stood.
async fn assert_cost_refusal_leaks_no_hold(
    server: &TestRedis,
    admission: &PolicyAdmission,
    request: &AdmissionClaim<'_>,
    spent_key: &str,
    reserved_key: &str,
    expected: RefusalExpectation<'_>,
) {
    let client = redis::Client::open(server.url()).expect("client");
    let mut raw = client
        .get_multiplexed_async_connection()
        .await
        .expect("raw connection");
    let holds_before: HashMap<String, i64> = raw
        .hgetall(format!("{reserved_key}:held"))
        .await
        .expect("hold list");
    assert_eq!(
        holds_before.len(),
        expected.holds,
        "live holds stand: {holds_before:?}"
    );

    server.start_command_log();
    let (message, _) = refusal_of(admission.reserve(request).await);
    let log = server.take_command_log();
    assert_eq!(
        log.iter().filter(|name| name.as_str() == "EVAL").count(),
        1,
        "the refusing cost check is one EVAL round trip, got {log:?}"
    );
    for part in expected.message_parts {
        assert!(
            message.contains(part),
            "the refusal names {part:?} it counted: {message}"
        );
    }
    assert_eq!(
        server.get(reserved_key).as_deref(),
        Some(expected.reserved),
        "the refusal took nothing from the reserved counter"
    );
    assert_eq!(
        server.get(spent_key).as_deref(),
        Some(expected.spent),
        "the refusal took nothing from the spent counter"
    );
    let holds_after: HashMap<String, i64> = raw
        .hgetall(format!("{reserved_key}:held"))
        .await
        .expect("hold list");
    assert_eq!(
        holds_after, holds_before,
        "the refusal leaked no hold and listed none"
    );
}

/// Sum of the named counters in one traced snapshot; a missing key counts 0.
fn exposure(snapshot: &BTreeMap<String, String>, keys: &[&str]) -> i64 {
    keys.iter()
        .map(|key| {
            snapshot
                .get(*key)
                .and_then(|value| value.parse::<i64>().ok())
                .unwrap_or(0)
        })
        .sum()
}

/// The done-when of plan 09 step 1: two replica admissions over one
/// shared store enforce one budget between them — concurrently, each
/// holding its own connection.
#[tokio::test]
async fn two_instances_sharing_the_store_enforce_one_budget_between_them() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "test")
        .await
        .expect("connect");
    let replica_a = Arc::new(replica_admission(
        budgeted("2.5"),
        pricing(),
        HashMap::new(),
        store.clone(),
    ));
    let replica_b = Arc::new(replica_admission(
        budgeted("2.5"),
        pricing(),
        HashMap::new(),
        store,
    ));

    // Five concurrent claims, each reserving 1 USD against a 2.5 USD
    // budget, split across both replicas. At most two can be admitted.
    let mut handles = Vec::new();
    for index in 0..5 {
        let admission = if index % 2 == 0 {
            Arc::clone(&replica_a)
        } else {
            Arc::clone(&replica_b)
        };
        handles.push(tokio::spawn(async move {
            admission.reserve(&claim("key", "p", "m")).await.ok()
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
        "the shared budget bounds both replicas together"
    );

    // Refunding one admitted reservation on replica a releases budget the
    // other replica can then take — once the fire-and-forget settlement
    // write lands.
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
            if replica_b.reserve(&claim("key", "p", "m")).await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), released)
        .await
        .expect("a refund on one replica releases budget on the other");
}

#[tokio::test]
async fn rate_windows_are_shared_across_instances() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "test")
        .await
        .expect("connect");
    let replica_a = replica_admission(
        windowed(2, 100_000),
        pricing(),
        HashMap::new(),
        store.clone(),
    );
    let replica_b = replica_admission(windowed(2, 100_000), pricing(), HashMap::new(), store);

    replica_a
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("1/2 rpm on replica a");
    replica_b
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("2/2 rpm counted across both");
    let refused = replica_a
        .reserve(&claim("key", "p", "m"))
        .await
        .expect_err("the third request in the minute is over the shared window");
    match refused {
        llm_proxy_engine::EngineError::RateLimited {
            message,
            retry_after,
        } => {
            assert!(message.contains("rpm"), "got {message}");
            let wait = retry_after.expect("window reset advised");
            assert!(wait.as_secs() >= 1 && wait.as_secs() <= 60, "got {wait:?}");
        }
        other => panic!("expected a 429, got {other:?}"),
    }
}

fn claim_with_tokens<'a>(
    caller: &'a str,
    input: u64,
    max_output: Option<u64>,
) -> AdmissionClaim<'a> {
    AdmissionClaim {
        caller,
        provider: "p",
        member: "p",
        model: "m",
        requested_model: "m",
        body_hash: "h",
        estimated_input_tokens: input,
        max_output_tokens: max_output,
    }
}

#[tokio::test]
async fn a_tpm_refusal_rolls_back_the_request_counts_it_already_committed() {
    // "A refusal leaves no counter behind" (the backend's contract): the
    // tpm check refuses after the rpm and rpd increments committed, so a
    // budget-busting token demand must not also consume a request slot —
    // or every refused request would inflate rpm and rpd until the client
    // sees spurious 429s.
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "test")
        .await
        .expect("connect");
    let keys = HashMap::from([(
        "key".to_owned(),
        KeyPolicy {
            limits: KeyWindowLimits {
                rpm: Some(2),
                tpm: Some(100),
                rpd: Some(1_000),
            },
            ..KeyPolicy::default()
        },
    )]);
    let admission = replica_admission(keys, pricing(), HashMap::new(), store);

    match admission
        .reserve(&claim_with_tokens("key", 500, Some(500)))
        .await
    {
        Err(llm_proxy_engine::EngineError::RateLimited { message, .. }) => {
            assert!(message.contains("tpm"), "got {message}");
        }
        other => panic!("the oversized token demand must refuse on tpm, got {other:?}"),
    }
    admission
        .reserve(&claim_with_tokens("key", 10, None))
        .await
        .expect("the refusal must not have counted as an admitted request (1/2 rpm)");
    admission
        .reserve(&claim_with_tokens("key", 10, None))
        .await
        .expect("the second counted request still fits (2/2 rpm)");
    match admission.reserve(&claim_with_tokens("key", 10, None)).await {
        Err(llm_proxy_engine::EngineError::RateLimited { message, .. }) => {
            assert!(message.contains("rpm"), "got {message}");
        }
        other => panic!("only the two admitted requests may count against rpm, got {other:?}"),
    }
}

#[tokio::test]
async fn a_budget_refusal_rolls_back_the_window_counts_it_already_committed() {
    // Same contract one check later: a budget-exhausted request refuses
    // after rpm, rpd and the tpm reservation committed, and none of them
    // may stay — budget-exhausted callers must not also burn their rate
    // windows or hold token reservations for the rest of the minute.
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "test")
        .await
        .expect("connect");
    let keys = HashMap::from([(
        "key".to_owned(),
        KeyPolicy {
            limits: KeyWindowLimits {
                rpm: Some(1),
                tpm: Some(10_000),
                rpd: None,
            },
            budget: Some(KeyBudgetConfig {
                usd_per_day: "0.5".parse().expect("decimal"),
                unestimatable: UnestimatableCostPolicy::Reject,
                assumed_max_output_tokens: 100,
            }),
            ..KeyPolicy::default()
        },
    )]);
    let admission = replica_admission(keys, pricing(), HashMap::new(), store);

    // 500 in + 500 out at 0.001/0.001 per token estimates 1 USD against a
    // 0.5 USD budget: the budget check refuses; a 10-token demand with the
    // assumed 100-token output (0.11 USD) still fits it.
    match admission
        .reserve(&claim_with_tokens("key", 500, Some(500)))
        .await
    {
        Err(llm_proxy_engine::EngineError::BudgetExhausted { .. }) => {}
        other => panic!("the unaffordable demand must refuse on budget, got {other:?}"),
    }
    admission
        .reserve(&claim_with_tokens("key", 10, None))
        .await
        .expect("the refusal must not have consumed the only rpm slot");
    match admission.reserve(&claim_with_tokens("key", 10, None)).await {
        Err(llm_proxy_engine::EngineError::RateLimited { message, .. }) => {
            assert!(message.contains("rpm"), "got {message}");
        }
        other => panic!("the second affordable request must refuse on rpm alone, got {other:?}"),
    }
}

#[tokio::test]
async fn concurrency_caps_are_shared_and_released_by_settlement() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "test")
        .await
        .expect("connect");
    let keys = HashMap::from([("anyone".to_owned(), KeyPolicy::default())]);
    let replica_a = replica_admission(keys.clone(), pricing(), caps(1), store.clone());
    let replica_b = replica_admission(keys, pricing(), caps(1), store);

    let ticket = replica_a
        .reserve(&claim("anyone", "p", "m"))
        .await
        .expect("replica a takes the only slot");
    let refused = replica_b
        .reserve(&claim("anyone", "p", "m"))
        .await
        .expect_err("replica b must see the shared slot taken");
    assert!(matches!(
        refused,
        llm_proxy_engine::EngineError::Overloaded { .. }
    ));

    replica_a.settle(
        &ticket,
        &AdmissionOutcome {
            succeeded: false,
            usage: None,
            cost: None,
        },
    );
    let released = async {
        loop {
            if replica_b.reserve(&claim("anyone", "p", "m")).await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), released)
        .await
        .expect("settlement releases the slot for the other replica");
}

#[tokio::test]
async fn cooldowns_written_by_one_replica_are_seen_by_the_other() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "test")
        .await
        .expect("connect");
    let a = RedisCooldowns::new(store.clone());
    let b = RedisCooldowns::new(store);

    let now = OffsetDateTime::now_utc();
    assert!(a.provider_available("member", now).await);
    a.cooldown_provider(
        "member",
        now + Duration::from_secs(30),
        CooldownReason::RateLimited,
    )
    .await;
    assert!(
        !b.provider_available("member", now).await,
        "the other replica sees the cooldown"
    );
    assert!(
        b.provider_available("member", now + Duration::from_secs(31))
            .await
    );

    a.cooldown_credential(
        "member",
        "key-0",
        now + Duration::from_secs(10),
        CooldownReason::AuthRejected,
    )
    .await;
    assert_eq!(
        b.cooling_credentials("member", now).await,
        vec!["key-0".to_owned()],
        "credential cooldowns cross replicas too"
    );
    b.clear_provider("member").await;
    assert!(a.provider_available("member", now).await);
}

/// The unix-ms a record stores for `at`, and the instant a record holding
/// `until_ms` hands back.
fn unix_ms(at: OffsetDateTime) -> i64 {
    at.unix_timestamp_nanos().div_euclid(1_000_000) as i64
}

fn at_ms(until_ms: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(until_ms) * 1_000_000)
        .expect("a stored reset is an instant")
}

fn listed(resting: &[RestingCooldown]) -> Vec<(String, Option<String>, Option<CooldownReason>)> {
    resting
        .iter()
        .map(|entry| {
            (
                entry.provider.clone(),
                entry.credential_id.clone(),
                entry.reason,
            )
        })
        .collect()
}

/// What one replica rests, the other lists with the reason and the instant
/// it recovers, earliest first. An earlier reset leaves the later one and
/// its reason standing; a reset that has passed is not listed.
#[tokio::test]
async fn resting_cooldowns_cross_replicas_with_their_reason() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "test")
        .await
        .expect("connect");
    let a = RedisCooldowns::new(store.clone());
    let b = RedisCooldowns::new(store);
    let now = OffsetDateTime::now_utc();
    let second = Duration::from_secs(1);

    a.cooldown_provider("late", now + 30 * second, CooldownReason::RateLimited)
        .await;
    a.cooldown_credential(
        "late",
        "key-0",
        now + 10 * second,
        CooldownReason::AuthRejected,
    )
    .await;
    a.cooldown_provider("gone", now - second, CooldownReason::UpstreamError)
        .await;

    let resting = b.resting(now).await;
    assert_eq!(
        listed(&resting),
        [
            (
                "late".to_owned(),
                Some("key-0".to_owned()),
                Some(CooldownReason::AuthRejected)
            ),
            ("late".to_owned(), None, Some(CooldownReason::RateLimited)),
        ],
        "the member's key recovers first; the passed reset is left out"
    );
    assert_eq!(
        resting.iter().map(|entry| entry.until).collect::<Vec<_>>(),
        [
            at_ms(unix_ms(now + 10 * second)),
            at_ms(unix_ms(now + 30 * second))
        ]
    );
    // A replica from before reasons were kept still reads the reset key.
    assert_eq!(
        server
            .get("test:cd:p:late")
            .and_then(|value| value.parse::<i64>().ok()),
        Some(unix_ms(now + 30 * second)),
        "the reset key holds a bare unix-ms integer"
    );

    a.cooldown_provider("late", now + 5 * second, CooldownReason::UpstreamError)
        .await;
    assert_eq!(
        listed(&b.resting(now).await),
        [
            (
                "late".to_owned(),
                Some("key-0".to_owned()),
                Some(CooldownReason::AuthRejected)
            ),
            ("late".to_owned(), None, Some(CooldownReason::RateLimited)),
        ],
        "an earlier reset replaces neither the later one nor its reason"
    );

    assert!(
        b.resting(now + 31 * second).await.is_empty(),
        "nothing rests once every reset has passed"
    );
}

/// A record that kept no reason, or keeps one this build does not know, is
/// listed without one. Clearing a member's cooldown drops its reason with
/// its reset and leaves its keys' cooldowns alone.
#[tokio::test]
async fn a_cooldown_without_a_usable_reason_is_listed_without_one() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "test")
        .await
        .expect("connect");
    let a = RedisCooldowns::new(store.clone());
    let b = RedisCooldowns::new(store);
    let now = OffsetDateTime::now_utc();
    let second = Duration::from_secs(1);

    // What a write whose reason half failed leaves: a reset with nothing
    // beside it, and the name the first half did not get to record.
    let client = redis::Client::open(server.url()).expect("client");
    let mut raw = client
        .get_multiplexed_async_connection()
        .await
        .expect("raw connection");
    let _: () = raw
        .set("test:cd:p:legacy", unix_ms(now + 20 * second))
        .await
        .expect("a reset with no reason beside it");
    let _: usize = raw.sadd("test:cd:providers", "legacy").await.expect("SADD");
    // A reason from a build that knows one this build does not.
    a.cooldown_provider("spent", now + 25 * second, CooldownReason::RateLimited)
        .await;
    let _: () = raw
        .set("test:cd:why:p:spent", "spent_quota")
        .await
        .expect("a reason this build does not know");
    a.cooldown_credential(
        "late",
        "key-0",
        now + 10 * second,
        CooldownReason::AuthRejected,
    )
    .await;
    assert_eq!(
        listed(&b.resting(now).await),
        [
            (
                "late".to_owned(),
                Some("key-0".to_owned()),
                Some(CooldownReason::AuthRejected)
            ),
            ("legacy".to_owned(), None, None),
            ("spent".to_owned(), None, None),
        ],
        "resting is reported whatever the reason says"
    );

    b.clear_provider("spent").await;
    assert_eq!(
        server.get("test:cd:why:p:spent"),
        None,
        "the reason goes with the reset it belonged to"
    );
    assert_eq!(
        listed(&b.resting(now).await),
        [
            (
                "late".to_owned(),
                Some("key-0".to_owned()),
                Some(CooldownReason::AuthRejected)
            ),
            ("legacy".to_owned(), None, None),
        ],
        "a cleared member is no longer listed"
    );
}

/// A cooldown's reset and its reason are written together or not at all: a
/// connection dropped inside the write leaves neither key behind.
#[tokio::test]
async fn a_cooldown_write_is_whole_or_nothing() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let cooldowns = RedisCooldowns::new(
        RedisStore::connect(&server.url(), "test")
            .await
            .expect("connect"),
    );
    let now = OffsetDateTime::now_utc();
    // The write, one script for the reset and the reason, is where the
    // connection goes.
    server.drop_next("EVAL", ":cd:why:p:member");

    cooldowns
        .cooldown_provider(
            "member",
            now + Duration::from_secs(30),
            CooldownReason::RateLimited,
        )
        .await;

    assert_eq!(
        server.get("test:cd:p:member"),
        None,
        "a reset never stands without the reason it was written with"
    );
    assert_eq!(server.get("test:cd:why:p:member"), None);
    assert!(
        cooldowns.resting(now).await.is_empty(),
        "nothing rests after a write that did not land"
    );
}

#[tokio::test]
async fn a_pin_recorded_by_one_replica_holds_on_another_and_is_kept_for_a_day() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let url = server.url();
    // Two connections to one server: what another replica, or this one
    // after a restart, reads.
    let connect = || RedisStore::connect(&url, "test");
    let before = RedisAffinity::new(connect().await.expect("connect"));
    let after = RedisAffinity::new(connect().await.expect("connect"));
    let worth = AffinityConfig {
        sticky: true,
        pin_after_cache_tokens: Some(1024),
        ..Default::default()
    };
    let now = OffsetDateTime::now_utc();
    let now_ms = || {
        u64::try_from(
            OffsetDateTime::now_utc()
                .unix_timestamp_nanos()
                .div_euclid(1_000_000),
        )
        .expect("the clock fits")
    };
    const DAY_MS: u64 = 24 * 3600 * 1000;
    let key = "test:aff:sess-shared";

    assert_eq!(after.pinned("sess-shared", &worth, now).await, None);
    let written_at = now_ms();
    before.record("sess-shared", "member", 2000, now).await;
    assert_eq!(
        after.pinned("sess-shared", &worth, now).await.as_deref(),
        Some("member"),
        "the other replica holds the session to the member"
    );
    let expiry = server.expiry_ms(key).expect("the pin carries an expiry");
    assert!(
        (written_at + DAY_MS - 5_000..=now_ms() + DAY_MS).contains(&expiry),
        "a pin expires a day after it was recorded, not at {expiry}"
    );

    // A later record renews the expiry, and replaces what was recorded.
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    before
        .record("sess-shared", "member", 10, OffsetDateTime::now_utc())
        .await;
    let renewed = server.expiry_ms(key).expect("the pin is kept");
    assert!(
        renewed >= expiry + 1_000,
        "the record moved the expiry on: {renewed} after {expiry}"
    );
    assert_eq!(
        before.pinned("sess-shared", &worth, now).await,
        None,
        "ten cache tokens replaced two thousand: no longer worth a pin"
    );

    // The pool's cold window is read by whichever replica asks.
    let cold = AffinityConfig {
        sticky: true,
        cold_after: Some(Duration::from_secs(300)),
        ..Default::default()
    };
    let still_warm = OffsetDateTime::now_utc();
    assert_eq!(
        after
            .pinned("sess-shared", &cold, still_warm)
            .await
            .as_deref(),
        Some("member")
    );
    assert_eq!(
        after
            .pinned("sess-shared", &cold, still_warm + Duration::from_secs(301),)
            .await,
        None,
        "past the cold window the session is not pinned"
    );
}

/// Fix 09-3: cooldown writes are monotonic across concurrent replicas.
/// Sixteen writers over two stores ask for distinct resets in shuffled
/// order; every traced snapshot of the cooldown key must hold a
/// non-decreasing reset, and the stored reset must be the longest any
/// writer asked for — whatever interleaving the connections ran in.
#[tokio::test]
async fn concurrent_cooldown_writers_never_shorten_the_stored_reset() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store_a = RedisStore::connect(&server.url(), "cdmono")
        .await
        .expect("connect");
    let store_b = RedisStore::connect(&server.url(), "cdmono")
        .await
        .expect("connect");
    let a = Arc::new(RedisCooldowns::new(store_a));
    let b = Arc::new(RedisCooldowns::new(store_b));
    let key = "cdmono:cd:p:p".to_owned();

    let now = OffsetDateTime::now_utc();
    let untils: Vec<OffsetDateTime> = (1..=16_u64)
        .map(|offset| now + Duration::from_secs(offset))
        .collect();
    let longest = unix_ms_of(*untils.iter().max().expect("sixteen resets"));

    // A fixed non-monotonic order — ascending writers would let even the
    // old read-then-write code look safe.
    let order = [3, 11, 7, 0, 14, 5, 9, 2, 15, 6, 12, 1, 8, 13, 4, 10];
    server.start_trace();
    let mut handles = Vec::new();
    for (slot, index) in order.iter().enumerate() {
        let cooldowns = if slot % 2 == 0 {
            Arc::clone(&a)
        } else {
            Arc::clone(&b)
        };
        let until = untils[*index];
        handles.push(tokio::spawn(async move {
            cooldowns
                .cooldown_provider("p", until, CooldownReason::RateLimited)
                .await;
        }));
    }
    for handle in handles {
        handle.await.expect("writer task");
    }

    let trace = server.take_trace();
    assert!(
        trace.len() >= 2,
        "every cooldown write left a traced snapshot"
    );
    let mut seen: Option<i64> = None;
    for (index, snapshot) in trace.iter().enumerate() {
        let stored = snapshot
            .get(&key)
            .unwrap_or_else(|| panic!("snapshot {index} lost the cooldown: {snapshot:?}"))
            .parse::<i64>()
            .expect("the stored reset is unix ms");
        if let Some(previous) = seen {
            assert!(
                stored >= previous,
                "snapshot {index} shortened the reset to {stored} below {previous} \
                 ({snapshot:?})"
            );
        }
        seen = Some(stored);
    }
    assert_eq!(
        seen,
        Some(longest),
        "the stored reset is the longest cooldown any writer asked for"
    );
}

/// Fix 09-3's deterministic sibling: writing a shorter cooldown over a
/// longer stored one keeps the longer reset, and the public read API
/// agrees — cooling at now+8s, available again at now+11s.
#[tokio::test]
async fn a_shorter_cooldown_never_replaces_a_longer_one() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "cdshort")
        .await
        .expect("connect");
    let cooldowns = RedisCooldowns::new(store);
    let now = OffsetDateTime::now_utc();
    cooldowns
        .cooldown_provider(
            "p",
            now + Duration::from_secs(10),
            CooldownReason::RateLimited,
        )
        .await;
    cooldowns
        .cooldown_provider(
            "p",
            now + Duration::from_secs(5),
            CooldownReason::UpstreamError,
        )
        .await;

    assert!(
        !cooldowns
            .provider_available("p", now + Duration::from_secs(8))
            .await,
        "the provider is still cooling on the 10s reset"
    );
    assert_eq!(
        server
            .get("cdshort:cd:p:p")
            .and_then(|value| value.parse::<i64>().ok()),
        Some(unix_ms_of(now + Duration::from_secs(10))),
        "the stored reset is exactly the 10s value"
    );
    assert!(
        cooldowns
            .provider_available("p", now + Duration::from_secs(11))
            .await,
        "the reset stayed the 10s one, not the later 5s write"
    );
}

fn usage_event(request_id: &str) -> ProxyEvent {
    ProxyEvent::RequestReceived(llm_proxy_storage::RequestReceived {
        request_id: request_id.to_owned(),
        timestamp: OffsetDateTime::now_utc(),
        caller: "key".to_owned(),
        provider: "p".to_owned(),
        route_kind: "messages".to_owned(),
        client_protocol: "anthropic".to_owned(),
        model: llm_proxy_protocol::core::ModelRef {
            requested: "m".to_owned(),
            upstream: None,
        },
        streaming: false,
        body_hash: "abc".to_owned(),
        session_id: None,
    })
}
#[tokio::test]
async fn usage_events_from_both_replicas_land_in_one_stream() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "test")
        .await
        .expect("connect");
    let bus = Arc::new(RedisEventBus::new(store, "test:usage"));
    bus.emit(&ProxyEvent::RequestReceived(
        llm_proxy_storage::RequestReceived {
            request_id: "req-1".to_owned(),
            timestamp: OffsetDateTime::now_utc(),
            caller: "key".to_owned(),
            provider: "p".to_owned(),
            route_kind: "messages".to_owned(),
            client_protocol: "anthropic".to_owned(),
            model: llm_proxy_protocol::core::ModelRef {
                requested: "m".to_owned(),
                upstream: None,
            },
            streaming: false,
            body_hash: "abc".to_owned(),
            session_id: None,
        },
    ));
    let closer = Arc::clone(&bus);
    tokio::task::spawn_blocking(move || closer.close())
        .await
        .expect("close");
    assert_eq!(
        server.stream_len("test:usage"),
        1,
        "close returned only after the queued event landed"
    );
}

/// R8: close signals the writer and returns only once everything
/// queued has been appended; a second close is harmless and an emit
/// after close is a counted drop, never a resurrection.
#[tokio::test]
async fn close_flushes_every_queued_event_before_returning() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "test")
        .await
        .expect("connect");
    let bus = Arc::new(RedisEventBus::new(store, "test:usage-flush"));
    for i in 0..25 {
        bus.emit(&usage_event(&format!("f{i}")));
    }
    let closer = Arc::clone(&bus);
    tokio::task::spawn_blocking(move || closer.close())
        .await
        .expect("close");
    assert_eq!(
        server.stream_len("test:usage-flush"),
        25,
        "close returned only after the queue was fully drained"
    );
    assert_eq!(bus.dropped_events(), 0);
    let args = server.last_xadd_args();
    let at = args
        .iter()
        .position(|arg| arg == "MAXLEN")
        .expect("the default MAXLEN clause is sent");
    assert_eq!(
        args.get(at..at + 3).map(|triple| triple.join(" ")),
        Some("MAXLEN ~ 1000000".to_owned()),
        "the default stream cap rides every XADD: {args:?}"
    );

    let closer = Arc::clone(&bus);
    tokio::task::spawn_blocking(move || closer.close())
        .await
        .expect("a second close is harmless");
    assert_eq!(server.stream_len("test:usage-flush"), 25);
    bus.emit(&usage_event("late"));
    assert_eq!(
        bus.dropped_events(),
        1,
        "an emit after close is dropped and counted"
    );
}

/// R8: a configured stream maxlen rides every XADD and the mirror
/// trims to it; 0 is the documented unbounded escape hatch and
/// sends no MAXLEN clause at all.
#[tokio::test]
async fn stream_maxlen_trims_and_zero_means_unbounded() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "test")
        .await
        .expect("connect");
    let bus = Arc::new(RedisEventBus::with_capacity_and_maxlen(
        store.clone(),
        "test:usage-trim",
        64,
        5,
    ));
    assert_eq!(bus.stream_maxlen(), 5);
    for i in 0..12 {
        bus.emit(&usage_event(&format!("t{i}")));
    }
    let closer = Arc::clone(&bus);
    tokio::task::spawn_blocking(move || closer.close())
        .await
        .expect("close");
    assert_eq!(
        server.stream_len("test:usage-trim"),
        5,
        "the stream was trimmed to the configured maxlen"
    );
    let args = server.last_xadd_args();
    let at = args
        .iter()
        .position(|arg| arg == "MAXLEN")
        .expect("the configured MAXLEN clause is sent");
    assert_eq!(
        args.get(at..at + 3).map(|triple| triple.join(" ")),
        Some("MAXLEN ~ 5".to_owned()),
        "the configured cap rides every XADD: {args:?}"
    );

    let open = Arc::new(RedisEventBus::with_capacity_and_maxlen(
        store,
        "test:usage-open",
        64,
        0,
    ));
    assert_eq!(open.stream_maxlen(), 0);
    for i in 0..8 {
        open.emit(&usage_event(&format!("o{i}")));
    }
    let closer = Arc::clone(&open);
    tokio::task::spawn_blocking(move || closer.close())
        .await
        .expect("close");
    assert_eq!(server.stream_len("test:usage-open"), 8);
    assert!(
        !server.last_xadd_args().iter().any(|arg| arg == "MAXLEN"),
        "a zero maxlen sends no MAXLEN clause, got {:?}",
        server.last_xadd_args()
    );
}
/// A refusal path that must roll its window increments back: a request
/// the concurrency cap refuses never counted against the rate window.
#[tokio::test]
async fn a_cap_refusal_rolls_back_the_window_counters() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "test")
        .await
        .expect("connect");
    let keys = windowed(1, 100_000);
    // One admission with a member cap of 0 (always saturated), one without
    // caps, both sharing the store and the same rpm limit.
    let capped = replica_admission(keys.clone(), pricing(), caps(0), store.clone());
    let uncapped = replica_admission(keys, pricing(), HashMap::new(), store);

    let refused = capped
        .reserve(&claim("key", "p", "m"))
        .await
        .expect_err("cap of 0 refuses");
    assert!(matches!(
        refused,
        llm_proxy_engine::EngineError::Overloaded { .. }
    ));
    uncapped
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("the refused request did not consume the shared rpm window");
}

/// Settlement charges what the provider billed, as integer micro-USD on
/// the shared spent counter — visible to any replica on the same store.
#[tokio::test]
async fn settlement_charges_shared_spend_in_micro_usd() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "test")
        .await
        .expect("connect");
    let admission = replica_admission(budgeted("1"), pricing(), HashMap::new(), store);
    let ticket = admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("reserves 1 USD of a 1 USD budget");

    let usage = llm_proxy_protocol::core::Usage {
        input_tokens: 50,
        output_tokens: 50,
        ..llm_proxy_protocol::core::Usage::default()
    };
    let cost = llm_proxy_protocol::core::Cost {
        input: "0".parse().expect("decimal"),
        output: "0".parse().expect("decimal"),
        cache_creation: "0".parse().expect("decimal"),
        cache_read: "0".parse().expect("decimal"),
        reasoning: "0".parse().expect("decimal"),
        total: "0.1".parse().expect("decimal"),
    };
    admission.settle(
        &ticket,
        &AdmissionOutcome {
            succeeded: true,
            usage: Some(&usage),
            cost: Some(&cost),
        },
    );

    let day = format!(
        "{:04}{:02}{:02}",
        OffsetDateTime::now_utc().year(),
        u8::from(OffsetDateTime::now_utc().month()),
        OffsetDateTime::now_utc().day()
    );
    let spent_key = format!("test:ad:spent:key:{day}");
    let charge_lands = async {
        loop {
            if server.get(&spent_key).as_deref() == Some("100000") {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), charge_lands)
        .await
        .expect("0.1 USD lands as 100000 micro-USD on the shared counter");
}

fn with_windows(windows: Vec<WindowRule>) -> HashMap<String, KeyPolicy> {
    HashMap::from([(
        "key".to_owned(),
        KeyPolicy {
            windows,
            ..KeyPolicy::default()
        },
    )])
}

fn window(period: LimitWindow, metric: WindowMetric, max: u64) -> WindowRule {
    WindowRule::new(period, metric, max, Vec::new())
}

/// A policy clock several admissions share, reading Sunday 2026-11-22
/// 12:00:00 UTC until the test moves it.
fn sunday_clock() -> (
    Arc<AtomicI64>,
    Arc<dyn Fn() -> OffsetDateTime + Send + Sync>,
) {
    let at = at("2026-11-22T12:00:00Z");
    let now = Arc::new(AtomicI64::new(at));
    let reader = Arc::clone(&now);
    let clock: Arc<dyn Fn() -> OffsetDateTime + Send + Sync> = Arc::new(move || {
        OffsetDateTime::from_unix_timestamp(reader.load(Ordering::SeqCst)).expect("timestamp")
    });
    (now, clock)
}

/// Unix seconds of an RFC 3339 instant.
fn at(iso: &str) -> i64 {
    OffsetDateTime::parse(iso, &time::format_description::well_known::Rfc3339)
        .expect("rfc 3339 instant")
        .unix_timestamp()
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
        }
        | EngineError::BudgetExhausted {
            message,
            retry_after,
        } => (message.clone(), *retry_after),
        other => panic!("expected a window refusal, got {other:?}"),
    }
}

#[tokio::test]
async fn windows_are_shared_across_instances_and_roll_over() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "test")
        .await
        .expect("connect");
    let (now, clock) = sunday_clock();
    let keys = with_windows(vec![window(LimitWindow::Week, WindowMetric::Requests, 2)]);
    let over = |store: RedisStore| {
        replica_admission(keys.clone(), pricing(), HashMap::new(), store).with_clock({
            let clock = Arc::clone(&clock);
            move || clock()
        })
    };
    let replica_a = over(store.clone());
    let replica_b = over(store);

    replica_a
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("1/2 this week on replica a");
    replica_b
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("2/2 this week on replica b");
    let (message, wait) = refusal_of(replica_a.reserve(&claim("key", "p", "m")).await);
    assert!(
        message.contains("requests limit 2 per week"),
        "got {message}"
    );
    assert_eq!(wait, Some(Duration::from_secs(12 * 3_600)));

    // Monday 00:00 UTC: a new week, for both replicas.
    now.store(at("2026-11-23T00:00:00Z"), Ordering::SeqCst);
    replica_a
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("the new week's first request");
    replica_b
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("the new week's second request");
    refusal_of(replica_b.reserve(&claim("key", "p", "m")).await);
}

#[tokio::test]
async fn a_window_hold_settled_on_one_replica_is_released_for_the_other() {
    // 1,000 tokens per 5-hour cycle: one claim of 500 in + 500 out fills
    // it, and only its settlement gives the tokens back.
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "test")
        .await
        .expect("connect");
    let (_now, clock) = sunday_clock();
    let keys = with_windows(vec![window(
        LimitWindow::Cycle { seconds: 5 * 3_600 },
        WindowMetric::Tokens,
        1_000,
    )]);
    let over = |store: RedisStore| {
        replica_admission(keys.clone(), pricing(), HashMap::new(), store).with_clock({
            let clock = Arc::clone(&clock);
            move || clock()
        })
    };
    let replica_a = over(store.clone());
    let replica_b = over(store);

    let held = replica_a
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("a holds the cycle's 1,000 tokens");
    let (message, _) = refusal_of(replica_b.reserve(&claim("key", "p", "m")).await);
    assert!(
        message.contains("tokens limit 1000 per 5-hour cycle"),
        "got {message}"
    );
    replica_a.settle(
        &held,
        &AdmissionOutcome {
            succeeded: false,
            usage: None,
            cost: None,
        },
    );
    let released = async {
        loop {
            if replica_b.reserve(&claim("key", "p", "m")).await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), released)
        .await
        .expect("a's refund releases the tokens for b");
}

#[tokio::test]
async fn a_request_reserving_no_tokens_is_refused_once_the_tokens_window_is_over() {
    // A route with no token estimator reserves nothing. Over the shared
    // counters too, the window refuses it once the reported tokens have
    // taken it over.
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "test")
        .await
        .expect("connect");
    let (_now, clock) = sunday_clock();
    let keys = with_windows(vec![window(
        LimitWindow::Cycle { seconds: 5 * 3_600 },
        WindowMetric::Tokens,
        100,
    )]);
    let admission = replica_admission(keys, pricing(), HashMap::new(), store).with_clock({
        let clock = Arc::clone(&clock);
        move || clock()
    });
    let held = admission
        .reserve(&claim_with_tokens("key", 50, Some(50)))
        .await
        .expect("100 of 100 tokens estimated");
    admission
        .reserve(&claim_with_tokens("key", 0, None))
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
    // The cycle holding Sunday noon: the test clock's instant, back to the
    // last multiple of five hours.
    let noon = at("2026-11-22T12:00:00Z");
    let cycle = noon - noon.rem_euclid(5 * 3_600);
    let charge_lands = async {
        loop {
            if server
                .get(&format!("test:ad:win:key:cycle-18000::{cycle}:tok"))
                .as_deref()
                == Some("150")
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), charge_lands)
        .await
        .expect("the reported 150 tokens land on the shared counter");
    let (message, _) = refusal_of(admission.reserve(&claim_with_tokens("key", 0, None)).await);
    assert!(
        message.contains("tokens limit 100 per 5-hour cycle"),
        "got {message}"
    );
}

#[tokio::test]
async fn a_window_refusal_rolls_back_the_windows_before_it() {
    // "A refusal leaves no counter behind": a request the tokens window
    // refuses has already been counted by the requests window and by rpd,
    // and neither may keep that count.
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "test")
        .await
        .expect("connect");
    let (_now, clock) = sunday_clock();
    let keys = HashMap::from([(
        "key".to_owned(),
        KeyPolicy {
            limits: KeyWindowLimits {
                rpd: Some(5),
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
    let oversized = || claim_with_tokens("key", 500, Some(500));

    for _ in 0..3 {
        let (message, _) = refusal_of(admission.reserve(&oversized()).await);
        assert!(
            message.contains("tokens limit 100"),
            "the third refusal would name the requests window had the first two counted: {message}"
        );
    }
    let day = OffsetDateTime::from_unix_timestamp(at("2026-11-22T12:00:00Z"))
        .expect("clock")
        .date();
    let requests = server.get(&format!(
        "test:ad:win:key:day::{}:rq",
        at("2026-11-22T00:00:00Z")
    ));
    assert!(
        requests.as_deref().is_none_or(|count| count == "0"),
        "no refused request may stay counted, got {requests:?}"
    );
    assert_eq!(
        server
            .get(&format!(
                "test:ad:rq:d:key:{:04}{:02}{:02}",
                day.year(),
                u8::from(day.month()),
                day.day()
            ))
            .as_deref(),
        Some("0"),
        "the rpd count is undone as well"
    );

    // A cost window refusing last undoes a requests window before it: one
    // request (1 USD estimated) against 0.5 USD a week.
    let keys = with_windows(vec![
        window(LimitWindow::Day, WindowMetric::Requests, 5),
        window(LimitWindow::Week, WindowMetric::Cost, 500_000),
    ]);
    let admission = replica_admission(
        keys,
        pricing(),
        HashMap::new(),
        RedisStore::connect(&server.url(), "test")
            .await
            .expect("connect"),
    )
    .with_clock({
        let clock = Arc::clone(&clock);
        move || clock()
    });
    let (message, wait) = refusal_of(admission.reserve(&oversized()).await);
    assert!(
        message.contains("cost limit 0.5 USD per week"),
        "got {message}"
    );
    assert_eq!(wait, Some(Duration::from_secs(12 * 3_600)));
    assert!(
        server
            .get(&format!(
                "test:ad:win:key:day::{}:rq",
                at("2026-11-22T00:00:00Z")
            ))
            .as_deref()
            .is_none_or(|count| count == "0"),
        "the requests window gave its count back"
    );
}

/// A hold rolled back by a later refusal leaves nothing listed: the cost
/// window refuses after the tokens window took the week's 1,000 tokens. Had
/// that hold stayed listed with its lease gone, the next check would release
/// it a second time and hand the week more tokens than it holds.
#[tokio::test]
async fn a_rolled_back_hold_is_not_released_a_second_time() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let keys = with_windows(vec![
        window(LimitWindow::Week, WindowMetric::Tokens, 1_000),
        window(LimitWindow::Week, WindowMetric::Cost, 500_000),
    ]);
    let admission = replica_admission(
        keys,
        pricing(),
        HashMap::new(),
        RedisStore::connect(&server.url(), "test")
            .await
            .expect("connect"),
    )
    .with_clock({
        let clock = Arc::clone(&clock);
        move || clock()
    });

    let (message, _) = refusal_of(admission.reserve(&claim("key", "p", "m")).await);
    assert!(
        message.contains("cost limit 0.5 USD per week"),
        "got {message}"
    );
    let (message, _) = refusal_of(
        admission
            .reserve(&claim_with_tokens("key", 950, Some(950)))
            .await,
    );
    assert!(
        message.contains("tokens limit 1000 per week"),
        "a hold released twice would have let this through: {message}"
    );
}

#[tokio::test]
async fn a_lease_written_before_windows_existed_still_settles() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "test")
        .await
        .expect("connect");
    // A lease as a binary from before windows wrote it: no `windows` key.
    let now = OffsetDateTime::now_utc();
    let minute = now.unix_timestamp().div_euclid(60);
    let day = format!(
        "{:04}{:02}{:02}",
        now.year(),
        u8::from(now.month()),
        now.day()
    );
    let lease = serde_json::json!({
        "caller": "key",
        "member": "p",
        "model": "m",
        "minute": minute,
        "day": day,
        "reserved_tokens": 400,
        "reserved_usd": 1_500_000,
        "holds_member_slot": false,
        "holds_model_slot": false
    });
    let client = redis::Client::open(server.url()).expect("client");
    let mut raw = client
        .get_multiplexed_async_connection()
        .await
        .expect("raw connection");
    let _: () = raw
        .set_ex(
            "test:lease:old-lease",
            serde_json::to_string(&lease).expect("json"),
            3600,
        )
        .await
        .expect("write the old lease");
    let _: () = raw
        .set_ex(format!("test:ad:tok:key:{minute}"), "1000", 120)
        .await
        .expect("seed the minute's tokens");
    let _: () = raw
        .set_ex(format!("test:ad:resv:key:{day}"), "2000000", 172_800)
        .await
        .expect("seed the day's reservation");

    RedisAdmissionBackend::new(store)
        .settle_async(
            &LeaseId::new("old-lease"),
            &Settlement {
                now,
                succeeded: false,
                usage_tokens: None,
                charged_usd: None,
            },
        )
        .await
        .expect("a lease from an older binary settles");

    assert_eq!(
        server.get(&format!("test:ad:tok:key:{minute}")).as_deref(),
        Some("600"),
        "its token reservation is released"
    );
    assert_eq!(
        server.get(&format!("test:ad:resv:key:{day}")).as_deref(),
        Some("500000"),
        "its budget reservation is released"
    );
    assert_eq!(
        server.get("test:lease:old-lease"),
        None,
        "a settled lease is gone"
    );
}

#[tokio::test]
async fn a_cost_window_charges_the_shared_counter_in_micro_usd() {
    // What was billed lands on the window's spent counter in the bucket
    // current at settlement, and the hold leaves the bucket it was made in.
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "test")
        .await
        .expect("connect");
    let (now, clock) = sunday_clock();
    let keys = with_windows(vec![window(
        LimitWindow::Week,
        WindowMetric::Cost,
        2_500_000,
    )]);
    let admission = replica_admission(keys, pricing(), HashMap::new(), store).with_clock({
        let clock = Arc::clone(&clock);
        move || clock()
    });
    let held = admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("1 USD estimated of 2.5");
    let last_week = at("2026-11-16T00:00:00Z");
    assert_eq!(
        server
            .get(&format!("test:ad:win:key:week::{last_week}:resv"))
            .as_deref(),
        Some("1000000"),
        "the hold sits on last week's bucket"
    );

    // Settled the next morning, in the new week.
    now.store(at("2026-11-23T09:00:00Z"), Ordering::SeqCst);
    let usage = llm_proxy_protocol::core::Usage {
        input_tokens: 50,
        output_tokens: 50,
        ..llm_proxy_protocol::core::Usage::default()
    };
    let cost = llm_proxy_protocol::core::Cost {
        input: "0".parse().expect("decimal"),
        output: "0".parse().expect("decimal"),
        cache_creation: "0".parse().expect("decimal"),
        cache_read: "0".parse().expect("decimal"),
        reasoning: "0".parse().expect("decimal"),
        total: "0.1".parse().expect("decimal"),
    };
    admission.settle(
        &held,
        &AdmissionOutcome {
            succeeded: true,
            usage: Some(&usage),
            cost: Some(&cost),
        },
    );
    let this_week = at("2026-11-23T00:00:00Z");
    let charge_lands = async {
        loop {
            if server
                .get(&format!("test:ad:win:key:week::{this_week}:spent"))
                .as_deref()
                == Some("100000")
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), charge_lands)
        .await
        .expect("0.1 USD lands as 100000 micro-USD on the week's counter");
    assert_eq!(
        server
            .get(&format!("test:ad:win:key:week::{last_week}:resv"))
            .as_deref(),
        Some("0"),
        "the hold is released where it was taken"
    );
    assert_eq!(
        server.get(&format!("test:ad:win:key:week::{last_week}:spent")),
        None,
        "nothing is charged to a bucket that has ended"
    );
}

/// A lease whose record is gone holds nothing against a later request: a
/// crashed replica's lease has its record claimed by the reaper at its
/// deadline, an hour after it was made, and whatever release did not land
/// is given back by the next request on either window. A late settlement
/// of that lease takes nothing from the lease that holds the window now.
#[tokio::test]
async fn an_expired_lease_releases_its_window_holds() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let keys = with_windows(vec![
        window(LimitWindow::Week, WindowMetric::Tokens, 1_000),
        window(LimitWindow::Month, WindowMetric::Cost, 1_000_000),
    ]);
    let connect = || async {
        RedisStore::connect(&server.url(), "test")
            .await
            .expect("connect")
    };
    let (_now, clock) = sunday_clock();
    let admission =
        replica_admission(keys, pricing(), HashMap::new(), connect().await).with_clock({
            let clock = Arc::clone(&clock);
            move || clock()
        });
    let backend = RedisAdmissionBackend::new(connect().await);
    let request = claim("key", "p", "m");
    let lease_of =
        |ticket: &llm_proxy_engine::AdmissionTicket| ticket.lease.clone().expect("a lease");
    let tokens = format!("test:ad:win:key:week::{}:tok", at("2026-11-16T00:00:00Z"));
    let reserved = format!("test:ad:win:key:month::{}:resv", at("2026-11-01T00:00:00Z"));

    // One claim takes the week's 1,000 tokens and the month's 1 USD.
    let stranded = admission
        .reserve(&request)
        .await
        .expect("the week's tokens and the month's dollar");
    let (message, _) = refusal_of(admission.reserve(&request).await);
    assert!(
        message.contains("tokens limit 1000 per week"),
        "got {message}"
    );
    // A tokenless claim still estimates its output, so only the cost window can refuse it.
    let (message, _) = refusal_of(admission.reserve(&claim_with_tokens("key", 0, None)).await);
    assert!(
        message.contains("cost limit 1 USD per month"),
        "got {message}"
    );

    // The reaper has claimed the dead lease's record; the holds it listed
    // are still counted, as when their release did not land.
    let record = format!("test:lease:{}", lease_of(&stranded).as_str());
    let client = redis::Client::open(server.url()).expect("client");
    let mut raw = client
        .get_multiplexed_async_connection()
        .await
        .expect("raw connection");
    let _: i64 = raw.del(&record).await.expect("claim the lease record");
    assert_eq!(server.get(&record), None);

    // The next request finds both windows free, and holds them itself.
    let retaken = admission
        .reserve(&request)
        .await
        .expect("the expired lease holds nothing against a new request");
    assert_eq!(
        server.get(&tokens).as_deref(),
        Some("1000"),
        "the dead lease's hold left the counter once"
    );
    assert_eq!(server.get(&reserved).as_deref(), Some("1000000"));
    let refunded = Settlement {
        now: OffsetDateTime::now_utc(),
        succeeded: false,
        usage_tokens: None,
        charged_usd: None,
    };
    backend
        .settle_async(&lease_of(&stranded), &refunded)
        .await
        .expect("a late settlement of the expired lease");
    assert_eq!(
        server.get(&tokens).as_deref(),
        Some("1000"),
        "it takes nothing from the lease holding the window now"
    );
    backend
        .settle_async(&lease_of(&retaken), &refunded)
        .await
        .expect("settle the new lease");
    assert_eq!(server.get(&tokens).as_deref(), Some("0"));
    assert_eq!(server.get(&reserved).as_deref(), Some("0"));
    admission
        .reserve(&request)
        .await
        .expect("both windows are free again");
}

/// A connection dropped while a budget window's script is in flight
/// leaves the window as it was: the script either runs whole (the hold
/// taken and listed together) or, as here where the connection goes
/// before the script runs, not at all. Neither a second hold (a listed
/// hold over a counter that was already decremented is released again
/// by the next check) nor one that no request holds (an increment
/// nothing lists is never given back) can be left behind, because the
/// increment and its listing are the one script.
#[tokio::test]
async fn a_hold_whose_budget_window_script_never_ran_is_not_taken_at_all() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    // 1,000 tokens a week: one claim of 500 in and 500 out fills it.
    let keys = with_windows(vec![window(LimitWindow::Week, WindowMetric::Tokens, 1_000)]);
    let admission = replica_admission(
        keys,
        pricing(),
        HashMap::new(),
        RedisStore::connect(&server.url(), "test")
            .await
            .expect("connect"),
    )
    .with_clock({
        let clock = Arc::clone(&clock);
        move || clock()
    });
    let request = claim("key", "p", "m");
    let tokens = format!("test:ad:win:key:week::{}:tok", at("2026-11-16T00:00:00Z"));
    let client = redis::Client::open(server.url()).expect("client");
    let inspect = client
        .get_multiplexed_async_connection()
        .await
        .expect("raw connection");
    let state = || async {
        let mut conn = inspect.clone();
        let listed: HashMap<String, i64> = conn
            .hgetall(format!("{tokens}:held"))
            .await
            .expect("hold list");
        (server.get(&tokens), listed)
    };

    // The connection goes on the budget window script itself: what the
    // check was about to do never happens.
    server.drop_next("EVAL", ":tok");
    let error = admission
        .reserve(&request)
        .await
        .expect_err("the check fails on the dropped connection");
    assert!(matches!(error, EngineError::Internal(_)), "got {error:?}");
    let (counter, listed) = state().await;
    assert_eq!(
        (counter.as_deref(), listed.len()),
        (None, 0),
        "no increment and no listing may survive a script that never ran: got {counter:?} and {listed:?}"
    );

    // The window still fits exactly one hold: nothing was taken twice
    // and nothing is held by a request that never got in.
    admission
        .reserve(&request)
        .await
        .expect("the window is as free as before the failure");
    let (counter, listed) = state().await;
    assert_eq!(
        (counter.as_deref(), listed.len()),
        (Some("1000"), 1),
        "got {counter:?} and {listed:?}"
    );
    let (message, _) = refusal_of(admission.reserve(&request).await);
    assert!(
        message.contains("tokens limit 1000 per week")
            && message.contains("(held 1000, this request 1000)"),
        "a hold given back twice would have let this through: {message}"
    );
}

#[tokio::test]
async fn window_only_key_settlement_does_not_decrement_unincremented_minute_token_key() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (now, clock) = sunday_clock();
    let store = RedisStore::connect(&server.url(), "test")
        .await
        .expect("connect");
    let keys = with_windows(vec![window(LimitWindow::Week, WindowMetric::Requests, 10)]);
    let admission = replica_admission(keys, pricing(), HashMap::new(), store.clone()).with_clock({
        let clock = Arc::clone(&clock);
        move || clock()
    });
    let backend = RedisAdmissionBackend::new(store);
    let request = claim("key", "p", "m");
    let minute = now.load(Ordering::SeqCst).div_euclid(60);
    let token_key = format!("test:ad:tok:key:{minute}");

    // Reserve and settle two requests in the same minute with usage_tokens = 100
    // (while estimated/reserved_tokens is 1000). Without tpm, token_key was never
    // incremented on admit, so settling must not DECR it by 1000 and drive it negative.
    for _ in 0..2 {
        let ticket = admission.reserve(&request).await.expect("admitted");
        let lease = ticket.lease.as_ref().expect("lease issued");
        backend
            .settle_async(
                lease,
                &Settlement {
                    now: clock(),
                    succeeded: true,
                    usage_tokens: Some(100),
                    charged_usd: None,
                },
            )
            .await
            .expect("settle succeeds");
    }

    let recorded: i64 = server
        .get(&token_key)
        .expect("token key recorded")
        .parse()
        .expect("integer counter");
    assert_eq!(
        recorded, 200,
        "window-only key must not DECR minute token_key by unreserved estimate"
    );
}

/// The settle-ordering invariant: a settle running against admissions on
/// the same store must never expose a combined `spent + reserved` below
/// the settled state to a concurrent admission (which reads `reserved`
/// strictly before `spent`). Traced against the real RESP server, for a
/// billed amount above and below the reserved estimate, with the token
/// window checked for the same no-dip property.
#[tokio::test]
async fn settlement_never_lets_a_concurrent_admission_see_less_exposure_than_the_final_state() {
    // 500 in + 500 max output at 0.001 per token reserves 1 USD; usage
    // replaces the 1000 reserved tokens with 500 at settle.
    for (charged, direction) in [
        (1_200_000_i64, "billed above the estimate"),
        (500_000, "billed below the estimate"),
    ] {
        let server = TestRedis::start().expect("bind the in-process test Redis");
        let store = RedisStore::connect(&server.url(), "p1")
            .await
            .expect("connect");
        let admission = replica_admission(
            budgeted_with_tpm("2.5", 100_000),
            pricing(),
            HashMap::new(),
            store.clone(),
        );
        let reserved_at = OffsetDateTime::now_utc();
        let ticket = admission
            .reserve(&claim("key", "p", "m"))
            .await
            .expect("reserves 1 USD of a 2.5 USD budget");
        let lease = ticket
            .lease
            .as_ref()
            .expect("the redis backend issues a lease");

        let day = day_stamp(reserved_at);
        let minute = reserved_at.unix_timestamp().div_euclid(60);
        let spent_key = format!("p1:ad:spent:key:{day}");
        let resv_key = format!("p1:ad:resv:key:{day}");
        let tok_key = format!("p1:ad:tok:key:{minute}");

        server.start_trace();
        RedisAdmissionBackend::new(store)
            .settle_async(
                lease,
                &Settlement {
                    now: OffsetDateTime::now_utc(),
                    succeeded: true,
                    usage_tokens: Some(500),
                    charged_usd: Some(charged),
                },
            )
            .await
            .expect("settle");

        let trace = server.take_trace();
        let final_snapshot = trace
            .last()
            .expect("the settle must have left at least one traced snapshot");
        let final_exposure = exposure(final_snapshot, &[&spent_key, &resv_key]);

        // The first snapshot is the state between the exclusive lease
        // claim and the first counter move; an admission there still
        // counts this lease's own reservation plus its estimate, so the
        // raw snapshot (without a reader's own estimate) is pessimistic.
        // The release-order property lives in every later snapshot: once
        // the charge has landed, no observation may show less exposure
        // than the settled state.
        for (index, snapshot) in trace.iter().enumerate().skip(1) {
            let seen = exposure(snapshot, &[&spent_key, &resv_key]);
            assert!(
                seen >= final_exposure,
                "{direction}: snapshot {index} exposed {seen}, below the final \
                 {final_exposure} ({snapshot:?})"
            );
        }
        assert_eq!(
            final_exposure, charged,
            "{direction}: the settle charges exactly the billed amount and releases the whole \
             reservation"
        );

        // Same property on the token window: the minute window holds the
        // 1000 reserved tokens until usage replaces them, and no snapshot
        // ever shows fewer tokens than the settled 500.
        let final_tokens = final_snapshot
            .get(&tok_key)
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(0);
        for snapshot in &trace {
            let tokens = snapshot
                .get(&tok_key)
                .and_then(|value| value.parse::<i64>().ok())
                .unwrap_or(0);
            assert!(
                tokens >= final_tokens,
                "{direction}: a snapshot showed {tokens} tokens, below the final \
                 {final_tokens} ({snapshot:?})"
            );
        }
        assert_eq!(
            final_tokens, 500,
            "{direction}: usage replaces the reservation exactly once"
        );
    }
}

/// The done-when of plan 09 step 2: an unsettled lease (a replica that
/// died before settling) releases exactly the budget share and slots it
/// held once its deadline passes and the reaper runs — and nothing before
/// that — so the next claim can be admitted again.
#[tokio::test]
async fn an_unsettled_lease_releases_its_budget_and_slots_when_reaped() {
    // Variant "1": the budget fits exactly one claim, so the second claim
    // refuses on the budget. Variant "3": it fits three, so the second
    // claim refuses on the member cap of one — the reaper must release
    // both counters either way.
    for (budget_usd, refusal) in [("1", "budget"), ("3", "cap")] {
        let server = TestRedis::start().expect("bind the in-process test Redis");
        let store = RedisStore::connect(&server.url(), "reap")
            .await
            .expect("connect");
        let backend =
            RedisAdmissionBackend::new(store.clone()).with_lease_ttl(Duration::from_secs(60));
        let admission = PolicyAdmission::over_backend(
            budgeted(budget_usd),
            pricing(),
            caps(1),
            Arc::new(backend.clone()),
        );

        let reserved_at = OffsetDateTime::now_utc();
        let first = admission
            .reserve(&claim("key", "p", "m"))
            .await
            .expect("the first claim takes the budget and the only slot");
        assert!(first.lease.is_some(), "the redis backend issues a lease");

        // Before the deadline the lease still holds both counters.
        let second = admission
            .reserve(&claim("key", "p", "m"))
            .await
            .expect_err("the unsettled lease still holds its budget and slot");
        match (refusal, second) {
            ("budget", llm_proxy_engine::EngineError::BudgetExhausted { .. }) => {}
            ("cap", llm_proxy_engine::EngineError::Overloaded { .. }) => {}
            (which, other) => panic!("{which} variant: expected a refusal, got {other:?}"),
        }

        // Reaping before the deadline releases nothing: the refusal stands.
        let reaped = backend
            .reap_expired(reserved_at)
            .await
            .expect("reap before the deadline");
        assert_eq!(reaped, 0, "a lease before its deadline is not reaped");
        admission
            .reserve(&claim("key", "p", "m"))
            .await
            .expect_err("the lease is not past its deadline, so it still holds");

        // Past the deadline the reaper releases what settlement would:
        // reservation, budget share and the slot. Exactly once.
        let reaped = backend
            .reap_expired(reserved_at + Duration::from_secs(120))
            .await
            .expect("reap past the deadline");
        assert_eq!(reaped, 1, "the expired lease is reaped once");

        // The released budget admits the next claim again.
        admission
            .reserve(&claim("key", "p", "m"))
            .await
            .expect("the reaped lease's budget and slot are free again");

        let day = day_stamp(reserved_at);
        assert_eq!(
            server.get(&format!("reap:ad:spent:key:{day}")),
            None,
            "the reap must not charge spend"
        );
        assert_eq!(
            server.get(&format!("reap:ad:resv:key:{day}")).as_deref(),
            Some("1000000"),
            "the reservation counter holds only the new claim's estimate"
        );
        assert_eq!(
            server.get("reap:ad:infl:m:p").as_deref(),
            Some("1"),
            "the slot counter holds only the new claim's slot"
        );
    }
}

/// The reaper releases a dead lease's budget windows' holds as it releases
/// the rest of what the lease holds: nothing before the deadline, and the
/// next request on either window is admitted after it.
#[tokio::test]
async fn a_reaped_lease_releases_its_window_holds() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "reapwin")
        .await
        .expect("connect");
    let backend = RedisAdmissionBackend::new(store.clone()).with_lease_ttl(Duration::from_secs(60));
    let keys = with_windows(vec![
        window(LimitWindow::Week, WindowMetric::Tokens, 1_000),
        window(LimitWindow::Month, WindowMetric::Cost, 1_000_000),
    ]);
    let admission =
        PolicyAdmission::over_backend(keys, pricing(), HashMap::new(), Arc::new(backend.clone()));
    let request = claim("key", "p", "m");

    admission
        .reserve(&request)
        .await
        .expect("the week's tokens and the month's dollar");
    let (message, _) = refusal_of(admission.reserve(&request).await);
    assert!(
        message.contains("tokens limit 1000 per week"),
        "got {message}"
    );
    let now = OffsetDateTime::now_utc().unix_timestamp();
    let week = LimitWindow::Week
        .bucket_containing(now)
        .expect("the week holds now")
        .start;
    let tokens = format!("reapwin:ad:win:key:week::{week}:tok");
    let month = LimitWindow::Month
        .bucket_containing(now)
        .expect("the month holds now")
        .start;
    let reserved = format!("reapwin:ad:win:key:month::{month}:resv");

    let reaped = backend
        .reap_expired(OffsetDateTime::now_utc())
        .await
        .expect("reap before the deadline");
    assert_eq!(reaped, 0, "a lease before its deadline is not reaped");
    assert_eq!(server.get(&tokens).as_deref(), Some("1000"));

    let reaped = backend
        .reap_expired(OffsetDateTime::now_utc() + Duration::from_secs(120))
        .await
        .expect("reap past the deadline");
    assert_eq!(reaped, 1, "the lease is reaped once");
    assert_eq!(
        server.get(&tokens).as_deref(),
        Some("0"),
        "the hold left the counter it was taken in"
    );
    assert_eq!(server.get(&reserved).as_deref(), Some("0"));
    admission
        .reserve(&request)
        .await
        .expect("the reaped lease's holds are free again");
}

/// A lease is written before its checks run, so a hold can be listed under
/// it; a refusal then takes the lease back out, record and index entry, so
/// the reaper has nothing of a refused request to release.
#[tokio::test]
async fn a_refused_admission_leaves_no_lease_in_the_reapers_index() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let keys = with_windows(vec![window(LimitWindow::Week, WindowMetric::Requests, 1)]);
    let admission = replica_admission(
        keys,
        pricing(),
        HashMap::new(),
        RedisStore::connect(&server.url(), "refused-lease")
            .await
            .expect("connect"),
    );
    let admitted = admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("1/1 this week");
    refusal_of(admission.reserve(&claim("key", "p", "m")).await);

    let client = redis::Client::open(server.url()).expect("client");
    let mut raw = client
        .get_multiplexed_async_connection()
        .await
        .expect("raw connection");
    let indexed: Vec<String> = raw
        .zrangebyscore("refused-lease:leases", "-inf", "+inf")
        .await
        .expect("the lease index");
    assert_eq!(
        indexed,
        vec![
            admitted
                .lease
                .as_ref()
                .expect("the redis backend issues a lease")
                .as_str()
                .to_owned()
        ],
        "only the admitted request's lease waits for the reaper"
    );
}

/// A lease is written before any counter moves, so a replica that dies
/// in between leaves a lease that holds nothing. The reaper must give
/// nothing back on its account: the day's reservation, the minute's tokens
/// and the in-flight slot that a live request holds stay as they were, and
/// that request's own settlement is what brings them down.
#[tokio::test]
async fn a_lease_reaped_before_its_counters_moved_releases_nothing() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let sunday = OffsetDateTime::from_unix_timestamp(at("2026-11-22T12:00:00Z")).expect("sunday");
    let mut keys = budgeted("3");
    if let Some(policy) = keys.get_mut("key") {
        policy.limits.tpm = Some(3_000);
    }
    let url = server.url();
    let connect = || RedisStore::connect(&url, "midcrash");
    let live = RedisAdmissionBackend::new(connect().await.expect("connect"));
    let dying = RedisAdmissionBackend::new(connect().await.expect("connect"))
        .with_lease_ttl(Duration::from_secs(60));
    let admission_of = |backend: RedisAdmissionBackend| {
        let clock = Arc::clone(&clock);
        PolicyAdmission::over_backend(keys.clone(), pricing(), caps(2), Arc::new(backend))
            .with_clock(move || clock())
    };
    let day = day_stamp(sunday);
    let minute = sunday.unix_timestamp().div_euclid(60);
    let reserved = format!("midcrash:ad:resv:key:{day}");
    let tokens = format!("midcrash:ad:tok:key:{minute}");
    let slot = "midcrash:ad:infl:m:p";
    let held = |server: &TestRedis| (server.get(&reserved), server.get(&tokens), server.get(slot));

    // A live request holds one claim: 1 USD of the day, 1,000 tokens of the
    // minute and one of the two slots.
    let live_ticket = admission_of(live.clone())
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("the live request is admitted");
    let held_now = (
        Some("1000000".to_owned()),
        Some("1000".to_owned()),
        Some("1".to_owned()),
    );
    assert_eq!(held(&server), held_now);

    // The dying replica's connection goes down on the first counter it
    // moves, and again on the delete that would take its lease back out.
    // The lease's id is not known ahead, so that fault names any key.
    server.drop_next("EVAL", &format!(":ad:tok:key:{minute}"));
    server.drop_next("DEL", "");
    let error = admission_of(dying.clone())
        .reserve(&claim("key", "p", "m"))
        .await
        .expect_err("the admission fails on the dropped connection");
    assert!(matches!(error, EngineError::Internal(_)), "got {error:?}");
    assert_eq!(
        held(&server),
        held_now,
        "no counter moved before the connection went down"
    );

    let reaped = dying
        .reap_expired(sunday + Duration::from_secs(120))
        .await
        .expect("reap past the dead lease's deadline");
    assert_eq!(reaped, 1, "the dead lease is reaped");
    assert_eq!(
        held(&server),
        held_now,
        "the reaper gave back a reservation, tokens or a slot the dead lease never took"
    );

    live.settle_async(
        live_ticket
            .lease
            .as_ref()
            .expect("the live request's lease"),
        &Settlement {
            now: sunday,
            succeeded: false,
            usage_tokens: None,
            charged_usd: None,
        },
    )
    .await
    .expect("the live request settles");
    assert_eq!(
        held(&server),
        (
            Some("0".to_owned()),
            Some("0".to_owned()),
            Some("0".to_owned())
        ),
        "the live request's settlement releases exactly its own hold"
    );
}

/// A lease whose record cannot be completed gives back everything its
/// admission took: a live request's counters are as they were, nothing of
/// it waits for the reaper, and the next request is admitted as if nothing
/// had been reserved.
#[tokio::test]
async fn a_lease_whose_record_cannot_be_completed_takes_back_what_it_took() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let sunday = OffsetDateTime::from_unix_timestamp(at("2026-11-22T12:00:00Z")).expect("sunday");
    let store = RedisStore::connect(&server.url(), "unrecorded")
        .await
        .expect("connect");
    let backend = RedisAdmissionBackend::new(store.clone()).with_lease_ttl(Duration::from_secs(60));
    let admission =
        PolicyAdmission::over_backend(budgeted("3"), pricing(), caps(2), Arc::new(backend))
            .with_clock({
                let clock = Arc::clone(&clock);
                move || clock()
            });
    let reserved = format!("unrecorded:ad:resv:key:{}", day_stamp(sunday));
    let slot = "unrecorded:ad:infl:m:p";
    let held = || (server.get(&reserved), server.get(slot));

    let live = admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("the live request is admitted");
    let one_claim = (Some("1000000".to_owned()), Some("1".to_owned()));
    assert_eq!(held(), one_claim);

    // The record is written twice: pending, then completed once every
    // counter has moved. The second write is the one that goes unanswered.
    server.drop_nth("SET", "", 2);
    let error = admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect_err("the completing write fails on the dropped connection");
    assert!(matches!(error, EngineError::Internal(_)), "got {error:?}");
    assert_eq!(
        held(),
        one_claim,
        "the failed admission's estimate and slot went back, and the live request's stayed"
    );

    let client = redis::Client::open(server.url()).expect("client");
    let mut raw = client
        .get_multiplexed_async_connection()
        .await
        .expect("raw connection");
    let indexed: Vec<String> = raw
        .zrangebyscore("unrecorded:leases", "-inf", "+inf")
        .await
        .expect("the lease index");
    assert_eq!(
        indexed,
        vec![
            live.lease
                .as_ref()
                .expect("the redis backend issues a lease")
                .as_str()
                .to_owned()
        ],
        "only the live request's lease waits for the reaper"
    );

    admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("the budget and the slots are as free as before the failure");
    assert_eq!(held(), (Some("2000000".to_owned()), Some("2".to_owned())));
}

/// Two reapers racing over the same expired lease must release its
/// counters exactly once: settlement claims the lease by comparing
/// the stored record bytes inside the one script, so the loser of
/// the race releases nothing and no counter dips negative.
#[tokio::test]
async fn reaping_twice_concurrently_releases_once() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "reap2")
        .await
        .expect("connect");
    let backend = RedisAdmissionBackend::new(store.clone()).with_lease_ttl(Duration::from_secs(60));
    let admission =
        PolicyAdmission::over_backend(budgeted("1"), pricing(), caps(1), Arc::new(backend.clone()));
    let reserved_at = OffsetDateTime::now_utc();
    let ticket = admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("one claim, holding the budget and the only slot");
    assert!(ticket.lease.is_some(), "the redis backend issues a lease");

    let past = reserved_at + Duration::from_secs(120);
    let (first, second) = tokio::join!(backend.reap_expired(past), backend.reap_expired(past));
    let reaped = first.expect("first reaper") + second.expect("second reaper");
    assert_eq!(reaped, 1, "exactly one reaper wins the claim and releases");

    let day = day_stamp(reserved_at);
    let reserved: i64 = server
        .get(&format!("reap2:ad:resv:key:{day}"))
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    assert_eq!(reserved, 0, "the reservation is released once, never twice");
    let slot: i64 = server
        .get("reap2:ad:infl:m:p")
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    assert_eq!(slot, 0, "the slot is released once, never twice");
}

/// Two concurrent settles of one lease must release its counters once:
/// the lease is claimed by comparing the stored record bytes inside
/// the one settlement script, so the loser re-reads a gone lease on
/// its retry and returns without touching any counter twice.
#[tokio::test]
async fn a_lease_settled_twice_releases_its_counters_once() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "p2")
        .await
        .expect("connect");
    let admission = replica_admission(budgeted("1"), pricing(), caps(1), store.clone());
    let ticket = admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("takes the only slot and reserves 1 USD");
    let lease = ticket
        .lease
        .as_ref()
        .expect("the redis backend issues a lease");

    let settlement = Settlement {
        now: OffsetDateTime::now_utc(),
        succeeded: false,
        usage_tokens: None,
        charged_usd: None,
    };
    let backend = RedisAdmissionBackend::new(store);
    let (first, second) = tokio::join!(
        backend.settle_async(lease, &settlement),
        backend.settle_async(lease, &settlement),
    );
    first.expect("first settle");
    second.expect("second settle");

    let resv_key = format!("p2:ad:resv:key:{}", day_stamp(OffsetDateTime::now_utc()));
    assert_eq!(
        server.get(&resv_key).as_deref(),
        Some("0"),
        "the reservation is released once, not twice"
    );
    assert_eq!(
        server.get("p2:ad:infl:m:p").as_deref(),
        Some("0"),
        "the in-flight slot is released once, not twice"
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

fn resv_key(prefix: &str, now: OffsetDateTime) -> String {
    format!("{}:ad:resv:key:{}", prefix, day_stamp(now))
}

/// The shared store mirrors the in-process reference: a failover to a
/// pricier member grows the day reservation to the new member's estimate,
/// a reservation that no longer fits refuses, and settlement releases the
/// re-priced amount.
#[tokio::test]
async fn a_rekey_to_a_pricier_member_moves_the_shared_day_reservation() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "reprice")
        .await
        .expect("connect");
    let admission = PolicyAdmission::over_backend(
        budgeted("0.011"),
        reprice_pricing("0.000002", "0.00002"),
        HashMap::new(),
        Arc::new(RedisAdmissionBackend::new(store.clone())),
    );

    // a's estimate (0.001) fits twice; the lease then fails over to b,
    // whose estimate (0.01) fills the budget exactly.
    let first = admission
        .reserve(&claim("key", "a", "m"))
        .await
        .expect("a's estimate fits");
    admission
        .reserve(&claim("key", "a", "m"))
        .await
        .expect("a's estimate fits twice");
    let day = resv_key("reprice", OffsetDateTime::now_utc());
    assert_eq!(server.get(&day).as_deref(), Some("2000"));

    admission
        .rekey(&first, "b", "m")
        .await
        .expect("b's pricier estimate still fits once");
    assert_eq!(
        server.get(&day).as_deref(),
        Some("11000"),
        "the shared reservation moved to b's estimate"
    );

    let refused = admission
        .reserve(&claim("key", "a", "m"))
        .await
        .expect_err("a's estimate no longer fits beside b's");
    assert_eq!(refused.status_code(), 402);

    // Settlement releases what the lease now holds: b's estimate.
    let backend = RedisAdmissionBackend::new(store);
    backend
        .settle_async(
            first
                .lease
                .as_ref()
                .expect("the redis backend issues a lease"),
            &Settlement {
                now: OffsetDateTime::now_utc(),
                succeeded: false,
                usage_tokens: None,
                charged_usd: None,
            },
        )
        .await
        .expect("settle");
    assert_eq!(server.get(&day).as_deref(), Some("1000"));
    admission
        .reserve(&claim("key", "a", "m"))
        .await
        .expect("the refund released b's re-priced estimate");
}

/// A failover whose re-priced reservation alone would exceed the shared
/// budget is refused, and the lease keeps its original reservation.
#[tokio::test]
async fn a_rekey_that_would_exceed_the_shared_budget_is_refused() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "refused")
        .await
        .expect("connect");
    let admission = PolicyAdmission::over_backend(
        budgeted("0.01"),
        reprice_pricing("0.000002", "0.00004"),
        HashMap::new(),
        Arc::new(RedisAdmissionBackend::new(store.clone())),
    );

    let ticket = admission
        .reserve(&claim("key", "a", "m"))
        .await
        .expect("a's estimate fits");
    let refused = admission
        .rekey(&ticket, "b", "m")
        .await
        .expect_err("b's estimate alone would exceed the budget");
    assert!(matches!(
        refused,
        llm_proxy_engine::EngineError::BudgetExhausted { .. }
    ));

    let day = resv_key("refused", OffsetDateTime::now_utc());
    assert_eq!(
        server.get(&day).as_deref(),
        Some("1000"),
        "the refused rekey left the reservation at a's estimate"
    );
    admission
        .reserve(&claim("key", "a", "m"))
        .await
        .expect("a's estimate still fits beside the untouched reservation");

    // Settlement releases the original estimate, not b's.
    let backend = RedisAdmissionBackend::new(store);
    backend
        .settle_async(
            ticket
                .lease
                .as_ref()
                .expect("the redis backend issues a lease"),
            &Settlement {
                now: OffsetDateTime::now_utc(),
                succeeded: false,
                usage_tokens: None,
                charged_usd: None,
            },
        )
        .await
        .expect("settle");
    assert_eq!(
        server.get(&day).as_deref(),
        Some("1000"),
        "the original estimate was released, the second lease's stands"
    );
}

/// Fix 05-7 under concurrency: two leases of one caller failing over to
/// the pricier member together cannot both grow into room the budget has
/// for one. Exactly one rekey is admitted, the other is refused on the
/// budget, and the shared day reservation ends at the budget, not above
/// it (asserted on the final counter value: a refused rekey's growth is
/// visible until its rollback lands, so no trace assertion is made).
#[tokio::test]
async fn two_concurrent_rekeys_of_one_caller_admit_exactly_one_to_the_pricier_member() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "reprice-race")
        .await
        .expect("connect");
    let admission = Arc::new(PolicyAdmission::over_backend(
        budgeted("0.011"),
        reprice_pricing("0.000002", "0.00002"),
        HashMap::new(),
        Arc::new(RedisAdmissionBackend::new(store)),
    ));

    // Two leases on a at 0.001 each; either one alone can grow to b's
    // 0.01 inside the 0.011 budget, but both together cannot.
    let first = admission
        .reserve(&claim("key", "a", "m"))
        .await
        .expect("a's estimate fits");
    let second = admission
        .reserve(&claim("key", "a", "m"))
        .await
        .expect("a's estimate fits twice");
    let day = resv_key("reprice-race", OffsetDateTime::now_utc());
    assert_eq!(server.get(&day).as_deref(), Some("2000"));

    let (one, two) = tokio::join!(
        admission.rekey(&first, "b", "m"),
        admission.rekey(&second, "b", "m"),
    );
    let results = [one, two];
    let admitted = results.iter().filter(|result| result.is_ok()).count();
    let refused: Vec<&EngineError> = results
        .iter()
        .filter_map(|result| result.as_ref().err())
        .collect();
    assert_eq!(
        admitted, 1,
        "exactly one rekey fits the budget: {results:?}"
    );
    assert_eq!(refused.len(), 1, "the other rekey is refused: {results:?}");
    assert!(
        matches!(refused[0], EngineError::BudgetExhausted { .. }),
        "the loser refuses on the budget, got {:?}",
        refused[0]
    );

    let final_value: i64 = server
        .get(&day)
        .expect("the reservation counter stands")
        .parse()
        .expect("an integer counter");
    assert_eq!(
        final_value, 11_000,
        "one lease kept its 0.001 and one grew to 0.01"
    );
    assert!(
        final_value <= 11_000,
        "the final reservation {final_value} is not above the 0.011 USD budget"
    );
}

/// The earlier-day branch of a rekey's re-pricing: a lease made
/// yesterday and repriced today to a pricier member keeps its
/// reservation on its own day's counter — that counter moves by
/// `new - old` and carries its expiry on the move — while the new
/// estimate parked on today's counter for the budget check alone is
/// taken back off completely, leaving today at 0.
#[tokio::test]
async fn a_rekey_of_a_yesterday_lease_moves_yesterday_and_undoes_todays_park() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "reprice-earlier-day")
        .await
        .expect("connect");
    let backend = RedisAdmissionBackend::new(store.clone());
    // The clock the reservation is made with reads yesterday; the
    // rekey's budget check reads the real today, as a failover that
    // crosses midnight does.
    let yesterday = OffsetDateTime::now_utc() - Duration::from_secs(86_400);
    let admission = PolicyAdmission::over_backend(
        budgeted("0.011"),
        reprice_pricing("0.000002", "0.00002"),
        HashMap::new(),
        Arc::new(backend.clone()),
    )
    .with_clock(move || yesterday);

    let ticket = admission
        .reserve(&claim("key", "a", "m"))
        .await
        .expect("a's estimate fits yesterday");
    let old_day = resv_key("reprice-earlier-day", yesterday);
    assert_eq!(
        server.get(&old_day).as_deref(),
        Some("1000"),
        "a's estimate stands on yesterday's counter"
    );
    let today = resv_key("reprice-earlier-day", OffsetDateTime::now_utc());
    assert_eq!(
        server.get(&today),
        None,
        "nothing stands on today's counter yet"
    );

    let now_ms = || {
        u64::try_from(
            OffsetDateTime::now_utc()
                .unix_timestamp_nanos()
                .div_euclid(1_000_000),
        )
        .expect("the clock fits")
    };
    // `DAY_TTL` is 48 hours.
    const DAY_MS: u64 = 48 * 3_600 * 1_000;
    let before = now_ms();
    admission
        .rekey(&ticket, "b", "m")
        .await
        .expect("b's pricier estimate fits today's budget");
    let after = now_ms();

    assert_eq!(
        server.get(&old_day).as_deref(),
        Some("10000"),
        "yesterday's counter moved by new - old (10000 - 1000)"
    );
    let expiry = server
        .expiry_ms(&old_day)
        .expect("yesterday's counter must carry a TTL after the move");
    assert!(
        (before + DAY_MS - 5_000..=after + DAY_MS).contains(&expiry),
        "yesterday's counter must expire about 48 hours (DAY_TTL) after the \
         move, not at {expiry}"
    );
    assert_eq!(
        server.get(&today).as_deref(),
        Some("0"),
        "today's temporary park is completely undone"
    );

    // Settlement releases the re-priced estimate from yesterday's counter,
    // the day the lease was made on, and touches nothing on today's.
    backend
        .settle_async(
            ticket
                .lease
                .as_ref()
                .expect("the redis backend issues a lease"),
            &Settlement {
                now: OffsetDateTime::now_utc(),
                succeeded: false,
                usage_tokens: None,
                charged_usd: None,
            },
        )
        .await
        .expect("settle");
    assert_eq!(
        server.get(&old_day).as_deref(),
        Some("0"),
        "settlement releases the re-priced estimate from yesterday's counter"
    );
    assert_eq!(
        server.get(&today).as_deref(),
        Some("0"),
        "settlement touches nothing on today's counter"
    );
}

/// A slot key first created by a rekey carries the in-flight TTL, like
/// one an admission creates: the reserve that takes the slot sets the
/// expiry in the same step, so a leaked remainder ends within the hour
/// instead of standing forever.
#[tokio::test]
async fn a_slot_first_created_by_a_rekey_carries_a_ttl() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "rekey-ttl")
        .await
        .expect("connect");
    let backend = RedisAdmissionBackend::new(store.clone());
    let admission = PolicyAdmission::over_backend(
        budgeted("0.011"),
        reprice_pricing("0.000002", "0.00002"),
        HashMap::new(),
        Arc::new(backend.clone()),
    );
    // No caps on the reserve, so the lease holds no slot anywhere yet.
    let ticket = admission
        .reserve(&claim("key", "a", "m"))
        .await
        .expect("a's estimate fits");
    let lease = ticket
        .lease
        .as_ref()
        .expect("the redis backend issues a lease");
    let member_slot = "rekey-ttl:ad:infl:m:b";
    let model_slot = "rekey-ttl:ad:infl:mm:b:m";
    assert_eq!(server.get(member_slot), None, "no member slot stands yet");
    assert_eq!(server.get(model_slot), None, "no model slot stands yet");

    let now_ms = || {
        u64::try_from(
            OffsetDateTime::now_utc()
                .unix_timestamp_nanos()
                .div_euclid(1_000_000),
        )
        .expect("the clock fits")
    };
    // `INFLIGHT_TTL` is one hour: a wrong TTL (a minute's or a day's, say)
    // must fail this test, not merely the absence of one.
    const INFLIGHT_MS: u64 = 3_600_000;
    let before = now_ms();
    backend
        .rekey(&lease.clone(), "b", "m", Some(2), Some(2), None, None)
        .await
        .expect("the rekey takes b's slots");
    let after = now_ms();

    assert_eq!(server.get(member_slot).as_deref(), Some("1"));
    assert_eq!(server.get(model_slot).as_deref(), Some("1"));
    for slot in [member_slot, model_slot] {
        let expiry = server
            .expiry_ms(slot)
            .expect("the slot a rekey created must carry a TTL");
        assert!(
            (before + INFLIGHT_MS - 5_000..=after + INFLIGHT_MS).contains(&expiry),
            "the {slot} slot a rekey created must expire about an hour \
             (INFLIGHT_TTL) after the rekey, not at {expiry}"
        );
    }
}

/// Plan 04 L7: a tokens budget window is checked and held in one script
/// round trip. The wire log proves the admission, a live refusal and a
/// dead-hold reap each cost one EVAL and none of the old separate
/// hold-list, existence, increment or expiry commands; the refusals leak
/// no hold, and a dead lease's hold is given back inside the same script
/// that takes the new one, exactly once.
#[tokio::test]
async fn a_budget_window_check_is_one_script_and_reaps_dead_holds_without_leaking() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let keys = with_windows(vec![window(LimitWindow::Week, WindowMetric::Tokens, 1_000)]);
    let admission = replica_admission(
        keys,
        pricing(),
        HashMap::new(),
        RedisStore::connect(&server.url(), "test")
            .await
            .expect("connect"),
    )
    .with_clock({
        let clock = Arc::clone(&clock);
        move || clock()
    });
    let request = claim("key", "p", "m");
    let tokens = format!("test:ad:win:key:week::{}:tok", at("2026-11-16T00:00:00Z"));
    let client = redis::Client::open(server.url()).expect("client");
    let inspect = client
        .get_multiplexed_async_connection()
        .await
        .expect("raw connection");
    let listed = |counter: String| {
        let mut conn = inspect.clone();
        async move {
            let holds: HashMap<String, i64> = conn
                .hgetall(format!("{counter}:held"))
                .await
                .expect("hold list");
            holds
        }
    };
    let evals_in = |log: &[String]| log.iter().filter(|name| name.as_str() == "EVAL").count();
    let assert_one_script = |log: &[String]| {
        assert_eq!(
            evals_in(log),
            1,
            "the budget window check is one EVAL round trip, got {log:?}"
        );
        // The one HGETALL is the caller's read of the listed holds,
        // whose lease keys the script declares; every mutation is
        // inside the EVAL.
        for separate in [
            "HSET", "HDEL", "EXISTS", "INCR", "INCRBY", "EXPIRE", "DECRBY",
        ] {
            assert!(
                !log.iter().any(|name| name == separate),
                "the check must not issue a separate {separate} command, got {log:?}"
            );
        }
    };

    server.start_command_log();
    let held = admission
        .reserve(&request)
        .await
        .expect("the claim holds the week's 1,000 tokens");
    assert_one_script(&server.take_command_log());
    assert_eq!(server.get(&tokens).as_deref(), Some("1000"));
    let lease_of =
        |ticket: &llm_proxy_engine::AdmissionTicket| ticket.lease.clone().expect("a lease");

    // A live hold refuses the next claim in one script, taking and
    // listing nothing: counter and hold list are as they stood.
    server.start_command_log();
    let (message, _) = refusal_of(admission.reserve(&request).await);
    assert!(
        message.contains("tokens limit 1000 per week"),
        "got {message}"
    );
    assert_one_script(&server.take_command_log());
    assert_eq!(server.get(&tokens).as_deref(), Some("1000"));
    assert_eq!(listed(tokens.clone()).await.len(), 1, "no leaked hold");

    // The holder's record is gone (settled, reaped or expired elsewhere)
    // but its hold still stands counted: the next check gives it back
    // inside its own script and holds the window itself.
    let record = format!("test:lease:{}", lease_of(&held).as_str());
    let mut raw = inspect.clone();
    let _: i64 = raw.del(&record).await.expect("claim the lease record");
    server.start_command_log();
    let retaken = admission
        .reserve(&request)
        .await
        .expect("the dead hold is reaped by the check that retakes the window");
    assert_one_script(&server.take_command_log());
    assert_eq!(
        server.get(&tokens).as_deref(),
        Some("1000"),
        "the dead hold left the counter once and the new hold took its place"
    );
    let holds = listed(tokens.clone()).await;
    assert_eq!(holds.len(), 1, "only the new hold is listed: {holds:?}");
    assert!(
        holds.contains_key(lease_of(&retaken).as_str()),
        "the listed hold is the new lease's: {holds:?}"
    );
    let (message, _) = refusal_of(admission.reserve(&request).await);
    assert!(
        message.contains("(held 1000, this request 1000)"),
        "a hold given back twice would have let this through: {message}"
    );
}

/// The cost twin of the one-script check: spent plus reserved plus this
/// request is what the script refuses on, in one EVAL, and a refusal
/// leaves the reserved counter and the hold list exactly as they stood.
#[tokio::test]
async fn a_cost_budget_window_script_counts_spent_plus_reserved_and_refuses_without_leaking() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let keys = with_windows(vec![window(
        LimitWindow::Week,
        WindowMetric::Cost,
        2_500_000,
    )]);
    let admission = replica_admission(
        keys,
        pricing(),
        HashMap::new(),
        RedisStore::connect(&server.url(), "test")
            .await
            .expect("connect"),
    )
    .with_clock({
        let clock = Arc::clone(&clock);
        move || clock()
    });
    let request = claim("key", "p", "m");
    let week = at("2026-11-16T00:00:00Z");
    let spent_key = format!("test:ad:win:key:week::{week}:spent");
    let reserved_key = format!("test:ad:win:key:week::{week}:resv");

    let billed = admission
        .reserve(&request)
        .await
        .expect("1 USD estimated of 2.5");
    assert_eq!(server.get(&reserved_key).as_deref(), Some("1000000"));

    settle_billed(&admission, &billed, "0.1");
    wait_for_value(&server, &spent_key, "100000").await;
    wait_for_value(&server, &reserved_key, "0").await;

    // Two more 1 USD holds fit beside the 0.1 spent (2.1 of 2.5), each
    // admitted by one script.
    server.start_command_log();
    let second = admission
        .reserve(&request)
        .await
        .expect("the second claim fits beside the spent 0.1");
    let log = server.take_command_log();
    assert_eq!(
        log.iter().filter(|name| name.as_str() == "EVAL").count(),
        1,
        "the cost window check is one EVAL round trip, got {log:?}"
    );
    admission
        .reserve(&request)
        .await
        .expect("the third claim fits: 0.1 spent + 2 reserved of 2.5");
    assert_eq!(server.get(&reserved_key).as_deref(), Some("2000000"));

    // The next would take spent + reserved + this request to 3.1 of 2.5:
    // refused by one script, naming the spent and reserved it counted,
    // and leaking no hold.
    assert_cost_refusal_leaks_no_hold(
        &server,
        &admission,
        &request,
        &spent_key,
        &reserved_key,
        RefusalExpectation {
            spent: "100000",
            reserved: "2000000",
            holds: 2,
            message_parts: &[
                "spent 0.1 USD",
                "reserved in flight 2 USD",
                "this request 1 USD",
            ],
        },
    )
    .await;

    // Discriminating case: the refusal above would also have happened had
    // the script ignored `spent` (reserved 2 + this request 1 > 2.5).
    // Settle the second hold billed at 1.6 USD instead: spent is now 1.7
    // (0.1 + 1.6) and one 1.0 hold stands, so spent + reserved + this
    // request (3.7) exceeds 2.5 while reserved + this request (2.0) does
    // not. Only a script that counts `spent` refuses the next claim — and
    // it must still do so in a single EVAL, leaking no hold.
    settle_billed(&admission, &second, "1.6");
    wait_for_value(&server, &spent_key, "1700000").await;
    wait_for_value(&server, &reserved_key, "1000000").await;

    assert_cost_refusal_leaks_no_hold(
        &server,
        &admission,
        &request,
        &spent_key,
        &reserved_key,
        RefusalExpectation {
            spent: "1700000",
            reserved: "1000000",
            holds: 1,
            message_parts: &[
                "spent 1.7 USD",
                "reserved in flight 1 USD",
                "this request 1 USD",
            ],
        },
    )
    .await;
}

/// A corrupt lease record must not wedge the reaper: it is logged,
/// deleted with its index entry, and the pass goes on to reap the valid
/// expired lease behind it. A later pass finds nothing to trip on.
#[tokio::test]
async fn a_corrupt_lease_record_is_deleted_and_the_reaper_moves_on() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "corrupt-reap")
        .await
        .expect("connect");
    let backend = RedisAdmissionBackend::new(store.clone()).with_lease_ttl(Duration::from_secs(60));
    let admission = PolicyAdmission::over_backend(
        budgeted("3"),
        pricing(),
        HashMap::new(),
        Arc::new(backend.clone()),
    );
    let reserved_at = OffsetDateTime::now_utc();
    let valid = admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("the valid lease is admitted");
    let valid_lease = valid
        .lease
        .clone()
        .expect("the redis backend issues a lease");
    let day = day_stamp(reserved_at);
    assert_eq!(
        server
            .get(&format!("corrupt-reap:ad:resv:key:{day}"))
            .as_deref(),
        Some("1000000")
    );

    // A corrupt record, indexed first (score 0 sorts before every real
    // deadline), so the pass meets it before the valid lease.
    let client = redis::Client::open(server.url()).expect("client");
    let mut raw = client
        .get_multiplexed_async_connection()
        .await
        .expect("raw connection");
    let corrupt_record = "corrupt-reap:lease:corrupt-lease";
    let _: () = raw
        .set(corrupt_record, "{not json")
        .await
        .expect("plant the corrupt record");
    let _: usize = raw
        .zadd("corrupt-reap:leases", "corrupt-lease", 0)
        .await
        .expect("index the corrupt lease first");

    let past = reserved_at + Duration::from_secs(120);
    let reaped = backend
        .reap_expired(past)
        .await
        .expect("the pass survives the corrupt record");
    assert_eq!(reaped, 1, "the valid expired lease behind it is reaped");
    assert_eq!(
        server.get(corrupt_record),
        None,
        "the corrupt record is deleted"
    );
    assert_eq!(
        server
            .get(&format!("corrupt-reap:ad:resv:key:{day}"))
            .as_deref(),
        Some("0"),
        "the valid lease's reservation is released"
    );

    let mut raw = raw.clone();
    let indexed: Vec<String> = raw
        .zrangebyscore("corrupt-reap:leases", "-inf", "+inf")
        .await
        .expect("the lease index");
    assert!(
        indexed.iter().all(|id| id != "corrupt-lease"),
        "the corrupt lease's index entry is removed: {indexed:?}"
    );
    assert!(
        indexed.iter().all(|id| id != valid_lease.as_str()),
        "the reaped lease's index entry is removed too: {indexed:?}"
    );

    assert_eq!(
        backend
            .reap_expired(past)
            .await
            .expect("a later pass is clean"),
        0,
        "nothing is left for the next pass to trip on"
    );
    admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("the reaped budget admits again");
}

/// R1: settling a lease with window holds is one atomic script. The
/// claim of the lease and every counter move of the settlement happen
/// together, so no bare DEL of a live lease — and no separate counter
/// command — precedes the charges: an admission can never observe the
/// lease record gone while its holds are still listed and uncharged.
#[tokio::test]
async fn settling_a_lease_with_window_holds_is_one_atomic_script() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let store = RedisStore::connect(&server.url(), "atomic-settle")
        .await
        .expect("connect");
    let keys = with_windows(vec![
        window(LimitWindow::Week, WindowMetric::Tokens, 1_000),
        window(LimitWindow::Week, WindowMetric::Cost, 2_500_000),
    ]);
    let admission = replica_admission(keys, pricing(), HashMap::new(), store.clone()).with_clock({
        let clock = Arc::clone(&clock);
        move || clock()
    });
    let ticket = admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("the claim holds the tokens and cost windows");
    let lease = ticket
        .lease
        .clone()
        .expect("the redis backend issues a lease");
    let backend = RedisAdmissionBackend::new(store);

    server.start_command_log();
    backend
        .settle_async(
            &lease,
            &Settlement {
                now: clock(),
                succeeded: true,
                usage_tokens: Some(400),
                charged_usd: Some(600_000),
            },
        )
        .await
        .expect("settle");
    let log = server.take_command_log();
    assert_eq!(
        log.iter().filter(|name| name.as_str() == "EVAL").count(),
        1,
        "settlement issues exactly one script, got {log:?}"
    );
    for separate in [
        "DEL", "INCR", "INCRBY", "DECR", "DECRBY", "EXPIRE", "HDEL", "ZREM",
    ] {
        assert!(
            !log.iter().any(|name| name == separate),
            "settlement must not issue a separate {separate} command, got {log:?}"
        );
    }

    let week = at("2026-11-16T00:00:00Z");
    assert_eq!(
        server
            .get(&format!("atomic-settle:ad:win:key:week::{week}:tok"))
            .as_deref(),
        Some("400"),
        "usage replaces the tokens hold exactly"
    );
    assert_eq!(
        server
            .get(&format!("atomic-settle:ad:win:key:week::{week}:spent"))
            .as_deref(),
        Some("600000"),
        "the billed cost lands on the window's spent counter"
    );
    assert_eq!(
        server
            .get(&format!("atomic-settle:ad:win:key:week::{week}:resv"))
            .as_deref(),
        Some("0"),
        "the cost hold is released"
    );
    assert_eq!(
        server.get(&format!("atomic-settle:lease:{}", lease.as_str())),
        None,
        "the settled lease is gone"
    );
}

/// R1 stress: lease A holds a full tokens window and most of a cost
/// window; its settlement charges more than it held. Concurrent
/// admissions of the same caller racing the settlement must never be
/// granted against exposure that already exceeds the caps — with a
/// non-atomic settle, an admission that finds A's record deleted but
/// its holds still listed reaps them as dead and is admitted.
#[tokio::test]
async fn admissions_racing_a_settlement_never_observe_the_settling_lease_as_dead() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let store = RedisStore::connect(&server.url(), "settle-race")
        .await
        .expect("connect");
    let keys = with_windows(vec![
        window(LimitWindow::Week, WindowMetric::Tokens, 1_000),
        window(LimitWindow::Week, WindowMetric::Cost, 2_500_000),
    ]);
    let admission = Arc::new(
        replica_admission(keys, pricing(), HashMap::new(), store.clone()).with_clock({
            let clock = Arc::clone(&clock);
            move || clock()
        }),
    );
    let held = admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("A holds the whole tokens window and 1 USD of cost");
    let lease = held
        .lease
        .clone()
        .expect("the redis backend issues a lease");
    let backend = RedisAdmissionBackend::new(store);
    let now = clock();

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
                .expect("settle A");
        })
    };
    let racing = {
        let admission = Arc::clone(&admission);
        let barrier = Arc::clone(&barrier);
        tokio::spawn(async move {
            barrier.wait().await;
            let mut admitted = false;
            let mut attempts = 0;
            while attempts < 200 && !admitted {
                admitted = admission.reserve(&claim("key", "p", "m")).await.is_ok();
                attempts += 1;
            }
            admitted
        })
    };
    settle_task.await.expect("settle task");
    let admitted_during_settle = racing.await.expect("racing task");
    assert!(
        !admitted_during_settle,
        "no admission may be granted against a window whose real exposure already exceeds the caps"
    );
    refusal_of(admission.reserve(&claim("key", "p", "m")).await);
}

/// R2: a Redis error part-way through admission rolls back every
/// counter already moved. The day-budget check's read of spent is
/// dropped after rpm, tpm and the day reservation committed; the
/// failure must leave no counter moved at all.
#[tokio::test]
async fn a_dropped_spent_read_during_admission_rolls_back_every_counter() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "rollback-get")
        .await
        .expect("connect");
    let mut keys = budgeted_with_tpm("0.5", 10_000);
    if let Some(policy) = keys.get_mut("key") {
        policy.limits.rpm = Some(10);
    }
    let admission = replica_admission(keys, pricing(), HashMap::new(), store);
    let now = OffsetDateTime::now_utc();
    let day = day_stamp(now);
    let minute = now.unix_timestamp().div_euclid(60);
    let spent_suffix = format!(":ad:spent:key:{day}");
    server.drop_next("GET", &spent_suffix);

    let error = admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect_err("the dropped spent read fails the admission");
    assert!(matches!(error, EngineError::Internal(_)), "got {error:?}");
    for (label, key) in [
        ("rpm", format!("rollback-get:ad:rq:m:key:{minute}")),
        ("tpm", format!("rollback-get:ad:tok:key:{minute}")),
        ("day reservation", format!("rollback-get:ad:resv:key:{day}")),
    ] {
        let value = server.get(&key);
        assert!(
            value.is_none() || value.as_deref() == Some("0"),
            "the {label} counter must not move after the failed admission, got {value:?} at {key}"
        );
    }
}

/// R2: a Redis error on the model slot, after the member slot and the
/// rpm count committed, rolls both back — no slot or counter leaks.
#[tokio::test]
async fn a_dropped_model_slot_during_admission_rolls_back_the_member_slot() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "rollback-slot")
        .await
        .expect("connect");
    let keys = windowed(10, 100_000);
    let admission_caps: HashMap<String, (Option<u32>, HashMap<String, u32>)> = HashMap::from([(
        "p".to_owned(),
        (Some(10), HashMap::from([("m".to_owned(), 1)])),
    )]);
    let admission = replica_admission(keys, pricing(), admission_caps, store);
    let now = OffsetDateTime::now_utc();
    let minute = now.unix_timestamp().div_euclid(60);
    server.drop_next("EVAL", ":ad:infl:mm:p:m");

    let error = admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect_err("the dropped model slot fails the admission");
    assert!(matches!(error, EngineError::Internal(_)), "got {error:?}");
    for (label, key) in [
        ("rpm", format!("rollback-slot:ad:rq:m:key:{minute}")),
        ("member slot", "rollback-slot:ad:infl:m:p".to_owned()),
        ("model slot", "rollback-slot:ad:infl:mm:p:m".to_owned()),
    ] {
        let value = server.get(&key);
        assert!(
            value.is_none() || value.as_deref() == Some("0"),
            "the {label} must be rolled back, got {value:?} at {key}"
        );
    }
}

/// R3: a settle racing a rekey of the same lease must never resurrect
/// it. However the two interleave, no lease key survives once both
/// return, and the slots and day reservation end where the settlement
/// alone leaves them — released exactly once, never twice. With an
/// unconditional record write the rekey resurrects a zombie lease
/// (no index entry) whenever the settle lands between its read and
/// its write.
#[tokio::test]
async fn a_settle_racing_a_rekey_never_resurrects_the_lease() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let sunday = OffsetDateTime::from_unix_timestamp(at("2026-11-22T12:00:00Z")).expect("sunday");
    let store = RedisStore::connect(&server.url(), "rekey-race")
        .await
        .expect("connect");
    let caps_ab: HashMap<String, (Option<u32>, HashMap<String, u32>)> = HashMap::from([
        (
            "a".to_owned(),
            (Some(2), HashMap::from([("m".to_owned(), 2)])),
        ),
        (
            "b".to_owned(),
            (Some(2), HashMap::from([("m".to_owned(), 2)])),
        ),
    ]);
    let backend = Arc::new(RedisAdmissionBackend::new(store.clone()));
    let admission = PolicyAdmission::over_backend(
        budgeted("3"),
        reprice_pricing("0.000002", "0.00002"),
        caps_ab,
        Arc::clone(&backend) as Arc<dyn AdmissionBackend>,
    )
    .with_clock({
        let clock = Arc::clone(&clock);
        move || clock()
    });
    let day = day_stamp(sunday);
    let resv_key = format!("rekey-race:ad:resv:key:{day}");

    for iteration in 0..25 {
        let ticket = admission
            .reserve(&claim("key", "a", "m"))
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
                            now: sunday,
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

        assert_eq!(
            server.get(&format!("rekey-race:lease:{}", lease.as_str())),
            None,
            "iteration {iteration}: no lease key survives settle racing rekey"
        );
        for (label, key) in [
            ("a member slot", "rekey-race:ad:infl:m:a".to_owned()),
            ("a model slot", "rekey-race:ad:infl:mm:a:m".to_owned()),
            ("b member slot", "rekey-race:ad:infl:m:b".to_owned()),
            ("b model slot", "rekey-race:ad:infl:mm:b:m".to_owned()),
            ("day reservation", resv_key.clone()),
        ] {
            let value = server.get(&key);
            assert!(
                value.is_none() || value.as_deref() == Some("0"),
                "iteration {iteration}: the {label} ends released exactly once, got {value:?}"
            );
        }
    }
}

/// R4: settlement never increments-then-expires as two commands, so a
/// connection drop cannot leave a recreated spent or token key with
/// no TTL. Arming a drop on the next EXPIRE command changes nothing:
/// the settlement is one script, and every counter it recreates
/// carries an expiry afterwards.
#[tokio::test]
async fn settlement_recreates_counters_with_ttls_in_one_step() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let sunday = OffsetDateTime::from_unix_timestamp(at("2026-11-22T12:00:00Z")).expect("sunday");
    let store = RedisStore::connect(&server.url(), "settle-ttl")
        .await
        .expect("connect");
    let keys = with_windows(vec![
        window(LimitWindow::Week, WindowMetric::Tokens, 1_000),
        window(LimitWindow::Week, WindowMetric::Cost, 2_500_000),
    ]);
    let admission = replica_admission(keys, pricing(), HashMap::new(), store.clone()).with_clock({
        let clock = Arc::clone(&clock);
        move || clock()
    });
    let ticket = admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("the claim holds both windows");
    let lease = ticket
        .lease
        .clone()
        .expect("the redis backend issues a lease");
    let backend = RedisAdmissionBackend::new(store);

    let week = at("2026-11-16T00:00:00Z");
    let day = day_stamp(sunday);
    let minute = sunday.unix_timestamp().div_euclid(60);
    let keys_to_check = [
        format!("settle-ttl:ad:spent:key:{day}"),
        format!("settle-ttl:ad:tok:key:{minute}"),
        format!("settle-ttl:ad:win:key:week::{week}:tok"),
        format!("settle-ttl:ad:win:key:week::{week}:spent"),
    ];
    // Expire the counters out from under the lease, so settlement must
    // recreate the charged ones.
    let client = redis::Client::open(server.url()).expect("client");
    let mut raw = client
        .get_multiplexed_async_connection()
        .await
        .expect("raw connection");
    for key in &keys_to_check {
        let _: i64 = raw.del(key).await.expect("expire the counter");
    }

    server.drop_next("EXPIRE", "");
    backend
        .settle_async(
            &lease,
            &Settlement {
                now: clock(),
                succeeded: true,
                usage_tokens: Some(400),
                charged_usd: Some(600_000),
            },
        )
        .await
        .expect("settlement is one script; no EXPIRE round trip can be dropped");

    for key in &keys_to_check {
        assert!(
            server.get(key).is_some(),
            "settlement recreated the charged counter at {key}"
        );
        assert!(
            server.expiry_ms(key).is_some(),
            "the recreated counter at {key} carries a TTL, never a bare increment"
        );
    }
}

/// R5: reaping a dead hold never drives the counter below zero. The
/// dead lease held 1,000 tokens but the counter now stands at 100
/// (expired and recreated smaller); the next check gives the dead
/// hold back clamped at zero, then takes its own 20 — never a
/// negative counter a later admission could spend against.
#[tokio::test]
async fn reaping_a_dead_hold_never_drives_the_counter_negative() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let store = RedisStore::connect(&server.url(), "clamp-reap")
        .await
        .expect("connect");
    let keys = with_windows(vec![window(LimitWindow::Week, WindowMetric::Tokens, 1_000)]);
    let admission = replica_admission(keys, pricing(), HashMap::new(), store).with_clock({
        let clock = Arc::clone(&clock);
        move || clock()
    });
    let held = admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("the dead lease to be holds the whole window");
    let lease = held
        .lease
        .clone()
        .expect("the redis backend issues a lease");

    let week = at("2026-11-16T00:00:00Z");
    let tok_key = format!("clamp-reap:ad:win:key:week::{week}:tok");
    let client = redis::Client::open(server.url()).expect("client");
    let mut raw = client
        .get_multiplexed_async_connection()
        .await
        .expect("raw connection");
    let _: () = raw
        .set_ex(&tok_key, "100", 3600)
        .await
        .expect("shrink the counter");
    let _: i64 = raw
        .del(format!("clamp-reap:lease:{}", lease.as_str()))
        .await
        .expect("the lease record is gone");

    admission
        .reserve(&claim_with_tokens("key", 10, Some(10)))
        .await
        .expect("the small claim fits once the dead hold is reaped clamped");
    assert_eq!(
        server.get(&tok_key).as_deref(),
        Some("20"),
        "the dead 1,000 was clamped at zero, not driven to -900 under the new hold"
    );
}

/// R5: settlement releases clamped at zero. The day reservation, the
/// minute's tokens and the member slot are all driven below what the
/// lease holds before it settles (keys expired and recreated
/// smaller); the settlement must leave each at 0, never negative —
/// a negative reservation would enlarge the caller's budget.
#[tokio::test]
async fn settlement_releases_never_drive_counters_below_zero() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let sunday = OffsetDateTime::from_unix_timestamp(at("2026-11-22T12:00:00Z")).expect("sunday");
    let store = RedisStore::connect(&server.url(), "clamp-settle")
        .await
        .expect("connect");
    let backend = RedisAdmissionBackend::new(store.clone());
    let admission = PolicyAdmission::over_backend(
        budgeted_with_tpm("3", 3_000),
        pricing(),
        caps(2),
        Arc::new(backend.clone()),
    )
    .with_clock({
        let clock = Arc::clone(&clock);
        move || clock()
    });
    let ticket = admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("the lease whose counters shrink under it");
    let lease = ticket
        .lease
        .clone()
        .expect("the redis backend issues a lease");

    let day = day_stamp(sunday);
    let minute = sunday.unix_timestamp().div_euclid(60);
    let resv_key = format!("clamp-settle:ad:resv:key:{day}");
    let tok_key = format!("clamp-settle:ad:tok:key:{minute}");
    let slot_key = "clamp-settle:ad:infl:m:p";
    let client = redis::Client::open(server.url()).expect("client");
    let mut raw = client
        .get_multiplexed_async_connection()
        .await
        .expect("raw connection");
    let _: () = raw
        .set_ex(&resv_key, "100", 3600)
        .await
        .expect("shrink resv");
    let _: () = raw
        .set_ex(&tok_key, "10", 120)
        .await
        .expect("shrink tokens");
    let _: () = raw
        .set_ex(slot_key, "0", 3600)
        .await
        .expect("zero the slot");

    backend
        .settle_async(
            &lease,
            &Settlement {
                now: sunday,
                succeeded: false,
                usage_tokens: None,
                charged_usd: None,
            },
        )
        .await
        .expect("settle");

    assert_eq!(
        server.get(&resv_key).as_deref(),
        Some("0"),
        "reservation clamped"
    );
    assert_eq!(
        server.get(&tok_key).as_deref(),
        Some("0"),
        "minute tokens clamped"
    );
    assert_eq!(server.get(slot_key).as_deref(), Some("0"), "slot clamped");
}

/// R6: reading an expired cooldown must not delete a fresh one another
/// replica wrote after the read. The reader is paused deterministically
/// just before its delete lands; the fresh cooldown is written inside
/// the pause, and must still stand after the reader resumes.
#[tokio::test]
async fn reading_an_expired_cooldown_deletes_no_fresh_one() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "cd-race")
        .await
        .expect("connect");
    let reader = RedisCooldowns::new(store.clone());
    let writer = RedisCooldowns::new(store);
    let now = OffsetDateTime::now_utc();
    reader
        .cooldown_provider(
            "m",
            now - Duration::from_secs(5),
            CooldownReason::RateLimited,
        )
        .await;
    assert_eq!(
        server.get("cd-race:cd:p:m").as_deref(),
        Some(unix_ms_of(now - Duration::from_secs(5)).to_string()).as_deref(),
        "the stored cooldown is already expired (and not yet lazily deleted)"
    );

    // Pause the reader at its delete (a DEL on the old code, the
    // conditional-delete script on the fixed one), write a fresh
    // cooldown inside the pause, then let the delete land.
    let pause = server.pause_next(&["DEL", "EVAL"], ":cd:p:m");
    let reader_task = {
        let reader = RedisCooldowns::new(
            RedisStore::connect(&server.url(), "cd-race")
                .await
                .expect("connect"),
        );
        tokio::spawn(async move { reader.provider_available("m", now).await })
    };
    let waiter = pause.clone();
    let triggered = tokio::task::spawn_blocking(move || waiter.wait_triggered())
        .await
        .expect("join the pause waiter");
    assert!(triggered, "the reader reached its delete");
    writer
        .cooldown_provider(
            "m",
            now + Duration::from_secs(60),
            CooldownReason::RateLimited,
        )
        .await;
    pause.release();
    let _read_available = reader_task.await.expect("reader task");
    assert!(
        !writer.provider_available("m", now).await,
        "the fresh cooldown written during the reader's delete must still stand"
    );
    assert!(
        server.get("cd-race:cd:p:m").is_some(),
        "the fresh cooldown key was not deleted by the expired read"
    );
}

/// R7: on a cluster-mode server, connect refuses a prefix with no hash
/// tag (its keys would scatter across slots and multi-key scripts
/// would CROSSSLOT) and names the remedy; a tagged prefix connects.
#[tokio::test]
async fn cluster_mode_refuses_an_untagged_prefix_and_accepts_a_tagged_one() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    server.set_cluster_enabled(true);

    let refused = RedisStore::connect(&server.url(), "untagged").await;
    match refused {
        Err(llm_proxy_store_redis::RedisStoreError::ClusterNeedsHashTag { .. }) => {}
        Err(other) => panic!("the cluster refusal is its own error, got {other:?}"),
        Ok(_) => panic!("an untagged prefix must be refused on a cluster"),
    }
    let message = RedisStore::connect(&server.url(), "untagged")
        .await
        .expect_err("refused again for the message")
        .to_string();
    assert!(
        message.contains("{llm-proxy}"),
        "the refusal names the hash-tag remedy: {message}"
    );

    let tagged = RedisStore::connect(&server.url(), "{llm-proxy}")
        .await
        .expect("a hash-tagged prefix connects on a cluster");
    let cooldowns = RedisCooldowns::new(tagged);
    let now = OffsetDateTime::now_utc();
    cooldowns
        .cooldown_provider(
            "m",
            now + Duration::from_secs(30),
            CooldownReason::RateLimited,
        )
        .await;
    assert!(
        !cooldowns.provider_available("m", now).await,
        "the tagged deployment's keys work under the one slot"
    );
    assert!(
        server.get("{llm-proxy}:cd:p:m").is_some(),
        "keys carry the hash tag"
    );
}

/// R7: a non-numeric value already stored under a cooldown key reads
/// as absent to the set-if-greater script, so a fresh cooldown is
/// written over it instead of the script erroring on tonumber.
#[tokio::test]
async fn a_cooldown_write_over_a_non_numeric_stored_value_lands() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let store = RedisStore::connect(&server.url(), "test")
        .await
        .expect("connect");
    let cooldowns = RedisCooldowns::new(store);
    let now = OffsetDateTime::now_utc();

    let client = redis::Client::open(server.url()).expect("client");
    let mut raw = client
        .get_multiplexed_async_connection()
        .await
        .expect("raw connection");
    let _: () = raw
        .set("test:cd:p:member", "not-a-number")
        .await
        .expect("seed a non-numeric stored reset");

    cooldowns
        .cooldown_provider(
            "member",
            now + Duration::from_secs(30),
            CooldownReason::RateLimited,
        )
        .await;

    assert!(
        !cooldowns.provider_available("member", now).await,
        "the write landed over the non-numeric value"
    );
    assert_eq!(
        server
            .get("test:cd:p:member")
            .map(|value| value.parse::<i64>().is_ok()),
        Some(true),
        "the stored reset is numeric again"
    );
}
/// One repriced window hold for the rekey_windows tests.
fn rw_demand(metric: WindowMetric, max: u64, reserved: u64) -> WindowDemand {
    WindowDemand {
        window: LimitWindow::Week,
        scope: Arc::from(""),
        metric,
        max,
        reserved,
    }
}

/// Reserves one lease over the given week windows on the sunday clock.
async fn reserve_rw_lease(
    store: &RedisStore,
    clock: Arc<dyn Fn() -> OffsetDateTime + Send + Sync>,
    windows: Vec<WindowRule>,
) -> (PolicyAdmission, llm_proxy_engine::AdmissionTicket) {
    let admission = replica_admission(
        with_windows(windows),
        pricing(),
        HashMap::new(),
        store.clone(),
    )
    .with_clock({
        let c = Arc::clone(&clock);
        move || c()
    });
    let ticket = admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("reserve the lease to re-price");
    (admission, ticket)
}

fn rw_sunday() -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(at("2026-11-22T12:00:00Z")).expect("sunday")
}

async fn rw_settle_failed(backend: &RedisAdmissionBackend, lease: &LeaseId, now: OffsetDateTime) {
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
        .expect("settle");
}

/// Follow-up R Step 1: growth within the cap moves every hold
/// (tokens and cost), the record carries the new amounts, and a later
/// settlement releases exactly the new amounts.
#[tokio::test]
async fn rekey_windows_growth_within_cap_moves_holds_and_settle_releases_them() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let sunday = rw_sunday();
    let store = RedisStore::connect(&server.url(), "rw")
        .await
        .expect("connect");
    let (_admission, ticket) = reserve_rw_lease(
        &store,
        clock,
        vec![
            window(LimitWindow::Week, WindowMetric::Tokens, 100_000),
            window(LimitWindow::Week, WindowMetric::Cost, 2_500_000),
        ],
    )
    .await;
    let lease = ticket.lease.clone().expect("a lease");
    let week = at("2026-11-16T00:00:00Z");
    let tok_key = format!("rw:ad:win:key:week::{week}:tok");
    let cost_key = format!("rw:ad:win:key:week::{week}:resv");
    assert_eq!(server.get(&tok_key).as_deref(), Some("1000"));
    assert_eq!(server.get(&cost_key).as_deref(), Some("1000000"));

    let backend = RedisAdmissionBackend::new(store);
    backend
        .rekey_windows(
            &lease,
            &[
                rw_demand(WindowMetric::Tokens, 100_000, 1_600),
                rw_demand(WindowMetric::Cost, 2_500_000, 1_600_000),
            ],
        )
        .await
        .expect("growth within both caps succeeds");

    assert_eq!(server.get(&tok_key).as_deref(), Some("1600"));
    assert_eq!(server.get(&cost_key).as_deref(), Some("1600000"));
    assert_eq!(
        server
            .hash_get(&format!("{tok_key}:held"), lease.as_str())
            .as_deref(),
        Some("1600")
    );
    assert_eq!(
        server
            .hash_get(&format!("{cost_key}:held"), lease.as_str())
            .as_deref(),
        Some("1600000")
    );
    let record = server
        .get(&format!("rw:lease:{}", lease.as_str()))
        .expect("the record stands");
    assert!(
        record.contains("\"reserved\":1600") && record.contains("\"reserved\":1600000"),
        "the record carries the new amounts: {record}"
    );

    rw_settle_failed(&backend, &lease, sunday).await;
    assert!(
        matches!(server.get(&tok_key).as_deref(), None | Some("0")),
        "settlement released the grown tokens hold"
    );
    assert!(
        matches!(server.get(&cost_key).as_deref(), None | Some("0")),
        "settlement released the grown cost hold"
    );
}

/// Follow-up R Step 1: growth past the cap is refused as
/// BudgetExhausted and leaves counter, listing and record untouched.
#[tokio::test]
async fn rekey_windows_growth_past_cap_refuses_and_moves_nothing() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let store = RedisStore::connect(&server.url(), "rw")
        .await
        .expect("connect");
    let (_admission, ticket) = reserve_rw_lease(
        &store,
        clock,
        vec![window(LimitWindow::Week, WindowMetric::Cost, 2_500_000)],
    )
    .await;
    let lease = ticket.lease.clone().expect("a lease");
    let week = at("2026-11-16T00:00:00Z");
    let cost_key = format!("rw:ad:win:key:week::{week}:resv");
    let record_before = server.get(&format!("rw:lease:{}", lease.as_str()));

    let backend = RedisAdmissionBackend::new(store);
    let refused = backend
        .rekey_windows(
            &lease,
            &[rw_demand(WindowMetric::Cost, 2_500_000, 3_000_000)],
        )
        .await
        .expect_err("growth past the cap refuses");
    assert!(
        matches!(refused, EngineError::BudgetExhausted { .. }),
        "got {refused:?}"
    );
    assert_eq!(server.get(&cost_key).as_deref(), Some("1000000"));
    assert_eq!(
        server
            .hash_get(&format!("{cost_key}:held"), lease.as_str())
            .as_deref(),
        Some("1000000")
    );
    assert_eq!(
        server.get(&format!("rw:lease:{}", lease.as_str())),
        record_before,
        "the record is byte-identical after the refusal"
    );
}

/// Follow-up R Step 1: a multi-window move where one window overflows
/// moves no hold at all, including the window that would have fit.
#[tokio::test]
async fn rekey_windows_one_overflow_moves_no_hold() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let store = RedisStore::connect(&server.url(), "rw")
        .await
        .expect("connect");
    let (_admission, ticket) = reserve_rw_lease(
        &store,
        clock,
        vec![
            window(LimitWindow::Week, WindowMetric::Tokens, 100_000),
            window(LimitWindow::Week, WindowMetric::Cost, 2_500_000),
        ],
    )
    .await;
    let lease = ticket.lease.clone().expect("a lease");
    let week = at("2026-11-16T00:00:00Z");
    let tok_key = format!("rw:ad:win:key:week::{week}:tok");
    let cost_key = format!("rw:ad:win:key:week::{week}:resv");

    let backend = RedisAdmissionBackend::new(store);
    let refused = backend
        .rekey_windows(
            &lease,
            &[
                rw_demand(WindowMetric::Tokens, 100_000, 5_000),
                rw_demand(WindowMetric::Cost, 2_500_000, 3_000_000),
            ],
        )
        .await
        .expect_err("the cost overflow refuses the whole move");
    assert!(matches!(refused, EngineError::BudgetExhausted { .. }));
    assert_eq!(
        server.get(&tok_key).as_deref(),
        Some("1000"),
        "tokens unmoved"
    );
    assert_eq!(
        server.get(&cost_key).as_deref(),
        Some("1000000"),
        "cost unmoved"
    );
}

/// Follow-up R Step 1: shrinking a hold and restoring it afterwards
/// both succeed (the compensation restore path), ending at the
/// original amount everywhere.
#[tokio::test]
async fn rekey_windows_shrink_then_restore_succeeds() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let store = RedisStore::connect(&server.url(), "rw")
        .await
        .expect("connect");
    let (_admission, ticket) = reserve_rw_lease(
        &store,
        clock,
        vec![window(LimitWindow::Week, WindowMetric::Cost, 2_500_000)],
    )
    .await;
    let lease = ticket.lease.clone().expect("a lease");
    let week = at("2026-11-16T00:00:00Z");
    let cost_key = format!("rw:ad:win:key:week::{week}:resv");
    let backend = RedisAdmissionBackend::new(store);

    backend
        .rekey_windows(&lease, &[rw_demand(WindowMetric::Cost, 2_500_000, 400_000)])
        .await
        .expect("a shrink always succeeds");
    assert_eq!(server.get(&cost_key).as_deref(), Some("400000"));
    backend
        .rekey_windows(
            &lease,
            &[rw_demand(WindowMetric::Cost, 2_500_000, 1_000_000)],
        )
        .await
        .expect("restoring the original amount succeeds");
    assert_eq!(server.get(&cost_key).as_deref(), Some("1000000"));
    assert_eq!(
        server
            .hash_get(&format!("{cost_key}:held"), lease.as_str())
            .as_deref(),
        Some("1000000")
    );
}

/// Follow-up R Step 1: a rekey landing between rekey_windows's read
/// and its script loses the claim: the loser returns Internal, moves
/// nothing, and the winning rekey's record stands.
#[tokio::test]
async fn rekey_windows_claim_lost_to_a_rekey_returns_err_and_moves_nothing() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let store = RedisStore::connect(&server.url(), "rw")
        .await
        .expect("connect");
    let (_admission, ticket) = reserve_rw_lease(
        &store,
        clock,
        vec![window(LimitWindow::Week, WindowMetric::Cost, 2_500_000)],
    )
    .await;
    let lease = ticket.lease.clone().expect("a lease");
    let week = at("2026-11-16T00:00:00Z");
    let cost_key = format!("rw:ad:win:key:week::{week}:resv");
    let backend = Arc::new(RedisAdmissionBackend::new(store.clone()));

    let pause = server.pause_next(&["EVAL"], &format!(":lease:{}", lease.as_str()));
    let task = {
        let backend = Arc::clone(&backend);
        let lease = lease.clone();
        tokio::spawn(async move {
            backend
                .rekey_windows(
                    &lease,
                    &[rw_demand(WindowMetric::Cost, 2_500_000, 1_600_000)],
                )
                .await
        })
    };
    let waiter = pause.clone();
    let triggered = tokio::task::spawn_blocking(move || waiter.wait_triggered())
        .await
        .expect("join the pause waiter");
    assert!(triggered, "rekey_windows reached its script");
    let intervening = RedisAdmissionBackend::new(
        RedisStore::connect(&server.url(), "rw")
            .await
            .expect("connect"),
    );
    intervening
        .rekey(&lease, "b", "m", Some(2), Some(2), None, None)
        .await
        .expect("the intervening rekey lands");
    pause.release();
    let outcome = task.await.expect("rekey_windows task");
    assert!(
        matches!(outcome, Err(EngineError::Internal(_))),
        "a claim lost to a changed record is an error, got {outcome:?}"
    );
    assert_eq!(
        server.get(&cost_key).as_deref(),
        Some("1000000"),
        "nothing moved"
    );
    let record = server
        .get(&format!("rw:lease:{}", lease.as_str()))
        .expect("record");
    assert!(
        record.contains("\"member\":\"b\""),
        "the winner stands: {record}"
    );
}

/// Follow-up R Step 1: a settlement landing between rekey_windows's
/// read and its script loses the claim to a gone lease: Ok, and the
/// settlement's release stands.
#[tokio::test]
async fn rekey_windows_claim_lost_to_a_settle_returns_ok() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let sunday = rw_sunday();
    let store = RedisStore::connect(&server.url(), "rw")
        .await
        .expect("connect");
    let (_admission, ticket) = reserve_rw_lease(
        &store,
        clock,
        vec![window(LimitWindow::Week, WindowMetric::Cost, 2_500_000)],
    )
    .await;
    let lease = ticket.lease.clone().expect("a lease");
    let week = at("2026-11-16T00:00:00Z");
    let cost_key = format!("rw:ad:win:key:week::{week}:resv");
    let backend = Arc::new(RedisAdmissionBackend::new(store.clone()));

    let pause = server.pause_next(&["EVAL"], &format!(":lease:{}", lease.as_str()));
    let task = {
        let backend = Arc::clone(&backend);
        let lease = lease.clone();
        tokio::spawn(async move {
            backend
                .rekey_windows(
                    &lease,
                    &[rw_demand(WindowMetric::Cost, 2_500_000, 1_600_000)],
                )
                .await
        })
    };
    let waiter = pause.clone();
    let triggered = tokio::task::spawn_blocking(move || waiter.wait_triggered())
        .await
        .expect("join the pause waiter");
    assert!(triggered, "rekey_windows reached its script");
    let intervening = RedisAdmissionBackend::new(
        RedisStore::connect(&server.url(), "rw")
            .await
            .expect("connect"),
    );
    rw_settle_failed(&intervening, &lease, sunday).await;
    pause.release();
    let outcome = task.await.expect("rekey_windows task");
    assert!(
        outcome.is_ok(),
        "a gone lease re-prices as Ok, got {outcome:?}"
    );
    assert_eq!(server.get(&format!("rw:lease:{}", lease.as_str())), None);
    assert!(matches!(server.get(&cost_key).as_deref(), None | Some("0")));
}

/// Follow-up R Step 1: a wrong-typed counter key aborts the move
/// before anything is touched: the error names the key, the tokens
/// hold that would have moved first is unmoved, and the record is
/// byte-identical.
#[tokio::test]
async fn rekey_windows_wrong_type_key_aborts_before_any_mutation() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let store = RedisStore::connect(&server.url(), "rw")
        .await
        .expect("connect");
    let (_admission, ticket) = reserve_rw_lease(
        &store,
        clock,
        vec![
            window(LimitWindow::Week, WindowMetric::Tokens, 100_000),
            window(LimitWindow::Week, WindowMetric::Cost, 2_500_000),
        ],
    )
    .await;
    let lease = ticket.lease.clone().expect("a lease");
    let week = at("2026-11-16T00:00:00Z");
    let tok_key = format!("rw:ad:win:key:week::{week}:tok");
    let cost_key = format!("rw:ad:win:key:week::{week}:resv");
    let record_before = server.get(&format!("rw:lease:{}", lease.as_str()));

    let client = redis::Client::open(server.url()).expect("client");
    let mut raw = client
        .get_multiplexed_async_connection()
        .await
        .expect("raw connection");
    let _: i64 = raw.del(&cost_key).await.expect("clear the counter");
    let _: usize = raw.hset(&cost_key, "seed", "1").await.expect("seed a hash");

    let backend = RedisAdmissionBackend::new(store);
    let error = backend
        .rekey_windows(
            &lease,
            &[
                rw_demand(WindowMetric::Tokens, 100_000, 1_600),
                rw_demand(WindowMetric::Cost, 2_500_000, 1_600_000),
            ],
        )
        .await
        .expect_err("a wrong-typed counter aborts the move");
    assert!(
        matches!(error, EngineError::Internal(_)) && error.to_string().contains(&cost_key),
        "the error names the offending key, got {error:?}"
    );
    assert_eq!(
        server.get(&tok_key).as_deref(),
        Some("1000"),
        "tokens unmoved"
    );
    assert_eq!(
        server
            .hash_get(&format!("{tok_key}:held"), lease.as_str())
            .as_deref(),
        Some("1000")
    );
    assert_eq!(
        server.get(&format!("rw:lease:{}", lease.as_str())),
        record_before,
        "the record is untouched"
    );
}

/// Follow-up R Step 1 end-to-end: a failover through PolicyAdmission
/// to a pricier member re-prices the cost-window hold on Redis
/// instead of refusing with the backend default's Internal error.
#[tokio::test]
async fn failover_to_a_pricier_member_reprices_the_cost_hold_on_redis() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let sunday = rw_sunday();
    let store = RedisStore::connect(&server.url(), "rw")
        .await
        .expect("connect");
    let price = |rate: &str| ModelPricing {
        input: rate.parse().expect("decimal"),
        output: rate.parse().expect("decimal"),
        ..ModelPricing::default()
    };
    let pricing_map = HashMap::from([
        (("p".to_owned(), "m".to_owned()), price("0.001")),
        (("b".to_owned(), "m".to_owned()), price("0.002")),
    ]);
    let admission = replica_admission(
        with_windows(vec![window(
            LimitWindow::Week,
            WindowMetric::Cost,
            2_500_000,
        )]),
        pricing_map,
        HashMap::new(),
        store.clone(),
    )
    .with_clock({
        let c = Arc::clone(&clock);
        move || c()
    });
    let ticket = admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("reserve at the first member's price");
    let lease = ticket.lease.clone().expect("a lease");
    let week = at("2026-11-16T00:00:00Z");
    let cost_key = format!("rw:ad:win:key:week::{week}:resv");
    assert_eq!(server.get(&cost_key).as_deref(), Some("1000000"));

    admission
        .rekey(&ticket, "b", "m")
        .await
        .expect("failover to the pricier member re-prices instead of refusing");

    assert_eq!(server.get(&cost_key).as_deref(), Some("2000000"));
    assert_eq!(
        server
            .hash_get(&format!("{cost_key}:held"), lease.as_str())
            .as_deref(),
        Some("2000000")
    );
    let backend = RedisAdmissionBackend::new(store);
    rw_settle_failed(&backend, &lease, sunday).await;
    assert!(matches!(server.get(&cost_key).as_deref(), None | Some("0")));
}

/// Follow-up R Step 2.1: a wrong-typed counter key aborts settlement
/// before the lease is claimed: the error names the key, the record
/// and every counter stand untouched, and after the operator removes
/// the offending key the same settlement retries and lands in full.
#[tokio::test]
async fn settlement_aborts_before_the_claim_on_a_wrong_type_counter() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let sunday = rw_sunday();
    let store = RedisStore::connect(&server.url(), "settle-type")
        .await
        .expect("connect");
    let admission = replica_admission(budgeted("3"), pricing(), HashMap::new(), store.clone())
        .with_clock({
            let c = Arc::clone(&clock);
            move || c()
        });
    let ticket = admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("reserve");
    let lease = ticket.lease.clone().expect("a lease");
    let day = day_stamp(sunday);
    let spent_key = format!("settle-type:ad:spent:key:{day}");
    let resv_key = format!("settle-type:ad:resv:key:{day}");
    assert_eq!(server.get(&resv_key).as_deref(), Some("1000000"));

    let client = redis::Client::open(server.url()).expect("client");
    let mut raw = client
        .get_multiplexed_async_connection()
        .await
        .expect("raw connection");
    let _: usize = raw
        .hset(&spent_key, "seed", "1")
        .await
        .expect("seed a hash");

    let backend = RedisAdmissionBackend::new(store);
    let settlement = Settlement {
        now: sunday,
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
    assert!(
        server
            .get(&format!("settle-type:lease:{}", lease.as_str()))
            .is_some(),
        "the lease record is intact for a retry"
    );
    assert_eq!(
        server.get(&resv_key).as_deref(),
        Some("1000000"),
        "the day reservation is untouched"
    );

    let _: i64 = raw.del(&spent_key).await.expect("remove the seed");
    backend
        .settle_async(&lease, &settlement)
        .await
        .expect("the retried settlement lands in full");
    assert_eq!(server.get(&spent_key).as_deref(), Some("600000"));
    assert_eq!(
        server.get(&format!("settle-type:lease:{}", lease.as_str())),
        None
    );
    assert!(matches!(server.get(&resv_key).as_deref(), None | Some("0")));
}

/// Follow-up R Step 2.2: a rekey landing between settlement's read
/// and its script loses settlement the claim; settlement re-reads
/// the rekeyed record and retries once, so the rekeyed lease is
/// still charged (and its new slots released) instead of surviving
/// to be reaped uncharged. The interleaving is pinned with a pause,
/// on a separate connection for the intervening rekey.
#[tokio::test]
async fn a_settle_that_loses_the_claim_to_a_rekey_retries_and_charges_the_rekeyed_lease() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let sunday = rw_sunday();
    let store = RedisStore::connect(&server.url(), "settle-retry")
        .await
        .expect("connect");
    let admission = replica_admission(
        with_windows(vec![window(
            LimitWindow::Week,
            WindowMetric::Cost,
            2_500_000,
        )]),
        pricing(),
        HashMap::new(),
        store.clone(),
    )
    .with_clock({
        let c = Arc::clone(&clock);
        move || c()
    });
    let ticket = admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("reserve");
    let lease = ticket.lease.clone().expect("a lease");
    let week = at("2026-11-16T00:00:00Z");
    let resv_key = format!("settle-retry:ad:win:key:week::{week}:resv");
    let spent_key = format!("settle-retry:ad:win:key:week::{week}:spent");
    let settlement = Settlement {
        now: sunday,
        succeeded: true,
        usage_tokens: Some(400),
        charged_usd: Some(600_000),
    };
    let backend = Arc::new(RedisAdmissionBackend::new(store.clone()));

    let pause = server.pause_next(&["EVAL"], &format!(":lease:{}", lease.as_str()));
    let task = {
        let backend = Arc::clone(&backend);
        let lease = lease.clone();
        tokio::spawn(async move { backend.settle_async(&lease, &settlement).await })
    };
    let waiter = pause.clone();
    let triggered = tokio::task::spawn_blocking(move || waiter.wait_triggered())
        .await
        .expect("join the pause waiter");
    assert!(triggered, "settlement reached its script");
    let intervening = RedisAdmissionBackend::new(
        RedisStore::connect(&server.url(), "settle-retry")
            .await
            .expect("connect"),
    );
    intervening
        .rekey(&lease, "b", "m", Some(2), Some(2), None, None)
        .await
        .expect("the intervening rekey lands");
    assert_eq!(
        server.get("settle-retry:ad:infl:m:b").as_deref(),
        Some("1"),
        "the rekey took the new member slot"
    );
    pause.release();
    task.await
        .expect("settle task")
        .expect("the retried settlement succeeds");

    assert_eq!(
        server.get(&format!("settle-retry:lease:{}", lease.as_str())),
        None,
        "the rekeyed lease was settled by the retry"
    );
    assert_eq!(
        server.get(&spent_key).as_deref(),
        Some("600000"),
        "the charge landed on the retry"
    );
    assert!(matches!(server.get(&resv_key).as_deref(), None | Some("0")));
    for slot in ["settle-retry:ad:infl:m:b", "settle-retry:ad:infl:mm:b:m"] {
        assert!(
            matches!(server.get(slot).as_deref(), None | Some("0")),
            "slot {slot} released by the retried settlement"
        );
    }
}

/// Follow-up R Step 2.2: a settlement landing between a second
/// settlement's read and its script wins outright; the loser's retry
/// re-reads a gone lease and returns Ok, charging exactly once.
#[tokio::test]
async fn a_settle_that_loses_the_claim_to_a_settle_returns_ok_and_charges_once() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let sunday = rw_sunday();
    let store = RedisStore::connect(&server.url(), "settle-retry")
        .await
        .expect("connect");
    let admission = replica_admission(
        with_windows(vec![window(
            LimitWindow::Week,
            WindowMetric::Cost,
            2_500_000,
        )]),
        pricing(),
        HashMap::new(),
        store.clone(),
    )
    .with_clock({
        let c = Arc::clone(&clock);
        move || c()
    });
    let ticket = admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("reserve");
    let lease = ticket.lease.clone().expect("a lease");
    let week = at("2026-11-16T00:00:00Z");
    let spent_key = format!("settle-retry:ad:win:key:week::{week}:spent");
    let settlement = Settlement {
        now: sunday,
        succeeded: true,
        usage_tokens: Some(400),
        charged_usd: Some(600_000),
    };
    let backend = Arc::new(RedisAdmissionBackend::new(store.clone()));

    let pause = server.pause_next(&["EVAL"], &format!(":lease:{}", lease.as_str()));
    let task = {
        let backend = Arc::clone(&backend);
        let lease = lease.clone();
        tokio::spawn(async move { backend.settle_async(&lease, &settlement).await })
    };
    let waiter = pause.clone();
    let triggered = tokio::task::spawn_blocking(move || waiter.wait_triggered())
        .await
        .expect("join the pause waiter");
    assert!(triggered, "settlement reached its script");
    let intervening = RedisAdmissionBackend::new(
        RedisStore::connect(&server.url(), "settle-retry")
            .await
            .expect("connect"),
    );
    intervening
        .settle_async(&lease, &settlement)
        .await
        .expect("the intervening settlement lands");
    pause.release();
    task.await
        .expect("settle task")
        .expect("losing to a completed settlement is Ok");

    assert_eq!(
        server.get(&spent_key).as_deref(),
        Some("600000"),
        "charged once"
    );
    assert_eq!(
        server.get(&format!("settle-retry:lease:{}", lease.as_str())),
        None
    );
}

/// Follow-up R Step 2.4: when a rekey's day-reservation shrink clamps
/// at zero (the counter stands below the lease's reservation), the
/// undo log records the amount actually removed — so when the rekey
/// then fails at its CAS and drains, the counter returns to its
/// pre-rekey value instead of gaining the un-removed remainder.
#[tokio::test]
async fn a_clamped_shrink_undoes_only_the_amount_actually_removed() {
    let server = TestRedis::start().expect("bind the in-process test Redis");
    let (_now, clock) = sunday_clock();
    let sunday = rw_sunday();
    let store = RedisStore::connect(&server.url(), "shrink-undo")
        .await
        .expect("connect");
    let admission = replica_admission(budgeted("3"), pricing(), HashMap::new(), store.clone())
        .with_clock({
            let c = Arc::clone(&clock);
            move || c()
        });
    let ticket = admission
        .reserve(&claim("key", "p", "m"))
        .await
        .expect("reserve");
    let lease = ticket.lease.clone().expect("a lease");
    let day = day_stamp(sunday);
    let resv_key = format!("shrink-undo:ad:resv:key:{day}");
    assert_eq!(server.get(&resv_key).as_deref(), Some("1000000"));

    // The counter stands at only 100_000 (the rest already expired or
    // was released elsewhere): a shrink to 200_000 clamps at zero and
    // actually removes just 100_000.
    let client = redis::Client::open(server.url()).expect("client");
    let mut raw = client
        .get_multiplexed_async_connection()
        .await
        .expect("raw connection");
    let _: () = raw
        .set(&resv_key, "100000")
        .await
        .expect("seed the counter");

    let backend = Arc::new(RedisAdmissionBackend::new(store.clone()));
    let pause = server.pause_next(&["EVAL"], &format!(":lease:{}", lease.as_str()));
    let task = {
        let backend = Arc::clone(&backend);
        let lease = lease.clone();
        tokio::spawn(async move {
            backend
                .rekey(
                    &lease,
                    "b",
                    "m",
                    Some(2),
                    Some(2),
                    Some(200_000),
                    Some(3_000_000),
                )
                .await
        })
    };
    let waiter = pause.clone();
    let triggered = tokio::task::spawn_blocking(move || waiter.wait_triggered())
        .await
        .expect("join the pause waiter");
    assert!(triggered, "the rekey reached its compare-and-set");
    let intervening = RedisAdmissionBackend::new(
        RedisStore::connect(&server.url(), "shrink-undo")
            .await
            .expect("connect"),
    );
    rw_settle_failed(&intervening, &lease, sunday).await;
    pause.release();
    let outcome = task.await.expect("rekey task");
    assert!(
        matches!(outcome, Err(EngineError::Internal(_))),
        "the CAS lost to the intervening settle, got {outcome:?}"
    );
    assert_eq!(
        server.get(&resv_key).as_deref(),
        Some("100000"),
        "undo restored only the 100_000 the clamped shrink actually removed"
    );
    assert_eq!(
        server.get(&format!("shrink-undo:lease:{}", lease.as_str())),
        None
    );
    for slot in ["shrink-undo:ad:infl:m:b", "shrink-undo:ad:infl:mm:b:m"] {
        assert!(
            matches!(server.get(slot).as_deref(), None | Some("0")),
            "slot {slot} released by the drained undo"
        );
    }
}
