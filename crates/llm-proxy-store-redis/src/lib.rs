//! Replica-shared proxy state in Redis (plan 09 step 1, audit conflict
//! 13): the admission counters, upstream cooldowns, sticky-session pins and
//! usage events of every instance that points at the same Redis, so two
//! replicas enforce one budget between them.
//!
//! Everything here implements an engine trait —
//! [`AdmissionBackend`](llm_proxy_engine::AdmissionBackend) through
//! [`RedisAdmissionBackend`], [`Cooldowns`](llm_proxy_engine::Cooldowns)
//! through [`RedisCooldowns`], [`Affinity`](llm_proxy_engine::Affinity)
//! through [`RedisAffinity`], and
//! [`EventBus`](llm_proxy_storage::EventBus) through [`RedisEventBus`] —
//! so the rules (allowlists, estimates, statuses) stay in the engine and
//! no second admission policy exists. Use [`replica_admission`] to build
//! the engine-side [`PolicyAdmission`](llm_proxy_engine::PolicyAdmission)
//! over this store.
//!
//! # Atomicity model
//!
//! Redis executes one command atomically, and every counter move here is
//! a single `INCR`/`INCRBY`. A reservation is *reserve, check, roll back
//! on refusal*: between the increment and the check another replica can
//! briefly observe a counter that is about to be rolled back. The error
//! direction is fail-closed — a concurrent admission may see a fuller
//! window than it truly has and refuse — and no two admitted requests can
//! both fit a budget that only fits one, because the check runs after the
//! increments of both are visible. Leases that are never settled (a
//! crashed replica) expire on a TTL, so the budget they held is released
//! without operator action; a budget window takes a dead lease's hold back
//! at its next check.
//!
//! Money moves as integer micro-USD (`INCRBY`), never a float, matching
//! the engine's money rule.

#![deny(missing_docs)]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use llm_proxy_core::WindowMetric;
use llm_proxy_engine::{
    AdmissionBackend, EngineError, KeyPolicy, LeaseId, LimitWindow, MicroUsd, PolicyAdmission,
    ReservationDemand, Settlement, WindowBucket, WindowDemand, WindowLoad,
};
use redis::AsyncCommands;
use redis::aio::ConnectionManager;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

mod affinity;
mod cooldowns;
mod event_bus;

/// An in-process Redis server speaking real RESP2 over TCP (the
/// `test-server` feature): for this crate's tests and downstream
/// integration tests in environments with no Redis binary. Never enabled
/// in production builds.
#[cfg(feature = "test-server")]
pub mod test_server;

pub use affinity::RedisAffinity;
pub use cooldowns::RedisCooldowns;
pub use event_bus::RedisEventBus;

/// Errors from the Redis replica store.
#[derive(Debug, thiserror::Error)]
pub enum RedisStoreError {
    /// The configured URL is not a valid Redis connection info.
    #[error("invalid Redis URL: {0}")]
    InvalidUrl(String),
    /// Connecting to Redis failed.
    #[error("connecting to Redis: {0}")]
    Connect(redis::RedisError),
    /// A command against Redis failed.
    #[error("Redis command failed: {0}")]
    Command(#[from] redis::RedisError),
    /// A stored lease record could not be decoded.
    #[error("stored admission lease is corrupt: {0}")]
    CorruptLease(#[from] serde_json::Error),
}

/// A shared connection to the replica Redis plus the key prefix every
/// instance must agree on. Clone-cheap; the underlying connection manager
/// reconnects on failure.
#[derive(Debug, Clone)]
pub struct RedisStore {
    conn: ConnectionManager,
    prefix: Arc<str>,
}

impl RedisStore {
    /// Connect to `url` (for example `redis://127.0.0.1:6379`). Every
    /// replica must use the same `prefix` to share state; different
    /// prefixes are independent deployments.
    ///
    /// # Errors
    ///
    /// [`RedisStoreError`] when the URL is invalid or the connection
    /// cannot be established.
    pub async fn connect(url: &str, prefix: &str) -> Result<Self, RedisStoreError> {
        let client = redis::Client::open(url)
            .map_err(|error| RedisStoreError::InvalidUrl(format!("{url}: {error}")))?;
        let conn = client
            .get_connection_manager()
            .await
            .map_err(RedisStoreError::Connect)?;
        Ok(Self {
            conn,
            prefix: if prefix.is_empty() {
                "llm-proxy".to_owned()
            } else {
                prefix.to_owned()
            }
            .into(),
        })
    }
}

/// The persisted form of one reservation: everything settlement needs to
/// release exactly what was reserved, stored under the lease id with a
/// TTL so a crashed replica's reservation cannot hold a budget forever.
/// A budget window's hold is also listed under the lease beside its
/// counter, because the list outlives the record and is what tells a later
/// check how much to give back.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct LeaseRecord {
    caller: String,
    member: String,
    model: String,
    minute: i64,
    day: String,
    reserved_tokens: u64,
    reserved_usd: MicroUsd,
    holds_member_slot: bool,
    holds_model_slot: bool,
    /// Only the holds settlement releases or charges: none for a requests
    /// window. Defaulted, so a lease written before windows existed still
    /// settles.
    #[serde(default)]
    windows: Vec<LeaseWindow>,
}

/// What one reservation holds in one budget window.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct LeaseWindow {
    #[serde(with = "window_name")]
    window: LimitWindow,
    scope: String,
    /// When the bucket the hold was made in began, as unix seconds.
    bucket_start: i64,
    metric: WindowMetric,
    reserved: u64,
}

/// The counter a hold takes from: tokens are held in their one counter,
/// cost in the reserved one, and a requests count is never held.
const fn held_in(metric: WindowMetric) -> &'static str {
    match metric {
        WindowMetric::Tokens => "tok",
        WindowMetric::Cost => "resv",
        WindowMetric::Requests => "",
    }
}

/// The engine's [`LimitWindow`] carries no serde; a lease keeps it by the
/// name the store keys its counters by.
mod window_name {
    use super::*;

    pub(super) fn serialize<S: serde::Serializer>(
        window: &LimitWindow,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&window.to_string())
    }

    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<LimitWindow, D::Error> {
        let name = String::deserialize(deserializer)?;
        LimitWindow::from_name(&name)
            .ok_or_else(|| <D::Error as serde::de::Error>::custom(format!("unknown window {name}")))
    }
}

/// How long an unsettled lease holds its reservation before expiring.
const LEASE_TTL: Duration = Duration::from_secs(3600);
/// Counters for a calendar minute outlive the minute itself by this much.
const MINUTE_TTL: Duration = Duration::from_secs(120);
/// Day counters outlive the day so late settlements still land.
const DAY_TTL: Duration = Duration::from_secs(48 * 3600);
/// In-flight slots expire only as a crash leak bound.
const INFLIGHT_TTL: Duration = Duration::from_secs(3600);

fn day_stamp(now: OffsetDateTime) -> String {
    format!(
        "{:04}{:02}{:02}",
        now.year(),
        u8::from(now.month()),
        now.day()
    )
}

fn unix_minute(now: OffsetDateTime) -> i64 {
    now.unix_timestamp().div_euclid(60)
}

fn until_next_minute(now: OffsetDateTime) -> Duration {
    let elapsed = now.unix_timestamp().rem_euclid(60);
    Duration::from_secs((60 - elapsed).clamp(1, 60).unsigned_abs())
}

fn until_next_day(now: OffsetDateTime) -> Duration {
    let (hours, minutes, seconds) = now.time().as_hms();
    let elapsed = i64::from(hours) * 3600 + i64::from(minutes) * 60 + i64::from(seconds);
    Duration::from_secs((86_400 - elapsed).clamp(1, 86_400).unsigned_abs())
}

fn rate_limited(message: String, retry_after: Duration) -> EngineError {
    EngineError::RateLimited {
        message,
        retry_after: Some(retry_after),
    }
}

fn store_error(error: &redis::RedisError) -> EngineError {
    EngineError::Internal(format!("admission store: {error}"))
}

/// A reservation's amount for `INCRBY` and `DECRBY`.
fn reserved_i64(amount: u64) -> i64 {
    i64::try_from(amount).unwrap_or(i64::MAX)
}

/// Which committed increments a refused admission must still roll back.
/// Every refusal first undoes its own check's increment inline; this
/// releases the counters the checks *before* it committed, so a refusal
/// leaves no counter behind.
#[derive(Clone, Default)]
struct CommittedWindows {
    rpm: bool,
    rpd: bool,
    tpm: bool,
    reserved_usd: bool,
    /// Indexes into `ReservationDemand::windows`, in the order they were
    /// committed.
    windows: Vec<usize>,
}

impl CommittedWindows {
    /// Everything `admit_windows` commits for `demand` on success: what a
    /// concurrency refusal after the window checks must roll back.
    fn all(demand: &ReservationDemand<'_>) -> Self {
        Self {
            rpm: demand.rpm.is_some(),
            rpd: demand.rpd.is_some(),
            tpm: demand.tpm.is_some(),
            reserved_usd: demand.budget_usd_per_day.is_some(),
            windows: (0..demand.windows.len()).collect(),
        }
    }
}

/// Seconds a window's counters are kept: the bucket's length, then the
/// same grace day counters get for late settlements.
fn window_ttl(bucket: WindowBucket) -> i64 {
    i64::try_from(bucket.len_secs().saturating_add(DAY_TTL.as_secs())).unwrap_or(i64::MAX)
}

/// Seconds the list of holds in one window counter is kept: longer than
/// the counter, since a charge can refresh the counter after the last hold
/// was listed in it.
fn holds_ttl(bucket: WindowBucket) -> i64 {
    window_ttl(bucket).saturating_add(i64::try_from(LEASE_TTL.as_secs()).unwrap_or(i64::MAX))
}

/// Where the leases holding in `counter` are listed, each with what it
/// reserved.
fn holds_key(counter: &str) -> String {
    format!("{counter}:held")
}

/// Undoes a hold whose listing failed. The entry may have landed without
/// its reply, so it is taken away first and the increment goes back only
/// once that is confirmed: listed over a counter that was already
/// decremented, the next check would release it a second time. Nothing
/// else has released it, since the lease's record still stands.
async fn take_back_unlisted(conn: &mut ConnectionManager, counter: &str, lease: &str, amount: i64) {
    match conn
        .hdel::<&str, &str, i64>(&holds_key(counter), lease)
        .await
    {
        // Gone, whether it had landed (1) or never did (0).
        Ok(_) => undo_unlisted(conn, counter, amount).await,
        Err(unlisted) => tracing::warn!(
            %unlisted,
            "hold not unlisted; the next check gives it back if it was listed"
        ),
    }
}

/// Gives back an increment that nothing lists. No other release of that
/// hold can follow, so the decrement needs no gate; a hold that may be
/// listed is [`take_back_unlisted`]'s.
async fn undo_unlisted(conn: &mut ConnectionManager, counter: &str, amount: i64) {
    if let Err(undo) = conn.decr::<&str, i64, i64>(counter, amount).await {
        tracing::warn!(
            %undo,
            "hold not undone; the window keeps it till the counter ends"
        );
    }
}

/// The Redis-backed [`AdmissionBackend`]: windows, budgets, concurrency
/// caps and leases held in the shared store.
#[derive(Debug, Clone)]
pub struct RedisAdmissionBackend {
    store: RedisStore,
}

impl RedisAdmissionBackend {
    /// Over a connected store.
    #[must_use]
    pub fn new(store: RedisStore) -> Self {
        Self { store }
    }

    /// The settlement write, as an async operation: the sync
    /// [`AdmissionBackend::settle`] spawns it, and callers that need the
    /// write to have happened await this directly.
    ///
    /// # Errors
    ///
    /// [`RedisStoreError`] when Redis fails; the lease is deleted before
    /// any counter moves, so a failure here leaks nothing but may leave
    /// the reservation in flight until its TTL.
    pub async fn settle_async(
        &self,
        lease: &LeaseId,
        settlement: &Settlement,
    ) -> Result<(), RedisStoreError> {
        let record_key = self.lease_key(lease);
        let mut conn = self.store.conn.clone();
        let raw: Option<String> = conn.get(&record_key).await?;
        let Some(raw) = raw else {
            tracing::warn!(
                lease = lease.as_str(),
                "admission settle for an unknown or expired lease; ignoring"
            );
            return Ok(());
        };
        let record: LeaseRecord = serde_json::from_str(&raw)?;
        let _: () = conn.del(&record_key).await?;

        // Token window: release the estimate and charge the reported total
        // into the minute the reservation was made in. The key may have
        // expired with the minute; releasing a gone window is a no-op.
        let token_key = self.token_key(&record.caller, record.minute);
        if record.reserved_tokens > 0 && conn.exists(&token_key).await? {
            let _: i64 = conn.decr(&token_key, record.reserved_tokens as i64).await?;
        }
        if let Some(tokens) = settlement.usage_tokens {
            let _: i64 = conn.incr(&token_key, tokens as i64).await?;
            let _: bool = conn.expire(&token_key, MINUTE_TTL.as_secs() as i64).await?;
        }

        // Money: release from the day it was reserved on, charge to today
        // (spend is never dropped at a midnight boundary).
        if record.reserved_usd != 0 {
            let key = self.reserved_key(&record.caller, &record.day);
            if conn.exists(&key).await? {
                let _: i64 = conn.decr(&key, record.reserved_usd).await?;
            }
        }
        if let Some(charged) = settlement.charged_usd {
            let today = self.spent_key(&record.caller, &day_stamp(settlement.now));
            let _: i64 = conn.incr(&today, charged).await?;
            let _: bool = conn.expire(&today, DAY_TTL.as_secs() as i64).await?;
        }

        // Budget windows: each hold is released into the bucket it was made
        // in, and what the request used is charged to the bucket current
        // now, so nothing is dropped at a boundary.
        let now = settlement.now.unix_timestamp();
        for held in &record.windows {
            let Some(bucket) = held.window.bucket_containing(now) else {
                tracing::warn!(
                    window = %held.window,
                    lease = lease.as_str(),
                    "admission settle: the bucket current now cannot be placed on the calendar; \
                     the hold stays until its counters expire"
                );
                continue;
            };
            let name = held.window.to_string();
            if held.reserved > 0 {
                let counter = self.window_key(
                    &record.caller,
                    &name,
                    &held.scope,
                    held.bucket_start,
                    held_in(held.metric),
                );
                self.release_hold(
                    &mut conn,
                    &holds_key(&counter),
                    &counter,
                    lease.as_str(),
                    held.reserved,
                )
                .await?;
            }
            let charge: Option<(&str, i64)> = match held.metric {
                WindowMetric::Tokens => settlement
                    .usage_tokens
                    .map(|tokens| ("tok", i64::try_from(tokens).unwrap_or(i64::MAX))),
                WindowMetric::Cost => settlement.charged_usd.map(|usd| ("spent", usd)),
                WindowMetric::Requests => None,
            };
            if let Some((counter, amount)) = charge {
                let key =
                    self.window_key(&record.caller, &name, &held.scope, bucket.start, counter);
                let _: i64 = conn.incr(&key, amount).await?;
                let _: bool = conn.expire(&key, window_ttl(bucket)).await?;
            }
        }

        self.release_slots(&mut conn, &record).await?;
        Ok(())
    }

    fn lease_key(&self, lease: &LeaseId) -> String {
        format!("{}:lease:{}", self.store.prefix, lease.as_str())
    }

    fn token_key(&self, caller: &str, minute: i64) -> String {
        format!("{}:ad:tok:{caller}:{minute}", self.store.prefix)
    }

    fn reserved_key(&self, caller: &str, day: &str) -> String {
        format!("{}:ad:resv:{caller}:{day}", self.store.prefix)
    }

    /// One counter of one budget window's bucket: `rq` counts requests,
    /// `tok` holds used plus reserved tokens, `spent` and `resv` hold
    /// micro-USD.
    fn window_key(
        &self,
        caller: &str,
        window: &str,
        scope: &str,
        bucket_start: i64,
        counter: &str,
    ) -> String {
        format!(
            "{}:ad:win:{caller}:{window}:{scope}:{bucket_start}:{counter}",
            self.store.prefix
        )
    }

    /// Lists `lease` as holding `reserved` in `counter`, for `ttl` seconds:
    /// what a later check reads to give the hold back once the lease is
    /// gone.
    async fn list_hold(
        &self,
        conn: &mut ConnectionManager,
        counter: &str,
        lease: &str,
        reserved: u64,
        ttl: i64,
    ) -> Result<(), EngineError> {
        if reserved == 0 {
            return Ok(());
        }
        let listed = holds_key(counter);
        let _: () = conn
            .hset(&listed, lease, reserved)
            .await
            .map_err(|error| store_error(&error))?;
        self.expire(conn, &listed, ttl).await
    }

    /// Gives a hold of `reserved` back to `counter`, once: the lease's
    /// entry is removed first, and only the call whose `HDEL` removed it
    /// decrements. A settlement and a check that found the lease's record
    /// gone may race over one hold, and neither may release it twice.
    async fn release_hold(
        &self,
        conn: &mut ConnectionManager,
        listed: &str,
        counter: &str,
        lease: &str,
        reserved: u64,
    ) -> Result<(), RedisStoreError> {
        let removed: i64 = conn.hdel(listed, lease).await?;
        if removed != 1 || reserved == 0 {
            return Ok(());
        }
        if conn.exists(counter).await? {
            let _: i64 = conn.decr(counter, reserved_i64(reserved)).await?;
        }
        Ok(())
    }

    /// Releases what dead leases still hold in one counter of a budget
    /// window's bucket: a lease whose record is gone was settled elsewhere
    /// or expired an hour after it was made. A lease whose record exists is
    /// in flight and keeps its hold.
    async fn release_dead_holds(
        &self,
        conn: &mut ConnectionManager,
        caller: &str,
        window: &WindowDemand,
        bucket: WindowBucket,
    ) -> Result<(), EngineError> {
        let name = window.window.to_string();
        let counter = held_in(window.metric);
        let listed =
            holds_key(&self.window_key(caller, &name, &window.scope, bucket.start, counter));
        let holds: HashMap<String, u64> = conn
            .hgetall(&listed)
            .await
            .map_err(|error| store_error(&error))?;
        if holds.is_empty() {
            return Ok(());
        }
        let records: Vec<String> = holds
            .keys()
            .map(|lease| self.lease_key(&LeaseId::new(lease.as_str())))
            .collect();
        // One round trip while every lease is alive: the usual case.
        let alive: i64 = conn
            .exists(&records)
            .await
            .map_err(|error| store_error(&error))?;
        if usize::try_from(alive).unwrap_or(0) == holds.len() {
            return Ok(());
        }
        let counter_key = self.window_key(caller, &name, &window.scope, bucket.start, counter);
        for (lease, reserved) in holds {
            let record = self.lease_key(&LeaseId::new(lease.as_str()));
            let alive: bool = conn
                .exists(&record)
                .await
                .map_err(|error| store_error(&error))?;
            if !alive {
                self.release_hold(conn, &listed, &counter_key, &lease, reserved)
                    .await
                    .map_err(|error| EngineError::Internal(error.to_string()))?;
            }
        }
        Ok(())
    }

    async fn expire(
        &self,
        conn: &mut ConnectionManager,
        key: &str,
        seconds: i64,
    ) -> Result<(), EngineError> {
        let _: bool = conn
            .expire(key, seconds.max(1))
            .await
            .map_err(|error| store_error(&error))?;
        Ok(())
    }

    fn spent_key(&self, caller: &str, day: &str) -> String {
        format!("{}:ad:spent:{caller}:{day}", self.store.prefix)
    }

    fn member_slot_key(&self, member: &str) -> String {
        format!("{}:ad:infl:m:{member}", self.store.prefix)
    }

    fn model_slot_key(&self, member: &str, model: &str) -> String {
        format!("{}:ad:infl:mm:{member}:{model}", self.store.prefix)
    }

    async fn release_slots(
        &self,
        conn: &mut ConnectionManager,
        record: &LeaseRecord,
    ) -> Result<(), RedisStoreError> {
        if record.holds_member_slot {
            let key = self.member_slot_key(&record.member);
            if conn.exists(&key).await? {
                let _: i64 = conn.decr(&key, 1).await?;
            }
        }
        if record.holds_model_slot {
            let key = self.model_slot_key(&record.member, &record.model);
            if conn.exists(&key).await? {
                let _: i64 = conn.decr(&key, 1).await?;
            }
        }
        Ok(())
    }

    /// The per-caller checks of one admission, in order: rpm, rpd, tpm, the
    /// daily budget, then each budget window in configured order. Each is a
    /// reserve-check-roll-back sequence on the same connection, and a
    /// refusal in a later one rolls back what the earlier ones committed, so
    /// no refused request leaves a counter behind.
    async fn admit_windows(
        &self,
        conn: &mut ConnectionManager,
        demand: &ReservationDemand<'_>,
        lease: &str,
    ) -> Result<(), EngineError> {
        if !demand.tracks_caller() {
            return Ok(());
        }
        // What the checks so far committed. A refusing check undoes its own
        // increment, then rolls exactly this back.
        let mut committed = CommittedWindows::default();
        self.admit_rate_windows(conn, demand, &mut committed, lease)
            .await?;
        self.admit_budget(conn, demand, &mut committed, lease)
            .await?;
        self.admit_budget_windows(conn, demand, &mut committed, lease)
            .await
    }

    /// rpm, rpd and tpm.
    async fn admit_rate_windows(
        &self,
        conn: &mut ConnectionManager,
        demand: &ReservationDemand<'_>,
        committed: &mut CommittedWindows,
        lease: &str,
    ) -> Result<(), EngineError> {
        let minute = unix_minute(demand.now);
        let day = day_stamp(demand.now);
        // rpm: one request count per calendar minute.
        if let Some(rpm) = demand.rpm {
            let key = format!("{}:ad:rq:m:{}:{minute}", self.store.prefix, demand.caller);
            let count: i64 = conn
                .incr(&key, 1)
                .await
                .map_err(|error| store_error(&error))?;
            self.expire(conn, &key, MINUTE_TTL.as_secs() as i64).await?;
            if count > i64::from(rpm) {
                let _: i64 = conn
                    .decr(&key, 1)
                    .await
                    .map_err(|error| store_error(&error))?;
                let error = rate_limited(
                    format!("rpm limit {rpm} reached for this key"),
                    until_next_minute(demand.now),
                );
                return Err(self.refused(conn, demand, committed, lease, error).await);
            }
            committed.rpm = true;
        }
        // rpd: one request count per UTC day.
        if let Some(rpd) = demand.rpd {
            let key = format!("{}:ad:rq:d:{}:{day}", self.store.prefix, demand.caller);
            let count: i64 = conn
                .incr(&key, 1)
                .await
                .map_err(|error| store_error(&error))?;
            self.expire(conn, &key, DAY_TTL.as_secs() as i64).await?;
            if count > i64::try_from(rpd).unwrap_or(i64::MAX) {
                let _: i64 = conn
                    .decr(&key, 1)
                    .await
                    .map_err(|error| store_error(&error))?;
                let error = rate_limited(
                    format!("rpd limit {rpd} reached for this key"),
                    until_next_day(demand.now),
                );
                return Err(self.refused(conn, demand, committed, lease, error).await);
            }
            committed.rpd = true;
        }
        // tpm: token demand (reserved now, replaced by usage at settle).
        if let Some(tpm) = demand.tpm {
            let key = self.token_key(demand.caller, minute);
            let amount = reserved_i64(demand.reserved_tokens);
            let tokens: i64 = conn
                .incr(&key, amount)
                .await
                .map_err(|error| store_error(&error))?;
            self.expire(conn, &key, MINUTE_TTL.as_secs() as i64).await?;
            if tokens > 0 && u64::try_from(tokens).unwrap_or(0) > tpm {
                let _: i64 = conn
                    .decr(&key, amount)
                    .await
                    .map_err(|error| store_error(&error))?;
                let error = rate_limited(
                    format!("tpm limit {tpm} would be exceeded for this key"),
                    until_next_minute(demand.now),
                );
                return Err(self.refused(conn, demand, committed, lease, error).await);
            }
            committed.tpm = true;
        }
        Ok(())
    }

    /// The daily-budget check: reserve the estimate, then refuse (and
    /// roll the reservation back) when `spent + reserved + estimate`
    /// would exceed the day's budget.
    async fn admit_budget(
        &self,
        conn: &mut ConnectionManager,
        demand: &ReservationDemand<'_>,
        committed: &mut CommittedWindows,
        lease: &str,
    ) -> Result<(), EngineError> {
        let day = day_stamp(demand.now);
        if let (Some(budget), Some(estimate)) = (demand.budget_usd_per_day, demand.estimate_usd) {
            let resv = self.reserved_key(demand.caller, &day);
            let reserved: i64 = conn
                .incr(&resv, estimate)
                .await
                .map_err(|error| store_error(&error))?;
            self.expire(conn, &resv, DAY_TTL.as_secs() as i64).await?;
            let spent: Option<i64> = conn
                .get(self.spent_key(demand.caller, &day))
                .await
                .map_err(|error| store_error(&error))?;
            let spent = spent.unwrap_or(0);
            if spent.saturating_add(reserved) > budget {
                let _: i64 = conn
                    .decr(&resv, estimate)
                    .await
                    .map_err(|error| store_error(&error))?;
                let error = EngineError::BudgetExhausted {
                    message: format!(
                        "daily budget of {} USD would be exceeded for this key (spent {}, \
                         reserved in flight {}, this request {})",
                        llm_proxy_engine::from_micro_usd(budget).normalize(),
                        llm_proxy_engine::from_micro_usd(spent).normalize(),
                        llm_proxy_engine::from_micro_usd((reserved - estimate).max(0)).normalize(),
                        llm_proxy_engine::from_micro_usd(estimate).normalize(),
                    ),
                    retry_after: Some(until_next_day(demand.now)),
                };
                return Err(self.refused(conn, demand, committed, lease, error).await);
            }
            committed.reserved_usd = true;
        }
        Ok(())
    }

    /// Each budget window, in configured order.
    async fn admit_budget_windows(
        &self,
        conn: &mut ConnectionManager,
        demand: &ReservationDemand<'_>,
        committed: &mut CommittedWindows,
        lease: &str,
    ) -> Result<(), EngineError> {
        for (index, window) in demand.windows.iter().enumerate() {
            let check = match window.bucket_at(demand.now.unix_timestamp()) {
                Ok(bucket) => self.check_window(conn, demand, lease, window, bucket).await,
                Err(error) => Err(error),
            };
            if let Err(error) = check {
                return Err(self.refused(conn, demand, committed, lease, error).await);
            }
            committed.windows.push(index);
        }
        Ok(())
    }

    /// Takes a hold in the counter a budget window holds in: what dead
    /// leases left there goes back first, then the request's own reservation
    /// is taken and listed under its lease. The counter's key, and its
    /// value after the increment.
    async fn take_hold(
        &self,
        conn: &mut ConnectionManager,
        caller: &str,
        lease: &str,
        window: &WindowDemand,
        bucket: WindowBucket,
    ) -> Result<(String, i64), EngineError> {
        self.release_dead_holds(conn, caller, window, bucket)
            .await?;
        let key = self.window_key(
            caller,
            &window.window.to_string(),
            &window.scope,
            bucket.start,
            held_in(window.metric),
        );
        let amount = reserved_i64(window.reserved);
        let held: i64 = conn
            .incr(&key, amount)
            .await
            .map_err(|error| store_error(&error))?;
        if let Err(error) = self.expire(conn, &key, window_ttl(bucket)).await {
            // Not listed yet, so nothing can give this hold back later.
            undo_unlisted(conn, &key, amount).await;
            return Err(error);
        }
        if let Err(error) = self
            .list_hold(conn, &key, lease, window.reserved, holds_ttl(bucket))
            .await
        {
            take_back_unlisted(conn, &key, lease, amount).await;
            return Err(error);
        }
        Ok((key, held))
    }

    /// One budget window's check: reserve what the request takes and refuse,
    /// having released it, when the bucket cannot hold it.
    async fn check_window(
        &self,
        conn: &mut ConnectionManager,
        demand: &ReservationDemand<'_>,
        lease: &str,
        window: &WindowDemand,
        bucket: WindowBucket,
    ) -> Result<(), EngineError> {
        let caller = demand.caller;
        let now = demand.now.unix_timestamp();
        let counter = |counter: &str| {
            self.window_key(
                caller,
                &window.window.to_string(),
                &window.scope,
                bucket.start,
                counter,
            )
        };
        let max = i64::try_from(window.max).unwrap_or(i64::MAX);
        let amount = reserved_i64(window.reserved);
        let over = |used: u64| window.exhausted(bucket, now, WindowLoad { used, reserved: 0 });
        match window.metric {
            WindowMetric::Requests => {
                let key = counter("rq");
                let count: i64 = conn
                    .incr(&key, 1)
                    .await
                    .map_err(|error| store_error(&error))?;
                self.expire(conn, &key, window_ttl(bucket)).await?;
                if count > max {
                    let _: i64 = conn
                        .decr(&key, 1)
                        .await
                        .map_err(|error| store_error(&error))?;
                    return Err(over(u64::try_from((count - 1).max(0)).unwrap_or(0)));
                }
            }
            WindowMetric::Tokens => {
                let (key, held) = self.take_hold(conn, caller, lease, window, bucket).await?;
                if held > max {
                    self.release_hold(conn, &holds_key(&key), &key, lease, window.reserved)
                        .await
                        .map_err(|error| EngineError::Internal(error.to_string()))?;
                    return Err(over(u64::try_from((held - amount).max(0)).unwrap_or(0)));
                }
            }
            WindowMetric::Cost => {
                let (reserved_key, reserved) =
                    self.take_hold(conn, caller, lease, window, bucket).await?;
                let spent: Option<i64> = conn
                    .get(counter("spent"))
                    .await
                    .map_err(|error| store_error(&error))?;
                let spent = spent.unwrap_or(0);
                if spent.saturating_add(reserved) > max {
                    self.release_hold(
                        conn,
                        &holds_key(&reserved_key),
                        &reserved_key,
                        lease,
                        window.reserved,
                    )
                    .await
                    .map_err(|error| EngineError::Internal(error.to_string()))?;
                    return Err(window.exhausted(
                        bucket,
                        now,
                        WindowLoad::money(spent, reserved - amount),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Rolls back what the checks before a refusal committed, then answers
    /// the refusal.
    async fn refused(
        &self,
        conn: &mut ConnectionManager,
        demand: &ReservationDemand<'_>,
        committed: &CommittedWindows,
        lease: &str,
        error: EngineError,
    ) -> EngineError {
        self.rollback_windows(conn, demand, committed, lease).await;
        error
    }

    /// The concurrency-cap checks of one admission; a refusal rolls the
    /// window increments back — the request never happened.
    async fn admit_caps(
        &self,
        conn: &mut ConnectionManager,
        demand: &ReservationDemand<'_>,
        lease: &str,
    ) -> Result<(), EngineError> {
        // Concurrency caps on the member and its model. A refusal rolls
        // the window increments back — the request never happened.
        if demand.member_cap.is_some() {
            let key = self.member_slot_key(demand.member);
            let count: i64 = conn
                .incr(&key, 1)
                .await
                .map_err(|error| store_error(&error))?;
            let _: bool = conn
                .expire(&key, INFLIGHT_TTL.as_secs() as i64)
                .await
                .map_err(|error| store_error(&error))?;
            if demand.member_cap.is_some_and(|cap| count > i64::from(cap)) {
                let _: i64 = conn
                    .decr(&key, 1)
                    .await
                    .map_err(|error| store_error(&error))?;
                self.rollback_windows(conn, demand, &CommittedWindows::all(demand), lease)
                    .await;
                let cap = demand.member_cap.unwrap_or(0);
                return Err(EngineError::Overloaded {
                    message: format!(
                        "provider \"{}\" is at its in-flight cap of {cap}",
                        demand.member
                    ),
                    retry_after: Some(Duration::from_secs(1)),
                });
            }
        }
        if let Some(cap) = demand.model_cap {
            let key = self.model_slot_key(demand.member, demand.model);
            let count: i64 = conn
                .incr(&key, 1)
                .await
                .map_err(|error| store_error(&error))?;
            let _: bool = conn
                .expire(&key, INFLIGHT_TTL.as_secs() as i64)
                .await
                .map_err(|error| store_error(&error))?;
            if count > i64::from(cap) {
                let _: i64 = conn
                    .decr(&key, 1)
                    .await
                    .map_err(|error| store_error(&error))?;
                if demand.member_cap.is_some() {
                    let member_key = self.member_slot_key(demand.member);
                    let _: i64 = conn
                        .decr(&member_key, 1)
                        .await
                        .map_err(|error| store_error(&error))?;
                }
                self.rollback_windows(conn, demand, &CommittedWindows::all(demand), lease)
                    .await;
                return Err(EngineError::Overloaded {
                    message: format!(
                        "model \"{}\" on \"{}\" is at its in-flight cap of {cap}",
                        demand.model, demand.member
                    ),
                    retry_after: Some(Duration::from_secs(1)),
                });
            }
        }
        Ok(())
    }

    /// Undoes the committed increments of a refused reservation: the
    /// checks before the refusing one (a concurrency slot, or a later
    /// window/budget check) have already moved counters on this connection.
    async fn rollback_windows(
        &self,
        conn: &mut ConnectionManager,
        demand: &ReservationDemand<'_>,
        parts: &CommittedWindows,
        lease: &str,
    ) {
        let caller = demand.caller;
        let minute = unix_minute(demand.now);
        let day = day_stamp(demand.now);
        fn undo(result: Result<i64, redis::RedisError>) {
            if let Err(error) = result {
                tracing::warn!(%error, "admission rollback failed");
            }
        }
        if parts.rpm && demand.rpm.is_some() {
            let key = format!("{}:ad:rq:m:{caller}:{minute}", self.store.prefix);
            undo(conn.decr(&key, 1).await);
        }
        if parts.rpd && demand.rpd.is_some() {
            let key = format!("{}:ad:rq:d:{caller}:{day}", self.store.prefix);
            undo(conn.decr(&key, 1).await);
        }
        if parts.tpm && demand.tpm.is_some() && demand.reserved_tokens > 0 {
            let key = self.token_key(caller, minute);
            undo(conn.decr(&key, reserved_i64(demand.reserved_tokens)).await);
        }
        if parts.reserved_usd
            && let Some(estimate) = demand.estimate_usd
        {
            let key = self.reserved_key(caller, &day);
            undo(conn.decr(&key, estimate).await);
        }
        for index in &parts.windows {
            let Some(window) = demand.windows.get(*index) else {
                continue;
            };
            let Some(bucket) = window.bucket_at(demand.now.unix_timestamp()).ok() else {
                continue;
            };
            let counter = if window.metric == WindowMetric::Requests {
                "rq"
            } else {
                held_in(window.metric)
            };
            let key = self.window_key(
                caller,
                &window.window.to_string(),
                &window.scope,
                bucket.start,
                counter,
            );
            match window.metric {
                WindowMetric::Requests => undo(conn.decr(&key, 1).await),
                WindowMetric::Tokens | WindowMetric::Cost if window.reserved > 0 => {
                    if let Err(error) = self
                        .release_hold(conn, &holds_key(&key), &key, lease, window.reserved)
                        .await
                    {
                        tracing::warn!(%error, "admission rollback failed");
                    }
                }
                WindowMetric::Tokens | WindowMetric::Cost => {}
            }
        }
    }
}

#[async_trait]
impl AdmissionBackend for RedisAdmissionBackend {
    async fn admit(&self, demand: &ReservationDemand<'_>) -> Result<LeaseId, EngineError> {
        let now = demand.now;
        let mut conn = self.store.conn.clone();
        let minute = unix_minute(now);
        let day = day_stamp(now);

        let id = Uuid::new_v4();
        let lease = LeaseId::new(id.to_string());
        let record = LeaseRecord {
            caller: demand.caller.to_owned(),
            member: demand.member.to_owned(),
            model: demand.model.to_owned(),
            minute,
            day,
            reserved_tokens: if demand.tracks_caller() {
                demand.reserved_tokens
            } else {
                0
            },
            reserved_usd: match (demand.budget_usd_per_day, demand.estimate_usd) {
                (Some(_), estimate) => estimate.unwrap_or(0),
                (None, _) => 0,
            },
            holds_member_slot: demand.member_cap.is_some(),
            holds_model_slot: demand.model_cap.is_some(),
            windows: demand
                .windows
                .iter()
                .filter(|window| window.metric != WindowMetric::Requests)
                .filter_map(|window| {
                    let bucket = window.bucket_at(now.unix_timestamp()).ok()?;
                    Some(LeaseWindow {
                        window: window.window,
                        scope: window.scope.to_string(),
                        bucket_start: bucket.start,
                        metric: window.metric,
                        reserved: window.reserved,
                    })
                })
                .collect(),
        };
        let record_key = self.lease_key(&lease);
        let payload = serde_json::to_string(&record).map_err(|error| {
            EngineError::Internal(format!("serializing admission lease: {error}"))
        })?;
        // The record goes in before any counter moves: a hold is listed
        // under its lease as it is taken, and a listed hold with no record
        // is a dead lease's, which the next check gives back. Written last,
        // that check could release a hold mid-admission. The TTL is the
        // crash bound: a replica that dies mid-request releases its budget
        // within the hour.
        let _: () = conn
            .set_ex(&record_key, payload, LEASE_TTL.as_secs().max(1))
            .await
            .map_err(|error| store_error(&error))?;
        let checks = async {
            self.admit_windows(&mut conn, demand, lease.as_str())
                .await?;
            self.admit_caps(&mut conn, demand, lease.as_str()).await
        }
        .await;
        if let Err(error) = checks {
            // Gone now, whatever a failed rollback left listed is released
            // at the next check instead of after the TTL.
            if let Err(failure) = conn.del::<&String, ()>(&record_key).await {
                tracing::warn!(
                    %failure,
                    lease = lease.as_str(),
                    "a refused admission's lease record was not deleted; it expires within the hour"
                );
            }
            return Err(error);
        }
        Ok(lease)
    }

    fn settle(&self, lease: &LeaseId, settlement: &Settlement) {
        // Fire-and-forget, mirroring the trait contract: never block the
        // calling task. Without a runtime (settlement outside async
        // context) the write is dropped; the lease TTL bounds the leak.
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                let backend = self.clone();
                let lease = lease.clone();
                let settlement = *settlement;
                handle.spawn(async move {
                    if let Err(error) = backend.settle_async(&lease, &settlement).await {
                        tracing::warn!(
                            %error,
                            lease = lease.as_str(),
                            "admission settlement write failed; reservation expires with its TTL"
                        );
                    }
                });
            }
            Err(_) => {
                tracing::warn!(
                    lease = lease.as_str(),
                    "admission settlement outside a runtime was dropped; reservation expires with its TTL"
                );
            }
        }
    }

    async fn rekey(
        &self,
        lease: &LeaseId,
        member: &str,
        model: &str,
        member_cap: Option<u32>,
        model_cap: Option<u32>,
    ) -> Result<(), EngineError> {
        let mut conn = self.store.conn.clone();
        let record_key = self.lease_key(lease);
        let raw: Option<String> = conn
            .get(&record_key)
            .await
            .map_err(|error| store_error(&error))?;
        let Some(raw) = raw else {
            tracing::warn!(
                lease = lease.as_str(),
                "admission rekey for an unknown or expired lease; ignoring"
            );
            return Ok(());
        };
        let mut record: LeaseRecord = serde_json::from_str(&raw).map_err(|error| {
            EngineError::Internal(format!("deserializing admission lease: {error}"))
        })?;
        if record.member == member && record.model == model {
            return Ok(());
        }

        // Acquire the new slots first; on saturation nothing has moved.
        if let Some(cap) = member_cap {
            let key = self.member_slot_key(member);
            let count: i64 = conn
                .incr(&key, 1)
                .await
                .map_err(|error| store_error(&error))?;
            if count > i64::from(cap) {
                let _: i64 = conn
                    .decr(&key, 1)
                    .await
                    .map_err(|error| store_error(&error))?;
                return Err(EngineError::Overloaded {
                    message: format!("provider \"{member}\" is at its in-flight cap of {cap}"),
                    retry_after: Some(Duration::from_secs(1)),
                });
            }
        }
        if let Some(cap) = model_cap {
            let key = self.model_slot_key(member, model);
            let count: i64 = conn
                .incr(&key, 1)
                .await
                .map_err(|error| store_error(&error))?;
            if count > i64::from(cap) {
                let _: i64 = conn
                    .decr(&key, 1)
                    .await
                    .map_err(|error| store_error(&error))?;
                if member_cap.is_some() {
                    let member_key = self.member_slot_key(member);
                    let _: i64 = conn
                        .decr(&member_key, 1)
                        .await
                        .map_err(|error| store_error(&error))?;
                }
                return Err(EngineError::Overloaded {
                    message: format!(
                        "model \"{model}\" on \"{member}\" is at its in-flight cap of {cap}"
                    ),
                    retry_after: Some(Duration::from_secs(1)),
                });
            }
        }

        // Release the old slots and record the move, keeping the lease's
        // TTL (a moving lease must not outlive its crash bound).
        self.release_slots(&mut conn, &record)
            .await
            .map_err(|error: RedisStoreError| EngineError::Internal(error.to_string()))?;
        record.member = member.to_owned();
        record.model = model.to_owned();
        record.holds_member_slot = member_cap.is_some();
        record.holds_model_slot = model_cap.is_some();
        let payload = serde_json::to_string(&record).map_err(|error| {
            EngineError::Internal(format!("serializing admission lease: {error}"))
        })?;
        let options = redis::SetOptions::default().with_expiration(redis::SetExpiry::KEEPTTL);
        let _: Option<String> = conn
            .set_options(record_key, payload, options)
            .await
            .map_err(|error| store_error(&error))?;
        Ok(())
    }
}

/// Builds the engine's [`PolicyAdmission`] over the Redis backend: the
/// same rules the single-node proxy runs, with the counters shared by
/// every replica that connects to the same store.
pub fn replica_admission(
    keys: HashMap<String, KeyPolicy>,
    pricing: HashMap<(String, String), llm_proxy_core::ModelPricing>,
    caps: HashMap<String, (Option<u32>, HashMap<String, u32>)>,
    store: RedisStore,
) -> PolicyAdmission {
    PolicyAdmission::over_backend(
        keys,
        pricing,
        caps,
        Arc::new(RedisAdmissionBackend::new(store)),
    )
}

/// The daemon's replica path: the same config surfaces
/// [`PolicyAdmission::from_config`](llm_proxy_engine::PolicyAdmission::from_config)
/// reads — per-key policies from `[auth.clients]`, pricing and concurrency
/// caps from the provider registry — over the shared store.
#[must_use]
pub fn replica_admission_over_config(
    auth: &llm_proxy_core::AuthConfig,
    providers: &llm_proxy_core::ProviderRegistry,
    store: RedisStore,
) -> PolicyAdmission {
    PolicyAdmission::over_config_backend(
        auth,
        providers,
        Arc::new(RedisAdmissionBackend::new(store)),
    )
}
