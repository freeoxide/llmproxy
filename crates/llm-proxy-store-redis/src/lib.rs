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
//! increments of both are visible. A failover's re-pricing of the
//! reservation its lease holds reserves the same way, so two leases
//! failing over together cannot both grow into room the budget has for
//! one. A lease is a record plus one entry in a deadline sorted set
//! (`{prefix}:leases`, score = deadline unix-ms).
//! A replica that dies before settling never releases its own counters,
//! so [`spawn_reaper`] runs on every replica: past the lease's deadline
//! it releases exactly what settlement releases — once, claimed by the
//! record's `DEL` reply count. The admit writes the index entry first and
//! the record second, both before any counter moves: the hold a budget
//! window takes is listed under its lease as it is taken, and a listed
//! hold with no record reads as a dead lease's, which the next check
//! gives back. The record names the minute's tokens, the day's reservation
//! and the in-flight slots only once every counter has moved, so a replica
//! that dies mid-admission has nothing given back that it did not take;
//! what it had taken by then stays until its counter expires, which fails
//! closed. A refusal deletes its own lease. A replica on an older build
//! writes TTL records with no index entry, which this reaper never sees; a
//! budget window gives such a lease's holds back at the next check once
//! its record has expired.
//!
//! Settlement is ordered, not transactional. An admission reads the
//! reserved counter (the `INCR` reply) strictly before it reads `spent`,
//! so a settle charges spend first and releases the reservation second:
//! no interleaving of a settle and an admission can observe the
//! reservation released while the charge is still missing — the one
//! state that would let an admission under-count a request that is
//! about to be billed. The other direction, a brief double count of
//! `spent + reserved`, only makes the budget briefly stricter for the
//! settle window, which is fail-closed. The token window makes its
//! release and charge in one net `INCRBY`, so no dipped value exists at
//! all, and so does a budget window's tokens counter when both land in
//! the bucket the hold was taken in. Settle-vs-admit is covered by this
//! ordering, not by a transaction. A settle claims its lease by the `DEL`
//! reply count, so two concurrent settles of one lease release its
//! counters exactly once. That claim deletes the record before the
//! release runs — the reaper claims the same way — so a settle or a reap
//! that fails between the two leaves no record to release from: a charge
//! not made yet is dropped, and what is still reserved stays held, with
//! only the counters' own TTLs to end it.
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

/// The persisted form of one reservation: everything settlement and the
/// reaper need to release exactly what was reserved, stored under the
/// lease id (no TTL — the deadline lives in the lease index and
/// [`spawn_reaper`] enforces it). A budget window's hold is also listed
/// under the lease beside its counter, because the list outlives the
/// record and is what tells a later check how much to give back.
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

impl LeaseRecord {
    /// The record as admission writes it before any counter moves. It
    /// names the budget windows whose holds will be listed under the lease,
    /// since a hold is released only through its listing, and says the
    /// lease holds no tokens, dollars or slot: those go in once they are
    /// taken, so a replica that dies mid-admission has nothing given back
    /// that it did not take.
    fn pending(demand: &ReservationDemand<'_>) -> Self {
        let now = demand.now;
        Self {
            caller: demand.caller.to_owned(),
            member: demand.member.to_owned(),
            model: demand.model.to_owned(),
            minute: unix_minute(now),
            day: day_stamp(now),
            reserved_tokens: 0,
            reserved_usd: 0,
            holds_member_slot: false,
            holds_model_slot: false,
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
        }
    }

    /// Completes the record: what the lease holds once every counter has
    /// moved.
    fn complete(&mut self, demand: &ReservationDemand<'_>) {
        self.reserved_tokens = if demand.tpm.is_some() {
            demand.reserved_tokens
        } else {
            0
        };
        self.reserved_usd = match (demand.budget_usd_per_day, demand.estimate_usd) {
            (Some(_), estimate) => estimate.unwrap_or(0),
            (None, _) => 0,
        };
        self.holds_member_slot = demand.member_cap.is_some();
        self.holds_model_slot = demand.model_cap.is_some();
    }
}

/// A lease record as it is stored.
fn serialized(record: &LeaseRecord) -> Result<String, EngineError> {
    serde_json::to_string(record)
        .map_err(|error| EngineError::Internal(format!("serializing admission lease: {error}")))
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

/// How long an unsettled lease keeps its reservation before the reaper
/// releases it (the crash bound).
const LEASE_TTL: Duration = Duration::from_secs(3600);
/// How often the reaper timer looks for leases past their deadline.
const REAP_INTERVAL: Duration = Duration::from_secs(60);
/// How many deadline-index entries one reaper pass takes at most.
const REAP_BATCH: isize = 100;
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

/// The instant as whole milliseconds since the Unix epoch (the lease
/// deadline index's score).
fn unix_ms(now: OffsetDateTime) -> i64 {
    i64::try_from(now.unix_timestamp_nanos().div_euclid(1_000_000)).unwrap_or(i64::MAX)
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
/// caps and leases held in the shared store. Every lease is indexed under
/// its release deadline; [`spawn_reaper`] is the crash bound that
/// releases what an unsettled lease holds.
#[derive(Debug, Clone)]
pub struct RedisAdmissionBackend {
    store: RedisStore,
    lease_ttl: Duration,
}

impl RedisAdmissionBackend {
    /// Over a connected store, with the default lease deadline.
    #[must_use]
    pub fn new(store: RedisStore) -> Self {
        Self {
            store,
            lease_ttl: LEASE_TTL,
        }
    }

    /// Sets how long an unsettled lease keeps its reservation before the
    /// reaper releases it (the crash bound).
    #[must_use]
    pub fn with_lease_ttl(mut self, ttl: Duration) -> Self {
        self.lease_ttl = ttl;
        self
    }

    /// The settlement write, as an async operation: the sync
    /// [`AdmissionBackend::settle`] spawns it, and callers that need the
    /// write to have happened await this directly.
    ///
    /// # Errors
    ///
    /// [`RedisStoreError::Command`] when Redis fails,
    /// [`RedisStoreError::CorruptLease`] when the stored record does not
    /// decode. What a failure leaves behind depends on where it falls.
    ///
    /// Before the `DEL` takes effect no counter has moved and the record
    /// stays. A record that decodes keeps the reservation in flight until
    /// the reaper releases it past its deadline, with no usage and no
    /// charge; one that does not is left as it is, and the reaper's pass
    /// fails on it as well.
    ///
    /// Once the `DEL` has taken effect no record is left to say what the
    /// lease holds, so a failure before the release has finished cannot
    /// be retried: a charge it had not made yet is dropped, and a
    /// reservation it had not released yet stays held with nothing to
    /// release it — a retried settle finds no record, and the reaper
    /// drops the index entry without releasing. Only the counters' own
    /// TTLs end what is held. A failure after the release, at the index
    /// `ZREM`, leaves nothing held: the lease is released, and the reaper
    /// drops the leftover index entry past the lease's deadline.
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
                "admission settle for an unknown, already settled or reaped lease; ignoring"
            );
            return Ok(());
        };
        let record: LeaseRecord = serde_json::from_str(&raw)?;
        // Claim the lease by the delete count: exactly one concurrent
        // settle of this lease gets past this line, so its counters are
        // released once, never twice.
        let removed: i64 = conn.del(&record_key).await?;
        if removed == 0 {
            return Ok(());
        }
        self.release_lease(&mut conn, lease.as_str(), &record, Some(settlement))
            .await?;
        // Off the deadline index too: a settled lease is no longer a
        // crash candidate for the reaper.
        let _: usize = conn.zrem(self.leases_index_key(), lease.as_str()).await?;
        Ok(())
    }

    /// The lease whose deadline every replica's reaper checks: a sorted
    /// set of lease ids scored by their release deadline in unix-ms.
    fn leases_index_key(&self) -> String {
        format!("{}:leases", self.store.prefix)
    }

    /// The release half of settlement: charge what was billed to today,
    /// release the reserved USD from its day, replace the reserved tokens
    /// with the reported usage in their minute, do the same for every
    /// budget window, and release both in-flight slots. The reaper passes
    /// no settlement — no usage, no charge, only what the lease holds.
    async fn release_lease(
        &self,
        conn: &mut ConnectionManager,
        lease: &str,
        record: &LeaseRecord,
        settlement: Option<&Settlement>,
    ) -> Result<(), RedisStoreError> {
        // Money: charge to today first, release from the day it was
        // reserved on second (spend is never dropped at a midnight
        // boundary). Spent is charged before the reservation is released
        // so a concurrent admission — which reads `reserved` strictly
        // before `spent` — can only over-count the exposure, never see
        // the reservation gone while the charge is missing (see the
        // atomicity model above).
        if let Some(settlement) = settlement
            && let Some(charged) = settlement.charged_usd
        {
            let today = self.spent_key(&record.caller, &day_stamp(settlement.now));
            let _: i64 = conn.incr(&today, charged).await?;
            let _: bool = conn.expire(&today, DAY_TTL.as_secs() as i64).await?;
        }
        if record.reserved_usd != 0 {
            let key = self.reserved_key(&record.caller, &record.day);
            if conn.exists(&key).await? {
                let _: i64 = conn.decr(&key, record.reserved_usd).await?;
            }
        }

        // Token window: release the estimate and charge the reported
        // total as one net `INCRBY` into the minute the reservation was
        // made in, so a concurrent admission never observes a dipped
        // window between the release and the charge. The key may have
        // expired with the minute; a nonzero net move recreates it, and
        // charging into a gone window is how the usage lands.
        let token_key = self.token_key(&record.caller, record.minute);
        let key_existed = record.reserved_tokens > 0 && conn.exists(&token_key).await?;
        let delta = settlement
            .and_then(|settlement| settlement.usage_tokens)
            .map_or(0, |tokens| tokens as i64)
            - if key_existed {
                record.reserved_tokens as i64
            } else {
                0
            };
        if delta != 0 || key_existed {
            let _: i64 = conn.incr(&token_key, delta).await?;
        }
        if settlement.is_some_and(|settlement| settlement.usage_tokens.is_some()) {
            let _: bool = conn.expire(&token_key, MINUTE_TTL.as_secs() as i64).await?;
        }

        self.release_window_holds(conn, lease, record, settlement)
            .await?;
        self.release_slots(conn, record).await
    }

    /// Every budget window's hold goes back to the bucket it was taken in,
    /// and what a settlement says the request used is charged to the
    /// bucket current at settlement, so nothing is dropped at a boundary.
    /// A cost window is charged before its hold is released, as the day
    /// budget is; a tokens window charged where its hold was taken makes
    /// the release and the charge one net `INCRBY`, claimed by the hold's
    /// `HDEL` reply count like every release of a hold.
    async fn release_window_holds(
        &self,
        conn: &mut ConnectionManager,
        lease: &str,
        record: &LeaseRecord,
        settlement: Option<&Settlement>,
    ) -> Result<(), RedisStoreError> {
        for held in &record.windows {
            let name = held.window.to_string();
            let taken_in = self.window_key(
                &record.caller,
                &name,
                &held.scope,
                held.bucket_start,
                held_in(held.metric),
            );
            // What is charged, the counter it lands in and the bucket.
            let charge = match settlement {
                None => None,
                Some(settlement) => {
                    let Some(bucket) = held
                        .window
                        .bucket_containing(settlement.now.unix_timestamp())
                    else {
                        tracing::warn!(
                            window = %held.window,
                            lease,
                            "admission settle: the bucket current now cannot be placed on the \
                             calendar; the hold stays until its counters expire"
                        );
                        continue;
                    };
                    match held.metric {
                        WindowMetric::Tokens => settlement
                            .usage_tokens
                            .map(|tokens| (bucket, "tok", reserved_i64(tokens))),
                        WindowMetric::Cost => {
                            settlement.charged_usd.map(|usd| (bucket, "spent", usd))
                        }
                        WindowMetric::Requests => None,
                    }
                }
            };
            let listed = holds_key(&taken_in);
            match charge {
                // A tokens window charged where its hold was taken: one net move.
                Some((bucket, "tok", used)) if bucket.start == held.bucket_start => {
                    let key_existed = conn.exists(&taken_in).await?;
                    let removed: i64 = conn.hdel(&listed, lease).await?;
                    let given_back = if removed == 1 { held.reserved } else { 0 };
                    let delta = used
                        - if key_existed {
                            reserved_i64(given_back)
                        } else {
                            0
                        };
                    if delta != 0 || key_existed {
                        let _: i64 = conn.incr(&taken_in, delta).await?;
                    }
                    let _: bool = conn.expire(&taken_in, window_ttl(bucket)).await?;
                }
                // Charged first, so no admission sees the charge missing while
                // the hold is already gone.
                Some((bucket, counter, amount)) => {
                    let key =
                        self.window_key(&record.caller, &name, &held.scope, bucket.start, counter);
                    let _: i64 = conn.incr(&key, amount).await?;
                    let _: bool = conn.expire(&key, window_ttl(bucket)).await?;
                    self.release_hold(conn, &listed, &taken_in, lease, held.reserved)
                        .await?;
                }
                None => {
                    self.release_hold(conn, &listed, &taken_in, lease, held.reserved)
                        .await?;
                }
            }
        }
        Ok(())
    }

    /// Releases every lease whose deadline has passed: the reservation a
    /// replica that died before settling still holds — its reserved tokens
    /// in their minute, its reserved USD in its day, its budget windows'
    /// holds, and both in-flight slots — with no usage and no charge.
    /// Exactly one reaper wins each lease: the record is claimed by the
    /// `DEL` reply count, the same claim settlement uses, so several
    /// replicas reaping concurrently release each lease once. Returns the
    /// number of leases released.
    ///
    /// # Errors
    ///
    /// [`RedisStoreError`] when Redis fails or a lease record is corrupt.
    /// The pass stops at the first failure. A failure after a lease's
    /// `DEL` has taken effect leaves what the release had not released
    /// held, with no record left — the same as a [`Self::settle_async`]
    /// that fails there. A corrupt record is left in place and fails
    /// every later pass as well.
    pub async fn reap_expired(&self, now: OffsetDateTime) -> Result<u64, RedisStoreError> {
        let index_key = self.leases_index_key();
        let mut conn = self.store.conn.clone();
        let ids: Vec<String> = conn
            .zrangebyscore_limit(
                &index_key,
                f64::NEG_INFINITY,
                unix_ms(now) as f64,
                0,
                REAP_BATCH,
            )
            .await?;
        let mut reaped = 0_u64;
        for id in ids {
            let record_key = self.lease_key(&LeaseId::new(id.clone()));
            let raw: Option<String> = conn.get(&record_key).await?;
            let Some(raw) = raw else {
                // An index entry without a record: an admit that died or
                // failed between the ZADD and the SET, a record an older
                // build already let expire, or a settle or a reap that
                // deleted the record and then failed before its release
                // had finished. Counters may still stand behind it — an
                // admit's increments, or what a failed release had not
                // released — but the record that named them is gone: no
                // reaper can release them, and only the counters' own
                // TTLs end that. Drop the stale entry.
                let _: usize = conn.zrem(&index_key, &id).await?;
                continue;
            };
            let record: LeaseRecord = serde_json::from_str(&raw)?;
            // Claim the lease by the delete count, exactly like
            // settlement: a concurrent settle or a second reaper that
            // loses this race releases nothing.
            let removed: i64 = conn.del(&record_key).await?;
            if removed == 0 {
                continue;
            }
            self.release_lease(&mut conn, &id, &record, None).await?;
            let _: usize = conn.zrem(&index_key, &id).await?;
            reaped = reaped.saturating_add(1);
            tracing::warn!(
                lease = %id,
                caller = %record.caller,
                "unsettled admission lease past its deadline was reaped; its reservation and \
                 slots are released"
            );
        }
        Ok(reaped)
    }

    /// Takes a lease that did not complete back out, its record first: with
    /// the record gone the next check gives back any hold still listed
    /// under the lease, and the reaper drops an index entry that has no
    /// record. Best effort, since what stays is released at the deadline.
    async fn take_back_lease(&self, conn: &mut ConnectionManager, record_key: &str, lease: &str) {
        if let Err(failure) = conn.del::<&str, ()>(record_key).await {
            tracing::warn!(
                %failure,
                lease,
                "an unfinished lease's record was not deleted; the reaper releases what it \
                 holds at its deadline"
            );
        } else if let Err(failure) = conn
            .zrem::<String, &str, usize>(self.leases_index_key(), lease)
            .await
        {
            tracing::warn!(
                %failure,
                lease,
                "an unfinished lease's index entry was not removed; the reaper drops an entry \
                 with no record"
            );
        }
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
    /// window's bucket: a lease whose record is gone was refused here or
    /// elsewhere, settled or reaped elsewhere, or has expired, and holds
    /// nothing. A lease whose record exists is in flight, or mid-admission,
    /// and keeps its hold.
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

    /// Acquires the new member/model in-flight slots for a rekey; on
    /// saturation the slots taken so far roll back, so a refusal leaves
    /// nothing behind.
    async fn acquire_rekey_slots(
        &self,
        conn: &mut ConnectionManager,
        member: &str,
        model: &str,
        member_cap: Option<u32>,
        model_cap: Option<u32>,
    ) -> Result<(), EngineError> {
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
        Ok(())
    }

    /// Gives back one member slot and one model slot where the caps are
    /// set: the half of a rekey that stops after acquiring them (on a
    /// budget refusal or a failed re-pricing), or what admission's cap
    /// checks took for a lease that was not completed.
    async fn release_acquired_slots(
        &self,
        conn: &mut ConnectionManager,
        member: &str,
        model: &str,
        member_cap: Option<u32>,
        model_cap: Option<u32>,
    ) -> Result<(), EngineError> {
        if member_cap.is_some() {
            let key = self.member_slot_key(member);
            let _: i64 = conn
                .decr(&key, 1)
                .await
                .map_err(|error| store_error(&error))?;
        }
        if model_cap.is_some() {
            let key = self.model_slot_key(member, model);
            let _: i64 = conn
                .decr(&key, 1)
                .await
                .map_err(|error| store_error(&error))?;
        }
        Ok(())
    }

    /// Moves a rekey's day reservation by `new - record.reserved_usd` on
    /// the lease's own day key, so settle and the reaper release exactly
    /// what the lease now holds. This is the move alone: whether the
    /// budget allows it is [`Self::reprice_day_reservation`]'s check.
    async fn move_day_reservation(
        &self,
        conn: &mut ConnectionManager,
        record: &LeaseRecord,
        new: MicroUsd,
    ) -> Result<(), EngineError> {
        let delta = new - record.reserved_usd;
        if delta != 0 {
            let key = self.reserved_key(&record.caller, &record.day);
            if conn
                .exists(&key)
                .await
                .map_err(|error| store_error(&error))?
            {
                let _: i64 = conn
                    .incr(&key, delta)
                    .await
                    .map_err(|error| store_error(&error))?;
                let _: bool = conn
                    .expire(&key, DAY_TTL.as_secs() as i64)
                    .await
                    .map_err(|error| store_error(&error))?;
            }
        }
        Ok(())
    }

    /// Re-prices a rekey's day reservation from what the lease holds to
    /// `new`, reserve-first like [`Self::admit_budget`] (fix 05-7): a
    /// growth under a budget goes on today's reservation before it is
    /// checked, so the `INCRBY` reply is that reservation as this rekey
    /// leaves it — two rekeys (or a rekey and an admission) of one caller
    /// running at the same time cannot both grow into room the budget has
    /// for one. A refusal subtracts the growth again; the lease keeps the
    /// reservation it had.
    ///
    /// The budget guards today's counters. A lease made today is inside
    /// today's reservation, so only its growth is added and that one
    /// increment is the move. A lease made on an earlier day keeps its
    /// reservation on that day's counter — the one settlement releases it
    /// from — so its new estimate is parked on today's counter for the
    /// check alone, taken back off, and the move is made on its own day's
    /// counter.
    ///
    /// # Errors
    ///
    /// [`EngineError::BudgetExhausted`] when the day's spend plus its
    /// reservation after the growth exceeds `budget_usd_per_day`, every
    /// counter as it was; [`EngineError::Internal`] when Redis fails.
    async fn reprice_day_reservation(
        &self,
        conn: &mut ConnectionManager,
        record: &LeaseRecord,
        new: MicroUsd,
        budget_usd_per_day: Option<MicroUsd>,
    ) -> Result<(), EngineError> {
        let now = OffsetDateTime::now_utc();
        let today = day_stamp(now);
        let made_today = record.day == today;
        // What the lease holds against today's budget: its reservation
        // when it was made today, nothing when it was made on an earlier
        // day.
        let held = if made_today { record.reserved_usd } else { 0 };
        let grow = new.saturating_sub(held);

        // Only a growth under a budget needs the check. A shrink, an equal
        // estimate or a caller without a budget only frees or leaves the
        // day's room, so those just move the reservation.
        if let Some(budget) = budget_usd_per_day
            && grow > 0
        {
            let resv = self.reserved_key(&record.caller, &today);
            let after: i64 = conn
                .incr(&resv, grow)
                .await
                .map_err(|error| store_error(&error))?;
            let _: bool = conn
                .expire(&resv, DAY_TTL.as_secs() as i64)
                .await
                .map_err(|error| store_error(&error))?;
            // `spent` is read strictly after the reservation, as every
            // admission reads it: a settle charges before it releases.
            let spent: Option<i64> = conn
                .get(self.spent_key(&record.caller, &today))
                .await
                .map_err(|error| store_error(&error))?;
            let spent = spent.unwrap_or(0);
            // The day's reservation without this lease's growth.
            let without = after.saturating_sub(grow);
            if spent.saturating_add(after) > budget {
                let _: i64 = conn
                    .decr(&resv, grow)
                    .await
                    .map_err(|error| store_error(&error))?;
                return Err(EngineError::BudgetExhausted {
                    message: format!(
                        "daily budget of {} USD would be exceeded for this key (spent {}, \
                         reserved in flight {}, this request {})",
                        llm_proxy_engine::from_micro_usd(budget).normalize(),
                        llm_proxy_engine::from_micro_usd(spent).normalize(),
                        llm_proxy_engine::from_micro_usd(without.max(0)).normalize(),
                        llm_proxy_engine::from_micro_usd(new).normalize(),
                    ),
                    retry_after: Some(until_next_day(now)),
                });
            }
            if !made_today {
                // Parked for the check alone. It comes back off today's
                // counter before the move, so a failed move leaves the
                // lease with its old reservation and nothing on today's.
                let _: i64 = conn
                    .decr(&resv, grow)
                    .await
                    .map_err(|error| store_error(&error))?;
                return self.move_day_reservation(conn, record, new).await;
            }
            // The increment above is the move: the lease's own day is
            // today.
            return Ok(());
        }
        self.move_day_reservation(conn, record, new).await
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
        let mut conn = self.store.conn.clone();

        let id = Uuid::new_v4();
        let lease = LeaseId::new(id.to_string());
        let mut record = LeaseRecord::pending(demand);
        let record_key = self.lease_key(&lease);
        // The lease goes in before any counter moves: a hold is listed
        // under its lease as it is taken, and a listed hold with no record
        // is a dead lease's, which the next check gives back. Written last,
        // that check could release a hold mid-admission. The record carries
        // no TTL — the crash bound is the deadline index, written first so
        // the reaper never meets a record it cannot find. Until every
        // counter has moved it says the lease holds no tokens, dollars or
        // slot, so the reaper gives nothing back on a dead lease's word
        // alone: what such a replica did take stays until it expires.
        let deadline = demand.now + self.lease_ttl;
        let _: usize = conn
            .zadd(self.leases_index_key(), lease.as_str(), unix_ms(deadline))
            .await
            .map_err(|error| store_error(&error))?;
        let _: () = conn
            .set(&record_key, serialized(&record)?)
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
            // at the next check instead of by the reaper at the deadline.
            self.take_back_lease(&mut conn, &record_key, lease.as_str())
                .await;
            return Err(error);
        }
        record.complete(demand);
        let payload = serialized(&record)?;
        if let Err(failure) = conn.set::<&String, String, ()>(&record_key, payload).await {
            // Nothing else holds these counters, so they go back here; what
            // a failed rollback leaves stays until it expires.
            let error = store_error(&failure);
            tracing::warn!(
                %error,
                lease = lease.as_str(),
                "a lease record could not be completed; its reservation is taken back"
            );
            self.rollback_windows(
                &mut conn,
                demand,
                &CommittedWindows::all(demand),
                lease.as_str(),
            )
            .await;
            if let Err(failure) = self
                .release_acquired_slots(
                    &mut conn,
                    demand.member,
                    demand.model,
                    demand.member_cap,
                    demand.model_cap,
                )
                .await
            {
                tracing::warn!(
                    %failure,
                    lease = lease.as_str(),
                    "the in-flight slots of a lease that was not completed were not released; \
                     they expire within the hour"
                );
            }
            self.take_back_lease(&mut conn, &record_key, lease.as_str())
                .await;
            return Err(error);
        }
        Ok(lease)
    }

    fn settle(&self, lease: &LeaseId, settlement: &Settlement) {
        // Fire-and-forget, mirroring the trait contract: never block the
        // calling task. Without a runtime (settlement outside async
        // context) the write is dropped; the reaper bounds the leak.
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
                            "admission settlement write failed; the reaper releases the \
                             reservation past its deadline only if a decodable lease record \
                             remains; once the record is deleted nothing finishes the release, \
                             and what it had not released stays held"
                        );
                    }
                });
            }
            Err(_) => {
                tracing::warn!(
                    lease = lease.as_str(),
                    "admission settlement outside a runtime was dropped; the reaper releases the \
                     reservation past its deadline"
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
        new_estimate_usd: Option<MicroUsd>,
        budget_usd_per_day: Option<MicroUsd>,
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
        self.acquire_rekey_slots(&mut conn, member, model, member_cap, model_cap)
            .await?;

        // Re-price the day reservation (fix 05-7). When the re-pricing
        // refuses or fails, the move does not happen: the slots acquired
        // above are released again, and the lease keeps its old member and
        // reservation. The lease's reservation counts against the day it
        // was made on — the day settlement releases it from.
        if let Some(new) = new_estimate_usd {
            if let Err(error) = self
                .reprice_day_reservation(&mut conn, &record, new, budget_usd_per_day)
                .await
            {
                if let Err(release_error) = self
                    .release_acquired_slots(&mut conn, member, model, member_cap, model_cap)
                    .await
                {
                    tracing::warn!(
                        %release_error,
                        lease = lease.as_str(),
                        "a rekey that stopped failed to release the in-flight slots it acquired; \
                         they stay taken"
                    );
                }
                return Err(error);
            }
            record.reserved_usd = new;
        }

        // Release the old slots and record the move. The record carries
        // no TTL — the deadline lives in the index and is unchanged by a
        // rekey, so a moving lease keeps its crash bound.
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
        let _: Option<String> = conn
            .set(record_key, payload)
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

/// The lease crash bound: a timer that runs on every replica, releasing
/// the reservation, budget share and slots of every lease whose deadline
/// has passed (its replica died before settling). The `DEL` claim inside
/// [`RedisAdmissionBackend::reap_expired`] makes the release happen
/// exactly once across all the reapers; dropping the handle leaves the
/// task running.
pub fn spawn_reaper(store: RedisStore) -> tokio::task::JoinHandle<()> {
    let backend = RedisAdmissionBackend::new(store);
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(REAP_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            match backend.reap_expired(OffsetDateTime::now_utc()).await {
                Ok(reaped) if reaped > 0 => {
                    tracing::debug!(reaped, "released unsettled leases past their deadline");
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(%error, "lease reaper pass failed");
                }
            }
        }
    })
}
