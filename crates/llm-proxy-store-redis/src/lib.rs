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
//! Redis executes one command atomically, and most counter moves here are
//! a single `INCR`/`INCRBY`; the admission counters — the rate windows,
//! the day budget (and its re-pricing check) and the in-flight caps
//! (including a rekey's slots) — move by the atomic
//! increment-with-expiry script, and a budget window's reap, check and
//! hold are one script, so a refusal there takes and lists nothing.
//! The remaining reservations are *reserve, check, roll back on refusal*:
//! between the increment and the check another replica can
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
//! it releases exactly what settlement releases — once, claimed by
//! comparing the stored record bytes. The admit writes the index entry first and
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
//! Settlement is one atomic script: the claim of the lease (deleted
//! only when the stored record is still the one settlement read) and
//! every counter move of the settlement — the day charge and
//! reservation release, the minute's net token move, each window
//! hold's charge and release, and both in-flight slots — happen in a
//! single server-side step, so an admission can never observe a
//! settling lease as half-released. A listed hold whose lease record
//! is gone is therefore truly dead (its settlement, had one run, would
//! have taken the listing with the record atomically), which is what
//! the in-admission reap in the budget-window script relies on. The
//! reaper claims a lease the same way, with the same script and no
//! settlement. Because the whole settlement is one script, a lost
//! round trip either applied it fully or not at all: when it did not
//! apply, the record is still there and a retried settle works.
//! Wrong-typed keys are detected before the claim and abort with the
//! record intact; other runtime errors inside the script (such as a
//! non-numeric counter value) can still abort part-way, after which
//! the record may already be deleted by that claim and the remaining
//! counters end only at their TTLs or the reaper.
//!
//! Money moves as integer micro-USD (`INCRBY`), never a float, matching
//! the engine's money rule.
//!
//! On a Redis Cluster every key of one deployment shares one slot by
//! design: [`RedisStore::connect`] refuses cluster mode unless the
//! prefix contains a hash tag (for example `"{llm-proxy}"`), and every
//! script declares each key it touches, so a tagged deployment's
//! multi-key scripts never CROSSSLOT. That guarantee is one slot
//! plus this single-node client: on a multi-node cluster the
//! configured URL must name the owner node of the tagged slot (or a
//! cluster-aware proxy in front of it), because single-node clients
//! do not follow MOVED redirects. Cluster detection is best-effort:
//! it trusts `INFO cluster` to report `cluster_enabled:1`; a proxy
//! reporting 0 bypasses the refusal, and budget-window scripts then
//! fail closed (CROSSSLOT) while cooldown writes fail open with a
//! warning.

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
pub use event_bus::{DEFAULT_STREAM_MAXLEN, RedisEventBus};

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
    /// Redis is in cluster mode but the configured key prefix has no
    /// hash tag, so this deployment's keys would hash to different
    /// slots and its multi-key scripts would fail CROSSSLOT.
    #[error(
        "Redis at {url} runs in cluster mode, which requires a key prefix containing a hash tag (for example \"{{llm-proxy}}\") so every key of one deployment shares one slot; got prefix {prefix:?}"
    )]
    ClusterNeedsHashTag {
        /// The URL that reported cluster mode.
        url: String,
        /// The untagged prefix that was refused.
        prefix: String,
    },
    /// Settlement aborted before any counter moved because a key it
    /// would write has the wrong type; the lease record is intact, so
    /// settling again after the key is fixed works.
    #[error(
        "admission settlement aborted before any counter moved; key {key} has the wrong type ({key_type})"
    )]
    WrongKeyType {
        /// The offending key, by its declared name.
        key: String,
        /// What TYPE reported for it ("unknown" when even that failed).
        key_type: String,
    },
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
    /// On a Redis Cluster (`INFO cluster` reports
    /// `cluster_enabled:1` — `CLUSTER INFO` itself carries no such
    /// line on Redis 7) every key of one deployment must hash to
    /// the one slot its multi-key scripts run in, by design: the
    /// prefix must contain a hash tag — a non-empty `{...}` — such as
    /// `"{llm-proxy}"`, and connect refuses an untagged prefix there.
    /// A single-node server accepts any prefix. On a multi-node
    /// cluster the URL must name the owner node of the tagged slot,
    /// or a cluster-aware proxy must front it: this is a
    /// single-node client and does not follow MOVED redirects, so a
    /// URL naming any other node fails every command. The tag check
    /// is best-effort cluster detection: it trusts `INFO cluster` to
    /// report `cluster_enabled:1`; a proxy that reports 0 bypasses
    /// the refusal, after which budget-window scripts fail closed
    /// (CROSSSLOT) and cooldown writes fail open with a warning.
    ///
    /// # Errors
    ///
    /// [`RedisStoreError`] when the URL is invalid, the connection
    /// cannot be established, or the server is a cluster and the
    /// prefix carries no hash tag ([`RedisStoreError::ClusterNeedsHashTag`],
    /// which names the remedy).
    pub async fn connect(url: &str, prefix: &str) -> Result<Self, RedisStoreError> {
        let client = redis::Client::open(url)
            .map_err(|error| RedisStoreError::InvalidUrl(format!("{url}: {error}")))?;
        let mut conn = client
            .get_connection_manager()
            .await
            .map_err(RedisStoreError::Connect)?;
        let prefix = if prefix.is_empty() {
            "llm-proxy"
        } else {
            prefix
        };
        let info: String = redis::cmd("INFO")
            .arg("cluster")
            .query_async(&mut conn)
            .await
            .map_err(RedisStoreError::Connect)?;
        if info.contains("cluster_enabled:1") && !has_hash_tag(prefix) {
            return Err(RedisStoreError::ClusterNeedsHashTag {
                url: url.to_owned(),
                prefix: prefix.to_owned(),
            });
        }
        Ok(Self {
            conn,
            prefix: prefix.to_owned().into(),
        })
    }
}

/// Whether `prefix` contains a Redis hash tag: a `{` with a non-empty
/// tag running to the next `}`. Keys built on such a prefix all hash
/// to the tag's slot.
fn has_hash_tag(prefix: &str) -> bool {
    prefix
        .split_once('{')
        .map(|(_, after_open)| after_open)
        .is_some_and(|after_open| matches!(after_open.find('}'), Some(close) if close > 0))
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

/// `INCRBY` and its `EXPIRE` as one atomic script, returning the new
/// value: a failed round trip can never leave an incremented key with
/// no TTL behind.
pub(crate) const INCR_AND_EXPIRE: &str = r#"
local v = redis.call('INCRBY', KEYS[1], ARGV[1])
redis.call('EXPIRE', KEYS[1], ARGV[2])
return v
"#;

/// `DECRBY` clamped at zero as one atomic script: a missing key stays
/// missing (nothing is recreated), an existing key is decremented and,
/// if the value would go below zero, reset to 0 keeping its TTL.
/// Returns the new value (0 when clamped or missing).
pub(crate) const DECR_CLAMPED: &str = r#"
if redis.replicate_commands then redis.replicate_commands() end
local amount = tonumber(ARGV[1]) or 0
if amount == 0 then return 0 end
if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
local v = redis.call('DECRBY', KEYS[1], amount)
if v < 0 then
  redis.call('SET', KEYS[1], 0, 'KEEPTTL')
  return 0
end
return v
"#;

/// Gives a budget-window hold back as one atomic script: the lease's
/// listing in KEYS[2] is removed and only the call whose HDEL removed
/// it decrements KEYS[1] (clamped at zero, keeping the TTL), so the
/// listing is never lost ahead of the decrement and a hold is never
/// released twice. Returns the new counter value (0 when nothing was
/// released or the counter clamped).
pub(crate) const RELEASE_HOLD: &str = r#"
if redis.replicate_commands then redis.replicate_commands() end
local removed = redis.call('HDEL', KEYS[2], ARGV[2])
local amount = tonumber(ARGV[1]) or 0
if removed ~= 1 or amount == 0 then return 0 end
if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
local v = redis.call('DECRBY', KEYS[1], amount)
if v < 0 then
  redis.call('SET', KEYS[1], 0, 'KEEPTTL')
  return 0
end
return v
"#;

/// Compare-and-set for a lease record: store ARGV[2] in KEYS[1] only
/// when the record still equals ARGV[1], keeping any TTL the record
/// carries (records written by this build have none — the deadline
/// index is the crash bound). Returns 1 when the write landed, 0 when
/// the lease was settled, reaped or rekeyed under the reader: the
/// caller then changes nothing further.
pub(crate) const CAS_LEASE: &str = r#"
if redis.replicate_commands then redis.replicate_commands() end
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[1], ARGV[2], 'KEEPTTL')
return 1
"#;

/// `INCRBY` clamped at zero with its expiry as one atomic script, for
/// a counter that must already exist: returns {-1, 0} and moves
/// nothing when KEYS[1] is missing, otherwise increments by ARGV[1],
/// resets a negative result to 0 keeping the TTL, or refreshes the
/// expiry ARGV[2] for a non-negative result, and returns {new value,
/// delta actually applied} — the applied delta is the requested one
/// unless the clamp engaged, when it is minus the amount that was
/// there (so a caller logging an inverse move restores exactly what
/// the clamp removed).
pub(crate) const INCR_CLAMPED_EXPIRE: &str = r#"
if redis.replicate_commands then redis.replicate_commands() end
if redis.call('EXISTS', KEYS[1]) == 0 then return {-1, 0} end
local before = tonumber(redis.call('GET', KEYS[1]) or "0") or 0
local v = redis.call('INCRBY', KEYS[1], ARGV[1])
if v < 0 then
  redis.call('SET', KEYS[1], 0, 'KEEPTTL')
  return {0, -math.max(before, 0)}
end
redis.call('EXPIRE', KEYS[1], ARGV[2])
return {v, tonumber(ARGV[1]) or 0}
"#;

/// One budget window's check and hold as one atomic script (plan 04,
/// L7): reap the holds of the candidate dead leases passed as KEYS[4..]
/// (a candidate is dead when its lease record key does not exist —
/// settlement claims the record and releases the hold in one script,
/// so a missing record means the lease is truly dead, never
/// half-settled; candidates are the leases listed in KEYS[2] when the
/// caller read it, each passed as its own declared key, no key name
/// built inside Lua), refuse when admitting ARGV[1] would take KEYS[1]
/// past ARGV[2] — counting the spent counter in KEYS[3] for a cost
/// window (ARGV[6] = 1) — and otherwise increment KEYS[1], expire it
/// for ARGV[3] seconds, list the hold in KEYS[2] and expire that for
/// ARGV[4] seconds. Returns `{admitted, counter, spent}`: on a refusal
/// the counter is what stood there after the reap and nothing was
/// taken or listed, so no rollback follows. Amounts are integers far
/// below 2^53, exact as Lua numbers.
pub(crate) const ADMIT_BUDGET_WINDOW: &str = r#"
if redis.replicate_commands then redis.replicate_commands() end
local amount = tonumber(ARGV[1]) or 0
local max_value = tonumber(ARGV[2]) or 0
local is_cost = tonumber(ARGV[6]) or 0
local candidates = tonumber(ARGV[7]) or 0
local counter_exists = redis.call('EXISTS', KEYS[1])
for i = 1, candidates do
  local lease_key = KEYS[3 + i]
  local field = ARGV[7 + i]
  if redis.call('EXISTS', lease_key) == 0 then
    local held = tonumber(redis.call('HGET', KEYS[2], field) or "0") or 0
    local removed = redis.call('HDEL', KEYS[2], field)
    if removed == 1 and counter_exists == 1 and held ~= 0 then
      local v = redis.call('DECRBY', KEYS[1], held)
      if v < 0 then redis.call('SET', KEYS[1], 0, 'KEEPTTL') end
    end
  end
end
local current = tonumber(redis.call('GET', KEYS[1]) or "0") or 0
local spent = 0
if is_cost == 1 then
  spent = tonumber(redis.call('GET', KEYS[3]) or "0") or 0
end
local projected = current + amount
if is_cost == 1 then
  projected = spent + projected
end
if projected > max_value then
  return {0, current, spent}
end
local held_now = redis.call('INCRBY', KEYS[1], ARGV[1])
redis.call('EXPIRE', KEYS[1], ARGV[3])
if amount ~= 0 then
  redis.call('HSET', KEYS[2], ARGV[5], ARGV[1])
  redis.call('EXPIRE', KEYS[2], ARGV[4])
end
return {1, held_now, spent}
"#;

/// Settlement as one atomic script: claim the lease in KEYS[1] only
/// when it still holds the record passed in ARGV[1] (otherwise another
/// settle or reap won and nothing moves), delete it and its index
/// entry in KEYS[2], then move every counter settlement touches:
///
/// - charge the day's spent counter KEYS[3] (ARGV[3] = 1) before
///   releasing the day reservation KEYS[4] by ARGV[6], clamped at
///   zero inside the script;
/// - replace the minute's reserved tokens in KEYS[5] with the usage
///   as one net move (ARGV[7] = 1 when usage was reported);
/// - release the in-flight slots KEYS[6] and KEYS[7] when ARGV[11]
///   and ARGV[12] say the lease holds them, clamped at zero;
/// - per window hold (five arguments each from ARGV[14], three keys
///   each from KEYS[8]): mode 0 releases the hold in the bucket it was
///   taken in, mode 1 charges ARGV charge amount to the charge key
///   first and then releases the hold, mode 2 makes the release and
///   charge one net move on the taken counter (tokens charged where
///   the hold was taken), mode 3 skips the hold entirely (its bucket
///   current at settlement cannot be placed). A hold is released only
///   when this script's HDEL removes its listing, so a hold reaped by
///   a concurrent check is never released twice.
///
/// Every key the script touches is declared in KEYS (the caller builds
/// the explicit list from the record); no key name is built inside
/// Lua. Before the claim it type-checks every key it will write
/// (conditionally, exactly where the moves below would touch them)
/// and aborts with -1 and the KEYS index before deleting anything
/// when one has the wrong type. Returns {1, 0} when the lease was
/// claimed and settled, {0, 0} when the record had already changed
/// or gone, {-1, index} on a wrong-typed key.
pub(crate) const SETTLE_LEASE: &str = r#"
if redis.replicate_commands then redis.replicate_commands() end
local function type_name(key)
  local t = redis.call('TYPE', key)
  if type(t) == 'table' then return t.ok end
  return t
end
local function is_type(key, expected)
  local name = type_name(key)
  return name == 'none' or name == expected
end
if not is_type(KEYS[1], 'string') then return {-1, 1} end
local function decr_clamped(key, amount)
  if amount == 0 then return 0 end
  if redis.call('EXISTS', key) == 0 then return 0 end
  local v = redis.call('DECRBY', key, amount)
  if v < 0 then
    redis.call('SET', key, 0, 'KEEPTTL')
    return 0
  end
  return v
end
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return {0, 0} end
if not is_type(KEYS[2], 'zset') then return {-1, 2} end
if tonumber(ARGV[3]) == 1 and not is_type(KEYS[3], 'string') then return {-1, 3} end
if (tonumber(ARGV[6]) or 0) ~= 0 and not is_type(KEYS[4], 'string') then return {-1, 4} end
local tok_reserved_pre = tonumber(ARGV[9]) or 0
local tok_existed_pre = tok_reserved_pre > 0 and redis.call('EXISTS', KEYS[5]) == 1
local tok_delta_pre = tonumber(ARGV[8]) or 0
if tok_existed_pre then tok_delta_pre = tok_delta_pre - tok_reserved_pre end
if (tok_delta_pre ~= 0 or tok_existed_pre) and not is_type(KEYS[5], 'string') then
  return {-1, 5}
end
if tonumber(ARGV[11]) == 1 and not is_type(KEYS[6], 'string') then return {-1, 6} end
if tonumber(ARGV[12]) == 1 and not is_type(KEYS[7], 'string') then return {-1, 7} end
local num_windows_pre = tonumber(ARGV[13]) or 0
for i = 1, num_windows_pre do
  local key_base = 8 + (i - 1) * 3
  local arg_base = 14 + (i - 1) * 5
  local reserved_pre = tonumber(ARGV[arg_base]) or 0
  local mode_pre = tonumber(ARGV[arg_base + 4]) or 0
  if mode_pre == 2 then
    if not is_type(KEYS[key_base], 'string') then return {-1, key_base} end
    if not is_type(KEYS[key_base + 1], 'hash') then return {-1, key_base + 1} end
  elseif mode_pre == 1 then
    if not is_type(KEYS[key_base + 2], 'string') then return {-1, key_base + 2} end
    if not is_type(KEYS[key_base + 1], 'hash') then return {-1, key_base + 1} end
    if reserved_pre ~= 0 and not is_type(KEYS[key_base], 'string') then
      return {-1, key_base}
    end
  elseif mode_pre == 0 then
    if not is_type(KEYS[key_base + 1], 'hash') then return {-1, key_base + 1} end
    if reserved_pre ~= 0 and not is_type(KEYS[key_base], 'string') then
      return {-1, key_base}
    end
  end
end
redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], ARGV[2])
if tonumber(ARGV[3]) == 1 then
  redis.call('INCRBY', KEYS[3], ARGV[4])
  redis.call('EXPIRE', KEYS[3], ARGV[5])
end
decr_clamped(KEYS[4], tonumber(ARGV[6]) or 0)
local has_usage = tonumber(ARGV[7]) == 1
local usage = tonumber(ARGV[8]) or 0
local reserved_tokens = tonumber(ARGV[9]) or 0
local tok_existed = reserved_tokens > 0 and redis.call('EXISTS', KEYS[5]) == 1
local delta = usage
if tok_existed then delta = delta - reserved_tokens end
if delta ~= 0 or tok_existed then
  local v = redis.call('INCRBY', KEYS[5], delta)
  if v < 0 then redis.call('SET', KEYS[5], 0, 'KEEPTTL') end
end
if has_usage then
  redis.call('EXPIRE', KEYS[5], ARGV[10])
end
if tonumber(ARGV[11]) == 1 then decr_clamped(KEYS[6], 1) end
if tonumber(ARGV[12]) == 1 then decr_clamped(KEYS[7], 1) end
local num_windows = tonumber(ARGV[13]) or 0
for i = 1, num_windows do
  local key_base = 8 + (i - 1) * 3
  local taken = KEYS[key_base]
  local listed = KEYS[key_base + 1]
  local charge_key = KEYS[key_base + 2]
  local arg_base = 14 + (i - 1) * 5
  local reserved = tonumber(ARGV[arg_base]) or 0
  local charge_amount = tonumber(ARGV[arg_base + 1]) or 0
  local taken_ttl = ARGV[arg_base + 2]
  local charge_ttl = ARGV[arg_base + 3]
  local mode = tonumber(ARGV[arg_base + 4]) or 0
  if mode == 2 then
    local existed = redis.call('EXISTS', taken) == 1
    local removed = redis.call('HDEL', listed, ARGV[2])
    local given_back = 0
    if removed == 1 then given_back = reserved end
    local net_delta = charge_amount
    if existed then net_delta = net_delta - given_back end
    if net_delta ~= 0 or existed then
      local v = redis.call('INCRBY', taken, net_delta)
      if v < 0 then redis.call('SET', taken, 0, 'KEEPTTL') end
    end
    redis.call('EXPIRE', taken, taken_ttl)
  elseif mode == 1 then
    redis.call('INCRBY', charge_key, charge_amount)
    redis.call('EXPIRE', charge_key, charge_ttl)
    local removed = redis.call('HDEL', listed, ARGV[2])
    if removed == 1 then decr_clamped(taken, reserved) end
  elseif mode == 0 then
    local removed = redis.call('HDEL', listed, ARGV[2])
    if removed == 1 then decr_clamped(taken, reserved) end
  end
end
return {1, 0}
"#;

/// Re-price a lease's budget-window holds on failover as one atomic
/// script: claim the lease in KEYS[1] by comparing it with ARGV[1]
/// (0 when the record changed or is gone), type-check every key the
/// script will write before touching anything (-1 with the offending
/// KEYS index when a key has the wrong type), validate every growth
/// against its cap before moving any hold (2 with the hold index, the
/// spent counter and the clamped held-minus-old amount when a growth
/// would overflow), then store ARGV[2] with KEEPTTL and move each
/// changed hold: HSET the new amount on its listing and adjust the
/// taken counter by new-old clamped at zero. Per hold, in record
/// order, KEYS carries the taken counter, its held hash and — for a
/// cost hold — the bucket's spent counter; ARGV carries the expected
/// record, the new record, the lease id, the hold count and per hold
/// old amount, new amount, cap, is-cost flag and taken-counter TTL.
/// Returns {1, 0, 0, 0} when the holds moved (or needed no move).
pub(crate) const REKEY_WINDOWS: &str = r#"
if redis.replicate_commands then redis.replicate_commands() end
local function type_name(key)
  local t = redis.call('TYPE', key)
  if type(t) == 'table' then return t.ok end
  return t
end
local function is_type(key, expected)
  local name = type_name(key)
  return name == 'none' or name == expected
end
local lease_type = type_name(KEYS[1])
if lease_type ~= 'none' and lease_type ~= 'string' then return {-1, 1, 0, 0} end
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return {0, 0, 0, 0} end
local num_holds = tonumber(ARGV[4]) or 0
local key_index = 2
for i = 1, num_holds do
  local arg_base = 5 + (i - 1) * 5
  local is_cost = tonumber(ARGV[arg_base + 3]) == 1
  if not is_type(KEYS[key_index], 'string') then return {-1, key_index, 0, 0} end
  if not is_type(KEYS[key_index + 1], 'hash') then return {-1, key_index + 1, 0, 0} end
  if is_cost and not is_type(KEYS[key_index + 2], 'string') then
    return {-1, key_index + 2, 0, 0}
  end
  key_index = key_index + (is_cost and 3 or 2)
end
key_index = 2
for i = 1, num_holds do
  local arg_base = 5 + (i - 1) * 5
  local old = tonumber(ARGV[arg_base]) or 0
  local new = tonumber(ARGV[arg_base + 1]) or 0
  local max_value = tonumber(ARGV[arg_base + 2]) or 0
  local is_cost = tonumber(ARGV[arg_base + 3]) == 1
  if new > old then
    local held = tonumber(redis.call('GET', KEYS[key_index]) or "0") or 0
    local adjusted = held - old
    if adjusted < 0 then adjusted = 0 end
    local spent = 0
    local projected = adjusted + new
    if is_cost then
      spent = tonumber(redis.call('GET', KEYS[key_index + 2]) or "0") or 0
      projected = spent + projected
    end
    if projected > max_value then return {2, i, spent, adjusted} end
  end
  key_index = key_index + (is_cost and 3 or 2)
end
key_index = 2
for i = 1, num_holds do
  local arg_base = 5 + (i - 1) * 5
  local old = tonumber(ARGV[arg_base]) or 0
  local new = tonumber(ARGV[arg_base + 1]) or 0
  local taken_ttl = ARGV[arg_base + 4]
  local is_cost = tonumber(ARGV[arg_base + 3]) == 1
  if new ~= old then
    local taken = KEYS[key_index]
    local listed = KEYS[key_index + 1]
    redis.call('HSET', listed, ARGV[3], ARGV[arg_base + 1])
    local v = redis.call('INCRBY', taken, new - old)
    if v < 0 then redis.call('SET', taken, 0, 'KEEPTTL') end
    redis.call('EXPIRE', taken, taken_ttl)
  end
  key_index = key_index + (is_cost and 3 or 2)
end
redis.call('SET', KEYS[1], ARGV[2], 'KEEPTTL')
return {1, 0, 0, 0}
"#;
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

/// Increments `key` by `amount` and (re)sets its TTL in one atomic
/// script, returning the new value: the increment and its expiry land
/// together or not at all.
async fn incr_and_expire(
    conn: &mut ConnectionManager,
    key: &str,
    amount: i64,
    ttl_secs: i64,
) -> Result<i64, EngineError> {
    redis::cmd("EVAL")
        .arg(INCR_AND_EXPIRE)
        .arg(1)
        .arg(key)
        .arg(amount)
        .arg(ttl_secs.max(1))
        .query_async::<i64>(conn)
        .await
        .map_err(|error| store_error(&error))
}

/// Decrements `key` by `amount` in one atomic script, clamped at
/// zero: a key that expired since it was incremented is not recreated
/// (negative, with no TTL), and a value driven below zero by a racing
/// release reads 0. Returns the new value.
async fn decr_clamped(
    conn: &mut ConnectionManager,
    key: &str,
    amount: i64,
) -> Result<i64, EngineError> {
    redis::cmd("EVAL")
        .arg(DECR_CLAMPED)
        .arg(1)
        .arg(key)
        .arg(amount)
        .query_async::<i64>(conn)
        .await
        .map_err(|error| store_error(&error))
}

/// Increments an existing `key` by `amount` clamped at zero and
/// refreshes its TTL, in one atomic script: returns (-1, 0) when the
/// key is missing (nothing moves), else (new value, delta actually
/// applied) — the applied delta falls short of the requested shrink
/// exactly when the clamp at zero engaged.
async fn incr_clamped_expire(
    conn: &mut ConnectionManager,
    key: &str,
    amount: i64,
    ttl_secs: i64,
) -> Result<(i64, i64), EngineError> {
    let reply: Vec<i64> = redis::cmd("EVAL")
        .arg(INCR_CLAMPED_EXPIRE)
        .arg(1)
        .arg(key)
        .arg(amount)
        .arg(ttl_secs.max(1))
        .query_async(conn)
        .await
        .map_err(|error| store_error(&error))?;
    if reply.len() != 2 {
        return Err(EngineError::Internal(format!(
            "admission store: clamped increment script answered {reply:?}"
        )));
    }
    Ok((
        reply.first().copied().unwrap_or(0),
        reply.get(1).copied().unwrap_or(0),
    ))
}

/// A reservation's amount for `INCRBY` and `DECRBY`.
fn reserved_i64(amount: u64) -> i64 {
    i64::try_from(amount).unwrap_or(i64::MAX)
}

/// One step of an admission's undo log: everything `admit` (or a
/// rekey's slot acquisition) has already moved, recorded so every
/// error exit — a policy refusal and a Redis failure alike — drains
/// the same log in reverse order, each step log-and-continue, until
/// nothing the failed operation moved stands. A hold's step is the
/// atomic release script, whose listing comes off only inside the
/// same step that decrements its counter.
enum UndoStep {
    /// Decrement a plain counter by `amount`, clamped at zero.
    DecrClamped { key: String, amount: i64 },
    /// Increment a counter back by `amount` with a fresh TTL (the
    /// inverse of a clamped shrink, e.g. a rekey re-pricing undone).
    Incr {
        key: String,
        amount: i64,
        ttl_secs: i64,
    },
    /// Release one budget-window hold by its atomic script.
    ReleaseHold {
        counter: String,
        holds: String,
        lease: String,
        reserved: u64,
    },
}

/// Pops the park step an earlier-day rekey just took back off
/// today's counter by hand, verifying it is the step that was
/// pushed for that park (same key, same amount): anything else (or
/// nothing) means the log no longer matches the counters a later
/// drain must undo, so it is logged and put back where it was.
fn pop_day_park_step(undo: &mut Vec<UndoStep>, resv: &str, grow: i64) {
    match undo.pop() {
        Some(UndoStep::DecrClamped {
            key: popped_key,
            amount: popped_amount,
        }) if popped_key == resv && popped_amount == grow => {}
        other => {
            tracing::warn!(
                "day reservation park undo step missing or out of order; \
                 the undo log may no longer match the counters it must undo"
            );
            if let Some(step) = other {
                undo.push(step);
            }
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

/// One window hold's settlement moves, as planned by
/// [`RedisAdmissionBackend::settle_window_charge`] and consumed by
/// [`RedisAdmissionBackend::run_settle_script`]: the charge key and
/// amount, the TTLs and the mode the script applies (0 release only,
/// 1 charge then release, 2 net tokens move, 3 skip).
struct WindowSettlePlan {
    charge: String,
    reserved: u64,
    charge_amount: i64,
    taken_ttl: i64,
    charge_ttl: i64,
    mode: i64,
}

/// One budget-window hold a re-price will move, as planned by
/// [`RedisAdmissionBackend::build_window_reprice`]: the amounts before
/// and after, whether its bucket also carries a spent counter, the
/// taken counter's TTL, its bucket and the repriced demand it matched
/// (None when no entry matched, keeping the hold's amount).
struct WindowRepricePlan {
    old: u64,
    new: u64,
    is_cost: bool,
    taken_ttl: i64,
    bucket: WindowBucket,
    entry: Option<WindowDemand>,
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
    /// The claim of the lease and every counter move of its settlement
    /// happen in one atomic script ([`SETTLE_LEASE`]): the script
    /// deletes the record only when it still holds the record read
    /// here, and charges and releases in the same step, so an
    /// admission never sees a settling lease as half-released. A
    /// claim lost between that read and the script — a rekey landed
    /// first and changed the record — is retried once against the
    /// re-read record, so a rekeyed lease is still charged (at its
    /// rekeyed amounts and slots); a claim lost twice gives up with
    /// a warning and leaves the lease to a later settle or the reaper.
    ///
    /// # Errors
    ///
    /// [`RedisStoreError::Command`] when Redis fails,
    /// [`RedisStoreError::WrongKeyType`] when a key the settlement
    /// would write has the wrong type (the record is intact),
    /// [`RedisStoreError::CorruptLease`] when the stored record does not
    /// decode. A lost reply either applied the whole settlement or
    /// not at all, and when it did not apply a retried settle works.
    /// Wrong-typed keys are detected before the claim and surface as
    /// [`RedisStoreError::WrongKeyType`] naming the key, with the
    /// record intact for a retry once fixed; other runtime errors
    /// inside the script (such as a non-numeric counter value) can
    /// still abort part-way. A record that
    /// does not decode stays until the reaper logs it, deletes it with
    /// its index entry and moves on (releasing nothing, since a corrupt
    /// record names nothing reliably).
    pub async fn settle_async(
        &self,
        lease: &LeaseId,
        settlement: &Settlement,
    ) -> Result<(), RedisStoreError> {
        let record_key = self.lease_key(lease);
        let mut conn = self.store.conn.clone();
        // Bounded retry: a claim lost between the read and the script
        // means the record changed under us — a rekey landed first
        // (the re-read finds its record, at the new member) or a
        // concurrent settle or reap claimed it (the re-read finds it
        // gone). Settling against the current record charges a
        // rekeyed lease at its new amounts instead of leaving it to
        // the reaper uncharged; a second loss gives up with a warning
        // rather than racing the changer forever.
        for attempt in 0..2 {
            let raw: Option<String> = conn.get(&record_key).await?;
            let Some(raw) = raw else {
                tracing::warn!(
                    lease = lease.as_str(),
                    "admission settle for an unknown, already settled or reaped lease; ignoring"
                );
                return Ok(());
            };
            let record: LeaseRecord = serde_json::from_str(&raw)?;
            let claimed = self
                .run_settle_script(&mut conn, lease.as_str(), &raw, &record, Some(settlement))
                .await?;
            if claimed {
                return Ok(());
            }
            tracing::debug!(
                lease = lease.as_str(),
                attempt,
                "admission settle lost the claim; re-reading the record to retry once"
            );
        }
        tracing::warn!(
            lease = lease.as_str(),
            "admission settle lost the claim twice in a row; giving up — the lease stands to be settled by a later settle or released by the reaper"
        );
        Ok(())
    }

    /// The lease whose deadline every replica's reaper checks: a sorted
    /// set of lease ids scored by their release deadline in unix-ms.
    fn leases_index_key(&self) -> String {
        format!("{}:leases", self.store.prefix)
    }

    /// Plans one window hold's settlement: what is charged, the counter
    /// it lands in and the script mode. A tokens hold charged in the
    /// bucket it was taken in is mode 2 (one net move); any other charge
    /// is mode 1 (charge first, then release); no charge is mode 0
    /// (release only); a settlement whose current bucket cannot be
    /// placed is mode 3 (skip — the hold stays until its counters
    /// expire). Returns (charge key, charge amount, taken TTL, charge
    /// TTL, mode).
    fn settle_window_charge(
        &self,
        record: &LeaseRecord,
        held: &LeaseWindow,
        taken: &str,
        settlement: Option<&Settlement>,
        lease: &str,
    ) -> (String, i64, i64, i64, i64) {
        let release_only = (taken.to_owned(), 0, 0, 0, 0);
        let Some(settlement) = settlement else {
            return release_only;
        };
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
            return (taken.to_owned(), 0, 0, 0, 3);
        };
        let name = held.window.to_string();
        if held.metric == WindowMetric::Tokens
            && let Some(used) = settlement.usage_tokens
        {
            let charge = self.window_key(&record.caller, &name, &held.scope, bucket.start, "tok");
            let mode = if bucket.start == held.bucket_start {
                2
            } else {
                1
            };
            let taken_ttl = if mode == 2 { window_ttl(bucket) } else { 0 };
            return (
                charge,
                reserved_i64(used),
                taken_ttl,
                window_ttl(bucket),
                mode,
            );
        }
        if held.metric == WindowMetric::Cost
            && let Some(usd) = settlement.charged_usd
        {
            let charge = self.window_key(&record.caller, &name, &held.scope, bucket.start, "spent");
            return (charge, usd, 0, window_ttl(bucket), 1);
        }
        release_only
    }

    /// Runs the one-script settlement (or, with no settlement, the
    /// reaper's release) for `record`: builds the full explicit key
    /// list — the lease record and index, today's spent counter, the
    /// day reservation, the minute's tokens, both slot keys and, per
    /// window hold, the counter it was taken in, its listing and the
    /// counter settlement charges — and passes every key as KEYS, so
    /// the script touches nothing undeclared. Returns whether the
    /// script claimed the lease; a claim lost (the script answered
    /// 0) is not an error: settle_async re-reads and retries once
    /// against the current record, and the reaper's next pass sees
    /// whatever record stands then.
    async fn run_settle_script(
        &self,
        conn: &mut ConnectionManager,
        lease: &str,
        raw: &str,
        record: &LeaseRecord,
        settlement: Option<&Settlement>,
    ) -> Result<bool, RedisStoreError> {
        let spent_today = match settlement {
            Some(settlement) if settlement.charged_usd.is_some() => {
                self.spent_key(&record.caller, &day_stamp(settlement.now))
            }
            _ => self.spent_key(&record.caller, &record.day),
        };
        let mut keys: Vec<String> = vec![
            self.lease_key(&LeaseId::new(lease.to_owned())),
            self.leases_index_key(),
            spent_today,
            self.reserved_key(&record.caller, &record.day),
            self.token_key(&record.caller, record.minute),
            self.member_slot_key(&record.member),
            self.model_slot_key(&record.member, &record.model),
        ];
        let mut plans: Vec<WindowSettlePlan> = Vec::new();
        for held in &record.windows {
            let name = held.window.to_string();
            let taken = self.window_key(
                &record.caller,
                &name,
                &held.scope,
                held.bucket_start,
                held_in(held.metric),
            );
            let listed = holds_key(&taken);
            let (charge, charge_amount, taken_ttl, charge_ttl, mode) =
                self.settle_window_charge(record, held, &taken, settlement, lease);
            let plan = WindowSettlePlan {
                charge,
                reserved: held.reserved,
                charge_amount,
                taken_ttl,
                charge_ttl,
                mode,
            };

            keys.push(taken);
            keys.push(listed);
            keys.push(plan.charge.clone());
            plans.push(plan);
        }

        let charged = settlement.and_then(|settlement| settlement.charged_usd);
        let usage = settlement.and_then(|settlement| settlement.usage_tokens);
        let mut args: Vec<String> = vec![
            raw.to_owned(),
            lease.to_owned(),
            i64::from(charged.is_some()).to_string(),
            charged.unwrap_or(0).to_string(),
            DAY_TTL.as_secs().to_string(),
            record.reserved_usd.to_string(),
            i64::from(usage.is_some()).to_string(),
            usage.map_or(0, reserved_i64).to_string(),
            reserved_i64(record.reserved_tokens).to_string(),
            MINUTE_TTL.as_secs().to_string(),
            i64::from(record.holds_member_slot).to_string(),
            i64::from(record.holds_model_slot).to_string(),
            plans.len().to_string(),
        ];
        for plan in &plans {
            args.push(reserved_i64(plan.reserved).to_string());
            args.push(plan.charge_amount.to_string());
            args.push(plan.taken_ttl.to_string());
            args.push(plan.charge_ttl.to_string());
            args.push(plan.mode.to_string());
        }
        let mut command = redis::cmd("EVAL");
        command.arg(SETTLE_LEASE).arg(keys.len());
        for key in &keys {
            command.arg(key);
        }
        for arg in &args {
            command.arg(arg);
        }
        let reply: Vec<i64> = command.query_async(conn).await?;
        if reply.len() != 2 {
            return Err(RedisStoreError::WrongKeyType {
                key: "<settle script reply>".to_owned(),
                key_type: format!("answered {reply:?}"),
            });
        }
        let (code, detail) = (
            reply.first().copied().unwrap_or(0),
            reply.get(1).copied().unwrap_or(0),
        );
        if code == -1 {
            return Err(self.settle_wrong_type(conn, &keys, detail).await);
        }
        if code == 0 {
            tracing::debug!(
                lease,
                "admission settle lost the claim to a concurrent settle or reap; the winner moved every counter"
            );
        }
        Ok(code == 1)
    }

    /// The WrongKeyType error for a settle script that aborted on
    /// the KEYS index `detail` (1-based): kinds the key with a TYPE
    /// query ("unknown" when even that fails) so the error names the
    /// offending key and its actual type.
    async fn settle_wrong_type(
        &self,
        conn: &mut ConnectionManager,
        keys: &[String],
        detail: i64,
    ) -> RedisStoreError {
        let index = usize::try_from(detail).unwrap_or(0);
        let key = index
            .checked_sub(1)
            .and_then(|at| keys.get(at))
            .cloned()
            .unwrap_or_default();
        let key_type: String = match redis::cmd("TYPE").arg(&key).query_async(conn).await {
            Ok(found) => found,
            Err(_) => "unknown".to_owned(),
        };
        RedisStoreError::WrongKeyType { key, key_type }
    }
    /// Builds the REKEY_WINDOWS key list, per-hold plans and arguments
    /// from the record read: per hold, in record order, the taken
    /// counter, its held hash and, for a cost hold, the bucket's spent
    /// counter; each plan's new amount comes from the repriced entry
    /// matching (window, scope, metric), or keeps the hold's amount.
    /// The record's holds are updated to the new amounts so the
    /// serialized new record the script stores carries them.
    fn build_window_reprice(
        &self,
        lease: &LeaseId,
        raw: &str,
        record: &mut LeaseRecord,
        repriced: &[WindowDemand],
    ) -> Result<(Vec<String>, Vec<WindowRepricePlan>, Vec<String>), EngineError> {
        let mut keys: Vec<String> = vec![self.lease_key(lease)];
        let mut plans: Vec<WindowRepricePlan> = Vec::new();
        for hold in &mut record.windows {
            let entry = repriced.iter().find(|candidate| {
                candidate.window == hold.window
                    && candidate.scope.as_ref() == hold.scope
                    && candidate.metric == hold.metric
            });
            let new_reserved = entry.map_or(hold.reserved, |found| found.reserved);
            let bucket = hold
                .window
                .bucket_containing(hold.bucket_start)
                .ok_or_else(|| {
                    EngineError::Internal(format!(
                        "admission store: window {} bucket starting {} cannot be placed",
                        hold.window, hold.bucket_start
                    ))
                })?;
            let name = hold.window.to_string();
            let taken = self.window_key(
                &record.caller,
                &name,
                &hold.scope,
                hold.bucket_start,
                held_in(hold.metric),
            );
            let is_cost = hold.metric == WindowMetric::Cost;
            keys.push(taken.clone());
            keys.push(holds_key(&taken));
            if is_cost {
                keys.push(self.window_key(
                    &record.caller,
                    &name,
                    &hold.scope,
                    hold.bucket_start,
                    "spent",
                ));
            }
            plans.push(WindowRepricePlan {
                old: hold.reserved,
                new: new_reserved,
                is_cost,
                taken_ttl: window_ttl(bucket),
                bucket,
                entry: entry.cloned(),
            });
            hold.reserved = new_reserved;
        }
        let new_raw = serde_json::to_string(record).map_err(|error| {
            EngineError::Internal(format!("serializing admission lease: {error}"))
        })?;
        let mut args: Vec<String> = vec![
            raw.to_owned(),
            new_raw,
            lease.as_str().to_owned(),
            plans.len().to_string(),
        ];
        for plan in &plans {
            args.push(reserved_i64(plan.old).to_string());
            args.push(reserved_i64(plan.new).to_string());
            args.push(plan.entry.as_ref().map_or_else(
                || i64::MAX.to_string(),
                |found| reserved_i64(found.max).to_string(),
            ));
            args.push(i64::from(plan.is_cost).to_string());
            args.push(plan.taken_ttl.to_string());
        }
        Ok((keys, plans, args))
    }

    /// Maps the REKEY_WINDOWS reply `{code, detail, spent, adjusted}`
    /// to the outcome: 1 moved, 0 claim lost (Ok only when the lease
    /// is gone), 2 refused through the matched demand's `exhausted`
    /// error, -1 a wrong-typed key named from the KEYS list.
    async fn finish_window_reprice(
        &self,
        conn: &mut ConnectionManager,
        lease: &LeaseId,
        keys: &[String],
        plans: &[WindowRepricePlan],
        reply: &[i64],
    ) -> Result<(), EngineError> {
        if reply.len() != 4 {
            return Err(EngineError::Internal(format!(
                "admission store: rekey_windows script answered {reply:?}"
            )));
        }
        let (code, detail, spent, adjusted) = (
            reply.first().copied().unwrap_or(0),
            reply.get(1).copied().unwrap_or(0),
            reply.get(2).copied().unwrap_or(0),
            reply.get(3).copied().unwrap_or(0),
        );
        match code {
            1 => Ok(()),
            0 => {
                let record_key = self.lease_key(lease);
                let gone: Option<String> = conn
                    .get(&record_key)
                    .await
                    .map_err(|error| store_error(&error))?;
                if gone.is_none() {
                    tracing::warn!(
                        lease = lease.as_str(),
                        "admission rekey_windows for an unknown lease; ignoring"
                    );
                    Ok(())
                } else {
                    Err(EngineError::Internal(format!(
                        "admission lease {} changed while it was re-priced; the window re-price was aborted",
                        lease.as_str()
                    )))
                }
            }
            2 => {
                let index = usize::try_from(detail).unwrap_or(0);
                let plan = index.checked_sub(1).and_then(|at| plans.get(at));
                let (Some(plan), Some(entry)) = (plan, plan.and_then(|found| found.entry.as_ref()))
                else {
                    return Err(EngineError::Internal(format!(
                        "admission store: rekey_windows script answered {reply:?}"
                    )));
                };
                let load = if plan.is_cost {
                    WindowLoad::money(spent.max(0), adjusted.max(0))
                } else {
                    WindowLoad {
                        used: u64::try_from(adjusted.max(0)).unwrap_or(0),
                        reserved: 0,
                    }
                };
                Err(entry.exhausted(
                    plan.bucket,
                    OffsetDateTime::now_utc().unix_timestamp(),
                    load,
                ))
            }
            -1 => {
                let index = usize::try_from(detail).unwrap_or(0);
                let key = index
                    .checked_sub(1)
                    .and_then(|at| keys.get(at))
                    .map_or("?", |found| found.as_str());
                Err(EngineError::Internal(format!(
                    "admission store: window re-price aborted; key {key} has the wrong type"
                )))
            }
            _ => Err(EngineError::Internal(format!(
                "admission store: rekey_windows script answered {reply:?}"
            ))),
        }
    }

    /// Releases every lease whose deadline has passed: the reservation a
    /// replica that died before settling still holds — its reserved tokens
    /// in their minute, its reserved USD in its day, its budget windows'
    /// holds, and both in-flight slots — with no usage and no charge.
    /// Exactly one reaper wins each lease: the one-script settlement
    /// with no settlement claims the record, so several replicas
    /// reaping concurrently release each lease once. Returns the
    /// number of leases released.
    ///
    /// A lease record that does not decode is logged at error level, its
    /// record key and index entry are deleted, and the pass continues
    /// with the remaining leases: a corrupt record releases nothing (it
    /// names nothing reliably) and does not count as reaped, but it
    /// cannot wedge every later pass. What it held ends only as each
    /// counter allows: a budget window's listed hold is reclaimed as a
    /// dead hold by that window's next check, now that the record is
    /// gone, while the unlisted counters — the minute's tokens, the
    /// day's reservation and the in-flight slots — end at their own TTLs.
    ///
    /// # Errors
    ///
    /// [`RedisStoreError`] when Redis fails. The pass stops at the first
    /// failure; the one-script release either applied fully or not at
    /// all, so a failed lease keeps its record for a later pass.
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
            let record: LeaseRecord = match serde_json::from_str(&raw) {
                Ok(record) => record,
                Err(error) => {
                    tracing::error!(
                        lease = %id,
                        %error,
                        "corrupt admission lease record; deleting it and its index entry \
                         so later reaper passes are not wedged by it"
                    );
                    let _: i64 = conn.del(&record_key).await?;
                    let _: usize = conn.zrem(&index_key, &id).await?;
                    continue;
                }
            };
            // Claim and release in the one settlement script, exactly
            // like settlement: a concurrent settle or a second reaper
            // that loses this race releases nothing.
            let claimed = self
                .run_settle_script(&mut conn, &id, &raw, &record, None)
                .await?;
            if !claimed {
                continue;
            }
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

    /// Gives a hold of `reserved` back to `counter`, once, by the
    /// atomic release script: the lease's entry is removed and — only
    /// when that removal claimed it — the counter is decremented
    /// clamped at zero, in one step. A settlement and a check that
    /// found the lease's record gone may race over one hold, and
    /// neither may release it twice.
    async fn release_hold(
        &self,
        conn: &mut ConnectionManager,
        listed: &str,
        counter: &str,
        lease: &str,
        reserved: u64,
    ) -> Result<(), RedisStoreError> {
        let _: i64 = redis::cmd("EVAL")
            .arg(RELEASE_HOLD)
            .arg(2)
            .arg(counter)
            .arg(listed)
            .arg(reserved_i64(reserved))
            .arg(lease)
            .query_async(conn)
            .await?;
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

    /// Releases the slots `record` names, best effort: each release is
    /// the clamped decrement (a slot key that already expired stays
    /// gone, never negative) and a failure is logged and continued
    /// past — the slot keys carry the in-flight TTL, which ends what a
    /// failed release leaves. Used for a rekey's old slots once the
    /// record already names the new member; settlement releases slots
    /// inside its one script instead.
    async fn release_slots(&self, conn: &mut ConnectionManager, record: &LeaseRecord) {
        if record.holds_member_slot {
            let key = self.member_slot_key(&record.member);
            if let Err(error) = decr_clamped(conn, &key, 1).await {
                tracing::warn!(
                    %error,
                    key,
                    "releasing an in-flight member slot failed; it expires within the hour"
                );
            }
        }
        if record.holds_model_slot {
            let key = self.model_slot_key(&record.member, &record.model);
            if let Err(error) = decr_clamped(conn, &key, 1).await {
                tracing::warn!(
                    %error,
                    key,
                    "releasing an in-flight model slot failed; it expires within the hour"
                );
            }
        }
    }

    /// Acquires the new member/model in-flight slots for a rekey, each
    /// with the in-flight TTL an admission sets on the same keys.
    /// Returns the undo steps for the slots taken, for the caller to
    /// drain if a later rekey step fails; on saturation or a Redis
    /// error the slots taken so far are drained here before the error
    /// returns, so a refusal leaves nothing behind.
    async fn acquire_rekey_slots(
        &self,
        conn: &mut ConnectionManager,
        member: &str,
        model: &str,
        member_cap: Option<u32>,
        model_cap: Option<u32>,
    ) -> Result<Vec<UndoStep>, EngineError> {
        let mut steps: Vec<UndoStep> = Vec::new();
        if let Some(cap) = member_cap {
            let key = self.member_slot_key(member);
            match incr_and_expire(conn, &key, 1, INFLIGHT_TTL.as_secs() as i64).await {
                Ok(count) => {
                    steps.push(UndoStep::DecrClamped { key, amount: 1 });
                    if count > i64::from(cap) {
                        self.drain_undo(conn, &steps).await;
                        return Err(EngineError::Overloaded {
                            message: format!(
                                "provider \"{member}\" is at its in-flight cap of {cap}"
                            ),
                            retry_after: Some(Duration::from_secs(1)),
                        });
                    }
                }
                Err(error) => {
                    self.drain_undo(conn, &steps).await;
                    return Err(error);
                }
            }
        }
        if let Some(cap) = model_cap {
            let key = self.model_slot_key(member, model);
            match incr_and_expire(conn, &key, 1, INFLIGHT_TTL.as_secs() as i64).await {
                Ok(count) => {
                    steps.push(UndoStep::DecrClamped { key, amount: 1 });
                    if count > i64::from(cap) {
                        self.drain_undo(conn, &steps).await;
                        return Err(EngineError::Overloaded {
                            message: format!(
                                "model \"{model}\" on \"{member}\" is at its in-flight cap of {cap}"
                            ),
                            retry_after: Some(Duration::from_secs(1)),
                        });
                    }
                }
                Err(error) => {
                    self.drain_undo(conn, &steps).await;
                    return Err(error);
                }
            }
        }
        Ok(steps)
    }

    /// Moves a rekey's day reservation by `new - record.reserved_usd` on
    /// the lease's own day key, so settle and the reaper release exactly
    /// what the lease now holds, and logs the inverse move in `undo`
    /// for a rekey that fails afterwards — for the delta actually
    /// applied, so a shrink that clamps at zero is undone by exactly
    /// what it removed. The move is the clamped
    /// increment script: a day key that has already expired moves
    /// nothing and logs nothing. This is the move alone: whether the
    /// budget allows it is [`Self::reprice_day_reservation`]'s check.
    async fn move_day_reservation(
        &self,
        conn: &mut ConnectionManager,
        record: &LeaseRecord,
        new: MicroUsd,
        undo: &mut Vec<UndoStep>,
    ) -> Result<(), EngineError> {
        let delta = new - record.reserved_usd;
        if delta == 0 {
            return Ok(());
        }
        let key = self.reserved_key(&record.caller, &record.day);
        let (moved, applied) =
            incr_clamped_expire(conn, &key, delta, DAY_TTL.as_secs() as i64).await?;
        if moved >= 0 {
            undo.push(if delta > 0 {
                UndoStep::DecrClamped {
                    key,
                    amount: applied,
                }
            } else {
                UndoStep::Incr {
                    key,
                    amount: -applied,
                    ttl_secs: DAY_TTL.as_secs() as i64,
                }
            });
        }
        Ok(())
    }

    /// Re-prices a rekey's day reservation from what the lease holds to
    /// `new`, reserve-first like [`Self::admit_budget`] (fix 05-7): a
    /// growth under a budget goes on today's reservation before it is
    /// checked, so the `INCRBY` reply is that reservation as this rekey
    /// leaves it — two rekeys (or a rekey and an admission) of one caller
    /// running at the same time cannot both grow into room the budget has
    /// for one. The growth is logged in `undo` the moment it lands, so
    /// a refusal or a Redis failure rolls it back through the caller's
    /// drain; the lease keeps the reservation it had.
    ///
    /// The budget guards today's counters. A lease made today is inside
    /// today's reservation, so only its growth is added and that one
    /// increment is the move. A lease made on an earlier day keeps its
    /// reservation on that day's counter — the one settlement releases it
    /// from — so its new estimate is parked on today's counter for the
    /// check alone, taken back off (and its undo step dropped), and the
    /// move is made on its own day's counter.
    ///
    /// # Errors
    ///
    /// [`EngineError::BudgetExhausted`] when the day's spend plus its
    /// reservation after the growth exceeds `budget_usd_per_day`;
    /// [`EngineError::Internal`] when Redis fails. Either way the
    /// caller drains `undo`, leaving every counter as it was.
    async fn reprice_day_reservation(
        &self,
        conn: &mut ConnectionManager,
        record: &LeaseRecord,
        new: MicroUsd,
        budget_usd_per_day: Option<MicroUsd>,
        undo: &mut Vec<UndoStep>,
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
            let after = incr_and_expire(conn, &resv, grow, DAY_TTL.as_secs() as i64).await?;
            undo.push(UndoStep::DecrClamped {
                key: resv.clone(),
                amount: grow,
            });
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
                // lease with its old reservation and nothing on today's;
                // the growth's undo step goes with it, the park already
                // undone by the clamped decrement itself.
                let _: i64 = decr_clamped(conn, &resv, grow).await?;
                pop_day_park_step(undo, &resv, grow);
                return self.move_day_reservation(conn, record, new, undo).await;
            }
            // The increment above is the move: the lease's own day is
            // today, and its undo step stays logged for the caller.
            return Ok(());
        }
        self.move_day_reservation(conn, record, new, undo).await
    }

    /// The per-caller checks of one admission, in order: rpm, rpd, tpm, the
    /// daily budget, then each budget window in configured order. Each
    /// committed increment is recorded in `undo` the moment it lands,
    /// so whichever check fails — a refusal or a Redis error — the
    /// caller drains the log and no failed admission leaves a counter
    /// behind.
    async fn admit_windows(
        &self,
        conn: &mut ConnectionManager,
        demand: &ReservationDemand<'_>,
        lease: &str,
        undo: &mut Vec<UndoStep>,
    ) -> Result<(), EngineError> {
        if !demand.tracks_caller() {
            return Ok(());
        }
        self.admit_rate_windows(conn, demand, undo).await?;
        self.admit_budget(conn, demand, undo).await?;
        self.admit_budget_windows(conn, demand, lease, undo).await
    }

    /// rpm, rpd and tpm. Each increment is logged in `undo` before its
    /// check, so both a refusal here and a Redis error on a later check
    /// roll it back through the one drain in `admit`.
    async fn admit_rate_windows(
        &self,
        conn: &mut ConnectionManager,
        demand: &ReservationDemand<'_>,
        undo: &mut Vec<UndoStep>,
    ) -> Result<(), EngineError> {
        let minute = unix_minute(demand.now);
        let day = day_stamp(demand.now);
        // rpm: one request count per calendar minute.
        if let Some(rpm) = demand.rpm {
            let key = format!("{}:ad:rq:m:{}:{minute}", self.store.prefix, demand.caller);
            let count = incr_and_expire(conn, &key, 1, MINUTE_TTL.as_secs() as i64).await?;
            undo.push(UndoStep::DecrClamped { key, amount: 1 });
            if count > i64::from(rpm) {
                return Err(rate_limited(
                    format!("rpm limit {rpm} reached for this key"),
                    until_next_minute(demand.now),
                ));
            }
        }
        // rpd: one request count per UTC day.
        if let Some(rpd) = demand.rpd {
            let key = format!("{}:ad:rq:d:{}:{day}", self.store.prefix, demand.caller);
            let count = incr_and_expire(conn, &key, 1, DAY_TTL.as_secs() as i64).await?;
            undo.push(UndoStep::DecrClamped { key, amount: 1 });
            if count > i64::try_from(rpd).unwrap_or(i64::MAX) {
                return Err(rate_limited(
                    format!("rpd limit {rpd} reached for this key"),
                    until_next_day(demand.now),
                ));
            }
        }
        // tpm: token demand (reserved now, replaced by usage at settle).
        if let Some(tpm) = demand.tpm {
            let key = self.token_key(demand.caller, minute);
            let amount = reserved_i64(demand.reserved_tokens);
            let tokens = incr_and_expire(conn, &key, amount, MINUTE_TTL.as_secs() as i64).await?;
            if demand.reserved_tokens > 0 {
                undo.push(UndoStep::DecrClamped { key, amount });
            }
            if tokens > 0 && u64::try_from(tokens).unwrap_or(0) > tpm {
                return Err(rate_limited(
                    format!("tpm limit {tpm} would be exceeded for this key"),
                    until_next_minute(demand.now),
                ));
            }
        }
        Ok(())
    }

    /// The daily-budget check: reserve the estimate, then refuse when
    /// `spent + reserved + estimate` would exceed the day's budget. The
    /// reservation is logged in `undo` before the spent read, so a
    /// failed read and a refusal roll back identically.
    async fn admit_budget(
        &self,
        conn: &mut ConnectionManager,
        demand: &ReservationDemand<'_>,
        undo: &mut Vec<UndoStep>,
    ) -> Result<(), EngineError> {
        let day = day_stamp(demand.now);
        if let (Some(budget), Some(estimate)) = (demand.budget_usd_per_day, demand.estimate_usd) {
            let resv = self.reserved_key(demand.caller, &day);
            let reserved = incr_and_expire(conn, &resv, estimate, DAY_TTL.as_secs() as i64).await?;
            undo.push(UndoStep::DecrClamped {
                key: resv,
                amount: estimate,
            });
            let spent: Option<i64> = conn
                .get(self.spent_key(demand.caller, &day))
                .await
                .map_err(|error| store_error(&error))?;
            let spent = spent.unwrap_or(0);
            if spent.saturating_add(reserved) > budget {
                return Err(EngineError::BudgetExhausted {
                    message: format!(
                        "daily budget of {} USD would be exceeded for this key (spent {}, \
                         reserved in flight {}, this request {})",
                        llm_proxy_engine::from_micro_usd(budget).normalize(),
                        llm_proxy_engine::from_micro_usd(spent).normalize(),
                        llm_proxy_engine::from_micro_usd((reserved - estimate).max(0)).normalize(),
                        llm_proxy_engine::from_micro_usd(estimate).normalize(),
                    ),
                    retry_after: Some(until_next_day(demand.now)),
                });
            }
        }
        Ok(())
    }

    /// One budget window's check and hold in a single server-side
    /// script: the caller first reads the holds listed in the window
    /// (one HGETALL) so every candidate lease key can be declared to
    /// the script — no key is ever built inside Lua, and on a cluster
    /// every declared key shares the prefix's hash-tag slot. Inside
    /// the one script, dead candidates are reaped (only when the
    /// script's HDEL claims their listing), the bucket is checked (a
    /// cost window against spent plus reserved), and only an admitted
    /// request increments the counter and is listed under its lease.
    /// A refusal takes nothing and lists nothing, so it needs no
    /// rollback. Returns whether the request was admitted, the counter
    /// as the script left it (before this request on a refusal, after
    /// it on an admission) and the spent counter a cost window read
    /// (zero for tokens).
    async fn admit_budget_window(
        &self,
        conn: &mut ConnectionManager,
        caller: &str,
        lease: &str,
        window: &WindowDemand,
        bucket: WindowBucket,
    ) -> Result<(bool, i64, i64), EngineError> {
        let counter = self.window_key(
            caller,
            &window.window.to_string(),
            &window.scope,
            bucket.start,
            held_in(window.metric),
        );
        let spent = self.window_key(
            caller,
            &window.window.to_string(),
            &window.scope,
            bucket.start,
            "spent",
        );
        let listed: HashMap<String, String> = conn
            .hgetall(holds_key(&counter))
            .await
            .map_err(|error| store_error(&error))?;
        let candidates: Vec<String> = listed.into_keys().collect();
        let mut command = redis::cmd("EVAL");
        command.arg(ADMIT_BUDGET_WINDOW);
        command.arg(3usize.saturating_add(candidates.len()));
        command.arg(&counter).arg(holds_key(&counter)).arg(&spent);
        for field in &candidates {
            command.arg(format!("{}:lease:{field}", self.store.prefix));
        }
        command
            .arg(reserved_i64(window.reserved))
            .arg(i64::try_from(window.max).unwrap_or(i64::MAX))
            .arg(window_ttl(bucket).max(1))
            .arg(holds_ttl(bucket).max(1))
            .arg(lease)
            .arg(i64::from(window.metric == WindowMetric::Cost))
            .arg(candidates.len());
        for field in &candidates {
            command.arg(field);
        }
        let reply: Vec<i64> = command
            .query_async(conn)
            .await
            .map_err(|error| store_error(&error))?;
        // A reply that is not the script's three integers cannot be
        // trusted to have checked anything.
        if reply.len() != 3 {
            return Err(EngineError::Internal(format!(
                "admission store: budget window script answered {reply:?}"
            )));
        }
        let admitted = reply.first().copied().unwrap_or(0) != 0;
        let current = reply.get(1).copied().unwrap_or(0);
        let spent = reply.get(2).copied().unwrap_or(0);
        Ok((admitted, current, spent))
    }

    /// Each budget window, in configured order: reserve what the
    /// request takes and refuse when the bucket cannot hold it. A
    /// requests window is one atomic increment-with-expiry; a tokens
    /// or cost window is the single admit_budget_window script. Every
    /// committed move is logged in `undo` before its check, so a
    /// refusal — here or in a later check — rolls back through the one
    /// drain in `admit`; a refused tokens or cost script took and
    /// listed nothing, so it logs nothing.
    async fn admit_budget_windows(
        &self,
        conn: &mut ConnectionManager,
        demand: &ReservationDemand<'_>,
        lease: &str,
        undo: &mut Vec<UndoStep>,
    ) -> Result<(), EngineError> {
        let caller = demand.caller;
        let now = demand.now.unix_timestamp();
        for window in demand.windows {
            let bucket = window.bucket_at(now)?;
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
            let over = |used: u64| window.exhausted(bucket, now, WindowLoad { used, reserved: 0 });
            match window.metric {
                WindowMetric::Requests => {
                    let key = counter("rq");
                    let count = incr_and_expire(conn, &key, 1, window_ttl(bucket)).await?;
                    undo.push(UndoStep::DecrClamped { key, amount: 1 });
                    if count > max {
                        return Err(over(u64::try_from((count - 1).max(0)).unwrap_or(0)));
                    }
                }
                WindowMetric::Tokens => {
                    let (admitted, current, _spent) = self
                        .admit_budget_window(conn, caller, lease, window, bucket)
                        .await?;
                    if !admitted {
                        return Err(over(u64::try_from(current.max(0)).unwrap_or(0)));
                    }
                    if window.reserved > 0 {
                        let key = counter(held_in(window.metric));
                        undo.push(UndoStep::ReleaseHold {
                            holds: holds_key(&key),
                            counter: key,
                            lease: lease.to_owned(),
                            reserved: window.reserved,
                        });
                    }
                }
                WindowMetric::Cost => {
                    let (admitted, current, spent) = self
                        .admit_budget_window(conn, caller, lease, window, bucket)
                        .await?;
                    if !admitted {
                        return Err(window.exhausted(
                            bucket,
                            now,
                            WindowLoad::money(spent, current),
                        ));
                    }
                    if window.reserved > 0 {
                        let key = counter(held_in(window.metric));
                        undo.push(UndoStep::ReleaseHold {
                            holds: holds_key(&key),
                            counter: key,
                            lease: lease.to_owned(),
                            reserved: window.reserved,
                        });
                    }
                }
            }
        }
        Ok(())
    }

    /// The concurrency-cap checks of one admission; each slot taken is
    /// logged in `undo` before its check, so a saturation here or any
    /// failure rolls the windows and slots back through the one drain
    /// in `admit`.
    async fn admit_caps(
        &self,
        conn: &mut ConnectionManager,
        demand: &ReservationDemand<'_>,
        undo: &mut Vec<UndoStep>,
    ) -> Result<(), EngineError> {
        if let Some(cap) = demand.member_cap {
            let key = self.member_slot_key(demand.member);
            let count = incr_and_expire(conn, &key, 1, INFLIGHT_TTL.as_secs() as i64).await?;
            undo.push(UndoStep::DecrClamped { key, amount: 1 });
            if count > i64::from(cap) {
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
            let count = incr_and_expire(conn, &key, 1, INFLIGHT_TTL.as_secs() as i64).await?;
            undo.push(UndoStep::DecrClamped { key, amount: 1 });
            if count > i64::from(cap) {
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

    /// Drains an undo log in reverse (last moved, first undone): every
    /// step is attempted, each failure logged and continued past, so
    /// one dead connection cannot strand the steps behind it — the
    /// connection manager reconnects for the next step. A hold's step
    /// is the atomic release script, so its listing comes off only
    /// with its decrement.
    async fn drain_undo(&self, conn: &mut ConnectionManager, undo: &[UndoStep]) {
        for step in undo.iter().rev() {
            let result: Result<(), EngineError> = match step {
                UndoStep::DecrClamped { key, amount } => {
                    decr_clamped(conn, key, *amount).await.map(|_| ())
                }
                UndoStep::Incr {
                    key,
                    amount,
                    ttl_secs,
                } => incr_and_expire(conn, key, *amount, *ttl_secs)
                    .await
                    .map(|_| ()),
                UndoStep::ReleaseHold {
                    counter,
                    holds,
                    lease,
                    reserved,
                } => self
                    .release_hold(conn, holds, counter, lease, *reserved)
                    .await
                    .map_err(|error| EngineError::Internal(error.to_string())),
            };
            if let Err(error) = result {
                tracing::warn!(
                    %error,
                    "admission rollback step failed; the counter it undoes stays until it expires"
                );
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
        if let Err(error) = conn
            .set::<&String, String, ()>(&record_key, serialized(&record)?)
            .await
        {
            self.take_back_lease(&mut conn, &record_key, lease.as_str())
                .await;
            return Err(store_error(&error));
        }
        // Every counter move lands in the undo log first, so a refusal
        // and a Redis failure alike drain the one log below: nothing a
        // failed admission moved is left standing.
        let mut undo: Vec<UndoStep> = Vec::new();
        let checks = async {
            self.admit_windows(&mut conn, demand, lease.as_str(), &mut undo)
                .await?;
            self.admit_caps(&mut conn, demand, &mut undo).await
        }
        .await;
        if let Err(error) = checks {
            self.drain_undo(&mut conn, &undo).await;
            // Gone now, whatever a failed rollback left listed is released
            // at the next check instead of by the reaper at the deadline.
            self.take_back_lease(&mut conn, &record_key, lease.as_str())
                .await;
            return Err(error);
        }
        record.complete(demand);
        let payload = match serialized(&record) {
            Ok(payload) => payload,
            Err(error) => {
                self.drain_undo(&mut conn, &undo).await;
                self.take_back_lease(&mut conn, &record_key, lease.as_str())
                    .await;
                return Err(error);
            }
        };
        if let Err(failure) = conn.set::<&String, String, ()>(&record_key, payload).await {
            // Nothing else holds these counters, so they go back here; what
            // a failed rollback leaves stays until it expires.
            let error = store_error(&failure);
            tracing::warn!(
                %error,
                lease = lease.as_str(),
                "a lease record could not be completed; its reservation is taken back"
            );
            self.drain_undo(&mut conn, &undo).await;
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
                            "admission settlement write failed; the one-script settlement \
                             applied fully or not at all, and the reaper releases the \
                             reservation past its deadline if it did not apply"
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
        let old_record = record.clone();

        // Acquire the new slots first; on saturation nothing has moved
        // (acquire drains its own steps on failure), and the steps it
        // returns join this rekey's undo log for every later failure.
        let mut undo = self
            .acquire_rekey_slots(&mut conn, member, model, member_cap, model_cap)
            .await?;

        // Re-price the day reservation (fix 05-7). When the re-pricing
        // refuses or fails, the slots acquired above and the re-pricing
        // move itself are undone through the log, and the lease keeps
        // its old member and reservation. The lease's reservation counts
        // against the day it was made on — the day settlement releases
        // it from.
        if let Some(new) = new_estimate_usd {
            if let Err(error) = self
                .reprice_day_reservation(&mut conn, &record, new, budget_usd_per_day, &mut undo)
                .await
            {
                self.drain_undo(&mut conn, &undo).await;
                return Err(error);
            }
            record.reserved_usd = new;
        }

        // Record the move by compare-and-set: the write lands only
        // while the lease still holds the record read above, keeping
        // the lease's TTL (there is none — the deadline lives in the
        // index and is unchanged by a rekey, so a moving lease keeps
        // its crash bound). A settle or reap that claimed the lease in
        // between answers 0: the new slots and the re-pricing are
        // undone and nothing is resurrected.
        record.member = member.to_owned();
        record.model = model.to_owned();
        record.holds_member_slot = member_cap.is_some();
        record.holds_model_slot = model_cap.is_some();
        let payload = match serde_json::to_string(&record) {
            Ok(payload) => payload,
            Err(error) => {
                self.drain_undo(&mut conn, &undo).await;
                return Err(EngineError::Internal(format!(
                    "serializing admission lease: {error}"
                )));
            }
        };
        let claimed: i64 = match redis::cmd("EVAL")
            .arg(CAS_LEASE)
            .arg(1)
            .arg(&record_key)
            .arg(&raw)
            .arg(&payload)
            .query_async(&mut conn)
            .await
        {
            Ok(claimed) => claimed,
            Err(error) => {
                self.drain_undo(&mut conn, &undo).await;
                return Err(store_error(&error));
            }
        };
        if claimed == 0 {
            self.drain_undo(&mut conn, &undo).await;
            return Err(EngineError::Internal(format!(
                "admission lease {} changed while it was rekeyed; the rekey was aborted",
                lease.as_str()
            )));
        }

        // The record now names the new member and its slots, which are
        // held; the old slots go back best effort (their keys carry
        // the in-flight TTL), so a failed release cannot strand the
        // rekey half-moved — record, index and slots agree from here.
        self.release_slots(&mut conn, &old_record).await;
        Ok(())
    }
    /// Re-prices every budget-window hold the lease still carries
    /// (failover) in the one [`REKEY_WINDOWS`] script: the script
    /// claims the record by byte equality, type-checks every counter
    /// and listing key before touching anything, validates every
    /// growth against its cap, and only then moves the changed holds
    /// and stores the record with the new amounts. A lost claim to a
    /// gone lease is Ok (the lease is unknown); a claim lost to a
    /// changed record is an error, like `rekey`'s. A growth past a cap
    /// refuses through the matched demand's `exhausted` error, the
    /// same shape `admit` returns.
    async fn rekey_windows(
        &self,
        lease: &LeaseId,
        repriced: &[WindowDemand],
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
                "admission rekey_windows for an unknown lease; ignoring"
            );
            return Ok(());
        };
        let mut record: LeaseRecord = serde_json::from_str(&raw).map_err(|error| {
            EngineError::Internal(format!("deserializing admission lease: {error}"))
        })?;
        let (keys, plans, args) = self.build_window_reprice(lease, &raw, &mut record, repriced)?;

        let mut command = redis::cmd("EVAL");
        command.arg(REKEY_WINDOWS).arg(keys.len());
        for key in &keys {
            command.arg(key);
        }
        for arg in &args {
            command.arg(arg);
        }
        let reply: Vec<i64> = command
            .query_async(&mut conn)
            .await
            .map_err(|error| store_error(&error))?;
        self.finish_window_reprice(&mut conn, lease, &keys, &plans, &reply)
            .await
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
/// has passed (its replica died before settling). The settlement
/// script's claim inside [`RedisAdmissionBackend::reap_expired`] makes the release happen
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

#[cfg(test)]
mod tests {
    use super::has_hash_tag;

    /// The cluster gate admits exactly the prefixes whose keys share
    /// one slot: a hash tag with non-empty content between braces.
    #[test]
    fn only_a_non_empty_hash_tag_shares_a_slot() {
        assert!(has_hash_tag("{llm-proxy}"));
        assert!(has_hash_tag("{llm-proxy}-replica"));
        assert!(has_hash_tag("pre-{tag}-post"));
        assert!(!has_hash_tag("llm-proxy"));
        assert!(!has_hash_tag("{}"), "an empty tag hashes the whole key");
        assert!(!has_hash_tag("{unterminated"));
        assert!(!has_hash_tag(""));
    }
}
