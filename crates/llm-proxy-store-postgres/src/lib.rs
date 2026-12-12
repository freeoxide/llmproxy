//! Replica-shared proxy state in Postgres (plan 09 step 1, audit conflict
//! 13): the admission counters, upstream cooldowns, sticky-session pins and
//! usage events of every instance that points at the same database, so two
//! replicas enforce one budget between them.
//!
//! Everything here implements an engine trait —
//! [`AdmissionBackend`](llm_proxy_engine::AdmissionBackend) through
//! [`PostgresAdmissionBackend`], [`Cooldowns`](llm_proxy_engine::Cooldowns)
//! through [`PostgresCooldowns`], [`Affinity`](llm_proxy_engine::Affinity)
//! through [`PostgresAffinity`], and
//! [`EventBus`](llm_proxy_storage::EventBus) through
//! [`PostgresEventBus`] — so the rules (allowlists, estimates, statuses)
//! stay in the engine and no second admission policy exists. Use
//! [`replica_admission`] to build the engine-side
//! [`PolicyAdmission`](llm_proxy_engine::PolicyAdmission) over this store.
//!
//! # Atomicity model
//!
//! One admission is one transaction: the window counters, the in-flight
//! slots and the lease row are committed together or not at all, so a
//! refusal leaves no counter behind and two replicas can never both admit
//! against capacity that fits only one. Money moves as integer micro-USD
//! columns, never a float, matching the engine's money rule.
//!
//! # Integration tests
//!
//! The integration tests in `tests/` need a live Postgres and are
//! `#[ignore]`d: set `LLM_PROXY_TEST_POSTGRES` to a connection string
//! (for example `postgres://localhost/llm_proxy_test`) to run them; a
//! run without the variable fails naming it. Run them one at a time
//! (`-- --ignored --test-threads=1`): they share the database, and a
//! purge in one test deletes rows another test dated in the past. CI
//! runs the suite against a Postgres 16 service container on every push
//! (the `live-stores` job in `.github/workflows/ci.yml`).

#![deny(missing_docs)]

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use llm_proxy_core::WindowMetric;
use llm_proxy_engine::{
    AdmissionBackend, EngineError, KeyPolicy, LeaseId, LimitWindow, MicroUsd, PolicyAdmission,
    ReservationDemand, Settlement, WindowBucket, WindowDemand, WindowLoad,
};
use time::OffsetDateTime;
use uuid::Uuid;

mod affinity;
mod cooldowns;
mod event_bus;
mod schema;

pub use affinity::PostgresAffinity;
pub use cooldowns::PostgresCooldowns;
pub use event_bus::PostgresEventBus;
pub use schema::SCHEMA_SQL;

/// Errors from the Postgres replica store.
#[derive(Debug, thiserror::Error)]
pub enum PostgresStoreError {
    /// The configured connection string is not valid.
    #[error("invalid Postgres config: {0}")]
    InvalidConfig(String),
    /// Connecting failed.
    #[error("connecting to Postgres: {0}")]
    Connect(#[source] tokio_postgres::Error),
    /// Creating the schema failed.
    #[error("creating the replica schema: {0}")]
    Schema(#[source] tokio_postgres::Error),
    /// A query failed.
    #[error("Postgres query failed: {0}")]
    Query(#[from] tokio_postgres::Error),
    /// The connection pool could not provide a connection.
    #[error("Postgres connection pool: {0}")]
    Pool(String),
}

/// A connection pool to the replica Postgres (deadpool-managed: guards
/// are checked out per operation and recycled on drop, so a transaction
/// always owns its connection exclusively).
#[derive(Clone)]
pub struct PostgresStore {
    pool: deadpool_postgres::Pool,
}

/// The default number of connections each process keeps to the replica.
const DEFAULT_POOL_SIZE: usize = 8;

impl std::fmt::Debug for PostgresStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresStore").finish_non_exhaustive()
    }
}

impl PostgresStore {
    /// Connect using a Postgres connection string (for example
    /// `postgres://user:pass@host:5432/db`) and create the schema if it
    /// does not exist. Call once at startup.
    ///
    /// # Errors
    ///
    /// [`PostgresStoreError`] on an invalid config, a failed connection,
    /// or a failed schema creation.
    pub async fn connect(config: &str) -> Result<Self, PostgresStoreError> {
        Self::connect_with_pool_size(config, DEFAULT_POOL_SIZE).await
    }

    /// Same, with an explicit pool size (tests use one).
    ///
    /// # Errors
    ///
    /// [`PostgresStoreError`] on a failed connection or schema creation.
    pub async fn connect_with_pool_size(
        config: &str,
        pool_size: usize,
    ) -> Result<Self, PostgresStoreError> {
        let pg_config: tokio_postgres::Config = config
            .parse()
            .map_err(|error| PostgresStoreError::InvalidConfig(format!("{config}: {error}")))?;
        let manager = deadpool_postgres::Manager::new(pg_config, tokio_postgres::NoTls);
        let pool = deadpool_postgres::Pool::builder(manager)
            .max_size(pool_size.max(1))
            .build()
            .map_err(|error| PostgresStoreError::InvalidConfig(error.to_string()))?;
        let store = Self { pool };
        store.ensure_schema().await?;
        Ok(store)
    }

    /// Checks one connection out of the pool, waiting while every
    /// connection is in use.
    ///
    /// # Errors
    ///
    /// [`PostgresStoreError::Pool`] when the pool cannot provide a
    /// connection.
    pub(crate) async fn connection(&self) -> Result<deadpool_postgres::Client, PostgresStoreError> {
        self.pool
            .get()
            .await
            .map_err(|error| PostgresStoreError::Pool(error.to_string()))
    }

    /// Creates the replica tables and indexes if they do not exist.
    ///
    /// The DDL runs only while a relation it declares is missing, as checked
    /// under the lock: `CREATE INDEX IF NOT EXISTS` locks its table in
    /// `SHARE` mode even when the index is there, waiting for every write in
    /// flight and blocking the next ones, and the batch takes those locks
    /// minutes, days, leases — the reverse of the settlement write (leases,
    /// minutes, days). Overlapping, the two deadlock and Postgres aborts one
    /// of them; a settlement it aborts drops that refund until the purge.
    /// Against an initialised database this takes no table lock, so a
    /// replica starting beside running ones disturbs none of their
    /// admissions.
    ///
    /// Schema creation is serialized across every process sharing the
    /// database with a transaction-scoped advisory lock: Postgres's
    /// `CREATE TABLE IF NOT EXISTS` checks the catalog and inserts
    /// non-atomically across transactions, so two replicas creating the
    /// schema at the same time collide in `pg_type` (SQLSTATE 23505)
    /// even though each statement alone is idempotent. The lock is
    /// transaction-scoped, so it releases at commit even if a creator
    /// dies mid-DDL. Found by running the store against a real Postgres;
    /// `tests/replica_state.rs` reproduces it by connecting several
    /// stores concurrently.
    ///
    /// # Errors
    ///
    /// [`PostgresStoreError::Schema`] when the check or the DDL fails.
    pub async fn ensure_schema(&self) -> Result<(), PostgresStoreError> {
        let mut client = self.connection().await?;
        let tx = client
            .transaction()
            .await
            .map_err(PostgresStoreError::Schema)?;
        tx.execute("SELECT pg_advisory_xact_lock($1)", &[&SCHEMA_LOCK_KEY])
            .await
            .map_err(PostgresStoreError::Schema)?;
        if !schema_is_complete(&tx)
            .await
            .map_err(PostgresStoreError::Schema)?
        {
            tx.batch_execute(SCHEMA_SQL)
                .await
                .map_err(PostgresStoreError::Schema)?;
        }
        tx.commit().await.map_err(PostgresStoreError::Schema)?;
        Ok(())
    }

    /// Number of usage events whose JSON payload matches
    /// `payload->>'field' = value` — the feed check for drain jobs and
    /// tests.
    ///
    /// # Errors
    ///
    /// [`PostgresStoreError::Query`] when the count fails.
    pub async fn count_usage_events_where(
        &self,
        field: &str,
        value: &str,
    ) -> Result<u64, PostgresStoreError> {
        let client = self.connection().await?;
        let row = client
            .query_one(
                "SELECT COUNT(*) FROM usage_events WHERE payload->>$1 = $2",
                &[&field, &value],
            )
            .await?;
        let count: i64 = row.get(0);
        Ok(u64::try_from(count.max(0)).unwrap_or(0))
    }

    /// Deletes window rows that can no longer be queried: minute rows
    /// older than two minutes, day rows older than one day, budget-window
    /// rows whose bucket ended more than 48 hours ago, session pins whose
    /// member last served more than a day ago, and leases older than the
    /// lease TTL. An expired lease held in-flight slots, reserved tokens and
    /// reserved budget until its owner died; deleting it without releasing
    /// those would leak them permanently (after `cap` crashed leases a
    /// member sits at its in-flight cap forever), so the purge releases
    /// exactly what [`PostgresAdmissionBackend::settle`] would have — in one
    /// transaction, locking the lease rows so a concurrent settle of the
    /// same lease cannot double-release. Call on a timer.
    ///
    /// # Errors
    ///
    /// [`PostgresStoreError::Query`] when the release or deletes fail.
    pub async fn purge_expired(&self) -> Result<u64, PostgresStoreError> {
        let now = OffsetDateTime::now_utc();
        let minute_cut = unix_minute(now) - 2;
        let today = now.date();
        let day_cut = pg_date(today.previous_day().unwrap_or(today));
        let cut_off = |span: Duration| {
            now.checked_sub(time::Duration::seconds(
                i64::try_from(span.as_secs()).unwrap_or(i64::MAX),
            ))
            .unwrap_or(now)
        };
        let lease_cut = cut_off(LEASE_TTL);
        let pin_cut = cut_off(PIN_TTL);
        let window_cut = now
            .unix_timestamp()
            .saturating_sub(i64::try_from(WINDOW_GRACE.as_secs()).unwrap_or(i64::MAX));
        let mut client = self.connection().await?;
        let tx = client.transaction().await?;
        // In id order, so two replicas purging at once lock the same lease
        // rows the same way round.
        let expired = tx
            .query(
                "SELECT id FROM admission_leases WHERE created_at < $1 ORDER BY id FOR UPDATE",
                &[&lease_cut],
            )
            .await?;
        let ids: Vec<uuid::Uuid> = expired.iter().map(|row| row.get(0)).collect();
        if !ids.is_empty() {
            release_expired_leases(&tx, &ids).await?;
        }
        let rows = tx
            .execute("DELETE FROM admission_leases WHERE id = ANY($1)", &[&ids])
            .await?;
        tx.commit().await?;
        let total = rows;
        let rows = client
            .execute(
                "DELETE FROM admission_minutes WHERE minute < $1",
                &[&minute_cut],
            )
            .await?;
        let total = total.saturating_add(rows);
        let rows = client
            .execute("DELETE FROM admission_days WHERE day < $1", &[&day_cut])
            .await?;
        let total = total.saturating_add(rows);
        let rows = client
            .execute(
                "DELETE FROM admission_windows WHERE bucket_end < $1",
                &[&window_cut],
            )
            .await?;
        let total = total.saturating_add(rows);
        let rows = client
            .execute(
                "DELETE FROM affinity_pins WHERE last_served < $1",
                &[&pin_cut],
            )
            .await?;
        Ok(total.saturating_add(rows))
    }
}

/// Whether every relation [`SCHEMA_SQL`] declares already exists, resolved
/// on this connection's search path. With nothing declared it answers
/// `false`, so the DDL runs rather than being skipped for an empty list.
async fn schema_is_complete(
    tx: &tokio_postgres::Transaction<'_>,
) -> Result<bool, tokio_postgres::Error> {
    let names: Vec<String> = schema::relations().map(str::to_owned).collect();
    if names.is_empty() {
        return Ok(false);
    }
    let row = tx
        .query_one(schema::MISSING_RELATIONS_SQL, &[&names])
        .await?;
    let missing: i64 = row.try_get(0)?;
    Ok(missing == 0)
}

type PgDate = tokio_postgres::types::Date<time::Date>;

fn pg_date(day: time::Date) -> PgDate {
    tokio_postgres::types::Date::Value(day)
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

/// How long an unsettled lease holds its reservation before the purge
/// drops it (a crashed replica's crash bound).
const LEASE_TTL: Duration = Duration::from_secs(3600);

/// How long a budget window's counters outlive their bucket, so a late
/// settlement still lands; the purge deletes them after it.
const WINDOW_GRACE: Duration = Duration::from_secs(48 * 3600);

/// How long a session pin outlives the member's last answer; the purge
/// deletes it after that.
const PIN_TTL: Duration = Duration::from_secs(24 * 3600);

/// How a lease's window hold names what it holds, in `admission_lease_windows`.
const METRIC_TOKENS: &str = "tokens";
const METRIC_COST: &str = "cost";

/// The advisory-lock key serializing schema creation across every
/// process sharing the database (see [`PostgresStore::ensure_schema`]).
/// Arbitrary but fixed; collisions with unrelated applications are
/// improbable and only cause brief waiting.
const SCHEMA_LOCK_KEY: i64 = 910_109;

fn store_error(error: &tokio_postgres::Error) -> EngineError {
    EngineError::Internal(format!("admission store: {error}"))
}

fn postgres_store_error(error: &PostgresStoreError) -> EngineError {
    EngineError::Internal(format!("admission store: {error}"))
}

/// The Postgres-backed [`AdmissionBackend`]: windows, budgets,
/// concurrency caps and leases held in the shared database, one
/// transaction per admission.
#[derive(Debug, Clone)]
pub struct PostgresAdmissionBackend {
    store: PostgresStore,
}

impl PostgresAdmissionBackend {
    /// Over a connected store.
    #[must_use]
    pub fn new(store: PostgresStore) -> Self {
        Self { store }
    }

    /// The settlement write, as an async operation: the sync
    /// [`AdmissionBackend::settle`] spawns it; callers that need the write
    /// to have happened await this directly.
    ///
    /// # Errors
    ///
    /// [`PostgresStoreError`] when the transaction fails; the lease row is
    /// deleted before any counter moves, so a failure here leaks nothing
    /// but may leave the reservation in flight until the purge drops it.
    pub async fn settle_async(
        &self,
        lease: &LeaseId,
        settlement: &Settlement,
    ) -> Result<(), PostgresStoreError> {
        let id = parse_lease_id(lease)?;
        let mut conn = self.store.connection().await?;
        let tx = conn.transaction().await?;
        let row = tx
            .query_opt(
                "SELECT caller, member, model, minute, day, reserved_tokens, reserved_usd, \
                 holds_member_slot, holds_model_slot \
                 FROM admission_leases WHERE id = $1 FOR UPDATE",
                &[&id],
            )
            .await?;
        let Some(row) = row else {
            tracing::warn!(
                lease = lease.as_str(),
                "admission settle for an unknown or purged lease; ignoring"
            );
            tx.rollback().await?;
            return Ok(());
        };
        let caller: String = row.get(0);
        let member: String = row.get(1);
        let model: String = row.get(2);
        let minute: i64 = row.get(3);
        let lease_day: PgDate = row.get(4);
        let reserved_tokens: i64 = row.get(5);
        let reserved_usd: i64 = row.get(6);
        let holds_member_slot: bool = row.get(7);
        let holds_model_slot: bool = row.get(8);
        caller_xact_lock(&tx, &caller).await?;
        let holds = tx
            .query(
                "SELECT window_name, scope, bucket_start, metric, reserved \
                 FROM admission_lease_windows WHERE lease_id = $1",
                &[&id],
            )
            .await?;
        tx.execute("DELETE FROM admission_leases WHERE id = $1", &[&id])
            .await?;
        tx.execute(
            "DELETE FROM admission_lease_windows WHERE lease_id = $1",
            &[&id],
        )
        .await?;

        // Token window: release the estimate, charge the reported total,
        // into the minute the reservation was made in.
        if reserved_tokens > 0 || settlement.usage_tokens.is_some() {
            tx.execute(
                "INSERT INTO admission_minutes (caller, minute, requests, tokens) \
                 VALUES ($1, $2, 0, $3) \
                 ON CONFLICT (caller, minute) DO UPDATE \
                 SET tokens = GREATEST(admission_minutes.tokens - $4, 0) + $3",
                &[
                    &caller,
                    &minute,
                    &(i64::try_from(settlement.usage_tokens.unwrap_or(0)).unwrap_or(0)),
                    &reserved_tokens,
                ],
            )
            .await?;
        }

        // Money: release from the day it was reserved on; charge what the
        // provider billed to today.
        if reserved_usd != 0 {
            tx.execute(
                "UPDATE admission_days SET reserved_usd = GREATEST(reserved_usd - $1, 0) \
                 WHERE caller = $2 AND day = $3",
                &[&reserved_usd, &caller, &lease_day],
            )
            .await?;
        }
        if let Some(charged) = settlement.charged_usd {
            let today = pg_date(settlement.now.date());
            tx.execute(
                "INSERT INTO admission_days (caller, day, requests, spent_usd, reserved_usd) \
                 VALUES ($1, $2, 0, $3, 0) \
                 ON CONFLICT (caller, day) DO UPDATE \
                 SET spent_usd = admission_days.spent_usd + $3",
                &[&caller, &today, &charged],
            )
            .await?;
        }

        self.settle_window_holds(&tx, lease, &caller, holds, settlement)
            .await?;

        if holds_member_slot {
            tx.execute(
                "UPDATE admission_inflight_members \
                 SET count = GREATEST(count - 1, 0) WHERE member = $1",
                &[&member],
            )
            .await?;
        }
        if holds_model_slot {
            tx.execute(
                "UPDATE admission_inflight_models \
                 SET count = GREATEST(count - 1, 0) WHERE member = $1 AND model = $2",
                &[&member, &model],
            )
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// The rpm/rpd/tpm window checks inside one admission's transaction.
    async fn check_windows(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        demand: &ReservationDemand<'_>,
        minute: i64,
        day: &PgDate,
    ) -> Result<(), EngineError> {
        if let Some(rpm) = demand.rpm {
            let row = tx
                .query_one(
                    "INSERT INTO admission_minutes (caller, minute, requests, tokens)                      VALUES ($1, $2, 1, 0)                      ON CONFLICT (caller, minute) DO UPDATE                      SET requests = admission_minutes.requests + 1                      RETURNING requests",
                    &[&demand.caller, &minute],
                )
                .await
                .map_err(|error| store_error(&error))?;
            let requests: i64 = row.get(0);
            if requests > i64::from(rpm) {
                return Err(EngineError::RateLimited {
                    message: format!("rpm limit {rpm} reached for this key"),
                    retry_after: Some(until_next_minute(demand.now)),
                });
            }
        }
        if let Some(rpd) = demand.rpd {
            let row = tx
                .query_one(
                    "INSERT INTO admission_days                      (caller, day, requests, spent_usd, reserved_usd)                      VALUES ($1, $2, 1, 0, 0)                      ON CONFLICT (caller, day) DO UPDATE                      SET requests = admission_days.requests + 1                      RETURNING requests",
                    &[&demand.caller, day],
                )
                .await
                .map_err(|error| store_error(&error))?;
            let requests: i64 = row.get(0);
            if requests > i64::try_from(rpd).unwrap_or(i64::MAX) {
                return Err(EngineError::RateLimited {
                    message: format!("rpd limit {rpd} reached for this key"),
                    retry_after: Some(until_next_day(demand.now)),
                });
            }
        }
        if let Some(tpm) = demand.tpm {
            let reserved_tokens = i64::try_from(demand.reserved_tokens).unwrap_or(i64::MAX);
            let row = tx
                .query_one(
                    "INSERT INTO admission_minutes (caller, minute, requests, tokens)                      VALUES ($1, $2, 0, $3)                      ON CONFLICT (caller, minute) DO UPDATE                      SET tokens = admission_minutes.tokens + $3                      RETURNING tokens",
                    &[&demand.caller, &minute, &reserved_tokens],
                )
                .await
                .map_err(|error| store_error(&error))?;
            let tokens: i64 = row.get(0);
            if tokens > 0 && u64::try_from(tokens).unwrap_or(0) > tpm {
                return Err(EngineError::RateLimited {
                    message: format!("tpm limit {tpm} would be exceeded for this key"),
                    retry_after: Some(until_next_minute(demand.now)),
                });
            }
        }
        Ok(())
    }

    /// The daily-budget check inside one admission's transaction.
    async fn check_budget(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        demand: &ReservationDemand<'_>,
        day: &PgDate,
    ) -> Result<(), EngineError> {
        if let (Some(budget), Some(estimate)) = (demand.budget_usd_per_day, demand.estimate_usd) {
            let row = tx
                .query_one(
                    "INSERT INTO admission_days                      (caller, day, requests, spent_usd, reserved_usd)                      VALUES ($1, $2, 0, 0, $3)                      ON CONFLICT (caller, day) DO UPDATE                      SET reserved_usd = admission_days.reserved_usd + $3                      RETURNING spent_usd, reserved_usd",
                    &[&demand.caller, day, &estimate],
                )
                .await
                .map_err(|error| store_error(&error))?;
            let spent: i64 = row.get(0);
            let reserved: i64 = row.get(1);
            if spent.saturating_add(reserved) > budget {
                return Err(EngineError::BudgetExhausted {
                    message: format!(
                        "daily budget of {} USD would be exceeded for this key (spent {},                          reserved in flight {}, this request {})",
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

    /// Each budget window's check inside the same transaction, taking its
    /// row in `(window_name, scope, bucket_start)` order: the order
    /// `settle_async` and `release_expired_leases` take too, so two
    /// transactions never hold the row the other needs next. A refusal
    /// still names the earliest window in configured order, and leaves no
    /// counter behind in any window, because the transaction rolls back.
    async fn check_budget_windows(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        demand: &ReservationDemand<'_>,
    ) -> Result<(), EngineError> {
        let now = demand.now.unix_timestamp();
        let mut ordered = Vec::with_capacity(demand.windows.len());
        for (index, window) in demand.windows.iter().enumerate() {
            let bucket = window.bucket_at(now)?;
            ordered.push((index, window.window.to_string(), bucket, window));
        }
        ordered.sort_by(|a, b| {
            a.1.as_str()
                .cmp(b.1.as_str())
                .then_with(|| a.3.scope.as_ref().cmp(b.3.scope.as_ref()))
                .then_with(|| a.2.start.cmp(&b.2.start))
                .then_with(|| a.0.cmp(&b.0))
        });

        let mut refusal: Option<(usize, EngineError)> = None;
        for (index, name, bucket, window) in ordered {
            let amount = i64::try_from(window.reserved).unwrap_or(i64::MAX);
            let max = i64::try_from(window.max).unwrap_or(i64::MAX);
            let over = |used: u64| window.exhausted(bucket, now, WindowLoad { used, reserved: 0 });
            let take = |column: &'static str, returning: &'static str, amount: i64| {
                take_from_window(
                    tx,
                    demand.caller,
                    &name,
                    &window.scope,
                    bucket,
                    column,
                    returning,
                    amount,
                )
            };
            let error = match window.metric {
                WindowMetric::Requests => {
                    let row = take("requests", "requests", 1).await?;
                    let requests: i64 = row.get(0);
                    (requests > max)
                        .then(|| over(u64::try_from((requests - 1).max(0)).unwrap_or(0)))
                }
                WindowMetric::Tokens => {
                    let row = take("tokens", "tokens", amount).await?;
                    let tokens: i64 = row.get(0);
                    (tokens > max)
                        .then(|| over(u64::try_from((tokens - amount).max(0)).unwrap_or(0)))
                }
                WindowMetric::Cost => {
                    let row = take("reserved_usd", "spent_usd, reserved_usd", amount).await?;
                    let spent: i64 = row.get(0);
                    let reserved: i64 = row.get(1);
                    (spent.saturating_add(reserved) > max).then(|| {
                        window.exhausted(bucket, now, WindowLoad::money(spent, reserved - amount))
                    })
                }
            };
            if let Some(error) = error
                && refusal.as_ref().is_none_or(|(first, _)| index < *first)
            {
                refusal = Some((index, error));
            }
        }
        if let Some((_, error)) = refusal {
            return Err(error);
        }
        Ok(())
    }

    /// The concurrency-cap checks inside one admission's transaction.
    async fn check_caps(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        demand: &ReservationDemand<'_>,
    ) -> Result<(), EngineError> {
        if let Some(cap) = demand.member_cap {
            let row = tx
                .query_one(
                    "INSERT INTO admission_inflight_members (member, count) VALUES ($1, 1)                      ON CONFLICT (member) DO UPDATE                      SET count = admission_inflight_members.count + 1                      RETURNING count",
                    &[&demand.member],
                )
                .await
                .map_err(|error| store_error(&error))?;
            let count: i64 = row.get(0);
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
            let row = tx
                .query_one(
                    "INSERT INTO admission_inflight_models (member, model, count)                      VALUES ($1, $2, 1)                      ON CONFLICT (member, model) DO UPDATE                      SET count = admission_inflight_models.count + 1                      RETURNING count",
                    &[&demand.member, &demand.model],
                )
                .await
                .map_err(|error| store_error(&error))?;
            let count: i64 = row.get(0);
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

    /// Acquires (and checks) the member's in-flight slot inside `tx`.
    async fn acquire_member_slot(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        member: &str,
        cap: Option<u32>,
    ) -> Result<(), EngineError> {
        if let Some(cap) = cap {
            let row = tx
                .query_one(
                    "INSERT INTO admission_inflight_members (member, count) VALUES ($1, 1) \
                     ON CONFLICT (member) DO UPDATE \
                     SET count = admission_inflight_members.count + 1 \
                     RETURNING count",
                    &[&member],
                )
                .await
                .map_err(|error| store_error(&error))?;
            let count: i64 = row.get(0);
            if count > i64::from(cap) {
                return Err(EngineError::Overloaded {
                    message: format!("provider \"{member}\" is at its in-flight cap of {cap}"),
                    retry_after: Some(Duration::from_secs(1)),
                });
            }
        }
        Ok(())
    }

    /// Acquires (and checks) the member-model's in-flight slot inside `tx`.
    async fn acquire_model_slot(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        member: &str,
        model: &str,
        cap: Option<u32>,
    ) -> Result<(), EngineError> {
        if let Some(cap) = cap {
            let row = tx
                .query_one(
                    "INSERT INTO admission_inflight_models (member, model, count) \
                     VALUES ($1, $2, 1) \
                     ON CONFLICT (member, model) DO UPDATE \
                     SET count = admission_inflight_models.count + 1 \
                     RETURNING count",
                    &[&member, &model],
                )
                .await
                .map_err(|error| store_error(&error))?;
            let count: i64 = row.get(0);
            if count > i64::from(cap) {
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

    /// Releases one in-flight member slot inside `tx`.
    async fn release_member_slot(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        member: &str,
    ) -> Result<(), EngineError> {
        tx.execute(
            "UPDATE admission_inflight_members \
             SET count = GREATEST(count - 1, 0) WHERE member = $1",
            &[&member],
        )
        .await
        .map_err(|error| store_error(&error))?;
        Ok(())
    }

    /// Releases one in-flight member-model slot inside `tx`.
    async fn release_model_slot(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        member: &str,
        model: &str,
    ) -> Result<(), EngineError> {
        tx.execute(
            "UPDATE admission_inflight_models \
             SET count = GREATEST(count - 1, 0) WHERE member = $1 AND model = $2",
            &[&member, &model],
        )
        .await
        .map_err(|error| store_error(&error))?;
        Ok(())
    }

    /// Moves a lease's in-flight member slot from the old member to the
    /// new one inside `tx`, touching the two rows in deterministic
    /// lexicographic order: bytewise name order, which is the
    /// COLLATE "C" order `release_expired_slot_holds` walks. Two
    /// concurrent rekeys in opposite directions (A to B and B to A, by
    /// different callers, so no caller lock serialises them) therefore
    /// queue on the same first row instead of each holding the row the
    /// other needs next. A refusal rolls the whole transaction back, so
    /// releasing the old slot before acquiring the new one can never
    /// strand the lease slotless. A move to the member the lease
    /// already holds a capped slot on is a no-op: the count does not
    /// change, so at exactly the cap it must not read as a second
    /// slot briefly taken.
    async fn move_member_slot(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        old: &str,
        held: bool,
        new: &str,
        cap: Option<u32>,
    ) -> Result<(), EngineError> {
        match (cap, held) {
            (None, false) => Ok(()),
            (Some(cap), false) => self.acquire_member_slot(tx, new, Some(cap)).await,
            (None, true) => self.release_member_slot(tx, old).await,
            (Some(cap), true) => {
                if new == old {
                    Ok(())
                } else if new <= old {
                    self.acquire_member_slot(tx, new, Some(cap)).await?;
                    self.release_member_slot(tx, old).await
                } else {
                    self.release_member_slot(tx, old).await?;
                    self.acquire_member_slot(tx, new, Some(cap)).await
                }
            }
        }
    }

    /// Moves a lease's in-flight model slot from the old
    /// `(member, model)` pair to the new one inside `tx`, in the same
    /// deterministic lexicographic order as `move_member_slot`, by
    /// `(member, model)`. A move to the pair the lease already holds
    /// a capped slot on is likewise a no-op.
    #[expect(
        clippy::too_many_arguments,
        reason = "the old and new (member, model) pairs plus the cap are one slot move"
    )]
    async fn move_model_slot(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        old_member: &str,
        old_model: &str,
        held: bool,
        new_member: &str,
        new_model: &str,
        cap: Option<u32>,
    ) -> Result<(), EngineError> {
        match (cap, held) {
            (None, false) => Ok(()),
            (Some(cap), false) => {
                self.acquire_model_slot(tx, new_member, new_model, Some(cap))
                    .await
            }
            (None, true) => self.release_model_slot(tx, old_member, old_model).await,
            (Some(cap), true) => {
                if (new_member, new_model) == (old_member, old_model) {
                    Ok(())
                } else if (new_member, new_model) <= (old_member, old_model) {
                    self.acquire_model_slot(tx, new_member, new_model, Some(cap))
                        .await?;
                    self.release_model_slot(tx, old_member, old_model).await
                } else {
                    self.release_model_slot(tx, old_member, old_model).await?;
                    self.acquire_model_slot(tx, new_member, new_model, Some(cap))
                        .await
                }
            }
        }
    }

    /// Settlement of a lease's budget-window holds: each is released into
    /// the bucket it was made in, and what the request used is charged to
    /// the bucket current at settlement, so nothing is dropped at a
    /// boundary. Rows are touched in `(window_name, scope, bucket_start)`
    /// order, the order `check_budget_windows` and `release_expired_leases`
    /// take, so concurrent transactions cannot lock them in opposite orders.
    async fn settle_window_holds(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        lease: &LeaseId,
        caller: &str,
        holds: Vec<tokio_postgres::Row>,
        settlement: &Settlement,
    ) -> Result<(), PostgresStoreError> {
        let deltas = collect_window_deltas(lease, holds, settlement);
        for ((name, scope, bucket_start), delta) in deltas {
            if let Some(bucket_end) = delta.bucket_end {
                tx.execute(
                    "INSERT INTO admission_windows \
                     (caller, window_name, scope, bucket_start, bucket_end, tokens, spent_usd, \
                      reserved_usd) \
                     VALUES ($1, $2, $3, $4, $5, $6, $7, 0) \
                     ON CONFLICT (caller, window_name, scope, bucket_start) DO UPDATE \
                     SET tokens = GREATEST(admission_windows.tokens - $8, 0) + $6, \
                         spent_usd = admission_windows.spent_usd + $7, \
                         reserved_usd = GREATEST(admission_windows.reserved_usd - $9, 0)",
                    &[
                        &caller,
                        &name,
                        &scope,
                        &bucket_start,
                        &bucket_end,
                        &delta.add_tokens,
                        &delta.add_usd,
                        &delta.release_tokens,
                        &delta.release_usd,
                    ],
                )
                .await?;
            } else {
                tx.execute(
                    "UPDATE admission_windows \
                     SET tokens = GREATEST(tokens - $1, 0), \
                         reserved_usd = GREATEST(reserved_usd - $2, 0) \
                     WHERE caller = $3 AND window_name = $4 AND scope = $5 AND bucket_start = $6",
                    &[
                        &delta.release_tokens,
                        &delta.release_usd,
                        &caller,
                        &name,
                        &scope,
                        &bucket_start,
                    ],
                )
                .await?;
            }
        }
        Ok(())
    }

    /// The rekey's re-pricing half (fix 05-7) inside `tx`: refuse with
    /// `BudgetExhausted` when the grown reservation alone would exceed the
    /// caller's day budget, otherwise move the reservation on the lease's
    /// own day row — the day settlement releases it from. A refusal leaves
    /// the whole move to the caller's transaction rollback.
    async fn check_rekey_budget(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        // The lease as locked: caller, its reservation day and the USD it
        // still holds there.
        lease: (&str, &PgDate, i64),
        new: MicroUsd,
        budget_usd_per_day: Option<MicroUsd>,
    ) -> Result<(), EngineError> {
        let (caller, lease_day, old_reserved) = lease;
        let now = OffsetDateTime::now_utc();
        let today = pg_date(now.date());
        let held = if lease_day == &today { old_reserved } else { 0 };
        let day_row = tx
            .query_opt(
                "SELECT spent_usd, reserved_usd FROM admission_days \
                 WHERE caller = $1 AND day = $2",
                &[&caller, &today],
            )
            .await
            .map_err(|error| store_error(&error))?;
        let (spent, reserved_today) = day_row.map_or((0, 0), |day_row| {
            (day_row.get::<_, i64>(0), day_row.get::<_, i64>(1))
        });
        let without = reserved_today.saturating_sub(held);
        let projected = without.saturating_add(new);
        if let Some(budget) = budget_usd_per_day
            && new > held
            && spent.saturating_add(projected) > budget
        {
            return Err(EngineError::BudgetExhausted {
                message: format!(
                    "daily budget of {} USD would be exceeded for this key (spent {}, \
                     reserved in flight {}, this request {})",
                    llm_proxy_engine::from_micro_usd(budget).normalize(),
                    llm_proxy_engine::from_micro_usd(spent).normalize(),
                    llm_proxy_engine::from_micro_usd(without).normalize(),
                    llm_proxy_engine::from_micro_usd(new).normalize(),
                ),
                retry_after: Some(until_next_day(now)),
            });
        }
        let delta = new - old_reserved;
        if delta != 0 {
            tx.execute(
                "UPDATE admission_days \
                 SET reserved_usd = GREATEST(reserved_usd + $1, 0) \
                 WHERE caller = $2 AND day = $3",
                &[&delta, &caller, lease_day],
            )
            .await
            .map_err(|error| store_error(&error))?;
        }
        Ok(())
    }

    /// Matches the lease's window holds against `repriced` and locks
    /// each matched bucket's counter row, in (window_name, scope,
    /// bucket_start) order, before anything is checked or moved, so
    /// a refusal is judged (and a move lands) against the counters
    /// as they stand, never a concurrent purge's or settlement's.
    async fn lock_reprice_plans(
        tx: &tokio_postgres::Transaction<'_>,
        caller: &str,
        lease_id: &Uuid,
        repriced: &[WindowDemand],
    ) -> Result<Vec<WindowHoldReprice>, EngineError> {
        let caller = caller.to_owned();
        // The lease's window holds in the order every other path takes
        // window rows: (window_name, scope, bucket_start).
        let hold_rows = tx
            .query(
                "SELECT window_name, scope, bucket_start, metric, reserved \
                 FROM admission_lease_windows WHERE lease_id = $1 \
                 ORDER BY window_name COLLATE \"C\", scope COLLATE \"C\", \
                          bucket_start, metric COLLATE \"C\"",
                &[lease_id],
            )
            .await
            .map_err(|error| store_error(&error))?;

        // Match every hold, then lock each matched bucket's counter row
        // in that same order before anything is checked or moved, so a
        // refusal is judged (and a move lands) against the counters as
        // they stand, never a concurrent purge's or settlement's.
        let mut plans: Vec<WindowHoldReprice> = Vec::new();
        for hold in hold_rows {
            let window_name: String = hold.get(0);
            let scope: String = hold.get(1);
            let bucket_start: i64 = hold.get(2);
            let metric: String = hold.get(3);
            let old_reserved: i64 = hold.get(4);
            let Some(entry) = repriced
                .iter()
                .find(|entry| {
                    entry.window.to_string() == window_name
                        && entry.scope.as_ref() == scope
                        && entry.metric.to_string() == metric
                })
                .cloned()
            else {
                continue;
            };
            if entry.reserved == u64::try_from(old_reserved.max(0)).unwrap_or(0) {
                continue;
            }
            let counters = tx
                .query_opt(
                    "SELECT tokens, spent_usd, reserved_usd, requests, bucket_end \
                     FROM admission_windows \
                     WHERE caller = $1 AND window_name = $2 AND scope = $3 \
                       AND bucket_start = $4 FOR UPDATE",
                    &[&caller, &window_name, &scope, &bucket_start],
                )
                .await
                .map_err(|error| store_error(&error))?
                .map(|row| WindowRow {
                    tokens: row.get(0),
                    spent_usd: row.get(1),
                    reserved_usd: row.get(2),
                    requests: row.get(3),
                    bucket_end: row.get(4),
                });
            plans.push(WindowHoldReprice {
                window_name,
                scope,
                bucket_start,
                metric,
                old_reserved,
                entry,
                counters,
            });
        }

        Ok(plans)
    }

    /// Moves one matched hold to its new amount inside `tx`: the bucket
    /// counter by the same release-and-retake clamping settlement uses,
    /// and the lease's stored row, so settlement and the purge release
    /// exactly the new amount. A requests hold has no counter to move
    /// (its count was final at admission), matching the in-memory
    /// backend.
    async fn move_repriced_hold(
        tx: &tokio_postgres::Transaction<'_>,
        caller: &str,
        lease_id: &Uuid,
        plan: &WindowHoldReprice,
    ) -> Result<(), EngineError> {
        let new_reserved = i64::try_from(plan.entry.reserved).unwrap_or(i64::MAX);
        match plan.metric.as_str() {
            METRIC_TOKENS => {
                tx.execute(
                    "UPDATE admission_windows \
                     SET tokens = GREATEST(tokens - $1, 0) + $2 \
                     WHERE caller = $3 AND window_name = $4 AND scope = $5 \
                       AND bucket_start = $6",
                    &[
                        &plan.old_reserved,
                        &new_reserved,
                        &caller,
                        &plan.window_name,
                        &plan.scope,
                        &plan.bucket_start,
                    ],
                )
                .await
                .map_err(|error| store_error(&error))?;
            }
            METRIC_COST => {
                tx.execute(
                    "UPDATE admission_windows \
                     SET reserved_usd = GREATEST(reserved_usd - $1, 0) + $2 \
                     WHERE caller = $3 AND window_name = $4 AND scope = $5 \
                       AND bucket_start = $6",
                    &[
                        &plan.old_reserved,
                        &new_reserved,
                        &caller,
                        &plan.window_name,
                        &plan.scope,
                        &plan.bucket_start,
                    ],
                )
                .await
                .map_err(|error| store_error(&error))?;
            }
            _ => {}
        }
        tx.execute(
            "UPDATE admission_lease_windows SET reserved = $1 \
             WHERE lease_id = $2 AND window_name = $3 AND scope = $4 \
               AND bucket_start = $5 AND metric = $6",
            &[
                &new_reserved,
                lease_id,
                &plan.window_name,
                &plan.scope,
                &plan.bucket_start,
                &plan.metric,
            ],
        )
        .await
        .map_err(|error| store_error(&error))?;
        Ok(())
    }
    /// Inserts the lease row for an admission that passed every check;
    /// the purge drops it after the TTL even if the owning replica
    /// crashes mid-request.
    async fn commit_lease(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        demand: &ReservationDemand<'_>,
        minute: i64,
        day: &PgDate,
    ) -> Result<LeaseId, EngineError> {
        let id = Uuid::new_v4();
        // Only a key with a tpm limit at reserve time had its estimate
        // added to the minute's token counter (check_windows), and only
        // that estimate may be released from it at settle or purge:
        // storing the untracked estimate would let this lease's settle
        // subtract tokens it never added, eating another same-minute
        // lease's reservation. Mirrors the Redis store, which zeroes
        // reserved_tokens unless the demand carried a tpm limit.
        let lease_reserved_tokens: i64 = match demand.tpm {
            Some(_) => i64::try_from(demand.reserved_tokens).unwrap_or(0),
            None => 0,
        };
        // Only the daily budget reserves against the day's row; a cost
        // window's estimate is held in its own bucket.
        let day_reserved_usd: i64 = match demand.budget_usd_per_day {
            Some(_) => demand.estimate_usd.unwrap_or(0),
            None => 0,
        };
        tx.execute(
            "INSERT INTO admission_leases \
             (id, caller, member, model, minute, day, reserved_tokens, reserved_usd, \
              holds_member_slot, holds_model_slot) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
            &[
                &id,
                &demand.caller,
                &demand.member,
                &demand.model,
                &minute,
                day,
                &lease_reserved_tokens,
                &day_reserved_usd,
                &demand.member_cap.is_some(),
                &demand.model_cap.is_some(),
            ],
        )
        .await
        .map_err(|error| store_error(&error))?;
        // The window holds settlement releases: none for a requests
        // window, whose count is final once taken. A window that cannot be
        // placed has already refused the admission. The engine sends one
        // demand per window, scope and metric, so these rows are distinct.
        for window in demand
            .windows
            .iter()
            .filter(|window| window.metric != WindowMetric::Requests)
        {
            let scope: &str = &window.scope;
            if let Ok(bucket) = window.bucket_at(demand.now.unix_timestamp()) {
                let amount = i64::try_from(window.reserved).unwrap_or(i64::MAX);
                tx.execute(
                    "INSERT INTO admission_lease_windows \
                     (lease_id, window_name, scope, bucket_start, metric, reserved) \
                     VALUES ($1, $2, $3, $4, $5, $6)",
                    &[
                        &id,
                        &window.window.to_string(),
                        &scope,
                        &bucket.start,
                        &window.metric.to_string(),
                        &amount,
                    ],
                )
                .await
                .map_err(|error| store_error(&error))?;
            }
        }
        Ok(LeaseId::new(id.to_string()))
    }
}

/// One `admission_windows` counter row, as locked for a re-price.
#[derive(Clone, Copy)]
struct WindowRow {
    tokens: i64,
    spent_usd: i64,
    reserved_usd: i64,
    requests: i64,
    bucket_end: i64,
}

/// One lease window hold matched by a re-pricing entry, with the
/// counter row it was locked under (`None` when the bucket's row is
/// already gone, as the in-memory backend treats a rolled-over bucket).
struct WindowHoldReprice {
    window_name: String,
    scope: String,
    bucket_start: i64,
    metric: String,
    old_reserved: i64,
    entry: WindowDemand,
    counters: Option<WindowRow>,
}

impl WindowHoldReprice {
    /// The bucket the hold was taken in: its row's end when the row is
    /// there, otherwise the end its window computes from its start.
    fn bucket(&self) -> WindowBucket {
        match self.counters {
            Some(row) => WindowBucket {
                start: self.bucket_start,
                end: row.bucket_end,
            },
            None => self
                .entry
                .window
                .bucket_containing(self.bucket_start)
                .unwrap_or(WindowBucket {
                    start: self.bucket_start,
                    end: self.bucket_start,
                }),
        }
    }

    /// The refusal of a growth that would take this window past the
    /// repricing entry's cap, in the shape `admit` returns for the
    /// window: spent plus held, less the hold being replaced, plus the
    /// new amount, clamped at zero, against the cap. A shrink (or a
    /// hold no counter backs) never refuses.
    fn growth_refusal(&self, now: i64) -> Option<EngineError> {
        fn clamped(value: i64) -> u64 {
            u64::try_from(value.max(0)).unwrap_or(0)
        }
        let counters = self.counters?;
        let old = clamped(self.old_reserved);
        if self.entry.reserved <= old {
            return None;
        }
        let (projected, adjusted) = match self.metric.as_str() {
            METRIC_TOKENS => {
                // The tokens column carries used and held in one
                // counter, so the adjusted load reports what remains
                // once this hold is taken out of it.
                let total = clamped(counters.tokens);
                (
                    total
                        .saturating_sub(old)
                        .saturating_add(self.entry.reserved),
                    WindowLoad {
                        used: total.saturating_sub(old),
                        reserved: 0,
                    },
                )
            }
            METRIC_COST => {
                let spent = clamped(counters.spent_usd);
                let held = clamped(counters.reserved_usd);
                (
                    spent
                        .saturating_add(held)
                        .saturating_sub(old)
                        .saturating_add(self.entry.reserved),
                    WindowLoad {
                        used: spent,
                        reserved: held.saturating_sub(old),
                    },
                )
            }
            "requests" => {
                let total = clamped(counters.requests);
                (
                    total
                        .saturating_sub(old)
                        .saturating_add(self.entry.reserved),
                    WindowLoad {
                        used: total.saturating_sub(old),
                        reserved: 0,
                    },
                )
            }
            _ => return None,
        };
        (projected > self.entry.max).then(|| self.entry.exhausted(self.bucket(), now, adjusted))
    }
}

#[derive(Default)]
struct WindowDelta {
    release_tokens: i64,
    release_usd: i64,
    add_tokens: i64,
    add_usd: i64,
    bucket_end: Option<i64>,
}

/// Folds a lease's window holds and the settlement's charges into one delta
/// per `(window_name, scope, bucket_start)` row: a hold's release lands in
/// the bucket it was made in, a charge in the bucket current at settlement.
/// When that bucket cannot be placed, the charge is dropped but the hold
/// is still released into its own bucket: the caller has already deleted
/// the lease rows, so leaving the release to the purge would never happen.
/// The map's key order is the order its rows are written in.
fn collect_window_deltas(
    lease: &LeaseId,
    holds: Vec<tokio_postgres::Row>,
    settlement: &Settlement,
) -> BTreeMap<(String, String, i64), WindowDelta> {
    let now = settlement.now.unix_timestamp();
    let mut deltas: BTreeMap<(String, String, i64), WindowDelta> = BTreeMap::new();
    for hold in holds {
        let (name, scope, made, metric, reserved): (String, String, i64, String, i64) = (
            hold.get(0),
            hold.get(1),
            hold.get(2),
            hold.get(3),
            hold.get(4),
        );
        let placed = LimitWindow::from_name(&name).and_then(|window| window.bucket_containing(now));
        if placed.is_none() {
            tracing::warn!(
                window = %name,
                lease = lease.as_str(),
                "admission settle: the hold's window or the bucket current now cannot be \
                 placed on the calendar; the hold is released into the bucket it was taken \
                 in and the usage is not charged to its window"
            );
        }
        match metric.as_str() {
            METRIC_TOKENS => {
                let release = deltas
                    .entry((name.clone(), scope.clone(), made))
                    .or_default();
                release.release_tokens = release.release_tokens.saturating_add(reserved);
                if let (Some(tokens), Some(bucket)) = (settlement.usage_tokens, placed) {
                    let tokens = i64::try_from(tokens).unwrap_or(i64::MAX);
                    let charge = deltas.entry((name, scope, bucket.start)).or_default();
                    charge.add_tokens = charge.add_tokens.saturating_add(tokens);
                    charge.bucket_end = Some(bucket.end);
                }
            }
            METRIC_COST => {
                let release = deltas
                    .entry((name.clone(), scope.clone(), made))
                    .or_default();
                release.release_usd = release.release_usd.saturating_add(reserved);
                if let (Some(charged), Some(bucket)) = (settlement.charged_usd, placed) {
                    let charge = deltas.entry((name, scope, bucket.start)).or_default();
                    charge.add_usd = charge.add_usd.saturating_add(charged);
                    charge.bucket_end = Some(bucket.end);
                }
            }
            other => {
                tracing::warn!(
                    metric = other,
                    lease = lease.as_str(),
                    "admission settle: a lease hold with a metric this build does not know"
                );
            }
        }
    }
    deltas
}

/// What expired leases held, released exactly as a settlement would
/// have: its minute tokens, its day's reserved budget, its window holds
/// and its in-flight slots, each row once, whatever number of leases held
/// it. Holds are summed first, because PostgreSQL applies an
/// `UPDATE ... FROM` to each target row once, from one arbitrary joined
/// row, and would drop the rest. Every list is walked in its table's
/// primary-key order and window rows come before in-flight slots, the
/// order `admit` and `settle_async` take; the other order deadlocks
/// against a settlement of the same caller on the same member.
async fn release_expired_leases(
    tx: &tokio_postgres::Transaction<'_>,
    ids: &[uuid::Uuid],
) -> Result<(), tokio_postgres::Error> {
    release_expired_minute_and_day_holds(tx, ids).await?;
    release_expired_window_holds(tx, ids).await?;
    release_expired_slot_holds(tx, ids).await?;
    tx.execute(
        "DELETE FROM admission_lease_windows WHERE lease_id = ANY($1)",
        &[&ids],
    )
    .await?;
    Ok(())
}

/// The expired leases' tpm and daily-budget reservations, summed per
/// `(caller, minute)` and `(caller, day)`.
async fn release_expired_minute_and_day_holds(
    tx: &tokio_postgres::Transaction<'_>,
    ids: &[uuid::Uuid],
) -> Result<(), tokio_postgres::Error> {
    let minute_holds: Vec<(String, i64, i64)> = tx
        .query(
            "SELECT caller, minute, SUM(reserved_tokens)::BIGINT \
             FROM admission_leases \
             WHERE id = ANY($1) AND reserved_tokens > 0 \
             GROUP BY caller, minute \
             ORDER BY caller COLLATE \"C\", minute",
            &[&ids],
        )
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    for (caller, minute, tokens) in minute_holds {
        tx.execute(
            "UPDATE admission_minutes \
             SET tokens = GREATEST(tokens - $1, 0) \
             WHERE caller = $2 AND minute = $3",
            &[&tokens, &caller, &minute],
        )
        .await?;
    }

    let day_holds: Vec<(String, PgDate, i64)> = tx
        .query(
            "SELECT caller, day, SUM(reserved_usd)::BIGINT \
             FROM admission_leases \
             WHERE id = ANY($1) AND reserved_usd <> 0 \
             GROUP BY caller, day \
             ORDER BY caller COLLATE \"C\", day",
            &[&ids],
        )
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    for (caller, day, reserved_usd) in day_holds {
        tx.execute(
            "UPDATE admission_days \
             SET reserved_usd = GREATEST(reserved_usd - $1, 0) \
             WHERE caller = $2 AND day = $3",
            &[&reserved_usd, &caller, &day],
        )
        .await?;
    }
    Ok(())
}

/// The expired leases' budget-window holds, tokens and cost summed per
/// `(caller, window_name, scope, bucket_start)`.
async fn release_expired_window_holds(
    tx: &tokio_postgres::Transaction<'_>,
    ids: &[uuid::Uuid],
) -> Result<(), tokio_postgres::Error> {
    let window_holds: Vec<(String, String, String, i64, i64, i64)> = tx
        .query(
            "SELECT l.caller, h.window_name, h.scope, h.bucket_start, \
             SUM(CASE WHEN h.metric = 'tokens' THEN h.reserved ELSE 0 END)::BIGINT, \
             SUM(CASE WHEN h.metric = 'cost' THEN h.reserved ELSE 0 END)::BIGINT \
             FROM admission_lease_windows h \
             JOIN admission_leases l ON l.id = h.lease_id \
             WHERE h.lease_id = ANY($1) \
             GROUP BY l.caller, h.window_name, h.scope, h.bucket_start \
             ORDER BY l.caller COLLATE \"C\", h.window_name COLLATE \"C\", \
                   h.scope COLLATE \"C\", h.bucket_start",
            &[&ids],
        )
        .await?
        .into_iter()
        .map(|row| {
            (
                row.get(0),
                row.get(1),
                row.get(2),
                row.get(3),
                row.get(4),
                row.get(5),
            )
        })
        .collect();
    for (caller, window_name, scope, bucket_start, tokens, reserved_usd) in window_holds {
        tx.execute(
            "UPDATE admission_windows \
             SET tokens = GREATEST(tokens - $1, 0), \
                 reserved_usd = GREATEST(reserved_usd - $2, 0) \
             WHERE caller = $3 AND window_name = $4 AND scope = $5 AND bucket_start = $6",
            &[
                &tokens,
                &reserved_usd,
                &caller,
                &window_name,
                &scope,
                &bucket_start,
            ],
        )
        .await?;
    }
    Ok(())
}

/// The expired leases' in-flight member and member-model slots, counted
/// per member and per `(member, model)`.
async fn release_expired_slot_holds(
    tx: &tokio_postgres::Transaction<'_>,
    ids: &[uuid::Uuid],
) -> Result<(), tokio_postgres::Error> {
    let member_holds: Vec<(String, i64)> = tx
        .query(
            "SELECT member, COUNT(*) \
             FROM admission_leases \
             WHERE id = ANY($1) AND holds_member_slot \
             GROUP BY member \
             ORDER BY member COLLATE \"C\"",
            &[&ids],
        )
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    for (member, count) in member_holds {
        tx.execute(
            "UPDATE admission_inflight_members \
             SET count = GREATEST(count - $1, 0) \
             WHERE member = $2",
            &[&count, &member],
        )
        .await?;
    }

    let model_holds: Vec<(String, String, i64)> = tx
        .query(
            "SELECT member, model, COUNT(*) \
             FROM admission_leases \
             WHERE id = ANY($1) AND holds_model_slot \
             GROUP BY member, model \
             ORDER BY member COLLATE \"C\", model COLLATE \"C\"",
            &[&ids],
        )
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    for (member, model, count) in model_holds {
        tx.execute(
            "UPDATE admission_inflight_models \
             SET count = GREATEST(count - $1, 0) \
             WHERE member = $2 AND model = $3",
            &[&count, &member, &model],
        )
        .await?;
    }
    Ok(())
}

/// Adds `amount` to one counter of one budget window's bucket, creating
/// the bucket's row, and returns the columns `returning` names. `column`
/// and `returning` are this file's literals, never input.
#[expect(
    clippy::too_many_arguments,
    reason = "one statement's parts; a struct for them would only be taken apart here"
)]
async fn take_from_window(
    tx: &tokio_postgres::Transaction<'_>,
    caller: &str,
    window: &str,
    scope: &str,
    bucket: llm_proxy_engine::WindowBucket,
    column: &'static str,
    returning: &'static str,
    amount: i64,
) -> Result<tokio_postgres::Row, EngineError> {
    let sql = format!(
        "INSERT INTO admission_windows \
         (caller, window_name, scope, bucket_start, bucket_end, {column}) \
         VALUES ($1, $2, $3, $4, $5, $6) \
         ON CONFLICT (caller, window_name, scope, bucket_start) DO UPDATE \
         SET {column} = admission_windows.{column} + $6 \
         RETURNING {returning}"
    );
    tx.query_one(
        sql.as_str(),
        &[
            &caller,
            &window,
            &scope,
            &bucket.start,
            &bucket.end,
            &amount,
        ],
    )
    .await
    .map_err(|error| store_error(&error))
}

fn parse_lease_id(lease: &LeaseId) -> Result<Uuid, PostgresStoreError> {
    lease.as_str().parse().map_err(|error| {
        PostgresStoreError::InvalidConfig(format!(
            "lease id {} was not issued by this backend: {}",
            lease.as_str(),
            error
        ))
    })
}

/// Serializes one caller's admission transactions. `admit` touches the
/// caller's budget rows after the in-flight slots, while `rekey` and the
/// settlement write touch them before — under concurrent failover and
/// settlement those orders deadlocked (observed live: Postgres aborted
/// the settlement, so the refund was deferred past its budget). The
/// transaction-scoped advisory lock makes every same-caller path take
/// its row locks in one order; different callers stay concurrent.
async fn caller_xact_lock(
    tx: &tokio_postgres::Transaction<'_>,
    caller: &str,
) -> Result<(), tokio_postgres::Error> {
    tx.query_one(
        "SELECT pg_advisory_xact_lock(hashtext($1)::bigint)",
        &[&caller],
    )
    .await?;
    Ok(())
}

#[async_trait]
impl AdmissionBackend for PostgresAdmissionBackend {
    async fn admit(&self, demand: &ReservationDemand<'_>) -> Result<LeaseId, EngineError> {
        let now = demand.now;
        let minute = unix_minute(now);
        let day = pg_date(now.date());
        let mut conn = self
            .store
            .connection()
            .await
            .map_err(|error| postgres_store_error(&error))?;
        let tx = conn
            .transaction()
            .await
            .map_err(|error| store_error(&error))?;
        caller_xact_lock(&tx, demand.caller)
            .await
            .map_err(|error| store_error(&error))?;

        if demand.tracks_caller() {
            self.check_windows(&tx, demand, minute, &day).await?;
            self.check_budget(&tx, demand, &day).await?;
            self.check_budget_windows(&tx, demand).await?;
        }
        self.check_caps(&tx, demand).await?;

        // Every check passed: record the lease and commit. An uncommitted
        // transaction rolls back on drop, so a refusal leaves nothing.
        let id = self.commit_lease(&tx, demand, minute, &day).await?;
        tx.commit().await.map_err(|error| store_error(&error))?;
        Ok(id)
    }

    fn settle(&self, lease: &LeaseId, settlement: &Settlement) {
        // Fire-and-forget per the trait contract: never block the calling
        // task. Without a runtime the write is dropped; the lease TTL plus
        // the purge bound the leak.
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
        new_estimate_usd: Option<MicroUsd>,
        budget_usd_per_day: Option<MicroUsd>,
    ) -> Result<(), EngineError> {
        let id = parse_lease_id(lease).map_err(|error| EngineError::Internal(error.to_string()))?;
        let mut conn = self
            .store
            .connection()
            .await
            .map_err(|error| postgres_store_error(&error))?;
        let tx = conn
            .transaction()
            .await
            .map_err(|error| store_error(&error))?;
        let row = tx
            .query_opt(
                "SELECT member, model, holds_member_slot, holds_model_slot, \
                 caller, reserved_usd, day \
                 FROM admission_leases WHERE id = $1 FOR UPDATE",
                &[&id],
            )
            .await
            .map_err(|error| store_error(&error))?;
        let Some(row) = row else {
            tracing::warn!(
                lease = lease.as_str(),
                "admission rekey for an unknown or purged lease; ignoring"
            );
            tx.rollback().await.map_err(|error| store_error(&error))?;
            return Ok(());
        };
        let old_member: String = row.get(0);
        let old_model: String = row.get(1);
        let held_member_slot: bool = row.get(2);
        let held_model_slot: bool = row.get(3);
        let caller: String = row.get(4);
        let old_reserved: i64 = row.get(5);
        let lease_day: PgDate = row.get(6);
        if old_member == member && old_model == model {
            tx.rollback().await.map_err(|error| store_error(&error))?;
            return Ok(());
        }
        caller_xact_lock(&tx, &caller)
            .await
            .map_err(|error| store_error(&error))?;

        // Re-price the day reservation inside this transaction (fix 05-7):
        // the whole move rolls back when the grown reservation would exceed
        // the budget. The reservation counts against the day it was made
        // on — the day settlement releases it from.
        if let Some(new) = new_estimate_usd {
            self.check_rekey_budget(
                &tx,
                (&caller, &lease_day, old_reserved),
                new,
                budget_usd_per_day,
            )
            .await?;
        }

        // Move the in-flight slots member-table first, then model-table -
        // the order admit and settle take - and inside each table in
        // deterministic lexicographic order (move_member_slot /
        // move_model_slot), so concurrent cross-caller rekeys in opposite
        // directions queue instead of deadlocking AB-BA.
        self.move_member_slot(&tx, &old_member, held_member_slot, member, member_cap)
            .await?;
        self.move_model_slot(
            &tx,
            &old_member,
            &old_model,
            held_model_slot,
            member,
            model,
            model_cap,
        )
        .await?;
        tx.execute(
            "UPDATE admission_leases SET member = $1, model = $2, \
             holds_member_slot = $3, holds_model_slot = $4, reserved_usd = $5 WHERE id = $6",
            &[
                &member,
                &model,
                &member_cap.is_some(),
                &model_cap.is_some(),
                &new_estimate_usd.unwrap_or(old_reserved),
                &id,
            ],
        )
        .await
        .map_err(|error| store_error(&error))?;
        tx.commit().await.map_err(|error| store_error(&error))?;
        Ok(())
    }

    async fn rekey_windows(
        &self,
        lease: &LeaseId,
        repriced: &[WindowDemand],
    ) -> Result<(), EngineError> {
        let id = parse_lease_id(lease).map_err(|error| EngineError::Internal(error.to_string()))?;
        let mut conn = self
            .store
            .connection()
            .await
            .map_err(|error| postgres_store_error(&error))?;
        let tx = conn
            .transaction()
            .await
            .map_err(|error| store_error(&error))?;
        let row = tx
            .query_opt(
                "SELECT caller FROM admission_leases WHERE id = $1 FOR UPDATE",
                &[&id],
            )
            .await
            .map_err(|error| store_error(&error))?;
        let Some(row) = row else {
            tracing::warn!(
                lease = lease.as_str(),
                "admission rekey_windows for an unknown or purged lease; ignoring"
            );
            tx.rollback().await.map_err(|error| store_error(&error))?;
            return Ok(());
        };
        let caller: String = row.get(0);
        // Take the caller lock before any window row, as rekey and the
        // settlement write do, so same-caller transactions queue here
        // instead of interleaving counter checks and moves.
        caller_xact_lock(&tx, &caller)
            .await
            .map_err(|error| store_error(&error))?;

        let plans = Self::lock_reprice_plans(&tx, &caller, &id, repriced).await?;

        // Check every growth before any counter moves, so a refusal
        // leaves every hold (and therefore every later settlement and
        // purge release) unchanged. Returning the refusal rolls the
        // transaction back, dropping the counter locks taken above.
        let now = OffsetDateTime::now_utc().unix_timestamp();
        for plan in &plans {
            if let Some(error) = plan.growth_refusal(now) {
                return Err(error);
            }
        }

        // Move every matched hold to its new amount (the counter
        // and the lease's stored row; see move_repriced_hold).
        for plan in &plans {
            Self::move_repriced_hold(&tx, &caller, &id, plan).await?;
        }
        tx.commit().await.map_err(|error| store_error(&error))?;
        Ok(())
    }
}

/// Builds the engine's [`PolicyAdmission`] over the Postgres backend: the
/// same rules the single-node proxy runs, with the counters shared by
/// every replica that connects to the same database.
pub fn replica_admission(
    keys: HashMap<String, KeyPolicy>,
    pricing: HashMap<(String, String), llm_proxy_core::ModelPricing>,
    caps: HashMap<String, (Option<u32>, HashMap<String, u32>)>,
    store: PostgresStore,
) -> PolicyAdmission {
    PolicyAdmission::over_backend(
        keys,
        pricing,
        caps,
        Arc::new(PostgresAdmissionBackend::new(store)),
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
    store: PostgresStore,
) -> PolicyAdmission {
    PolicyAdmission::over_config_backend(
        auth,
        providers,
        Arc::new(PostgresAdmissionBackend::new(store)),
    )
}
