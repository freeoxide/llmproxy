//! The shared-state seam behind [`Admission`](crate::Admission) (plan 09
//! step 1, audit conflict 13): one trait, [`AdmissionBackend`], owns every
//! limit, window, budget and concurrency counter the one admission step
//! enforces. The default backend is the in-process
//! [`MemoryAdmissionBackend`] (one `Mutex`, exactly the pre-plan-09
//! behaviour); the optional `llm-proxy-store-redis` and
//! `llm-proxy-store-postgres` crates implement the same trait against a
//! shared store so replicas enforce one budget between them. The rules —
//! allowlists, estimates, refusals, statuses — stay in
//! [`PolicyAdmission`](crate::PolicyAdmission), so no backend can drift
//! into its own admission policy.
//!
//! Money crosses this seam as [`MicroUsd`] (scaled fixed-point, 1e-6 USD),
//! never a float, matching the workspace's money rule.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use llm_proxy_core::WindowMetric;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use time::{Date, OffsetDateTime};

use crate::error::EngineError;

/// Scaled money unit used by admission backends: micro-USD (`1e-6` USD).
pub type MicroUsd = i64;

/// Converts a fixed-point USD amount to micro-USD, saturating at the
/// `i64` bounds rather than overflowing.
#[must_use]
pub fn to_micro_usd(amount: Decimal) -> MicroUsd {
    const SCALE: u32 = 6;
    let scaled = amount.saturating_mul(Decimal::from(10_u64.pow(SCALE)));
    scaled
        .trunc()
        .to_i64()
        .unwrap_or(if scaled.is_sign_negative() {
            MicroUsd::MIN
        } else {
            MicroUsd::MAX
        })
}

/// Converts micro-USD back to a fixed-point USD amount.
#[must_use]
pub fn from_micro_usd(amount: MicroUsd) -> Decimal {
    Decimal::from(amount) / Decimal::from(1_000_000)
}

/// An opaque handle to one backend reservation. Backends choose the id
/// shape (an in-process counter, a UUID, a store key); it is only handed
/// back to the backend that issued it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LeaseId(Arc<str>);

impl LeaseId {
    /// Wraps a backend-chosen id string.
    #[must_use]
    pub fn new(id: impl Into<Arc<str>>) -> Self {
        Self(id.into())
    }

    /// The backend-chosen id string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

const SECONDS_PER_DAY: i64 = 86_400;
const SECONDS_PER_HOUR: i64 = 3_600;

fn usd(micro_usd: u64) -> String {
    from_micro_usd(i64::try_from(micro_usd).unwrap_or(i64::MAX))
        .normalize()
        .to_string()
}

/// Which budget window a counter belongs to: its period or, for a cycle,
/// the cycle's length in seconds. Windows with one [`LimitWindow`] and one
/// scope share a set of counters, whatever each of them caps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LimitWindow {
    /// The UTC day, from 00:00.
    Day,
    /// The week, from Monday 00:00 UTC.
    Week,
    /// The calendar month, from the first day at 00:00 UTC.
    Month,
    /// A cycle of `seconds`, counted from the unix epoch: no anchor is
    /// stored, so a restart cannot move it.
    Cycle {
        /// The cycle's length in seconds; never zero.
        seconds: u64,
    },
}

/// The window as the stores name it: `day`, `week`, `month` or
/// `cycle-<seconds>`.
impl std::fmt::Display for LimitWindow {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Day => formatter.write_str("day"),
            Self::Week => formatter.write_str("week"),
            Self::Month => formatter.write_str("month"),
            Self::Cycle { seconds } => write!(formatter, "cycle-{seconds}"),
        }
    }
}

/// One period of a [`LimitWindow`]: when it began and when the next one
/// begins, as unix seconds. `start` is inclusive and `end` exclusive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowBucket {
    /// Unix seconds at which the bucket began.
    pub start: i64,
    /// Unix seconds at which the next bucket begins.
    pub end: i64,
}

impl LimitWindow {
    /// The bucket that holds `now` (unix seconds). Calendar periods start
    /// at 00:00 UTC; a cycle at a multiple of its length. `None` only for an
    /// instant the calendar cannot represent.
    #[must_use]
    pub fn bucket_containing(self, now: i64) -> Option<WindowBucket> {
        if let Self::Cycle { seconds } = self {
            let seconds = i64::try_from(seconds).ok().filter(|seconds| *seconds > 0)?;
            let start = now.div_euclid(seconds).checked_mul(seconds)?;
            return Some(WindowBucket {
                start,
                end: start.checked_add(seconds)?,
            });
        }
        let date = OffsetDateTime::from_unix_timestamp(now).ok()?.date();
        let (first, length) = match self {
            Self::Day => (date, SECONDS_PER_DAY),
            Self::Week => {
                // `Date::prev_occurrence` is strictly earlier: on a Monday
                // it would answer the week before.
                let since_monday = i64::from(date.weekday().number_from_monday()) - 1;
                (
                    date.checked_sub(time::Duration::days(since_monday))?,
                    7 * SECONDS_PER_DAY,
                )
            }
            Self::Month => (
                Date::from_calendar_date(date.year(), date.month(), 1).ok()?,
                i64::from(date.month().length(date.year())) * SECONDS_PER_DAY,
            ),
            Self::Cycle { .. } => return None,
        };
        let start = first.midnight().assume_utc().unix_timestamp();
        Some(WindowBucket {
            start,
            end: start.checked_add(length)?,
        })
    }

    /// The window a store named with its [`Display`](Self) form; `None`
    /// for any other name.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "day" => Some(Self::Day),
            "week" => Some(Self::Week),
            "month" => Some(Self::Month),
            other => other
                .strip_prefix("cycle-")
                .and_then(|seconds| seconds.parse().ok())
                .filter(|seconds: &u64| *seconds > 0)
                .map(|seconds| Self::Cycle { seconds }),
        }
    }

    /// The window as a refusal names it: `day`, `week`, `month`,
    /// `5-hour cycle`, `3-day cycle`.
    #[must_use]
    pub fn describe(self) -> String {
        match self {
            Self::Day => "day".to_owned(),
            Self::Week => "week".to_owned(),
            Self::Month => "month".to_owned(),
            Self::Cycle { seconds } => {
                let length = i64::try_from(seconds).unwrap_or(i64::MAX);
                if length % SECONDS_PER_DAY == 0 {
                    format!("{}-day cycle", length / SECONDS_PER_DAY)
                } else if length % SECONDS_PER_HOUR == 0 {
                    format!("{}-hour cycle", length / SECONDS_PER_HOUR)
                } else {
                    format!("{seconds}-second cycle")
                }
            }
        }
    }
}

impl WindowBucket {
    /// Seconds from `now` until the next bucket begins; at least 1, so a
    /// client is never told to retry at once.
    #[must_use]
    pub fn until_end(self, now: i64) -> Duration {
        Duration::from_secs(u64::try_from(self.end.saturating_sub(now).max(1)).unwrap_or(u64::MAX))
    }

    /// How long the bucket lasts: the lifetime every store gives its
    /// counters, before its own settlement grace.
    #[must_use]
    pub fn len_secs(self) -> u64 {
        u64::try_from(self.end.saturating_sub(self.start)).unwrap_or(u64::MAX)
    }
}

/// The error for an instant no calendar can represent: a request whose
/// window cannot be placed is refused rather than admitted uncounted.
pub(crate) fn unplaced_window(window: LimitWindow) -> EngineError {
    EngineError::Internal(format!(
        "the current {} window cannot be placed on the calendar",
        window.describe()
    ))
}

/// One budget window a reservation is held in. `reserved` and `max` are in
/// the metric's unit: requests, tokens, or micro-USD for cost.
#[derive(Debug, Clone)]
pub struct WindowDemand {
    /// Which window, shared by every window of this period and scope.
    pub window: LimitWindow,
    /// The model globs the window counts, joined by commas; empty for the
    /// whole key.
    pub scope: Arc<str>,
    /// What the window caps.
    pub metric: WindowMetric,
    /// The cap per bucket, in the metric's unit.
    pub max: u64,
    /// What this request takes from the window: 1 for requests, the token
    /// estimate for tokens, the estimated cost for cost.
    pub reserved: u64,
}

/// What a window's bucket holds at a check: completed work and what
/// in-flight requests have reserved, in the window's unit. A store that
/// keeps tokens in one counter reports their sum as `used`.
#[derive(Debug, Clone, Copy, Default)]
pub struct WindowLoad {
    /// Completed work: requests, tokens, or micro-USD spent.
    pub used: u64,
    /// Reserved by in-flight requests.
    pub reserved: u64,
}

impl WindowLoad {
    /// The load of micro-USD counters, clamped at zero: a refund never
    /// takes a counter below nothing.
    pub fn money(spent: MicroUsd, reserved: MicroUsd) -> Self {
        Self {
            used: u64::try_from(spent.max(0)).unwrap_or(0),
            reserved: u64::try_from(reserved.max(0)).unwrap_or(0),
        }
    }
}

/// What a budget window's bucket already holds when the backend starts:
/// what an earlier process recorded for it. Nothing is reserved in it.
#[derive(Debug, Clone, Copy, Default)]
pub struct WindowUsage {
    /// Requests admitted into the bucket.
    pub requests: u64,
    /// Tokens those requests reported.
    pub tokens: u64,
    /// What those requests were charged.
    pub spent_usd: MicroUsd,
}

impl WindowDemand {
    /// The bucket of this window that holds `now` (unix seconds). A request
    /// whose window cannot be placed on the calendar is refused, never
    /// admitted uncounted.
    ///
    /// # Errors
    ///
    /// [`EngineError::Internal`] when no calendar can represent `now`.
    pub fn bucket_at(&self, now: i64) -> Result<WindowBucket, EngineError> {
        self.window
            .bucket_containing(now)
            .ok_or_else(|| unplaced_window(self.window))
    }

    /// Whether a request holding `reserved` would take the bucket past the
    /// cap, on top of `load`.
    #[must_use]
    pub fn is_exhausted_by(&self, load: WindowLoad) -> bool {
        load.used
            .saturating_add(load.reserved)
            .saturating_add(self.reserved)
            > self.max
    }

    /// The refusal of a request that would take the window past its cap:
    /// 429 for requests and tokens, 402 for cost. It names the window and
    /// advises waiting until the bucket ends.
    pub fn exhausted(&self, bucket: WindowBucket, now: i64, load: WindowLoad) -> EngineError {
        let scope = if self.scope.is_empty() {
            String::new()
        } else {
            format!(" on {}", self.scope)
        };
        let window = self.window.describe();
        let retry_after = Some(bucket.until_end(now));
        match self.metric {
            WindowMetric::Requests => EngineError::RateLimited {
                message: format!(
                    "requests limit {} per {window}{scope} reached for this key",
                    self.max
                ),
                retry_after,
            },
            WindowMetric::Tokens => EngineError::RateLimited {
                message: format!(
                    "tokens limit {} per {window}{scope} would be exceeded for this key \
                     (held {}, this request {})",
                    self.max,
                    load.used.saturating_add(load.reserved),
                    self.reserved
                ),
                retry_after,
            },
            WindowMetric::Cost => EngineError::BudgetExhausted {
                message: format!(
                    "cost limit {} USD per {window}{scope} would be exceeded for this key \
                     (spent {} USD, reserved in flight {} USD, this request {} USD)",
                    usd(self.max),
                    usd(load.used),
                    usd(load.reserved),
                    usd(self.reserved),
                ),
                retry_after,
            },
        }
    }
}

/// What one reservation asks a backend to enforce and record, atomically:
/// every check and every counter mutation in [`AdmissionBackend::admit`]
/// happens as one unit, so concurrent reservations cannot overspend a
/// budget by more than what is reserved.
#[derive(Debug, Clone)]
pub struct ReservationDemand<'a> {
    /// The instant the reservation is made at (the wrapper's clock).
    pub now: OffsetDateTime,
    /// The caller identity (key id or `"anonymous"`).
    pub caller: &'a str,
    /// The member provider the reservation starts on.
    pub member: &'a str,
    /// The upstream model the attempt bills as.
    pub model: &'a str,
    /// Requests-per-minute cap, when the key carries one.
    pub rpm: Option<u32>,
    /// Tokens-per-minute cap, when the key carries one.
    pub tpm: Option<u64>,
    /// Requests-per-day cap, when the key carries one.
    pub rpd: Option<u64>,
    /// The key's daily spend budget, in micro-USD, when it carries one.
    pub budget_usd_per_day: Option<MicroUsd>,
    /// The reservation's USD estimate in micro-USD: `Some` when the key
    /// carries a daily budget or a cost window counts the request. Only the
    /// daily budget takes it from here, and only when
    /// [`budget_usd_per_day`](Self::budget_usd_per_day) is `Some`: the
    /// backend must refuse when `spent + reserved + estimate` would exceed
    /// that budget. A cost window takes it from the window's own
    /// [`reserved`](WindowDemand::reserved).
    pub estimate_usd: Option<MicroUsd>,
    /// Tokens to reserve against the tpm window (input estimate plus
    /// `max_tokens`).
    pub reserved_tokens: u64,
    /// The member's total in-flight cap, when configured.
    pub member_cap: Option<u32>,
    /// The member's per-model in-flight cap, when configured.
    pub model_cap: Option<u32>,
    /// The key's budget windows this request is held in, in configured
    /// order: each is checked, and each holds its `reserved` amount until
    /// settlement. Empty for a key that carries none or names no model they
    /// count. At most one per window, scope and metric: windows configured
    /// alike share a counter and would reserve twice over.
    pub windows: &'a [WindowDemand],
}

impl ReservationDemand<'_> {
    /// Whether any per-caller window or budget applies: only then does the
    /// backend track this caller's counters at all (keys without a policy
    /// are unrestricted, exactly as before plan 09).
    #[must_use]
    pub fn tracks_caller(&self) -> bool {
        self.rpm.is_some()
            || self.tpm.is_some()
            || self.rpd.is_some()
            || self.budget_usd_per_day.is_some()
            || !self.windows.is_empty()
    }
}

/// The outcome one reservation settled with.
#[derive(Debug, Clone, Copy)]
pub struct Settlement {
    /// The instant settlement happens at (the wrapper's clock).
    pub now: OffsetDateTime,
    /// Whether the request completed.
    pub succeeded: bool,
    /// The provider-reported total token count, when the attempt produced
    /// usage; charged into the minute window the reservation was made in
    /// and into the bucket of each tokens window current at settlement.
    pub usage_tokens: Option<u64>,
    /// What the provider billed, in micro-USD, when a cost was computable;
    /// charged to the day's spend and into the bucket of each cost window
    /// current at settlement. `None` means unpriced or failed-before-cost:
    /// the reservation release alone is the refund.
    pub charged_usd: Option<MicroUsd>,
}

/// Holds limits, windows, budgets and in-flight counters for the one
/// admission step. Implementations must make each method atomic: a
/// concurrent [`AdmissionBackend::admit`] never observes a half-applied
/// reservation, and a refusal must leave no counter behind.
///
/// [`AdmissionBackend::settle`] is called fire-and-forget from sync code;
/// network-backed implementations may complete asynchronously (for example
/// by spawning the write) but must keep reservations bounded — a lease
/// that is never settled (a crashed replica) must expire on its own so
/// the budget it held is released.
#[async_trait]
pub trait AdmissionBackend: std::fmt::Debug + Send + Sync {
    /// Atomically check every limit in `demand` and commit the
    /// reservation, returning its lease id.
    ///
    /// # Errors
    ///
    /// [`EngineError::RateLimited`] when an rpm/tpm/rpd window or a
    /// requests/tokens budget window is full, [`EngineError::BudgetExhausted`]
    /// when the daily budget or a cost window would be overspent, and
    /// [`EngineError::Overloaded`] when an in-flight cap is saturated. A
    /// refusal leaves none of the other counters moved.
    async fn admit(&self, demand: &ReservationDemand<'_>) -> Result<LeaseId, EngineError>;

    /// Release the reservation and charge the outcome. Called exactly once
    /// per successful `admit`; an unknown lease is logged and ignored. Each
    /// budget window's hold is released into the bucket it was made in and
    /// what the request actually used is charged to the bucket current at
    /// settlement, so nothing is dropped at a boundary.
    fn settle(&self, lease: &LeaseId, settlement: &Settlement);

    /// Move the reservation's in-flight slot to `member`/`model` (failover):
    /// release the old slot, check and acquire the new one, atomically.
    /// When `new_estimate_usd` differs from the reservation's estimate, the
    /// day budget reservation moves by the difference in the same unit:
    /// refused with [`EngineError::BudgetExhausted`] when the grown
    /// reservation would exceed `budget_usd_per_day`, leaving the old slot
    /// and reservation untouched.
    ///
    /// # Errors
    ///
    /// [`EngineError::Overloaded`] when the new member or model is at its
    /// cap, [`EngineError::BudgetExhausted`] when the re-priced reservation
    /// would exceed the budget — in both cases the ladder skips the member
    /// and the old reservation stands.
    #[expect(
        clippy::too_many_arguments,
        reason = "the four slot parameters plus the re-priced estimate and the budget it is \
                  checked against are one atomic move; bundling them would hide a \
                  backend's obligations"
    )]
    async fn rekey(
        &self,
        lease: &LeaseId,
        member: &str,
        model: &str,
        member_cap: Option<u32>,
        model_cap: Option<u32>,
        new_estimate_usd: Option<MicroUsd>,
        budget_usd_per_day: Option<MicroUsd>,
    ) -> Result<(), EngineError>;

    /// Re-price every budget-window hold the lease still carries
    /// (failover): atomically, replace each hold's reserved amount with
    /// the reserved amount of the entry in repriced with the same
    /// (window, scope, metric). A grown hold that would take its
    /// window's spent plus held past the entry's max refuses the whole
    /// move with the metric's usual exhaustion error (the same mapping
    /// `admit` uses through `WindowDemand::exhausted`):
    /// `EngineError::BudgetExhausted` for a cost window,
    /// `EngineError::RateLimited` for token and request windows. Every
    /// hold is left unchanged; the lease record keeps the new amounts,
    /// so settlement releases exactly them. Holds with no matching
    /// entry keep their amount.
    ///
    /// The default fails closed: a backend that tracks budget windows
    /// must implement this rather than silently leave the first member's
    /// hold against a pricier (or unpriced) fallback.
    ///
    /// # Errors
    ///
    /// The metric's usual exhaustion error when a grown hold would
    /// exceed its window's cap (`EngineError::BudgetExhausted` for
    /// cost, `EngineError::RateLimited` for tokens and requests),
    /// `EngineError::Internal` from the default implementation.
    async fn rekey_windows(
        &self,
        _lease: &LeaseId,
        _repriced: &[WindowDemand],
    ) -> Result<(), EngineError> {
        Err(EngineError::Internal(
            "this admission backend cannot re-price budget-window holds on failover".to_owned(),
        ))
    }

    /// Replace the clock this backend reads where a method takes no
    /// instant of its own (the failover re-pricing's day boundary). The
    /// admission wrapper forwards its policy clock here, so a rekey reads
    /// the same instants reserve and settle were handed. The wrapper
    /// applies it at every `PolicyAdmission::over_backend` construction,
    /// so a hot reload that rebuilds the wrapper over a live backend
    /// re-applies the new wrapper's clock, replacing whatever clock the
    /// backend held before. The default ignores it (backends handed
    /// every instant per call, or reading the wall clock for a store
    /// shared across replicas, need no clock).
    fn set_clock(&self, _clock: Arc<dyn Fn() -> OffsetDateTime + Send + Sync>) {}
}

/// Per-minute counters for one caller.
#[derive(Debug, Default)]
struct MinuteWindow {
    minute: i64,
    requests: u64,
    tokens: u64,
    reserved_tokens: u64,
}

/// Per-day counters for one caller.
#[derive(Debug)]
struct DayWindow {
    day: Date,
    requests: u64,
    spent: MicroUsd,
    reserved: MicroUsd,
}

/// Counters of one budget window and scope, for the bucket they were taken
/// in. `tokens` counts tokens and `money` micro-USD; each holds what
/// completed and what in-flight requests reserved.
#[derive(Debug)]
struct WindowCounters {
    bucket: WindowBucket,
    requests: u64,
    tokens: WindowLoad,
    money: WindowLoad,
}

impl WindowCounters {
    fn fresh(bucket: WindowBucket) -> Self {
        Self {
            bucket,
            requests: 0,
            tokens: WindowLoad::default(),
            money: WindowLoad::default(),
        }
    }

    fn load(&self, metric: WindowMetric) -> WindowLoad {
        match metric {
            WindowMetric::Requests => WindowLoad {
                used: self.requests,
                reserved: 0,
            },
            WindowMetric::Tokens => self.tokens,
            WindowMetric::Cost => self.money,
        }
    }
}

/// What one reservation holds in one budget window: only the metrics that
/// settlement releases or charges.
#[derive(Debug)]
struct WindowHold {
    window: LimitWindow,
    scope: Arc<str>,
    bucket: WindowBucket,
    metric: WindowMetric,
    reserved: u64,
}

#[derive(Debug)]
struct KeyState {
    minute: MinuteWindow,
    day: DayWindow,
    /// By window and scope (empty for the whole key).
    windows: HashMap<(LimitWindow, Arc<str>), WindowCounters>,
}

impl KeyState {
    fn fresh(now: OffsetDateTime) -> Self {
        Self {
            minute: MinuteWindow {
                minute: unix_minute(now),
                ..MinuteWindow::default()
            },
            day: DayWindow {
                day: now.date(),
                requests: 0,
                spent: 0,
                reserved: 0,
            },
            windows: HashMap::new(),
        }
    }

    /// Rolls the windows forward when the clock crossed a boundary.
    fn roll(&mut self, now: OffsetDateTime) {
        let minute = unix_minute(now);
        if self.minute.minute != minute {
            self.minute = MinuteWindow {
                minute,
                ..MinuteWindow::default()
            };
        }
        if self.day.day != now.date() {
            self.day = DayWindow {
                day: now.date(),
                requests: 0,
                spent: 0,
                reserved: 0,
            };
        }
        let now = now.unix_timestamp();
        self.windows
            .retain(|_, counters| counters.bucket.start <= now && now < counters.bucket.end);
    }

    /// The counters of one window and scope in `bucket`: a bucket that has
    /// ended starts empty.
    fn window_at(
        &mut self,
        window: LimitWindow,
        scope: &Arc<str>,
        bucket: WindowBucket,
    ) -> &mut WindowCounters {
        match self.windows.entry((window, Arc::clone(scope))) {
            Entry::Occupied(entry) if entry.get().bucket == bucket => entry.into_mut(),
            Entry::Occupied(mut entry) => {
                entry.insert(WindowCounters::fresh(bucket));
                entry.into_mut()
            }
            Entry::Vacant(entry) => entry.insert(WindowCounters::fresh(bucket)),
        }
    }

    /// Settles one hold: it is released into the bucket it was made in, if
    /// that bucket is still current, and what the request used is charged
    /// to the bucket current at settlement.
    fn settle_window(
        &mut self,
        hold: &WindowHold,
        now_bucket: WindowBucket,
        usage_tokens: Option<u64>,
        charged_usd: Option<MicroUsd>,
    ) {
        if let Some(counters) = self
            .windows
            .get_mut(&(hold.window, Arc::clone(&hold.scope)))
            && counters.bucket == hold.bucket
        {
            match hold.metric {
                WindowMetric::Tokens => {
                    counters.tokens.reserved =
                        counters.tokens.reserved.saturating_sub(hold.reserved);
                }
                WindowMetric::Cost => {
                    counters.money.reserved = counters.money.reserved.saturating_sub(hold.reserved);
                }
                WindowMetric::Requests => {}
            }
        }
        let counters = self.window_at(hold.window, &hold.scope, now_bucket);
        match hold.metric {
            WindowMetric::Tokens => {
                if let Some(tokens) = usage_tokens {
                    counters.tokens.used = counters.tokens.used.saturating_add(tokens);
                }
            }
            WindowMetric::Cost => {
                if let Some(charged) = charged_usd {
                    counters.money.used = counters
                        .money
                        .used
                        .saturating_add(u64::try_from(charged.max(0)).unwrap_or(0));
                }
            }
            WindowMetric::Requests => {}
        }
    }
}

/// What one in-process reservation holds, so settlement can release
/// exactly it.
#[derive(Debug)]
struct Lease {
    caller: String,
    member: String,
    model: String,
    minute: i64,
    day: Date,
    reserved_tokens: u64,
    reserved_usd: MicroUsd,
    holds_member_slot: bool,
    holds_model_slot: bool,
    window_holds: Vec<WindowHold>,
}

#[derive(Debug, Default)]
struct State {
    keys: HashMap<String, KeyState>,
    leases: HashMap<String, Lease>,
    inflight_members: HashMap<String, u32>,
    inflight_models: HashMap<(String, String), u32>,
}

/// The default [`AdmissionBackend`]: every counter in one process, behind
/// one `Mutex`, so a reservation is atomic across all four rules. This is
/// exactly the admission state the proxy kept before the replica stores
/// existed; a single node runs on it with no external services. Its budget
/// windows are rebuilt from the usage ledger at startup by
/// [`seed_windows`](crate::seed_windows), since a restart would otherwise
/// start them empty.
pub struct MemoryAdmissionBackend {
    state: std::sync::Mutex<State>,
    next_lease: std::sync::atomic::AtomicU64,
    clock: std::sync::Mutex<Arc<dyn Fn() -> OffsetDateTime + Send + Sync>>,
}

impl std::fmt::Debug for MemoryAdmissionBackend {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MemoryAdmissionBackend")
            .field("state", &self.state)
            .field("next_lease", &self.next_lease)
            .finish_non_exhaustive()
    }
}

impl Default for MemoryAdmissionBackend {
    fn default() -> Self {
        Self {
            state: std::sync::Mutex::new(State::default()),
            next_lease: std::sync::atomic::AtomicU64::new(0),
            clock: std::sync::Mutex::new(Arc::new(OffsetDateTime::now_utc)),
        }
    }
}

impl MemoryAdmissionBackend {
    /// An empty backend.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|poisoned| {
            tracing::warn!("admission backend state poisoned; recovering");
            poisoned.into_inner()
        })
    }

    fn lock_clock(
        &self,
    ) -> std::sync::MutexGuard<'_, Arc<dyn Fn() -> OffsetDateTime + Send + Sync>> {
        self.clock.lock().unwrap_or_else(|poisoned| {
            tracing::warn!("admission backend clock poisoned; recovering");
            poisoned.into_inner()
        })
    }

    fn now(&self) -> OffsetDateTime {
        let clock = Arc::clone(&*self.lock_clock());
        clock()
    }

    /// Seeds one caller's day window with counts read back from durable
    /// state at startup (the usage ledger): today's paid-request count and
    /// spend, so a restart cannot reset a `usd_per_day` budget or an rpd
    /// counter. Only the day window is seeded — minute windows cover 60
    /// seconds, shorter than any restart gap, so rpm/tpm restart empty.
    /// Seeding runs before the server accepts traffic, so the values replace
    /// whatever the fresh window holds.
    pub fn seed_day(&self, now: OffsetDateTime, caller: &str, requests: u64, spent: MicroUsd) {
        let mut state = self.lock();
        let key = state
            .keys
            .entry(caller.to_owned())
            .or_insert_with(|| KeyState::fresh(now));
        key.roll(now);
        key.day.requests = requests;
        key.day.spent = spent;
    }

    /// Starts the bucket `bucket` of one budget window at `usage`, what an
    /// earlier process recorded for it, with nothing reserved in it. For a
    /// backend that has not served yet; it replaces whatever the bucket
    /// held.
    pub fn seed_window(
        &self,
        caller: &str,
        window: LimitWindow,
        scope: &str,
        bucket: WindowBucket,
        usage: WindowUsage,
    ) {
        let mut state = self.lock();
        let started = OffsetDateTime::from_unix_timestamp(bucket.start)
            .unwrap_or_else(|_| OffsetDateTime::now_utc());
        let key = state
            .keys
            .entry(caller.to_owned())
            .or_insert_with(|| KeyState::fresh(started));
        key.windows.insert(
            (window, Arc::from(scope)),
            WindowCounters {
                bucket,
                requests: usage.requests,
                tokens: WindowLoad {
                    used: usage.tokens,
                    reserved: 0,
                },
                money: WindowLoad::money(usage.spent_usd, 0),
            },
        );
    }
}

/// Seconds until the next calendar minute starts.
pub(crate) fn until_next_minute(now: OffsetDateTime) -> Duration {
    let elapsed = now.unix_timestamp().rem_euclid(60);
    Duration::from_secs((60 - elapsed).clamp(1, 60).unsigned_abs())
}

/// Seconds until the next UTC day starts.
pub(crate) fn until_next_day(now: OffsetDateTime) -> Duration {
    let (hours, minutes, seconds) = now.time().as_hms();
    let elapsed = i64::from(hours) * 3600 + i64::from(minutes) * 60 + i64::from(seconds);
    Duration::from_secs((86_400 - elapsed).clamp(1, 86_400).unsigned_abs())
}

pub(crate) fn unix_minute(now: OffsetDateTime) -> i64 {
    now.unix_timestamp().div_euclid(60)
}

fn member_saturated(member: &str, cap: u32) -> EngineError {
    EngineError::Overloaded {
        message: format!("provider \"{member}\" is at its in-flight cap of {cap}"),
        retry_after: Some(Duration::from_secs(1)),
    }
}

fn model_saturated(model: &str, member: &str, cap: u32) -> EngineError {
    EngineError::Overloaded {
        message: format!("model \"{model}\" on \"{member}\" is at its in-flight cap of {cap}"),
        retry_after: Some(Duration::from_secs(1)),
    }
}

#[async_trait]
impl AdmissionBackend for MemoryAdmissionBackend {
    #[expect(
        clippy::too_many_lines,
        reason = "the four rules are checked and committed under one lock; splitting them would scatter the atomic reservation"
    )]
    async fn admit(&self, demand: &ReservationDemand<'_>) -> Result<LeaseId, EngineError> {
        let now = demand.now;
        let now_unix = now.unix_timestamp();
        let mut state = self.lock();
        let State {
            keys,
            leases,
            inflight_members,
            inflight_models,
        } = &mut *state;
        let mut window_buckets = Vec::with_capacity(demand.windows.len());
        for window in demand.windows {
            window_buckets.push((window.clone(), window.bucket_at(now_unix)?));
        }

        if demand.tracks_caller() {
            let key = keys
                .entry(demand.caller.to_owned())
                .or_insert_with(|| KeyState::fresh(now));
            key.roll(now);
            if let Some(rpm) = demand.rpm
                && key.minute.requests >= u64::from(rpm)
            {
                return Err(EngineError::RateLimited {
                    message: format!("rpm limit {rpm} reached for this key"),
                    retry_after: Some(until_next_minute(now)),
                });
            }
            if let Some(rpd) = demand.rpd
                && key.day.requests >= rpd
            {
                return Err(EngineError::RateLimited {
                    message: format!("rpd limit {rpd} reached for this key"),
                    retry_after: Some(until_next_day(now)),
                });
            }
            if let Some(tpm) = demand.tpm {
                let projected = key
                    .minute
                    .tokens
                    .saturating_add(key.minute.reserved_tokens)
                    .saturating_add(demand.reserved_tokens);
                if projected > tpm {
                    return Err(EngineError::RateLimited {
                        message: format!("tpm limit {tpm} would be exceeded for this key"),
                        retry_after: Some(until_next_minute(now)),
                    });
                }
            }
            if let (Some(budget), Some(estimate)) = (demand.budget_usd_per_day, demand.estimate_usd)
            {
                let committed = key.day.spent.saturating_add(key.day.reserved);
                let projected = committed.saturating_add(estimate);
                if projected > budget {
                    return Err(EngineError::BudgetExhausted {
                        message: format!(
                            "daily budget of {} USD would be exceeded for this key (spent {}, \
                             reserved in flight {}, this request {})",
                            from_micro_usd(budget).normalize(),
                            from_micro_usd(key.day.spent).normalize(),
                            from_micro_usd(key.day.reserved).normalize(),
                            from_micro_usd(estimate).normalize(),
                        ),
                        retry_after: Some(until_next_day(now)),
                    });
                }
            }
            // Budget windows, in configured order: the first that would be
            // exceeded names the refusal.
            for (window, bucket) in &window_buckets {
                let counters = key.window_at(window.window, &window.scope, *bucket);
                let load = counters.load(window.metric);
                if window.is_exhausted_by(load) {
                    return Err(window.exhausted(*bucket, now_unix, load));
                }
            }
        }

        // Concurrency caps on the member and its model.
        let model_key = (demand.member.to_owned(), demand.model.to_owned());
        if let Some(cap) = demand.member_cap {
            let inflight = inflight_members.get(demand.member).copied().unwrap_or(0);
            if inflight >= cap {
                return Err(member_saturated(demand.member, cap));
            }
        }
        if let Some(cap) = demand.model_cap {
            let inflight = inflight_models.get(&model_key).copied().unwrap_or(0);
            if inflight >= cap {
                return Err(model_saturated(demand.model, demand.member, cap));
            }
        }

        // Every check passed: commit the whole reservation at once.
        let mut lease = Lease {
            caller: demand.caller.to_owned(),
            member: demand.member.to_owned(),
            model: demand.model.to_owned(),
            minute: unix_minute(now),
            day: now.date(),
            reserved_tokens: 0,
            reserved_usd: 0,
            holds_member_slot: demand.member_cap.is_some(),
            holds_model_slot: demand.model_cap.is_some(),
            window_holds: Vec::new(),
        };
        if demand.tracks_caller()
            && let Some(key) = keys.get_mut(demand.caller)
        {
            key.minute.requests += 1;
            key.day.requests += 1;
            key.minute.reserved_tokens = key
                .minute
                .reserved_tokens
                .saturating_add(demand.reserved_tokens);
            lease.reserved_tokens = demand.reserved_tokens;
            if let (Some(_), Some(estimate)) = (demand.budget_usd_per_day, demand.estimate_usd) {
                key.day.reserved = key.day.reserved.saturating_add(estimate);
                lease.reserved_usd = estimate;
            }
            for (window, bucket) in window_buckets {
                let counters = key.window_at(window.window, &window.scope, bucket);
                match window.metric {
                    WindowMetric::Requests => counters.requests += 1,
                    WindowMetric::Tokens => {
                        counters.tokens.reserved =
                            counters.tokens.reserved.saturating_add(window.reserved);
                    }
                    WindowMetric::Cost => {
                        counters.money.reserved =
                            counters.money.reserved.saturating_add(window.reserved);
                    }
                }
                if window.metric != WindowMetric::Requests {
                    lease.window_holds.push(WindowHold {
                        window: window.window,
                        scope: Arc::clone(&window.scope),
                        bucket,
                        metric: window.metric,
                        reserved: window.reserved,
                    });
                }
            }
        }
        if lease.holds_member_slot {
            *inflight_members
                .entry(demand.member.to_owned())
                .or_insert(0) += 1;
        }
        if lease.holds_model_slot {
            *inflight_models.entry(model_key).or_insert(0) += 1;
        }
        let id = self
            .next_lease
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let lease_id = LeaseId::new(id.to_string());
        leases.insert(lease_id.as_str().to_owned(), lease);
        Ok(lease_id)
    }

    fn settle(&self, lease: &LeaseId, settlement: &Settlement) {
        let now = settlement.now;
        let mut state = self.lock();
        let Some(lease_record) = state.leases.remove(lease.as_str()) else {
            tracing::warn!(
                lease = lease.as_str(),
                "admission settle for an unknown lease; ignoring"
            );
            return;
        };
        if lease_record.holds_member_slot
            && let Some(count) = state.inflight_members.get_mut(&lease_record.member)
        {
            *count = count.saturating_sub(1);
        }
        if lease_record.holds_model_slot
            && let Some(count) = state
                .inflight_models
                .get_mut(&(lease_record.member.clone(), lease_record.model.clone()))
        {
            *count = count.saturating_sub(1);
        }
        let Some(key) = state.keys.get_mut(&lease_record.caller) else {
            return;
        };
        key.roll(now);
        // Tokens: release the estimate and charge the provider-reported
        // total, but only into the minute the request was admitted in — a
        // window that already rolled over has no limit left to protect.
        if key.minute.minute == lease_record.minute {
            key.minute.reserved_tokens = key
                .minute
                .reserved_tokens
                .saturating_sub(lease_record.reserved_tokens);
            if let Some(tokens) = settlement.usage_tokens {
                key.minute.tokens = key.minute.tokens.saturating_add(tokens);
            }
        }
        // Money: release the reservation from the day it was made (if that
        // day is still current) and charge what the provider billed to
        // today — spend is never dropped at a midnight boundary.
        if key.day.day == lease_record.day {
            key.day.reserved = key
                .day
                .reserved
                .saturating_sub(lease_record.reserved_usd)
                .max(0);
        }
        if let Some(charged) = settlement.charged_usd {
            key.day.spent = key.day.spent.saturating_add(charged);
        }
        for hold in &lease_record.window_holds {
            match hold.window.bucket_containing(now.unix_timestamp()) {
                Some(bucket) => key.settle_window(
                    hold,
                    bucket,
                    settlement.usage_tokens,
                    settlement.charged_usd,
                ),
                None => tracing::warn!(
                    window = %hold.window,
                    caller = %lease_record.caller,
                    "admission settle: the bucket current now cannot be placed on the calendar; \
                     the hold is released and the usage is not charged to its window"
                ),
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
        let mut state = self.lock();
        let (
            old_member,
            old_model,
            held_member_slot,
            held_model_slot,
            caller,
            lease_day,
            old_reserved,
        ) = {
            let Some(lease_record) = state.leases.get(lease.as_str()) else {
                tracing::warn!(
                    lease = lease.as_str(),
                    "admission rekey for an unknown lease; ignoring"
                );
                return Ok(());
            };
            if lease_record.member == member && lease_record.model == model {
                return Ok(());
            }
            (
                lease_record.member.clone(),
                lease_record.model.clone(),
                lease_record.holds_member_slot,
                lease_record.holds_model_slot,
                lease_record.caller.clone(),
                lease_record.day,
                lease_record.reserved_usd,
            )
        };
        if let Some(cap) = member_cap {
            let inflight = state.inflight_members.get(member).copied().unwrap_or(0);
            if inflight >= cap {
                return Err(member_saturated(member, cap));
            }
        }
        if let Some(cap) = model_cap {
            let key = (member.to_owned(), model.to_owned());
            let inflight = state.inflight_models.get(&key).copied().unwrap_or(0);
            if inflight >= cap {
                return Err(model_saturated(model, member, cap));
            }
        }
        // Re-price the day reservation before any counter moves (fix 05-7):
        // a refusal here leaves the old member's slot and reservation
        // standing. The lease's reservation only counts against the day it
        // was made on (the same rule settlement releases it by).
        if let Some(new) = new_estimate_usd {
            let now = self.now();
            if let Some(key) = state.keys.get_mut(&caller)
                && key.day.day == lease_day
                && lease_day == now.date()
            {
                let without = key.day.reserved.saturating_sub(old_reserved);
                let projected = without.saturating_add(new);
                if let Some(budget) = budget_usd_per_day
                    && new > old_reserved
                    && key.day.spent.saturating_add(projected) > budget
                {
                    return Err(EngineError::BudgetExhausted {
                        message: format!(
                            "daily budget of {} USD would be exceeded for this key (spent {}, \
                             reserved in flight {}, this request {})",
                            from_micro_usd(budget).normalize(),
                            from_micro_usd(key.day.spent).normalize(),
                            from_micro_usd(without).normalize(),
                            from_micro_usd(new).normalize(),
                        ),
                        retry_after: Some(until_next_day(now)),
                    });
                }
                key.day.reserved = projected;
            }
            if let Some(lease_record) = state.leases.get_mut(lease.as_str()) {
                lease_record.reserved_usd = new;
            }
        }
        if held_member_slot && let Some(count) = state.inflight_members.get_mut(&old_member) {
            *count = count.saturating_sub(1);
        }
        if held_model_slot
            && let Some(count) = state.inflight_models.get_mut(&(old_member, old_model))
        {
            *count = count.saturating_sub(1);
        }
        if let Some(lease_record) = state.leases.get_mut(lease.as_str()) {
            lease_record.member = member.to_owned();
            lease_record.model = model.to_owned();
            lease_record.holds_member_slot = member_cap.is_some();
            lease_record.holds_model_slot = model_cap.is_some();
        }
        if member_cap.is_some() {
            *state.inflight_members.entry(member.to_owned()).or_insert(0) += 1;
        }
        if model_cap.is_some() {
            *state
                .inflight_models
                .entry((member.to_owned(), model.to_owned()))
                .or_insert(0) += 1;
        }
        Ok(())
    }

    fn set_clock(&self, clock: Arc<dyn Fn() -> OffsetDateTime + Send + Sync>) {
        *self.lock_clock() = clock;
    }

    async fn rekey_windows(
        &self,
        lease: &LeaseId,
        repriced: &[WindowDemand],
    ) -> Result<(), EngineError> {
        let now_unix = self.now().unix_timestamp();
        let mut state = self.lock();
        let State { keys, leases, .. } = &mut *state;
        let (caller, holds) = {
            let Some(lease_record) = leases.get(lease.as_str()) else {
                tracing::warn!(
                    lease = lease.as_str(),
                    "admission rekey_windows for an unknown lease; ignoring"
                );
                return Ok(());
            };
            let holds: Vec<(LimitWindow, Arc<str>, WindowBucket, WindowMetric, u64)> = lease_record
                .window_holds
                .iter()
                .map(|hold| {
                    (
                        hold.window,
                        Arc::clone(&hold.scope),
                        hold.bucket,
                        hold.metric,
                        hold.reserved,
                    )
                })
                .collect();
            (lease_record.caller.clone(), holds)
        };
        let replacement = |window: LimitWindow,
                           scope: &Arc<str>,
                           metric: WindowMetric|
         -> Option<&WindowDemand> {
            repriced.iter().find(|entry| {
                entry.window == window
                    && entry.scope.as_ref() == scope.as_ref()
                    && entry.metric == metric
            })
        };
        // Check every growth before any counter moves, so a refusal
        // leaves every hold unchanged.
        for (window, scope, bucket, metric, old_reserved) in &holds {
            let Some(entry) = replacement(*window, scope, *metric) else {
                continue;
            };
            if entry.reserved <= *old_reserved {
                continue;
            }
            let load = keys
                .get(&caller)
                .and_then(|key| key.windows.get(&(*window, Arc::clone(scope))))
                .filter(|counters| counters.bucket == *bucket)
                .map_or_else(WindowLoad::default, |counters| counters.load(*metric));
            let growth = WindowDemand {
                window: *window,
                scope: Arc::clone(scope),
                metric: *metric,
                max: entry.max,
                reserved: entry.reserved - *old_reserved,
            };
            if growth.is_exhausted_by(load) {
                let adjusted = WindowLoad {
                    used: load.used,
                    reserved: load.reserved.saturating_sub(*old_reserved),
                };
                return Err(entry.exhausted(*bucket, now_unix, adjusted));
            }
        }
        for (index, (window, scope, bucket, metric, old_reserved)) in holds.iter().enumerate() {
            let Some(entry) = replacement(*window, scope, *metric) else {
                continue;
            };
            let new_reserved = entry.reserved;
            if new_reserved == *old_reserved {
                continue;
            }
            if let Some(key) = keys.get_mut(&caller)
                && let Some(counters) = key.windows.get_mut(&(*window, Arc::clone(scope)))
                && counters.bucket == *bucket
            {
                match metric {
                    WindowMetric::Tokens => {
                        counters.tokens.reserved = counters
                            .tokens
                            .reserved
                            .saturating_sub(*old_reserved)
                            .saturating_add(new_reserved);
                    }
                    WindowMetric::Cost => {
                        counters.money.reserved = counters
                            .money
                            .reserved
                            .saturating_sub(*old_reserved)
                            .saturating_add(new_reserved);
                    }
                    WindowMetric::Requests => {}
                }
            }
            if let Some(lease_record) = leases.get_mut(lease.as_str())
                && let Some(hold) = lease_record.window_holds.get_mut(index)
            {
                hold.reserved = new_reserved;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn demand_at<'a>(now: OffsetDateTime, windows: &'a [WindowDemand]) -> ReservationDemand<'a> {
        ReservationDemand {
            now,
            caller: "key",
            member: "a",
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

    fn cost_demand(window: LimitWindow, max: u64, reserved: u64) -> WindowDemand {
        WindowDemand {
            window,
            scope: Arc::from(""),
            metric: WindowMetric::Cost,
            max,
            reserved,
        }
    }

    fn settle_failed(backend: &MemoryAdmissionBackend, lease: &LeaseId, now: OffsetDateTime) {
        backend.settle(
            lease,
            &Settlement {
                now,
                succeeded: false,
                usage_tokens: None,
                charged_usd: None,
            },
        );
    }

    #[tokio::test]
    async fn rekey_windows_growth_refusal_shrink_and_restore_are_atomic() {
        let backend = MemoryAdmissionBackend::new();
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("a fixed instant");
        let held = cost_demand(LimitWindow::Day, 100_000, 10_000);
        let lease = backend
            .admit(&demand_at(now, std::slice::from_ref(&held)))
            .await
            .expect("the first hold fits");

        // Growth past the cap is refused and changes nothing: a probe
        // holding exactly the remaining 90_000 still fits beside the
        // original 10_000 hold.
        let refused = backend
            .rekey_windows(&lease, &[cost_demand(LimitWindow::Day, 100_000, 200_000)])
            .await
            .expect_err("growth past the cap must refuse");
        assert!(matches!(refused, EngineError::BudgetExhausted { .. }));
        let probe = backend
            .admit(&demand_at(
                now,
                &[cost_demand(LimitWindow::Day, 100_000, 90_000)],
            ))
            .await
            .expect("the refused growth left the original hold unchanged");
        settle_failed(&backend, &probe, now);

        // Shrink, then restore the original amount: both always succeed,
        // and the restored hold is what a probe measures against.
        backend
            .rekey_windows(&lease, &[cost_demand(LimitWindow::Day, 100_000, 5_000)])
            .await
            .expect("a shrink always succeeds");
        let probe = backend
            .admit(&demand_at(
                now,
                &[cost_demand(LimitWindow::Day, 100_000, 95_000)],
            ))
            .await
            .expect("the shrunk hold leaves the full remainder");
        settle_failed(&backend, &probe, now);
        backend
            .rekey_windows(&lease, std::slice::from_ref(&held))
            .await
            .expect("restoring the original hold succeeds");

        // Grow within the cap, then settle: the lease record carries the
        // new amount, so settlement releases all 30_000 of it and the
        // whole window is free again.
        backend
            .rekey_windows(&lease, &[cost_demand(LimitWindow::Day, 100_000, 30_000)])
            .await
            .expect("growth within the cap succeeds");
        settle_failed(&backend, &lease, now);
        let probe = backend
            .admit(&demand_at(
                now,
                &[cost_demand(LimitWindow::Day, 100_000, 100_000)],
            ))
            .await
            .expect("settlement released the re-priced hold in full");
        settle_failed(&backend, &probe, now);
    }

    #[tokio::test]
    async fn rekey_windows_refuses_the_whole_move_when_any_window_would_overflow() {
        let backend = MemoryAdmissionBackend::new();
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("a fixed instant");
        let day = cost_demand(LimitWindow::Day, 100_000, 10_000);
        let week = cost_demand(LimitWindow::Week, 50_000, 10_000);
        let lease = backend
            .admit(&demand_at(now, &[day.clone(), week.clone()]))
            .await
            .expect("both holds fit");

        // The day growth fits its own window but the week growth does
        // not: the day hold must not move either.
        let refused = backend
            .rekey_windows(
                &lease,
                &[
                    cost_demand(LimitWindow::Day, 100_000, 90_000),
                    cost_demand(LimitWindow::Week, 50_000, 60_000),
                ],
            )
            .await
            .expect_err("the week window refuses the move");
        assert!(matches!(refused, EngineError::BudgetExhausted { .. }));

        // A probe day hold of 20_000 fits beside the untouched 10_000
        // (it would not beside a moved 90_000), and a week probe of
        // 40_000 fills its window exactly.
        let probe = backend
            .admit(&demand_at(
                now,
                &[
                    cost_demand(LimitWindow::Day, 100_000, 20_000),
                    cost_demand(LimitWindow::Week, 50_000, 40_000),
                ],
            ))
            .await
            .expect("no hold moved");
        settle_failed(&backend, &probe, now);
        settle_failed(&backend, &lease, now);
    }

    #[test]
    fn micro_usd_conversion_round_trips_within_scale() {
        let amount = Decimal::new(1_234_567, 6); // 1.234567 USD
        let micros = to_micro_usd(amount);
        assert_eq!(micros, 1_234_567);
        assert_eq!(from_micro_usd(micros).normalize(), amount.normalize());
    }

    #[test]
    fn micro_usd_conversion_saturates_instead_of_overflowing() {
        let huge = Decimal::from(i64::MAX) * Decimal::from(10);
        assert_eq!(to_micro_usd(huge), MicroUsd::MAX);
        let tiny = Decimal::from(i64::MIN) * Decimal::from(10);
        assert_eq!(to_micro_usd(tiny), MicroUsd::MIN);
    }

    #[test]
    fn micro_usd_truncates_sub_micro_amounts_downward() {
        let amount = Decimal::new(15_005, 5); // 0.15005 USD
        assert_eq!(to_micro_usd(amount), 150_050);
        // 0.1500005 USD truncates to 0.150000.
        let sub = Decimal::new(1_500_005, 7);
        assert_eq!(to_micro_usd(sub), 150_000);
    }
}
