//! The one admission step (plan 05 steps 3-7, backlog 6/18/30, conflicts 2
//! and 8): per-key allowlists, rate windows, spend budgets and concurrency
//! caps decided in one place, reserve-then-settle.
//!
//! The rules:
//!
//! - **Allowlists** (step 3). A key with `allow_models` may only run a model
//!   matching one of its globs (the requested name or the upstream name);
//!   with `allow_providers`, only a matching route. A restricted key whose
//!   request names no model fails closed. Refusals are 403. The engine asks
//!   at pipeline slot 2, through [`Admission::authorize`] — ahead of the
//!   idempotency replay, the cache and single-flight, so a key restricted
//!   at runtime is not served an answer stored for it earlier — and
//!   `reserve` checks again.
//! - **Windows** (step 5). `rpm` and `rpd` count admitted requests per
//!   calendar minute and UTC day; `tpm` counts tokens per calendar minute —
//!   the input estimate plus `max_tokens` is reserved at admission and
//!   replaced by the provider-reported total at settlement. Refusals are 429
//!   with `Retry-After` set to the window's reset.
//! - **Budget windows**. A key may carry further limits, each a period
//!   (`day`, `week`, `month`, a cycle of N days or N hours from the unix
//!   epoch), a metric (`requests`, `tokens`, `cost`) and a maximum,
//!   optionally scoped to model globs matched against the requested name.
//!   A request must fit every window that counts it; the first that would
//!   be exceeded refuses it (429 for requests and tokens, 402 for cost)
//!   with `Retry-After` set to the window's next boundary. A request with
//!   no token estimate (a route without one) reserves nothing, and is
//!   still refused once the window is over.
//! - **Budgets** (step 4). A key with `usd_per_day` reserves its estimated
//!   cost (input estimate plus `max_tokens`, or the key's
//!   `assumed_max_output_tokens`, at the member's pricing) before egress.
//!   Admission requires `spent + reserved_in_flight + estimate <= budget`,
//!   so concurrent requests cannot overspend the budget by more than what
//!   is reserved. A model with no pricing cannot be estimated and goes to
//!   the key's explicit `unestimatable` policy: reject (402), or reserve a
//!   fixed amount. Refusals are 402.
//! - **What counts** (step 6). At settlement the reservation is released
//!   and the budget is charged exactly what the provider billed: the
//!   engine-computed cost of the usage the serving attempt reported —
//!   including a response the proxy's own guards then refused, which the
//!   provider billed all the same. A request that fails before any usage
//!   charges nothing (the reservation is simply released: the refund).
//!   Cache hits never reach `reserve`, so they charge nothing. Unpriced
//!   usage cannot be charged and is logged.
//! - **Concurrency** (step 7). `[provider.concurrency]` caps in-flight
//!   requests per member and per upstream model; a saturated cap answers
//!   503 with a one-second `Retry-After`, never 429, because capacity
//!   shedding misread as rate limiting arms hour-long client backoff
//!   ladders. The slot is held from admission to settlement, and moves
//!   with the ladder: at each failover the slot is re-keyed to (and the
//!   cap checked against) the member about to serve, so a capped member
//!   is capped however the request reaches it. The same failover
//!   re-checks the model allowlist against the new member's upstream
//!   model and re-prices every cost-window hold at that member's rates
//!   (402 when a grown hold no longer fits), so a pricier or unpriced
//!   fallback is never served against the first member's reservation.
//!
//! Since plan 09 the counters live behind one
//! [`AdmissionBackend`](crate::admission_backend::AdmissionBackend): the
//! in-process [`MemoryAdmissionBackend`](crate::admission_backend::MemoryAdmissionBackend)
//! by default, or a shared store from the optional
//! `llm-proxy-store-redis` / `llm-proxy-store-postgres` crates, so replicas
//! enforce one budget between them. This type holds only the rules; every
//! check-and-commit stays atomic inside the backend.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use llm_proxy_core::{
    AuthConfig, BudgetWindow, ClientKeySpec, KeyBudgetConfig, KeyWindowLimits, ModelPricing,
    ProviderRegistry, UnestimatableCostPolicy, WindowMetric, WindowPeriod, glob_match,
};
use llm_proxy_protocol::core::Usage;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use time::OffsetDateTime;

use crate::admission_backend::{
    AdmissionBackend, LimitWindow, MemoryAdmissionBackend, MicroUsd, ReservationDemand, Settlement,
    WindowDemand, WindowUsage, to_micro_usd, unplaced_window,
};
use crate::error::EngineError;
use crate::traits::{Admission, AdmissionClaim, AdmissionOutcome, AdmissionTicket};

/// One key's admission policy, as configured.
#[derive(Debug, Clone, Default)]
pub struct KeyPolicy {
    /// Model globs this key may run; empty allows all.
    pub allow_models: Vec<String>,
    /// Route (provider or pool) globs this key may address; empty allows all.
    pub allow_providers: Vec<String>,
    /// Rate windows.
    pub limits: KeyWindowLimits,
    /// Spend budget.
    pub budget: Option<KeyBudgetConfig>,
    /// Further budget windows, in configured order.
    pub windows: Vec<WindowRule>,
}

impl KeyPolicy {
    fn restricts_anything(&self) -> bool {
        !self.allow_models.is_empty()
            || !self.allow_providers.is_empty()
            || self.limits != KeyWindowLimits::default()
            || self.budget.is_some()
            || !self.windows.is_empty()
    }
}

/// One budget window of a key, as admission enforces it.
#[derive(Debug, Clone)]
pub struct WindowRule {
    window: LimitWindow,
    /// The model globs joined by commas, or empty for the whole key: what
    /// the counters are kept under.
    scope: Arc<str>,
    metric: WindowMetric,
    /// In the metric's unit: requests, tokens, or micro-USD for cost.
    max: u64,
    models: Vec<String>,
}

impl WindowRule {
    /// A window capping `metric` at `max` per `window`, over every model
    /// or over `models`. `max` is a number of requests or tokens, or
    /// micro-USD for cost.
    #[must_use]
    pub fn new(window: LimitWindow, metric: WindowMetric, max: u64, models: Vec<String>) -> Self {
        Self {
            window,
            scope: models.join(",").into(),
            metric,
            max,
            models,
        }
    }

    /// The window as configuration states it. A cycle length left out is
    /// one day or one hour: config validation refuses the omission, and a
    /// window built in code still gets the shortest cycle it could mean.
    #[must_use]
    pub fn from_config(window: &BudgetWindow) -> Self {
        let cycle = |length: Option<u32>, unit: u64| u64::from(length.unwrap_or(1).max(1)) * unit;
        let period = match window.period {
            WindowPeriod::Day => LimitWindow::Day,
            WindowPeriod::Week => LimitWindow::Week,
            WindowPeriod::Month => LimitWindow::Month,
            WindowPeriod::Days => LimitWindow::Cycle {
                seconds: cycle(window.days, 86_400),
            },
            WindowPeriod::Hours => LimitWindow::Cycle {
                seconds: cycle(window.hours, 3_600),
            },
        };
        // A cap below one unit (or negative, which validation refuses)
        // truncates to zero and refuses everything: fail closed.
        let max = if window.metric == WindowMetric::Cost {
            u64::try_from(to_micro_usd(window.max)).unwrap_or(0)
        } else {
            window.max.trunc().to_u64().unwrap_or(0)
        };
        Self::new(period, window.metric, max, window.models.clone())
    }

    /// Whether a request for `requested_model` counts against the window:
    /// every request for an unscoped window, a matching one otherwise. A
    /// request naming no model matches no scoped window.
    #[must_use]
    pub fn counts(&self, requested_model: &str) -> bool {
        allowed_by(&self.models, requested_model, "")
    }
}

/// A member's in-flight caps.
#[derive(Debug, Clone, Default)]
struct MemberCaps {
    total: Option<u32>,
    models: HashMap<String, u32>,
}

type Clock = Arc<dyn Fn() -> OffsetDateTime + Send + Sync>;

/// Output tokens assumed for a cost estimate when the request sets no
/// `max_tokens` and the key has no budget block to say otherwise.
const DEFAULT_ASSUMED_MAX_OUTPUT_TOKENS: u64 = 4096;

/// The tokens a settled usage charges against token windows: the prompt
/// plus the total output. `output_tokens` already includes its reasoning
/// subset (see [`Usage`]), so reasoning is never added on top; the cache
/// counts are added because `input_tokens` is net of cache.
fn total_tokens(usage: &Usage) -> u64 {
    let parts = [
        usage.input_tokens,
        usage.output_tokens,
        usage.cache_creation_input_tokens.unwrap_or(0),
        usage.cache_read_input_tokens.unwrap_or(0),
    ];
    parts
        .into_iter()
        .map(|count| u64::try_from(count).unwrap_or(0))
        .sum()
}

/// Whether `value` (or `alternate`) matches any glob; an empty list allows
/// everything, and a restricted list with nothing to match fails closed.
fn allowed_by(globs: &[String], value: &str, alternate: &str) -> bool {
    if globs.is_empty() {
        return true;
    }
    [value, alternate]
        .into_iter()
        .filter(|candidate| !candidate.is_empty())
        .any(|candidate| globs.iter().any(|glob| glob_match(glob, candidate)))
}

/// Lock the estimate a lease currently holds. The guard is only ever
/// held to copy or replace the value — never across an `.await` — and a
/// poisoned lock recovers its value rather than panicking the ladder.
fn lock_held_estimate(ticket: &AdmissionTicket) -> MutexGuard<'_, Option<MicroUsd>> {
    ticket.held_estimate_usd.lock().unwrap_or_else(|poisoned| {
        tracing::warn!("admission ticket held-estimate lock poisoned; recovering");
        poisoned.into_inner()
    })
}

/// The estimate the ticket's lease currently holds: the tracked hold a
/// successful re-price last set, falling back to the immutable
/// reserve-time estimate on a hand-built ticket that never tracked one.
fn held_estimate(ticket: &AdmissionTicket) -> Option<MicroUsd> {
    (*lock_held_estimate(ticket)).or(ticket.estimated_usd)
}

/// Record the estimate the ticket's lease now holds, after a successful
/// cost-window re-price or a compensation restore moved the holds.
fn set_held_estimate(ticket: &AdmissionTicket, estimate: Option<MicroUsd>) {
    *lock_held_estimate(ticket) = estimate;
}

/// The ticket's window demands with every cost entry's reserved amount
/// replaced by `cost_reserved` (unchanged when `None`): the shape both
/// a failover re-price and its compensation restore take.
fn window_demands_with_cost(
    ticket: &AdmissionTicket,
    cost_reserved: Option<MicroUsd>,
) -> Vec<WindowDemand> {
    ticket
        .window_demands
        .iter()
        .map(|demand| {
            let mut demand = demand.clone();
            if demand.metric == WindowMetric::Cost
                && let Some(estimate) = cost_reserved
            {
                demand.reserved = u64::try_from(estimate).unwrap_or(0);
            }
            demand
        })
        .collect()
}

/// The configured [`Admission`]: allowlists, windows, budgets and
/// concurrency caps from `[auth.clients]` and `[provider.concurrency]`,
/// with the counters held by an [`AdmissionBackend`].
pub struct PolicyAdmission {
    keys: HashMap<String, KeyPolicy>,
    pricing: HashMap<(String, String), ModelPricing>,
    caps: HashMap<String, MemberCaps>,
    clock: Clock,
    backend: Arc<dyn AdmissionBackend>,
}

impl std::fmt::Debug for PolicyAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PolicyAdmission")
            .field("keys", &self.keys.keys().collect::<Vec<_>>())
            .field("priced_models", &self.pricing.len())
            .field("capped_members", &self.caps.keys().collect::<Vec<_>>())
            .field("backend", &self.backend)
            .finish_non_exhaustive()
    }
}

impl PolicyAdmission {
    /// Builds the admission step from the auth section (per-key policies)
    /// and the provider registry (pricing for estimates, concurrency caps),
    /// keeping its counters in this process.
    #[must_use]
    pub fn from_config(auth: &AuthConfig, providers: &ProviderRegistry) -> Self {
        Self::over_config_backend(auth, providers, Arc::new(MemoryAdmissionBackend::new()))
    }

    /// Builds from the same config surfaces [`PolicyAdmission::from_config`]
    /// reads, over an [`AdmissionBackend`] — what a replica deployment
    /// (plan 09 step 1) builds: identical rules, shared counters.
    #[must_use]
    pub fn over_config_backend(
        auth: &AuthConfig,
        providers: &ProviderRegistry,
        backend: Arc<dyn AdmissionBackend>,
    ) -> Self {
        let keys = auth
            .clients
            .iter()
            .filter_map(|(id, spec)| match spec {
                ClientKeySpec::Verifier(_) => None,
                ClientKeySpec::Policy {
                    allow_models,
                    allow_providers,
                    limits,
                    budget,
                    windows,
                    ..
                } => Some((
                    id.clone(),
                    KeyPolicy {
                        allow_models: allow_models.clone(),
                        allow_providers: allow_providers.clone(),
                        limits: limits.clone().unwrap_or_default(),
                        budget: budget.clone(),
                        windows: windows.iter().map(WindowRule::from_config).collect(),
                    },
                )),
            })
            .collect();
        let mut pricing = HashMap::new();
        let mut caps: HashMap<String, (Option<u32>, HashMap<String, u32>)> = HashMap::new();
        for provider in providers.iter() {
            for (model, price) in &provider.pricing {
                pricing.insert(
                    (provider.name.clone(), model.as_str().to_owned()),
                    price.clone(),
                );
            }
            if let Some(concurrency) = &provider.concurrency {
                caps.insert(
                    provider.name.clone(),
                    (
                        concurrency.total,
                        concurrency
                            .models
                            .iter()
                            .map(|(model, cap)| (model.as_str().to_owned(), *cap))
                            .collect(),
                    ),
                );
            }
        }
        Self::over_backend(keys, pricing, caps, backend)
    }

    /// Builds from explicit parts: per-key policies, `(member, model)`
    /// pricing, and per-member `(total, per-model)` caps.
    #[must_use]
    pub fn new(
        keys: HashMap<String, KeyPolicy>,
        pricing: HashMap<(String, String), ModelPricing>,
        caps: HashMap<String, (Option<u32>, HashMap<String, u32>)>,
    ) -> Self {
        Self::over_backend(keys, pricing, caps, Arc::new(MemoryAdmissionBackend::new()))
    }

    /// Builds with the counters held by an [`AdmissionBackend`] — the
    /// replica path (plan 09 step 1): a shared backend makes two instances
    /// enforce one budget between them. The rules stay here.
    #[must_use]
    pub fn over_backend(
        keys: HashMap<String, KeyPolicy>,
        pricing: HashMap<(String, String), ModelPricing>,
        caps: HashMap<String, (Option<u32>, HashMap<String, u32>)>,
        backend: Arc<dyn AdmissionBackend>,
    ) -> Self {
        let clock: Clock = Arc::new(OffsetDateTime::now_utc);
        backend.set_clock(Arc::clone(&clock));
        Self {
            keys,
            pricing,
            caps: caps
                .into_iter()
                .map(|(member, (total, models))| (member, MemberCaps { total, models }))
                .collect(),
            clock,
            backend,
        }
    }

    /// The backend holding this admission's counters (the shared store a
    /// replica deployment was built with).
    #[must_use]
    pub fn backend(&self) -> &Arc<dyn AdmissionBackend> {
        &self.backend
    }

    /// Replace the clock the windows read (tests drive it by hand).
    #[must_use]
    pub fn with_clock(
        mut self,
        clock: impl Fn() -> OffsetDateTime + Send + Sync + 'static,
    ) -> Self {
        let clock: Clock = Arc::new(clock);
        self.backend.set_clock(Arc::clone(&clock));
        self.clock = clock;
        self
    }

    /// Whether this step would ever refuse anything: `false` when no key
    /// carries a policy and no provider a cap, so a builder can keep the
    /// allow-all default.
    #[must_use]
    pub fn is_noop(&self) -> bool {
        self.keys
            .values()
            .all(|policy| !policy.restricts_anything())
            && self.caps.is_empty()
    }

    /// The reservation a request needs for its cost, or the refusal the
    /// key's unestimatable policy dictates for a model with no pricing.
    fn estimate_usd(
        &self,
        claim: &AdmissionClaim<'_>,
        unestimatable: &UnestimatableCostPolicy,
        assumed_max_output_tokens: u64,
    ) -> Result<MicroUsd, EngineError> {
        let Some(price) = self
            .pricing
            .get(&(claim.member.to_owned(), claim.model.to_owned()))
        else {
            return match unestimatable {
                UnestimatableCostPolicy::Reject => Err(EngineError::BudgetExhausted {
                    message: format!(
                        "cost of model \"{}\" on \"{}\" cannot be estimated (no pricing) and the key's policy rejects unestimatable requests",
                        claim.model, claim.member
                    ),
                    retry_after: None,
                }),
                UnestimatableCostPolicy::ReserveUsd { usd } => Ok(to_micro_usd(*usd)),
            };
        };
        let output = claim.max_output_tokens.unwrap_or(assumed_max_output_tokens);
        let input_cost = Decimal::from(claim.estimated_input_tokens)
            .checked_mul(price.input)
            .unwrap_or(Decimal::MAX);
        let output_cost = Decimal::from(output)
            .checked_mul(price.output)
            .unwrap_or(Decimal::MAX);
        Ok(to_micro_usd(
            input_cost.checked_add(output_cost).unwrap_or(Decimal::MAX),
        ))
    }

    fn caps_for(&self, member: &str, model: &str) -> (Option<u32>, Option<u32>) {
        let caps = self.caps.get(member);
        (
            caps.and_then(|c| c.total),
            caps.and_then(|c| c.models.get(model).copied()),
        )
    }

    /// The per-key allowlist verdict for one claim: a key with a policy may
    /// only run a model and address a route its globs match. Reads config
    /// only; no counter moves.
    fn check_allowlists(&self, claim: &AdmissionClaim<'_>) -> Result<(), EngineError> {
        let Some(policy) = self.keys.get(claim.caller) else {
            return Ok(());
        };
        if !allowed_by(&policy.allow_models, claim.requested_model, claim.model) {
            return Err(EngineError::Forbidden(
                if claim.requested_model.is_empty() && claim.model.is_empty() {
                    "this key is restricted to specific models and the request names none"
                        .to_owned()
                } else {
                    format!(
                        "this key may not use model \"{}\"",
                        if claim.requested_model.is_empty() {
                            claim.model
                        } else {
                            claim.requested_model
                        }
                    )
                },
            ));
        }
        if !allowed_by(&policy.allow_providers, claim.provider, "") {
            return Err(EngineError::Forbidden(format!(
                "this key may not use provider \"{}\"",
                claim.provider
            )));
        }
        Ok(())
    }
}

#[async_trait]
impl Admission for PolicyAdmission {
    async fn authorize(&self, claim: &AdmissionClaim<'_>) -> Result<(), EngineError> {
        self.check_allowlists(claim)
    }

    async fn reserve(&self, claim: &AdmissionClaim<'_>) -> Result<AdmissionTicket, EngineError> {
        let now = (self.clock)();
        let policy = self.keys.get(claim.caller);

        // Allowlists again, before any accounting: the engine asks at slot 2
        // (`authorize`), but callers that reserve directly — the
        // endpoint-family routes, the MCP gateway — never do.
        self.check_allowlists(claim)?;

        // Cost is estimated before any counter moves: it reads only config.
        // A cost window takes the key's budget policy when it has one, and
        // fails closed otherwise.
        let budget = policy.and_then(|p| p.budget.as_ref());
        let (unestimatable, assumed_max_output_tokens) = budget.map_or(
            (
                &UnestimatableCostPolicy::Reject,
                DEFAULT_ASSUMED_MAX_OUTPUT_TOKENS,
            ),
            |budget| (&budget.unestimatable, budget.assumed_max_output_tokens),
        );
        let cost_window = policy.is_some_and(|p| {
            p.windows.iter().any(|window| {
                window.metric == WindowMetric::Cost && window.counts(claim.requested_model)
            })
        });
        let estimate_usd = if budget.is_some() || cost_window {
            Some(self.estimate_usd(claim, unestimatable, assumed_max_output_tokens)?)
        } else {
            None
        };
        let budget_usd_per_day = budget.map(|budget| to_micro_usd(budget.usd_per_day));
        let reserved_tokens = claim
            .estimated_input_tokens
            .saturating_add(claim.max_output_tokens.unwrap_or(0));

        let limits = policy.map_or(KeyWindowLimits::default(), |p| p.limits.clone());
        let (member_cap, model_cap) = self.caps_for(claim.member, claim.model);
        // Every window that counts the requested model, in configured
        // order. Windows configured alike (one period, scope and metric)
        // share a counter, so they are one demand at the tightest of their
        // caps: taken separately they would reserve twice over.
        let mut windows: Vec<WindowDemand> = Vec::new();
        for rule in policy
            .into_iter()
            .flat_map(|p| p.windows.iter())
            .filter(|rule| rule.counts(claim.requested_model))
        {
            let alike = windows.iter_mut().find(|seen| {
                seen.window == rule.window
                    && seen.scope.as_ref() == rule.scope.as_ref()
                    && seen.metric == rule.metric
            });
            match alike {
                Some(seen) => seen.max = seen.max.min(rule.max),
                None => windows.push(WindowDemand {
                    window: rule.window,
                    scope: Arc::clone(&rule.scope),
                    metric: rule.metric,
                    max: rule.max,
                    reserved: match rule.metric {
                        WindowMetric::Requests => 1,
                        WindowMetric::Tokens => reserved_tokens,
                        WindowMetric::Cost => u64::try_from(estimate_usd.unwrap_or(0)).unwrap_or(0),
                    },
                }),
            }
        }
        let demand = ReservationDemand {
            now,
            caller: claim.caller,
            member: claim.member,
            model: claim.model,
            rpm: limits.rpm,
            tpm: limits.tpm,
            rpd: limits.rpd,
            budget_usd_per_day,
            estimate_usd,
            reserved_tokens,
            member_cap,
            model_cap,
            windows: &windows,
        };
        let lease = self.backend.admit(&demand).await?;
        Ok(AdmissionTicket {
            reserved: Some(reserved_tokens),
            lease: Some(lease),
            caller: Some(claim.caller.to_owned()),
            requested_model: Some(claim.requested_model.to_owned()),
            provider: Some(claim.provider.to_owned()),
            estimated_usd: estimate_usd,
            held_estimate_usd: Arc::new(Mutex::new(estimate_usd)),
            window_demands: Arc::new(windows),
            estimated_input_tokens: claim.estimated_input_tokens,
            max_output_tokens: claim.max_output_tokens,
        })
    }

    fn settle(&self, ticket: &AdmissionTicket, outcome: &AdmissionOutcome<'_>) {
        let Some(lease) = ticket.lease.as_ref() else {
            return;
        };
        let now = (self.clock)();
        let settlement = Settlement {
            now,
            succeeded: outcome.succeeded,
            usage_tokens: outcome.usage.map(total_tokens),
            charged_usd: outcome.cost.map(|cost| to_micro_usd(cost.total)),
        };
        self.backend.settle(lease, &settlement);
        let charges_cost = |policy: &KeyPolicy| {
            policy.budget.is_some()
                || policy
                    .windows
                    .iter()
                    .any(|window| window.metric == WindowMetric::Cost)
        };
        if outcome.cost.is_none()
            && outcome.usage.is_some()
            && ticket
                .caller
                .as_deref()
                .and_then(|caller| self.keys.get(caller))
                .is_some_and(charges_cost)
        {
            tracing::warn!(
                caller = ticket.caller.as_deref().unwrap_or_default(),
                lease = lease.as_str(),
                "usage settled against a budgeted key with no pricing for the model; nothing charged (unpriced)"
            );
        }
    }

    /// Step 7 under failover: the model allowlist is re-checked against
    /// the failover target's upstream model, the in-flight slot moves to
    /// the member the ladder is about to try (so a capped member is
    /// capped however the request reached it), and the reservation is
    /// re-priced at that member's rates — the estimate reserve made was
    /// keyed to the first candidate's prices, so a pricier member grows
    /// the day reservation and every cost-window hold (402 when a grown
    /// hold no longer fits, and the ladder skips the member) instead of
    /// letting the final charge exceed what was reserved (fix 05-7). An
    /// unpriced member under the key's rejecting unestimatable policy
    /// refuses here, so the ladder skips it like a saturated cap. The
    /// window holds move first; if the slot/day move then fails, the
    /// previous holds are restored and the caller sees the original
    /// failure. That restore is not guaranteed to succeed: when the
    /// failover estimate was smaller than the previous held estimate the
    /// restore is a growth, and concurrent settlements may have raised
    /// the window's used amount so the grown hold no longer fits and the
    /// backend refuses the whole restore. A refused restore is logged
    /// with the previous and re-priced amounts; the holds (and the
    /// tracked held estimate) then stay at the re-priced amount until
    /// settlement, which releases whatever holds the lease actually
    /// carries and charges the actual cost, correcting the window.
    /// Each backend move is atomic, so counts never drift.
    async fn rekey(
        &self,
        ticket: &AdmissionTicket,
        member: &str,
        model: &str,
    ) -> Result<(), EngineError> {
        let Some(lease) = ticket.lease.as_ref() else {
            return Ok(());
        };
        let caller = ticket.caller.as_deref().unwrap_or_default();
        let requested_model = ticket.requested_model.as_deref().unwrap_or_default();
        let policy = ticket
            .caller
            .as_deref()
            .and_then(|caller| self.keys.get(caller));
        // The allowlist verdict reserve made covered the first member:
        // a failover target whose upstream model is outside the key's
        // allowlist is refused here instead of being served unaudited.
        if let Some(policy) = policy
            && !allowed_by(&policy.allow_models, requested_model, model)
        {
            return Err(EngineError::Forbidden(format!(
                "this key may not use model \"{}\"",
                if requested_model.is_empty() {
                    model
                } else {
                    requested_model
                }
            )));
        }
        let (member_cap, model_cap) = self.caps_for(member, model);
        // Re-price from the token inputs the reservation was made with.
        // A key with no budget block takes the default rejecting
        // unestimatable policy, exactly as reserve does for a cost
        // window.
        let budget = policy.and_then(|policy| policy.budget.as_ref());
        let reject = UnestimatableCostPolicy::Reject;
        let (unestimatable, assumed_max_output_tokens) = match budget {
            Some(budget) => (&budget.unestimatable, budget.assumed_max_output_tokens),
            None => (&reject, DEFAULT_ASSUMED_MAX_OUTPUT_TOKENS),
        };
        let cost_window = policy.is_some_and(|policy| {
            policy
                .windows
                .iter()
                .any(|window| window.metric == WindowMetric::Cost && window.counts(requested_model))
        });
        let new_estimate_usd = if budget.is_some() || cost_window {
            let claim = AdmissionClaim {
                caller,
                provider: member,
                member,
                model,
                requested_model,
                body_hash: "",
                estimated_input_tokens: ticket.estimated_input_tokens,
                max_output_tokens: ticket.max_output_tokens,
            };
            Some(self.estimate_usd(&claim, unestimatable, assumed_max_output_tokens)?)
        } else {
            None
        };
        let budget_usd_per_day = budget.map(|budget| to_micro_usd(budget.usd_per_day));
        // Grow (or shrink) the cost-window holds before the slot moves;
        // a refusal here leaves every hold and the slot untouched, so
        // the ladder skips this member with the reservation standing.
        // The comparison is against the estimate the lease currently
        // holds, not the immutable reserve-time estimate: after a
        // re-price to B, a later member C priced like the first member
        // still differs from B's hold and must be re-priced, never
        // served at B's amount.
        let previous_held_estimate = held_estimate(ticket);
        let mut windows_repriced = false;
        let mut previous_demands: Vec<WindowDemand> = Vec::new();
        if cost_window
            && let Some(new_estimate) = new_estimate_usd
            && previous_held_estimate != Some(new_estimate)
        {
            let repriced = window_demands_with_cost(ticket, Some(new_estimate));
            // What a compensation restore must put back: the demands as
            // held before this re-price (cost entries at the previous
            // held estimate, not necessarily the reserve-time ones).
            previous_demands = window_demands_with_cost(ticket, previous_held_estimate);
            self.backend.rekey_windows(lease, &repriced).await?;
            set_held_estimate(ticket, Some(new_estimate));
            windows_repriced = true;
        }
        // The backend's day re-pricing only tracks the legacy daily
        // budget; a cost-window-only key has no day reservation to move
        // (its windows already moved above).
        let day_estimate_usd = if budget.is_some() {
            new_estimate_usd
        } else {
            None
        };
        let result = self
            .backend
            .rekey(
                lease,
                member,
                model,
                member_cap,
                model_cap,
                day_estimate_usd,
                budget_usd_per_day,
            )
            .await;
        if result.is_err() && windows_repriced {
            match self.backend.rekey_windows(lease, &previous_demands).await {
                Ok(()) => set_held_estimate(ticket, previous_held_estimate),
                Err(restore_error) => {
                    tracing::warn!(
                        lease = lease.as_str(),
                        error = %restore_error,
                        previous_held_estimate_usd = previous_held_estimate.unwrap_or(0),
                        repriced_estimate_usd = new_estimate_usd.unwrap_or(0),
                        "failover rekey: restoring the previous budget-window holds after the slot move failed also failed; the holds stay at the re-priced amount until settlement corrects them"
                    );
                }
            }
        }
        result
    }
}

/// What one caller's requests for one model came to over a span: what a
/// budget window is rebuilt from after a restart.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CallerUsage {
    /// The caller the requests are attributed to.
    pub caller: String,
    /// The model the client asked for; `None` for a request that named none.
    pub model: Option<String>,
    /// Requests that were admitted into the proxy.
    pub requests: u64,
    /// The tokens those requests reported.
    pub tokens: u64,
    /// What those requests were charged, in total.
    pub cost: Decimal,
}

/// The instants a usage ledger is read from to rebuild every budget window
/// configured under `auth` at `now`, as unix seconds: where the bucket
/// holding `now` of each window began, each once. Empty when no key carries
/// a window.
///
/// # Errors
///
/// [`EngineError::Internal`] when a window cannot be placed on the calendar
/// at `now`.
pub fn window_starts(auth: &AuthConfig, now: OffsetDateTime) -> Result<BTreeSet<i64>, EngineError> {
    let now = now.unix_timestamp();
    let mut starts = BTreeSet::new();
    for spec in auth.clients.values() {
        let ClientKeySpec::Policy { windows, .. } = spec else {
            continue;
        };
        for window in windows {
            let period = WindowRule::from_config(window).window;
            let bucket = period
                .bucket_containing(now)
                .ok_or_else(|| unplaced_window(period))?;
            starts.insert(bucket.start);
        }
    }
    Ok(starts)
}

/// Starts every budget window configured under `auth` in `backend` at what
/// `usage_since` records: keyed by the instants [`window_starts`] names, each
/// holding what the ledger has from that instant on. A window's bucket
/// holding `now` opens with the requests, tokens and cost of the rows that
/// count for it, and nothing reserved; rows from before the bucket began are
/// another bucket's. A single node keeps its counters in memory, so without
/// this a restart would start every week and month window empty; a replica
/// store keeps its own and needs none of it. Call once at startup, before
/// the backend serves: a bucket is replaced, not added to.
///
/// Only what the usage records is rebuilt. A request still in flight when
/// the previous process stopped leaves nothing behind, and its window
/// forgets it.
///
/// # Errors
///
/// [`EngineError::Internal`] when `usage_since` has no entry for a window's
/// start (no window is started), or when a window cannot be placed on the
/// calendar at `now` (the windows before it are already started).
pub fn seed_windows(
    backend: &MemoryAdmissionBackend,
    auth: &AuthConfig,
    usage_since: &BTreeMap<i64, Vec<CallerUsage>>,
    now: OffsetDateTime,
) -> Result<usize, EngineError> {
    for start in window_starts(auth, now)? {
        if !usage_since.contains_key(&start) {
            return Err(EngineError::Internal(format!(
                "the usage since {start} was not read, so no budget window can be started"
            )));
        }
    }
    let now = now.unix_timestamp();
    let mut seeded = 0;
    for (id, spec) in &auth.clients {
        let ClientKeySpec::Policy { windows, .. } = spec else {
            continue;
        };
        for window in windows {
            let rule = WindowRule::from_config(window);
            let bucket = rule
                .window
                .bucket_containing(now)
                .ok_or_else(|| unplaced_window(rule.window))?;
            let mut used = WindowUsage::default();
            let mut cost = Decimal::ZERO;
            for row in usage_since
                .get(&bucket.start)
                .into_iter()
                .flatten()
                .filter(|row| row.caller == id.as_str())
                .filter(|row| rule.counts(row.model.as_deref().unwrap_or_default()))
            {
                used.requests = used.requests.saturating_add(row.requests);
                used.tokens = used.tokens.saturating_add(row.tokens);
                cost = cost.checked_add(row.cost).unwrap_or(Decimal::MAX);
            }
            used.spent_usd = to_micro_usd(cost);
            backend.seed_window(id, rule.window, &rule.scope, bucket, used);
            seeded += 1;
        }
    }
    Ok(seeded)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicI64, Ordering};
    use std::time::Duration;

    fn claim<'a>(
        caller: &'a str,
        member: &'a str,
        model: &'a str,
        input: u64,
        max_output: Option<u64>,
    ) -> AdmissionClaim<'a> {
        AdmissionClaim {
            caller,
            provider: member,
            member,
            model,
            requested_model: model,
            body_hash: "h",
            estimated_input_tokens: input,
            max_output_tokens: max_output,
        }
    }

    fn pricing(input: &str, output: &str) -> ModelPricing {
        ModelPricing {
            input: input.parse().expect("decimal"),
            output: output.parse().expect("decimal"),
            ..ModelPricing::default()
        }
    }

    fn budgeted(usd_per_day: &str) -> KeyPolicy {
        KeyPolicy {
            budget: Some(KeyBudgetConfig {
                usd_per_day: usd_per_day.parse().expect("decimal"),
                unestimatable: UnestimatableCostPolicy::Reject,
                assumed_max_output_tokens: 100,
            }),
            ..KeyPolicy::default()
        }
    }

    /// An admission with one priced model: 1 USD per 1000 input tokens and
    /// per 1000 output tokens, so a (500 in, 500 out) claim reserves 1 USD.
    fn admission(policy: KeyPolicy) -> PolicyAdmission {
        PolicyAdmission::new(
            HashMap::from([("key".to_owned(), policy)]),
            HashMap::from([(("p".to_owned(), "m".to_owned()), pricing("0.001", "0.001"))]),
            HashMap::new(),
        )
    }

    fn usage(input: i32, output: i32) -> Usage {
        Usage {
            input_tokens: input,
            output_tokens: output,
            ..Usage::default()
        }
    }

    fn cost(total: &str) -> llm_proxy_protocol::core::Cost {
        llm_proxy_protocol::core::Cost {
            input: Decimal::ZERO,
            output: Decimal::ZERO,
            cache_creation: Decimal::ZERO,
            cache_read: Decimal::ZERO,
            reasoning: Decimal::ZERO,
            total: total.parse().expect("decimal"),
        }
    }

    fn window(window: LimitWindow, metric: WindowMetric, max: u64) -> WindowRule {
        WindowRule::new(window, metric, max, Vec::new())
    }

    fn scoped(window: LimitWindow, metric: WindowMetric, max: u64, models: &[&str]) -> WindowRule {
        WindowRule::new(
            window,
            metric,
            max,
            models.iter().map(|model| (*model).to_owned()).collect(),
        )
    }

    fn key_with_windows(windows: Vec<WindowRule>) -> KeyPolicy {
        KeyPolicy {
            windows,
            ..KeyPolicy::default()
        }
    }

    const FIVE_HOURS: LimitWindow = LimitWindow::Cycle { seconds: 5 * 3_600 };

    type TestClock = Arc<dyn Fn() -> OffsetDateTime + Send + Sync>;

    /// A clock the test moves by hand: the instant it reads, and the clock.
    fn ticking(at: i64) -> (Arc<AtomicI64>, TestClock) {
        let now = Arc::new(AtomicI64::new(at));
        let reader = Arc::clone(&now);
        let clock: TestClock = Arc::new(move || {
            OffsetDateTime::from_unix_timestamp(reader.load(Ordering::SeqCst)).expect("timestamp")
        });
        (now, clock)
    }

    /// An admission over the test's clock.
    fn clocked(policy: KeyPolicy, clock: &TestClock) -> PolicyAdmission {
        let clock = Arc::clone(clock);
        admission(policy).with_clock(move || clock())
    }

    /// An admission built by `build`, reading the test's clock.
    fn clocked_over(build: PolicyAdmission, clock: &TestClock) -> PolicyAdmission {
        let clock = Arc::clone(clock);
        build.with_clock(move || clock())
    }

    /// Unix seconds of an RFC 3339 instant.
    fn at(iso: &str) -> i64 {
        OffsetDateTime::parse(iso, &time::format_description::well_known::Rfc3339)
            .expect("rfc 3339 instant")
            .unix_timestamp()
    }

    /// A USD cap as the micro-USD a cost window is stated in.
    fn micro_usd(usd: &str) -> u64 {
        u64::try_from(to_micro_usd(usd.parse().expect("decimal"))).expect("micro-USD")
    }

    fn failed() -> AdmissionOutcome<'static> {
        AdmissionOutcome {
            succeeded: false,
            usage: None,
            cost: None,
        }
    }

    use crate::admission_backend::LeaseId;

    /// Records every settlement handed to the backend, delegating the
    /// counters to the in-memory backend.
    #[derive(Debug, Default)]
    struct RecordingBackend {
        inner: MemoryAdmissionBackend,
        settlements: std::sync::Mutex<Vec<Settlement>>,
    }

    #[async_trait::async_trait]
    impl AdmissionBackend for RecordingBackend {
        async fn admit(&self, demand: &ReservationDemand<'_>) -> Result<LeaseId, EngineError> {
            self.inner.admit(demand).await
        }

        fn settle(&self, lease: &LeaseId, settlement: &Settlement) {
            self.settlements
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(*settlement);
            self.inner.settle(lease, settlement);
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
            self.inner
                .rekey(
                    lease,
                    member,
                    model,
                    member_cap,
                    model_cap,
                    new_estimate_usd,
                    budget_usd_per_day,
                )
                .await
        }
    }

    #[tokio::test]
    async fn settle_charges_inclusive_output_without_adding_reasoning_again() {
        let backend = Arc::new(RecordingBackend::default());
        let admission = PolicyAdmission::over_backend(
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            Arc::clone(&backend) as Arc<dyn AdmissionBackend>,
        );
        let ticket = admission
            .reserve(&claim("anonymous", "p", "m", 100, Some(10)))
            .await
            .expect("reserve");
        let usage = Usage {
            input_tokens: 100,
            output_tokens: 1000,
            reasoning_tokens: Some(800),
            ..Usage::default()
        };
        admission.settle(
            &ticket,
            &AdmissionOutcome {
                succeeded: true,
                usage: Some(&usage),
                cost: None,
            },
        );
        let settlements = backend
            .settlements
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        assert_eq!(settlements.len(), 1);
        assert_eq!(settlements[0].usage_tokens, Some(1100));
    }

    /// A refusal's status, message and advised wait.
    fn refusal(result: Result<AdmissionTicket, EngineError>) -> (u16, String, Option<Duration>) {
        let error = result.expect_err("the request must be refused");
        let message = match &error {
            EngineError::RateLimited { message, .. }
            | EngineError::BudgetExhausted { message, .. } => message.clone(),
            other => panic!("expected a window refusal, got {other:?}"),
        };
        (error.status_code(), message, error.retry_after())
    }

    /// With one request per bucket of `period`: one at `first` is admitted,
    /// one at `refused` is turned away and told to wait exactly until
    /// `boundary`, and `boundary` itself is admitted.
    async fn assert_bucket_boundary(period: LimitWindow, first: i64, refused: i64, boundary: i64) {
        let (now, clock) = ticking(first);
        let admission = clocked(
            key_with_windows(vec![window(period, WindowMetric::Requests, 1)]),
            &clock,
        );
        admission
            .reserve(&claim("key", "p", "m", 1, None))
            .await
            .expect("the bucket's first request is admitted");
        now.store(refused, Ordering::SeqCst);
        let second = admission.reserve(&claim("key", "p", "m", 1, None)).await;
        assert!(
            second.is_err(),
            "{period:?}: a request at {refused} shares the bucket of one at {first}"
        );
        let (status, message, wait) = refusal(second);
        assert_eq!(status, 429);
        assert_eq!(
            wait,
            Some(Duration::from_secs(
                u64::try_from(boundary - refused).expect("the boundary is later")
            )),
            "Retry-After must end at the boundary: {message}"
        );
        now.store(boundary, Ordering::SeqCst);
        admission
            .reserve(&claim("key", "p", "m", 1, None))
            .await
            .unwrap_or_else(|error| {
                panic!("the window starts again at its boundary, got {error:?}")
            });
    }

    #[tokio::test]
    async fn concurrent_reservations_cannot_overspend_the_budget() {
        // Budget 2.5 USD; each claim reserves 1 USD; five claims race.
        let admission = Arc::new(admission(budgeted("2.5")));
        let mut handles = Vec::new();
        for _ in 0..5 {
            let admission = Arc::clone(&admission);
            handles.push(tokio::spawn(async move {
                admission
                    .reserve(&claim("key", "p", "m", 500, Some(500)))
                    .await
                    .is_ok()
            }));
        }
        let mut admitted = 0;
        for handle in handles {
            if handle.await.expect("task") {
                admitted += 1;
            }
        }
        assert_eq!(
            admitted, 2,
            "spent + in-flight reservations + this request must stay within the budget"
        );
    }

    #[tokio::test]
    async fn a_refund_restores_the_budget_when_a_request_fails_before_any_cost() {
        let admission = admission(budgeted("1"));
        let ticket = admission
            .reserve(&claim("key", "p", "m", 500, Some(500)))
            .await
            .expect("first reservation fits");
        let refused = admission
            .reserve(&claim("key", "p", "m", 500, Some(500)))
            .await
            .expect_err("the budget is fully reserved");
        assert!(matches!(refused, EngineError::BudgetExhausted { .. }));
        assert_eq!(refused.status_code(), 402);

        // Failed before any usage: refund.
        admission.settle(
            &ticket,
            &AdmissionOutcome {
                succeeded: false,
                usage: None,
                cost: None,
            },
        );
        admission
            .reserve(&claim("key", "p", "m", 500, Some(500)))
            .await
            .expect("the refund restored the full budget");
    }

    #[tokio::test]
    async fn settlement_charges_what_the_provider_billed_not_the_estimate() {
        let admission = admission(budgeted("1"));
        let ticket = admission
            .reserve(&claim("key", "p", "m", 500, Some(500)))
            .await
            .expect("reserve 1 USD");
        // The provider billed 0.1 USD (far below the 1 USD estimate).
        let billed = usage(50, 50);
        admission.settle(
            &ticket,
            &AdmissionOutcome {
                succeeded: true,
                usage: Some(&billed),
                cost: Some(&cost("0.1")),
            },
        );
        // 0.9 USD remains: a 0.9 USD claim fits, a 0.95 USD claim does not.
        admission
            .reserve(&claim("key", "p", "m", 450, Some(450)))
            .await
            .expect("0.9 fits in the 0.9 left");
        let refused = admission
            .reserve(&claim("key", "p", "m", 25, Some(25)))
            .await
            .expect_err("nothing is left once 0.9 is reserved again");
        assert!(matches!(refused, EngineError::BudgetExhausted { .. }));
    }

    #[tokio::test]
    async fn an_unpriced_model_goes_to_the_keys_explicit_policy() {
        let reject = admission(budgeted("10"));
        let refused = reject
            .reserve(&claim("key", "p", "unpriced", 10, Some(10)))
            .await
            .expect_err("reject policy fails closed");
        assert!(matches!(refused, EngineError::BudgetExhausted { .. }));

        let mut policy = budgeted("1");
        if let Some(budget) = policy.budget.as_mut() {
            budget.unestimatable = UnestimatableCostPolicy::ReserveUsd {
                usd: "0.6".parse().expect("decimal"),
            };
        }
        let reserve = admission(policy);
        reserve
            .reserve(&claim("key", "p", "unpriced", 10, Some(10)))
            .await
            .expect("the fixed reservation fits");
        let refused = reserve
            .reserve(&claim("key", "p", "unpriced", 10, Some(10)))
            .await
            .expect_err("a second fixed reservation would overspend");
        assert!(matches!(refused, EngineError::BudgetExhausted { .. }));
    }

    #[tokio::test]
    async fn allowlists_fail_closed_without_an_identifiable_model() {
        let policy = KeyPolicy {
            allow_models: vec!["claude-*".to_owned()],
            allow_providers: vec!["anthropic*".to_owned()],
            ..KeyPolicy::default()
        };
        let admission = admission(policy);
        let ok = AdmissionClaim {
            provider: "anthropic-pool",
            member: "anthropic",
            requested_model: "claude-sonnet-4-6",
            model: "claude-sonnet-4-6",
            ..claim("key", "anthropic", "claude-sonnet-4-6", 1, None)
        };
        admission
            .reserve(&ok)
            .await
            .expect("matching model and provider");

        let wrong_model = AdmissionClaim {
            requested_model: "gpt-4o",
            model: "gpt-4o",
            ..ok
        };
        let refused = admission
            .reserve(&wrong_model)
            .await
            .expect_err("model denied");
        assert!(matches!(refused, EngineError::Forbidden(_)));
        assert_eq!(refused.status_code(), 403);

        let wrong_provider = AdmissionClaim {
            provider: "openai",
            ..ok
        };
        assert!(matches!(
            admission.reserve(&wrong_provider).await,
            Err(EngineError::Forbidden(_))
        ));

        let no_model = AdmissionClaim {
            requested_model: "",
            model: "",
            ..ok
        };
        let refused = admission
            .reserve(&no_model)
            .await
            .expect_err("a restricted key with no model fails closed");
        assert!(matches!(refused, EngineError::Forbidden(_)));

        // An unrestricted key (no policy entry) runs anything.
        admission
            .reserve(&AdmissionClaim {
                caller: "other",
                ..no_model
            })
            .await
            .expect("keys without a policy are unrestricted");
    }

    #[tokio::test]
    async fn authorize_gives_the_allowlist_verdict_without_moving_a_counter() {
        // Slot 2's verdict is the allowlists `reserve` enforces, with no
        // accounting: the key's one-request minute window is still whole
        // after every authorize call below.
        let policy = KeyPolicy {
            allow_models: vec!["claude-*".to_owned()],
            allow_providers: vec!["anthropic*".to_owned()],
            limits: KeyWindowLimits {
                rpm: Some(1),
                ..KeyWindowLimits::default()
            },
            ..KeyPolicy::default()
        };
        let admission = admission(policy);
        let ok = AdmissionClaim {
            provider: "anthropic-pool",
            member: "anthropic",
            requested_model: "claude-sonnet-4-6",
            model: "claude-sonnet-4-6",
            ..claim("key", "anthropic", "claude-sonnet-4-6", 1, None)
        };
        admission
            .authorize(&ok)
            .await
            .expect("matching model and provider");

        let wrong_model = AdmissionClaim {
            requested_model: "gpt-4o",
            model: "gpt-4o",
            ..ok
        };
        let refused = admission
            .authorize(&wrong_model)
            .await
            .expect_err("model denied");
        assert!(matches!(refused, EngineError::Forbidden(_)));
        assert_eq!(refused.status_code(), 403);

        let wrong_provider = AdmissionClaim {
            provider: "openai",
            ..ok
        };
        let refused = admission
            .authorize(&wrong_provider)
            .await
            .expect_err("provider denied");
        assert!(matches!(refused, EngineError::Forbidden(_)));
        assert_eq!(refused.status_code(), 403);

        // An unrestricted key (no policy entry) is authorized for anything.
        admission
            .authorize(&AdmissionClaim {
                caller: "other",
                ..wrong_model
            })
            .await
            .expect("keys without a policy are unrestricted");

        // No counter moved: the allowed claim still fits the minute window
        // of one request, and that reservation is what spends it.
        admission
            .reserve(&ok)
            .await
            .expect("authorize spent none of the minute window");
        let refused = admission
            .reserve(&ok)
            .await
            .expect_err("the window holds exactly one request");
        assert!(
            matches!(refused, EngineError::RateLimited { .. }),
            "got {refused:?}"
        );
    }

    #[tokio::test]
    async fn rate_windows_refuse_with_the_window_reset_and_roll_over() {
        let clock = Arc::new(AtomicI64::new(1_700_000_000));
        let reader = Arc::clone(&clock);
        let policy = KeyPolicy {
            limits: KeyWindowLimits {
                rpm: Some(2),
                tpm: Some(1_000),
                rpd: Some(3),
            },
            ..KeyPolicy::default()
        };
        let admission = admission(policy).with_clock(move || {
            OffsetDateTime::from_unix_timestamp(reader.load(Ordering::SeqCst)).expect("timestamp")
        });

        let first = admission
            .reserve(&claim("key", "p", "m", 100, Some(100)))
            .await
            .expect("1/2 rpm");
        admission
            .reserve(&claim("key", "p", "m", 100, Some(100)))
            .await
            .expect("2/2 rpm");
        let refused = admission
            .reserve(&claim("key", "p", "m", 100, Some(100)))
            .await
            .expect_err("3rd in the minute");
        match refused {
            EngineError::RateLimited { retry_after, .. } => {
                let wait = retry_after.expect("window reset advised");
                assert!(wait.as_secs() >= 1 && wait.as_secs() <= 60, "got {wait:?}");
            }
            other => panic!("expected a 429, got {other:?}"),
        }

        // Next minute: rpm resets, but the day count (2) carries on.
        clock.fetch_add(60, Ordering::SeqCst);
        admission
            .reserve(&claim("key", "p", "m", 100, Some(100)))
            .await
            .expect("3/3 rpd in a fresh minute");
        let refused = admission
            .reserve(&claim("key", "p", "m", 100, Some(100)))
            .await
            .expect_err("4th in the day");
        assert!(
            matches!(&refused, EngineError::RateLimited { message, .. } if message.contains("rpd")),
            "expected the day window to refuse, got {refused:?}"
        );

        // Next day: everything resets.
        clock.fetch_add(86_400, Ordering::SeqCst);
        admission
            .reserve(&claim("key", "p", "m", 100, Some(100)))
            .await
            .expect("fresh day");

        // TPM: the fresh day's first claim reserved 200 tokens; a claim
        // estimated at 1000 would push the minute to 1200 > 1000.
        let refused = admission
            .reserve(&claim("key", "p", "m", 900, Some(100)))
            .await
            .expect_err("200 reserved + 1000 estimated exceeds tpm 1000");
        assert!(
            matches!(&refused, EngineError::RateLimited { message, .. } if message.contains("tpm")),
            "expected the token window to refuse, got {refused:?}"
        );

        // Settling the first (old-minute) lease never disturbs the current
        // minute's accounting.
        admission.settle(
            &first,
            &AdmissionOutcome {
                succeeded: true,
                usage: Some(&usage(100, 100)),
                cost: None,
            },
        );
    }

    #[tokio::test]
    async fn concurrency_caps_answer_503_with_a_short_wait_and_free_on_settle() {
        let admission = PolicyAdmission::new(
            HashMap::new(),
            HashMap::new(),
            HashMap::from([(
                "p".to_owned(),
                (Some(2), HashMap::from([("m".to_owned(), 1)])),
            )]),
        );
        let held = admission
            .reserve(&claim("anonymous", "p", "m", 1, None))
            .await
            .expect("first slot");
        let refused = admission
            .reserve(&claim("anonymous", "p", "m", 1, None))
            .await
            .expect_err("model cap of 1");
        match &refused {
            EngineError::Overloaded { retry_after, .. } => {
                assert!(
                    retry_after.is_some_and(|wait| wait <= std::time::Duration::from_secs(5)),
                    "Retry-After must be short, got {retry_after:?}"
                );
            }
            other => panic!("expected 503 Overloaded, got {other:?}"),
        }
        assert_eq!(refused.status_code(), 503);
        // Another model on the same member still fits under total=2.
        let other = admission
            .reserve(&claim("anonymous", "p", "n", 1, None))
            .await
            .expect("second member slot");
        assert!(matches!(
            admission
                .reserve(&claim("anonymous", "p", "o", 1, None))
                .await,
            Err(EngineError::Overloaded { .. })
        ));
        admission.settle(
            &held,
            &AdmissionOutcome {
                succeeded: false,
                usage: None,
                cost: None,
            },
        );
        admission.settle(
            &other,
            &AdmissionOutcome {
                succeeded: true,
                usage: None,
                cost: None,
            },
        );
        admission
            .reserve(&claim("anonymous", "p", "m", 1, None))
            .await
            .expect("slots freed at settlement");
    }

    #[tokio::test]
    async fn rekey_moves_the_in_flight_slot_to_the_member_being_tried() {
        let admission = PolicyAdmission::new(
            HashMap::new(),
            HashMap::new(),
            HashMap::from([
                ("a".to_owned(), (Some(1), HashMap::new())),
                ("b".to_owned(), (Some(1), HashMap::new())),
            ]),
        );
        let ticket = admission
            .reserve(&claim("anonymous", "a", "m", 1, None))
            .await
            .expect("slot on a");

        // Re-keying to the member already held is a no-op, not a second
        // slot: the cap of 1 is still saturated.
        admission
            .rekey(&ticket, "a", "m")
            .await
            .expect("same member: nothing to move");
        assert!(matches!(
            admission
                .reserve(&claim("anonymous", "a", "m", 1, None))
                .await,
            Err(EngineError::Overloaded { .. })
        ));

        // The ladder fails over to "b": the slot moves.
        admission
            .rekey(&ticket, "b", "m")
            .await
            .expect("the slot moves to b");
        // "a" was released by the move, so a fresh reservation fits there —
        // the failed-over request no longer squats on its first member.
        let second = admission
            .reserve(&claim("anonymous", "a", "m", 1, None))
            .await
            .expect("a's slot was released by the move");
        // "b" is held by the moved lease, so moving the second lease there
        // is refused.
        assert!(matches!(
            admission.rekey(&second, "b", "m").await,
            Err(EngineError::Overloaded { .. })
        ));

        // Settling the moved lease frees "b", the member it ended on.
        admission.settle(
            &ticket,
            &AdmissionOutcome {
                succeeded: false,
                usage: None,
                cost: None,
            },
        );
        admission
            .rekey(&second, "b", "m")
            .await
            .expect("settlement freed b, the member the lease ended on");
        admission.settle(
            &second,
            &AdmissionOutcome {
                succeeded: false,
                usage: None,
                cost: None,
            },
        );
    }

    #[tokio::test]
    async fn rekey_to_a_pricier_member_reprices_the_reservation() {
        // a charges 1 USD per Mtok of output, b charges 10. The 0.011 USD
        // budget fits a's estimate (0.001) twice plus b's (0.01) exactly
        // once: once the lease sits on b, a third a-priced reservation must
        // be refused — the reservation moved with the serving member.
        let admission = PolicyAdmission::new(
            HashMap::from([("key".to_owned(), budgeted("0.011"))]),
            HashMap::from([
                (("a".to_owned(), "m".to_owned()), pricing("0", "0.000001")),
                (("b".to_owned(), "m".to_owned()), pricing("0", "0.00001")),
            ]),
            HashMap::new(),
        );
        let first = admission
            .reserve(&claim("key", "a", "m", 0, Some(1000)))
            .await
            .expect("a's estimate fits");
        let second = admission
            .reserve(&claim("key", "a", "m", 0, Some(1000)))
            .await
            .expect("a's estimate fits twice");

        admission
            .rekey(&first, "b", "m")
            .await
            .expect("b's pricier estimate still fits once");

        let refused = admission
            .reserve(&claim("key", "a", "m", 0, Some(1000)))
            .await
            .expect_err("the reservation grew to b's pricier estimate");
        assert_eq!(refused.status_code(), 402);

        // Settling releases what the lease now holds: b's estimate, not a's.
        admission.settle(
            &first,
            &AdmissionOutcome {
                succeeded: false,
                usage: None,
                cost: None,
            },
        );
        admission
            .reserve(&claim("key", "a", "m", 0, Some(1000)))
            .await
            .expect("the refund released b's re-priced estimate");
        admission.settle(
            &second,
            &AdmissionOutcome {
                succeeded: false,
                usage: None,
                cost: None,
            },
        );
    }

    #[tokio::test]
    async fn rekey_to_a_member_that_would_exceed_the_budget_is_refused() {
        // b's estimate (0.02) alone exceeds the 0.01 USD budget: the move is
        // refused and the lease keeps its original a-priced reservation.
        let admission = PolicyAdmission::new(
            HashMap::from([("key".to_owned(), budgeted("0.01"))]),
            HashMap::from([
                (("a".to_owned(), "m".to_owned()), pricing("0", "0.000001")),
                (("b".to_owned(), "m".to_owned()), pricing("0", "0.00002")),
            ]),
            HashMap::new(),
        );
        let ticket = admission
            .reserve(&claim("key", "a", "m", 0, Some(1000)))
            .await
            .expect("a's estimate fits");
        let refused = admission
            .rekey(&ticket, "b", "m")
            .await
            .expect_err("b's estimate alone would exceed the budget");
        assert!(matches!(refused, EngineError::BudgetExhausted { .. }));

        // Nothing moved: a's estimate still fits beside the untouched
        // reservation.
        let second = admission
            .reserve(&claim("key", "a", "m", 0, Some(1000)))
            .await
            .expect("the refused rekey left the reservation at a's estimate");
        // A later settle refunds the original estimate.
        admission.settle(
            &ticket,
            &AdmissionOutcome {
                succeeded: false,
                usage: None,
                cost: None,
            },
        );
        admission
            .reserve(&claim("key", "a", "m", 0, Some(1000)))
            .await
            .expect("the refund restored the original reservation");
        admission.settle(
            &second,
            &AdmissionOutcome {
                succeeded: false,
                usage: None,
                cost: None,
            },
        );
    }

    #[tokio::test]
    async fn rekey_repricing_reads_the_policy_clock_not_the_wall_clock() {
        // The reservation is made on the policy clock's day (2026-01-01),
        // which is not the wall clock's day: the re-pricing must move the
        // reservation on that day, or the third request fits a budget the
        // moved lease has already spent.
        let (_now, clock) = ticking(at("2026-01-01T12:00:00Z"));
        let admission = PolicyAdmission::new(
            HashMap::from([("key".to_owned(), budgeted("0.011"))]),
            HashMap::from([
                (("a".to_owned(), "m".to_owned()), pricing("0", "0.000001")),
                (("b".to_owned(), "m".to_owned()), pricing("0", "0.00001")),
            ]),
            HashMap::new(),
        )
        .with_clock(move || clock());
        let first = admission
            .reserve(&claim("key", "a", "m", 0, Some(1000)))
            .await
            .expect("first fits");
        let second = admission
            .reserve(&claim("key", "a", "m", 0, Some(1000)))
            .await
            .expect("second fits");
        admission
            .rekey(&first, "b", "m")
            .await
            .expect("the pricier estimate fits on the policy clock's day");
        let refused = admission
            .reserve(&claim("key", "a", "m", 0, Some(1000)))
            .await;
        assert!(
            matches!(refused, Err(EngineError::BudgetExhausted { .. })),
            "the moved reservation must count on the reservation's day: {refused:?}"
        );
        admission.settle(&first, &failed());
        admission.settle(&second, &failed());
    }

    #[tokio::test]
    async fn rekey_to_a_pricier_member_grows_the_cost_window_hold() {
        // A cost-window-only key (no legacy budget block): a's estimate is
        // 0.01 USD, b's is 0.10 USD, against a 0.15 USD day window.
        let admission = PolicyAdmission::new(
            HashMap::from([(
                "key".to_owned(),
                KeyPolicy {
                    windows: vec![window(
                        LimitWindow::Day,
                        WindowMetric::Cost,
                        micro_usd("0.15"),
                    )],
                    ..KeyPolicy::default()
                },
            )]),
            HashMap::from([
                (("a".to_owned(), "m".to_owned()), pricing("0", "0.000001")),
                (("b".to_owned(), "m".to_owned()), pricing("0", "0.00001")),
            ]),
            HashMap::new(),
        );
        let first = admission
            .reserve(&claim("key", "a", "m", 0, Some(10_000)))
            .await
            .expect("a's estimate fits the window");
        admission
            .rekey(&first, "b", "m")
            .await
            .expect("b's grown hold fits the window");

        // A b-priced probe (6000 tokens = 0.06 USD) no longer fits beside
        // the grown 0.10 USD hold: 0.10 + 0.06 > 0.15.
        let probe = admission
            .reserve(&claim("key", "b", "m", 0, Some(6_000)))
            .await;
        assert!(
            matches!(probe, Err(EngineError::BudgetExhausted { .. })),
            "the grown cost-window hold must count: {probe:?}"
        );

        // Settlement releases the grown hold, not the original estimate.
        admission.settle(&first, &failed());
        let probe = admission
            .reserve(&claim("key", "b", "m", 0, Some(6_000)))
            .await
            .expect("settlement released the grown hold");
        admission.settle(&probe, &failed());
    }

    #[tokio::test]
    async fn rekey_past_the_cost_window_cap_is_refused_and_holds_nothing_new() {
        let admission = PolicyAdmission::new(
            HashMap::from([(
                "key".to_owned(),
                KeyPolicy {
                    windows: vec![window(
                        LimitWindow::Day,
                        WindowMetric::Cost,
                        micro_usd("0.05"),
                    )],
                    ..KeyPolicy::default()
                },
            )]),
            HashMap::from([
                (("a".to_owned(), "m".to_owned()), pricing("0", "0.000001")),
                (("b".to_owned(), "m".to_owned()), pricing("0", "0.00001")),
            ]),
            HashMap::new(),
        );
        let first = admission
            .reserve(&claim("key", "a", "m", 0, Some(10_000)))
            .await
            .expect("a's 0.01 USD estimate fits the 0.05 USD window");
        let refused = admission
            .rekey(&first, "b", "m")
            .await
            .expect_err("b's 0.10 USD estimate exceeds the window");
        assert!(matches!(refused, EngineError::BudgetExhausted { .. }));

        // Nothing moved: a b-priced probe of 0.04 USD still fits exactly
        // beside a's untouched 0.01 USD hold.
        let probe = admission
            .reserve(&claim("key", "b", "m", 0, Some(4_000)))
            .await
            .expect("the refused rekey left the original hold standing");
        admission.settle(&probe, &failed());
        admission.settle(&first, &failed());
    }

    #[tokio::test]
    async fn rekey_three_member_chain_reprices_against_the_current_hold_not_the_reserve_estimate() {
        // A (0.10 USD) -> B (0.02) -> C (0.10) against a 0.11 USD cost
        // window. C's estimate equals the *reserve-time* estimate, so a
        // gate comparing against that immutable value would skip the
        // re-price and serve C at B's 0.02 hold. The gate must compare
        // against the hold the lease currently carries (0.02 after B):
        // growth to 0.10 is a further 0.08, and with a competitor's
        // 0.02 hold standing the window would reach 0.12 > 0.11.
        let admission = PolicyAdmission::new(
            HashMap::from([(
                "key".to_owned(),
                KeyPolicy {
                    windows: vec![window(
                        LimitWindow::Day,
                        WindowMetric::Cost,
                        micro_usd("0.11"),
                    )],
                    ..KeyPolicy::default()
                },
            )]),
            HashMap::from([
                (("a".to_owned(), "m".to_owned()), pricing("0", "0.00001")),
                (("b".to_owned(), "m".to_owned()), pricing("0", "0.000002")),
                (("c".to_owned(), "m".to_owned()), pricing("0", "0.00001")),
            ]),
            HashMap::new(),
        );
        let first = admission
            .reserve(&claim("key", "a", "m", 0, Some(10_000)))
            .await
            .expect("a's 0.10 USD estimate fits the 0.11 USD window");
        admission
            .rekey(&first, "b", "m")
            .await
            .expect("b's cheaper estimate shrinks the hold to 0.02 USD");
        let competitor = admission
            .reserve(&claim("key", "a", "m", 0, Some(2_000)))
            .await
            .expect("a competitor's 0.02 USD hold fits beside b's");

        let refused = admission
            .rekey(&first, "c", "m")
            .await
            .expect_err("c must be re-priced against the current 0.02 hold, not served at it");
        assert!(matches!(refused, EngineError::BudgetExhausted { .. }));

        // Once the competitor settles, the same failover fits — and is
        // then held at c's 0.10 USD, so a 0.02 USD probe no longer fits.
        admission.settle(&competitor, &failed());
        admission
            .rekey(&first, "c", "m")
            .await
            .expect("c's grown hold fits once the competitor settled");
        let probe = admission
            .reserve(&claim("key", "a", "m", 0, Some(2_000)))
            .await;
        assert!(
            matches!(probe, Err(EngineError::BudgetExhausted { .. })),
            "the hold after the chain must be c's price, not b's: {probe:?}"
        );
        admission.settle(&first, &failed());
    }

    #[tokio::test]
    async fn rekey_to_an_unpriced_member_is_refused_under_the_default_policy() {
        // A cost-window-only key has no budget block, so the default
        // unestimatable policy (reject) applies on failover too: the
        // pricier fallback must not settle at zero against the window.
        let admission = PolicyAdmission::new(
            HashMap::from([(
                "key".to_owned(),
                KeyPolicy {
                    windows: vec![window(LimitWindow::Day, WindowMetric::Cost, micro_usd("1"))],
                    ..KeyPolicy::default()
                },
            )]),
            HashMap::from([(("a".to_owned(), "m".to_owned()), pricing("0", "0.000001"))]),
            HashMap::new(),
        );
        let ticket = admission
            .reserve(&claim("key", "a", "m", 0, Some(10_000)))
            .await
            .expect("a's estimate fits");
        let refused = admission
            .rekey(&ticket, "b", "m")
            .await
            .expect_err("an unpriced failover cannot be estimated");
        assert!(matches!(refused, EngineError::BudgetExhausted { .. }));
        admission.settle(&ticket, &failed());
    }

    #[tokio::test]
    async fn rekey_to_an_unpriced_member_serves_under_a_reserve_usd_policy() {
        // The reserve-fixed-amount spelling of the unestimatable policy:
        // the failover hold becomes that fixed amount (0.02 USD) against
        // the cost window, instead of the first member's 0.01 USD estimate.
        let policy = KeyPolicy {
            budget: Some(KeyBudgetConfig {
                usd_per_day: "10".parse().expect("decimal"),
                unestimatable: UnestimatableCostPolicy::ReserveUsd {
                    usd: "0.02".parse().expect("decimal"),
                },
                assumed_max_output_tokens: 10_000,
            }),
            windows: vec![window(
                LimitWindow::Day,
                WindowMetric::Cost,
                micro_usd("0.025"),
            )],
            ..KeyPolicy::default()
        };
        let admission = PolicyAdmission::new(
            HashMap::from([("key".to_owned(), policy)]),
            HashMap::from([(("a".to_owned(), "m".to_owned()), pricing("0", "0.000001"))]),
            HashMap::new(),
        );
        let ticket = admission
            .reserve(&claim("key", "a", "m", 0, Some(10_000)))
            .await
            .expect("a's estimate fits");
        admission
            .rekey(&ticket, "b", "m")
            .await
            .expect("the reserve-usd policy prices the failover");

        // The cost-window hold is now the fixed 0.02 USD: a further
        // 0.006 USD probe would take it past the 0.025 USD window.
        let probe = admission
            .reserve(&claim("key", "a", "m", 0, Some(6_000)))
            .await;
        assert!(
            matches!(probe, Err(EngineError::BudgetExhausted { .. })),
            "the failover hold must be the reserve-usd amount: {probe:?}"
        );
        admission.settle(&ticket, &failed());
        admission
            .reserve(&claim("key", "a", "m", 0, Some(6_000)))
            .await
            .expect("settlement released the failover hold");
    }

    #[tokio::test]
    async fn rekey_rechecks_the_model_allowlist_against_the_failover_target() {
        let claim_fast = AdmissionClaim {
            caller: "key",
            provider: "fast",
            member: "a",
            model: "claude-sonnet-4-6",
            requested_model: "fast",
            body_hash: "h",
            estimated_input_tokens: 0,
            max_output_tokens: None,
        };
        let pricing_map = || {
            HashMap::from([
                (
                    ("a".to_owned(), "claude-sonnet-4-6".to_owned()),
                    pricing("0", "0.001"),
                ),
                (("b".to_owned(), "gpt-5".to_owned()), pricing("0", "0.001")),
                (
                    ("b".to_owned(), "claude-sonnet-4-6".to_owned()),
                    pricing("0", "0.001"),
                ),
            ])
        };
        let admission = PolicyAdmission::new(
            HashMap::from([(
                "key".to_owned(),
                KeyPolicy {
                    allow_models: vec!["claude-*".to_owned()],
                    ..KeyPolicy::default()
                },
            )]),
            pricing_map(),
            HashMap::new(),
        );
        let ticket = admission
            .reserve(&claim_fast)
            .await
            .expect("the first member's upstream model is allowed");
        let refused = admission
            .rekey(&ticket, "b", "gpt-5")
            .await
            .expect_err("the failover target is outside the allowlist");
        assert!(
            matches!(refused, EngineError::Forbidden(_)),
            "expected Forbidden, got {refused:?}"
        );
        assert_eq!(refused.status_code(), 403);
        admission
            .rekey(&ticket, "b", "claude-sonnet-4-6")
            .await
            .expect("an allowed failover target still serves");
        admission.settle(&ticket, &failed());

        let both = PolicyAdmission::new(
            HashMap::from([(
                "key".to_owned(),
                KeyPolicy {
                    allow_models: vec!["claude-*".to_owned(), "gpt-*".to_owned()],
                    ..KeyPolicy::default()
                },
            )]),
            pricing_map(),
            HashMap::new(),
        );
        let ticket = both.reserve(&claim_fast).await.expect("reserve");
        both.rekey(&ticket, "b", "gpt-5")
            .await
            .expect("a key allowing both models fails over to either");
        both.settle(&ticket, &failed());
    }

    #[tokio::test]
    async fn a_backend_without_window_repricing_fails_the_failover_closed() {
        // RecordingBackend delegates admit/settle/rekey to the in-memory
        // backend but does not override the window re-pricing method, so
        // the trait default must refuse rather than under-reserve.
        let backend = Arc::new(RecordingBackend::default());
        let admission = PolicyAdmission::over_backend(
            HashMap::from([(
                "key".to_owned(),
                KeyPolicy {
                    windows: vec![window(LimitWindow::Day, WindowMetric::Cost, micro_usd("1"))],
                    ..KeyPolicy::default()
                },
            )]),
            HashMap::from([
                (("a".to_owned(), "m".to_owned()), pricing("0", "0.000001")),
                (("b".to_owned(), "m".to_owned()), pricing("0", "0.00001")),
            ]),
            HashMap::new(),
            Arc::clone(&backend) as Arc<dyn AdmissionBackend>,
        );
        let ticket = admission
            .reserve(&claim("key", "a", "m", 0, Some(10_000)))
            .await
            .expect("a's estimate fits");
        let refused = admission
            .rekey(&ticket, "b", "m")
            .await
            .expect_err("the default re-pricing must fail closed");
        assert!(
            matches!(refused, EngineError::Internal(_)),
            "expected Internal, got {refused:?}"
        );
        assert!(
            refused
                .to_string()
                .contains("cannot re-price budget-window holds on failover"),
            "got {refused}"
        );
        admission.settle(&ticket, &failed());
    }

    #[tokio::test]
    async fn two_admissions_over_one_backend_share_one_budget() {
        // The plan 09 property, at the seam: two PolicyAdmission instances
        // (two replicas) built over one shared backend enforce one budget
        // between them, without either seeing the other's process.
        let backend: Arc<dyn AdmissionBackend> = Arc::new(MemoryAdmissionBackend::new());
        let keys = HashMap::from([("key".to_owned(), budgeted("1"))]);
        let pricing =
            HashMap::from([(("p".to_owned(), "m".to_owned()), pricing("0.001", "0.001"))]);
        let replica_a = Arc::new(PolicyAdmission::over_backend(
            keys.clone(),
            pricing.clone(),
            HashMap::new(),
            Arc::clone(&backend),
        ));
        let replica_b = Arc::new(PolicyAdmission::over_backend(
            keys,
            pricing,
            HashMap::new(),
            Arc::clone(&backend),
        ));

        let ticket = replica_a
            .reserve(&claim("key", "p", "m", 500, Some(500)))
            .await
            .expect("replica a reserves the whole budget");
        let refused = replica_b
            .reserve(&claim("key", "p", "m", 1, Some(1)))
            .await
            .expect_err("replica b must see replica a's reservation");
        assert!(matches!(refused, EngineError::BudgetExhausted { .. }));

        // Refunding on one replica releases it for the other.
        replica_a.settle(
            &ticket,
            &AdmissionOutcome {
                succeeded: false,
                usage: None,
                cost: None,
            },
        );
        replica_b
            .reserve(&claim("key", "p", "m", 500, Some(500)))
            .await
            .expect("the refund is visible to replica b");
    }

    #[test]
    fn noop_detection_ignores_policies_that_restrict_nothing() {
        let empty = PolicyAdmission::new(
            HashMap::from([("key".to_owned(), KeyPolicy::default())]),
            HashMap::new(),
            HashMap::new(),
        );
        assert!(empty.is_noop());
        assert!(!admission(budgeted("1")).is_noop());
    }

    #[test]
    fn noop_detection_counts_a_key_that_only_carries_windows() {
        let windowed = admission(key_with_windows(vec![window(
            LimitWindow::Week,
            WindowMetric::Requests,
            1,
        )]));
        assert!(!windowed.is_noop());
    }

    #[tokio::test]
    async fn refused_when_any_window_is_used_up() {
        // Three requests a day and 1,000 tokens per 5-hour cycle; every
        // claim here is 450 in + 50 out = 500 tokens.
        let (now, clock) = ticking(at("2026-01-02T00:30:00Z"));
        let admission = clocked(
            key_with_windows(vec![
                window(LimitWindow::Day, WindowMetric::Requests, 3),
                window(FIVE_HOURS, WindowMetric::Tokens, 1_000),
            ]),
            &clock,
        );
        let request = || claim("key", "p", "m", 450, Some(50));

        admission
            .reserve(&request())
            .await
            .expect("1/3 requests, 500/1000 tokens");
        admission
            .reserve(&request())
            .await
            .expect("2/3 requests, 1000/1000 tokens");
        let (status, message, wait) = refusal(admission.reserve(&request()).await);
        assert_eq!(status, 429);
        assert!(
            message.contains("tokens limit 1000 per 5-hour cycle"),
            "got {message}"
        );
        assert_eq!(wait, Some(Duration::from_secs(4 * 3_600 + 30 * 60)));

        // The next cycle frees the tokens; the day's third request goes
        // through and its fourth is the day window's refusal.
        now.store(at("2026-01-02T05:00:00Z"), Ordering::SeqCst);
        admission
            .reserve(&request())
            .await
            .expect("3/3 requests in a fresh cycle");
        let (status, message, wait) = refusal(admission.reserve(&request()).await);
        assert_eq!(status, 429);
        assert!(
            message.contains("requests limit 3 per day"),
            "got {message}"
        );
        assert!(!message.contains("tokens limit"), "got {message}");
        assert_eq!(wait, Some(Duration::from_secs(19 * 3_600)));

        now.store(at("2026-01-03T00:00:00Z"), Ordering::SeqCst);
        admission.reserve(&request()).await.expect("a new day");
    }

    #[tokio::test]
    async fn windows_roll_over_at_their_boundaries() {
        // A week runs from Monday 00:00 UTC for seven days: it ends between
        // Sunday 23:59:59 and Monday 00:00.
        assert_bucket_boundary(
            LimitWindow::Week,
            at("2026-11-16T00:00:00Z"),
            at("2026-11-22T23:59:59Z"),
            at("2026-11-23T00:00:00Z"),
        )
        .await;
        assert_bucket_boundary(
            LimitWindow::Day,
            at("2026-11-22T00:00:00Z"),
            at("2026-11-22T23:59:59Z"),
            at("2026-11-23T00:00:00Z"),
        )
        .await;
        // A month is as long as the calendar says: November ends on the
        // 30th, and February 2028 on the 29th.
        assert_bucket_boundary(
            LimitWindow::Month,
            at("2026-11-01T00:00:00Z"),
            at("2026-11-30T23:59:59Z"),
            at("2026-12-01T00:00:00Z"),
        )
        .await;
        assert_bucket_boundary(
            LimitWindow::Month,
            at("2028-02-01T00:00:00Z"),
            at("2028-02-29T12:00:00Z"),
            at("2028-03-01T00:00:00Z"),
        )
        .await;
        // A cycle is counted from the unix epoch, not from midnight. On
        // 2026-01-02 that puts a 5-hour boundary at 05:00; on 2026-01-01 a
        // day earlier the boundaries are at 04:00 and 09:00, so 04:59:59
        // and 05:00:00 share a bucket there.
        assert_bucket_boundary(
            FIVE_HOURS,
            at("2026-01-02T00:00:00Z"),
            at("2026-01-02T04:59:59Z"),
            at("2026-01-02T05:00:00Z"),
        )
        .await;
        assert_bucket_boundary(
            FIVE_HOURS,
            at("2026-01-01T04:00:00Z"),
            at("2026-01-01T05:00:00Z"),
            at("2026-01-01T09:00:00Z"),
        )
        .await;
        assert_bucket_boundary(
            LimitWindow::Cycle {
                seconds: 3 * 86_400,
            },
            at("2026-01-01T00:00:00Z"),
            at("2026-01-03T23:59:59Z"),
            at("2026-01-04T00:00:00Z"),
        )
        .await;
    }

    #[tokio::test]
    async fn a_cost_window_charges_what_was_billed_and_refunds_a_failure() {
        // 0.5 USD a week; a (100 in, 100 out) claim estimates 0.2 USD.
        let (now, clock) = ticking(at("2026-11-23T09:00:00Z"));
        let admission = clocked(
            key_with_windows(vec![window(
                LimitWindow::Week,
                WindowMetric::Cost,
                micro_usd("0.5"),
            )]),
            &clock,
        );
        let request = || claim("key", "p", "m", 100, Some(100));

        let billed_less = admission
            .reserve(&request())
            .await
            .expect("0.2 of 0.5 reserved");
        admission.settle(
            &billed_less,
            &AdmissionOutcome {
                succeeded: true,
                usage: Some(&usage(100, 100)),
                cost: Some(&cost("0.1")),
            },
        );
        // A failure before any cost refunds the whole estimate.
        let refunded = admission
            .reserve(&request())
            .await
            .expect("0.1 spent + 0.2 reserved");
        admission.settle(&refunded, &failed());
        let billed_more = admission
            .reserve(&request())
            .await
            .expect("0.1 spent + 0.2 reserved after the refund");
        let failed_hold = admission
            .reserve(&request())
            .await
            .expect("0.1 spent + 0.4 reserved fills the week exactly");
        let (status, message, wait) = refusal(admission.reserve(&request()).await);
        assert_eq!(status, 402);
        assert!(
            message.contains("cost limit 0.5 USD per week"),
            "got {message}"
        );
        assert_eq!(wait, Some(Duration::from_secs(6 * 86_400 + 15 * 3_600)));

        // What the provider billed replaces the estimate, above it here:
        // 0.45 USD is spent, so a 0.2 estimate no longer fits and a 0.05
        // one does.
        admission.settle(
            &billed_more,
            &AdmissionOutcome {
                succeeded: true,
                usage: Some(&usage(100, 100)),
                cost: Some(&cost("0.35")),
            },
        );
        admission.settle(&failed_hold, &failed());
        refusal(admission.reserve(&request()).await);
        admission
            .reserve(&claim("key", "p", "m", 25, Some(25)))
            .await
            .expect("0.45 spent + 0.05 estimated is exactly the cap");

        now.store(at("2026-11-30T00:00:00Z"), Ordering::SeqCst);
        admission
            .reserve(&request())
            .await
            .expect("a new week starts empty");
    }

    #[tokio::test]
    async fn a_model_scoped_window_counts_only_matching_requests_and_holds_only_them() {
        let (_now, clock) = ticking(at("2026-11-23T09:00:00Z"));
        let claude = |tokens: u64| {
            claim(
                "key",
                "p",
                "claude-sonnet-4-6",
                tokens / 2,
                Some(tokens / 2),
            )
        };
        let gpt = |tokens: u64| claim("key", "p", "gpt-4o", tokens / 2, Some(tokens / 2));
        let no_model = AdmissionClaim {
            requested_model: "",
            model: "",
            ..claim("key", "p", "", 1, None)
        };
        let admission = clocked(
            key_with_windows(vec![
                scoped(LimitWindow::Week, WindowMetric::Requests, 1, &["claude-*"]),
                scoped(LimitWindow::Week, WindowMetric::Requests, 2, &["gpt-*"]),
            ]),
            &clock,
        );

        admission
            .reserve(&claude(2))
            .await
            .expect("1/1 claude requests");
        let (status, message, _) = refusal(admission.reserve(&claude(2)).await);
        assert_eq!(status, 429);
        assert!(
            message.contains("requests limit 1 per week on claude-*"),
            "got {message}"
        );
        // gpt requests are neither held nor counted by the claude window.
        admission.reserve(&gpt(2)).await.expect("1/2 gpt requests");
        admission.reserve(&gpt(2)).await.expect("2/2 gpt requests");
        let (_, message, _) = refusal(admission.reserve(&gpt(2)).await);
        assert!(
            message.contains("requests limit 2 per week on gpt-*"),
            "got {message}"
        );
        // A request naming no model passes the scoped windows.
        admission
            .reserve(&no_model)
            .await
            .expect("no model, no scope");

        // The token side: a hold is taken only from the window of the
        // model the request named.
        let admission = clocked(
            key_with_windows(vec![scoped(
                FIVE_HOURS,
                WindowMetric::Tokens,
                1_000,
                &["claude-*"],
            )]),
            &clock,
        );
        let held = admission
            .reserve(&claude(500))
            .await
            .expect("500/1000 claude tokens");
        let (_, message, _) = refusal(admission.reserve(&claude(600)).await);
        assert!(
            message.contains("tokens limit 1000 per 5-hour cycle on claude-*"),
            "got {message}"
        );
        admission
            .reserve(&gpt(50_000))
            .await
            .expect("the claude token window does not hold gpt tokens");
        admission.settle(
            &held,
            &AdmissionOutcome {
                succeeded: true,
                usage: Some(&usage(400, 0)),
                cost: None,
            },
        );
        admission
            .reserve(&claude(600))
            .await
            .expect("400 billed + 600 estimated is exactly the cap");
    }

    #[tokio::test]
    async fn shorthand_and_a_window_both_hold() {
        let (_now, clock) = ticking(at("2026-11-23T09:00:00Z"));
        let request = || claim("key", "p", "m", 1, None);
        let with = |rpd: u64, per_day: u64| {
            clocked(
                KeyPolicy {
                    limits: KeyWindowLimits {
                        rpd: Some(rpd),
                        ..KeyWindowLimits::default()
                    },
                    windows: vec![window(LimitWindow::Day, WindowMetric::Requests, per_day)],
                    ..KeyPolicy::default()
                },
                &clock,
            )
        };

        let admission = with(3, 2);
        admission
            .reserve(&request())
            .await
            .expect("1/2 window, 1/3 rpd");
        admission
            .reserve(&request())
            .await
            .expect("2/2 window, 2/3 rpd");
        let (status, message, _) = refusal(admission.reserve(&request()).await);
        assert_eq!(status, 429);
        assert!(
            message.contains("requests limit 2 per day") && !message.contains("rpd limit"),
            "the window refused, not rpd: {message}"
        );

        let admission = with(2, 3);
        admission
            .reserve(&request())
            .await
            .expect("1/3 window, 1/2 rpd");
        admission
            .reserve(&request())
            .await
            .expect("2/3 window, 2/2 rpd");
        let (status, message, _) = refusal(admission.reserve(&request()).await);
        assert_eq!(status, 429);
        assert!(
            message.contains("rpd limit 2") && !message.contains("requests limit"),
            "rpd refused, not the window: {message}"
        );
    }

    #[tokio::test]
    async fn windows_configured_alike_are_one_demand_at_the_tightest_cap() {
        let (_now, clock) = ticking(at("2026-11-23T09:00:00Z"));
        let request = || claim("key", "p", "m", 250, Some(250));
        // Two tokens windows over one cycle: a 500-token request takes 500
        // of their one counter, not 500 per window, so three fit under
        // 1,900 and the fourth is refused.
        let admission = clocked(
            key_with_windows(vec![
                window(FIVE_HOURS, WindowMetric::Tokens, 1_900),
                window(FIVE_HOURS, WindowMetric::Tokens, 1_900),
            ]),
            &clock,
        );
        for _ in 0..3 {
            admission
                .reserve(&request())
                .await
                .expect("500 of 1,900 tokens, however many windows count them");
        }
        let (status, message, _) = refusal(admission.reserve(&request()).await);
        assert_eq!(status, 429);
        assert!(
            message.contains("tokens limit 1900 per 5-hour cycle"),
            "got {message}"
        );

        // Of two different caps the tighter one refuses.
        let admission = clocked(
            key_with_windows(vec![
                window(FIVE_HOURS, WindowMetric::Tokens, 1_900),
                window(FIVE_HOURS, WindowMetric::Tokens, 900),
            ]),
            &clock,
        );
        admission
            .reserve(&request())
            .await
            .expect("500 of 900 tokens");
        let (status, message, _) = refusal(admission.reserve(&request()).await);
        assert_eq!(status, 429);
        assert!(
            message.contains("tokens limit 900 per 5-hour cycle"),
            "got {message}"
        );
    }

    #[tokio::test]
    async fn a_request_reserving_no_tokens_is_refused_once_the_window_is_over() {
        // A route with no token estimator (the endpoint families) reserves
        // nothing. The window refuses it all the same once the tokens the
        // provider reported have taken it over.
        let (_now, clock) = ticking(at("2026-11-23T09:00:00Z"));
        let admission = clocked(
            key_with_windows(vec![window(FIVE_HOURS, WindowMetric::Tokens, 100)]),
            &clock,
        );
        let held = admission
            .reserve(&claim("key", "p", "m", 50, Some(50)))
            .await
            .expect("100 of 100 tokens estimated");
        admission
            .reserve(&claim("key", "p", "m", 0, None))
            .await
            .expect("nothing is over while the hold is exactly at the cap");
        admission.settle(
            &held,
            &AdmissionOutcome {
                succeeded: true,
                usage: Some(&usage(150, 0)),
                cost: None,
            },
        );
        let (status, message, _) =
            refusal(admission.reserve(&claim("key", "p", "m", 0, None)).await);
        assert_eq!(status, 429);
        assert!(
            message.contains("tokens limit 100 per 5-hour cycle"),
            "got {message}"
        );
    }

    #[tokio::test]
    async fn two_admissions_over_one_backend_share_one_window() {
        // Two PolicyAdmission instances (two replicas) over one backend
        // enforce one week window between them.
        let (_now, clock) = ticking(at("2026-11-23T09:00:00Z"));
        let backend: Arc<dyn AdmissionBackend> = Arc::new(MemoryAdmissionBackend::new());
        let keys = HashMap::from([(
            "key".to_owned(),
            key_with_windows(vec![window(LimitWindow::Week, WindowMetric::Requests, 2)]),
        )]);
        let over = || {
            PolicyAdmission::over_backend(
                keys.clone(),
                HashMap::new(),
                HashMap::new(),
                Arc::clone(&backend),
            )
        };
        let replica_a = clocked_over(over(), &clock);
        let replica_b = clocked_over(over(), &clock);
        let big = || claim("key", "p", "m", 500, Some(500));

        replica_a.reserve(&big()).await.expect("a: 1/2 requests");
        let on_b = replica_b.reserve(&big()).await.expect("b: 2/2 requests");
        let (status, message, wait) = refusal(replica_a.reserve(&big()).await);
        assert_eq!(status, 429);
        assert!(
            message.contains("requests limit 2 per week"),
            "got {message}"
        );
        assert_eq!(wait, Some(Duration::from_secs(6 * 86_400 + 15 * 3_600)));

        // A request that failed before any usage gave the window nothing
        // back: requests are counted when they are admitted.
        replica_b.settle(&on_b, &failed());
        let (status, message, _) = refusal(replica_a.reserve(&big()).await);
        assert_eq!(status, 429, "{message}");
        let on_a = replica_a.reserve(&claim("key", "p", "m", 1, Some(1))).await;
        refusal(on_a);
    }

    #[tokio::test]
    async fn the_first_window_in_configured_order_names_the_refusal() {
        let requests = window(LimitWindow::Day, WindowMetric::Requests, 1);
        let tokens = window(LimitWindow::Day, WindowMetric::Tokens, 100);
        for (windows, expected) in [
            (
                vec![requests.clone(), tokens.clone()],
                "requests limit 1 per day",
            ),
            (vec![tokens, requests], "tokens limit 100 per day"),
        ] {
            let (_now, clock) = ticking(at("2026-11-23T09:00:00Z"));
            let admission = clocked(key_with_windows(windows), &clock);
            admission
                .reserve(&claim("key", "p", "m", 50, Some(50)))
                .await
                .expect("one request, 100 tokens");
            let (status, message, wait) = refusal(
                admission
                    .reserve(&claim("key", "p", "m", 50, Some(50)))
                    .await,
            );
            assert_eq!(status, 429);
            assert!(message.contains(expected), "got {message}");
            assert_eq!(wait, Some(Duration::from_secs(15 * 3_600)));
        }
    }

    #[tokio::test]
    async fn a_refusal_by_a_later_check_leaves_no_window_count_behind() {
        let (_now, clock) = ticking(at("2026-11-23T09:00:00Z"));
        // One request and 1,000 tokens a day, beside a budget the first
        // claim cannot afford: 100 in + 100 out estimates 0.2 USD.
        let admission = clocked(
            KeyPolicy {
                budget: Some(KeyBudgetConfig {
                    usd_per_day: "0.15".parse().expect("decimal"),
                    unestimatable: UnestimatableCostPolicy::Reject,
                    assumed_max_output_tokens: 100,
                }),
                windows: vec![
                    window(LimitWindow::Day, WindowMetric::Tokens, 1_000),
                    window(LimitWindow::Day, WindowMetric::Requests, 1),
                ],
                ..KeyPolicy::default()
            },
            &clock,
        );
        let (status, message, _) = refusal(
            admission
                .reserve(&claim("key", "p", "m", 100, Some(100)))
                .await,
        );
        assert_eq!(status, 402, "{message}");
        admission
            .reserve(&claim("key", "p", "m", 10, Some(10)))
            .await
            .expect("the refused request took neither the request nor the tokens");

        // The same for a saturated concurrency cap: of two requests a day,
        // one was admitted and holds the only slot, so the second has a
        // window left but no slot.
        let admission = PolicyAdmission::new(
            HashMap::from([(
                "key".to_owned(),
                key_with_windows(vec![window(LimitWindow::Day, WindowMetric::Requests, 2)]),
            )]),
            HashMap::new(),
            HashMap::from([("p".to_owned(), (Some(1), HashMap::new()))]),
        );
        let held = admission
            .reserve(&claim("key", "p", "m", 1, None))
            .await
            .expect("the slot");
        let capped = admission
            .reserve(&claim("key", "p", "m", 1, None))
            .await
            .expect_err("the only slot is held");
        assert!(matches!(capped, EngineError::Overloaded { .. }));
        admission.settle(&held, &failed());
        admission
            .reserve(&claim("key", "p", "m", 1, None))
            .await
            .expect("the capped refusal did not count as a request");
        let (_, message, _) = refusal(admission.reserve(&claim("key", "p", "m", 1, None)).await);
        assert!(
            message.contains("requests limit 2 per day"),
            "exactly two requests were counted: {message}"
        );
    }

    #[tokio::test]
    async fn a_cost_window_estimates_like_the_daily_budget() {
        // Without a budget block an unpriced model is rejected, and 4096
        // output tokens are assumed when the request sets no max_tokens.
        let bare = key_with_windows(vec![window(
            LimitWindow::Week,
            WindowMetric::Cost,
            micro_usd("4"),
        )]);
        let rejecting = admission(bare);
        let (status, message, wait) = refusal(
            rejecting
                .reserve(&claim("key", "p", "unpriced", 1, Some(1)))
                .await,
        );
        assert_eq!(status, 402);
        assert!(message.contains("cannot be estimated"), "got {message}");
        assert_eq!(wait, None, "no window can be blamed for a missing price");
        // 100 input + 4096 assumed output at 0.001 is 4.196 USD: over.
        refusal(rejecting.reserve(&claim("key", "p", "m", 100, None)).await);
        rejecting
            .reserve(&claim("key", "p", "m", 100, Some(100)))
            .await
            .expect("the request's own max_tokens is what is estimated");

        // With a budget block, its assumed output and unestimatable
        // policy apply to the window as well.
        let mut policy = key_with_windows(vec![window(
            LimitWindow::Week,
            WindowMetric::Cost,
            micro_usd("0.9"),
        )]);
        policy.budget = Some(KeyBudgetConfig {
            usd_per_day: "100".parse().expect("decimal"),
            unestimatable: UnestimatableCostPolicy::ReserveUsd {
                usd: "0.5".parse().expect("decimal"),
            },
            assumed_max_output_tokens: 100,
        });
        let windowed = admission(policy);
        windowed
            .reserve(&claim("key", "p", "m", 100, None))
            .await
            .expect("100 + the assumed 100 output tokens is 0.2 USD");
        windowed
            .reserve(&claim("key", "p", "unpriced", 1, Some(1)))
            .await
            .expect("an unpriced model reserves the fixed 0.5 USD");
        let (status, message, _) = refusal(
            windowed
                .reserve(&claim("key", "p", "unpriced", 1, Some(1)))
                .await,
        );
        assert_eq!(status, 402);
        assert!(
            message.contains("cost limit 0.9 USD per week"),
            "got {message}"
        );
    }

    fn config_window(
        period: WindowPeriod,
        hours: Option<u32>,
        metric: WindowMetric,
        max: &str,
        models: &[&str],
    ) -> BudgetWindow {
        BudgetWindow {
            period,
            days: None,
            hours,
            metric,
            max: max.parse().expect("decimal"),
            models: models.iter().map(|model| (*model).to_owned()).collect(),
        }
    }

    /// A policy key carrying `windows` and nothing else.
    fn policy_key(windows: Vec<BudgetWindow>) -> ClientKeySpec {
        ClientKeySpec::Policy {
            verifier: secrecy::SecretString::from("phc"),
            allow_models: Vec::new(),
            allow_providers: Vec::new(),
            limits: None,
            budget: None,
            windows,
        }
    }

    /// The `[auth]` of a config with one policy key carrying `windows`.
    fn auth_with_windows(id: &str, windows: Vec<BudgetWindow>) -> AuthConfig {
        AuthConfig {
            mode: llm_proxy_core::AuthMode::ClientKeys,
            clients: HashMap::from([(id.to_owned(), policy_key(windows))]),
            admin: None,
            legacy_bare_tokens: false,
        }
    }

    fn recorded(
        caller: &'static str,
        model: Option<&'static str>,
        requests: u64,
        tokens: u64,
        cost: &str,
    ) -> CallerUsage {
        CallerUsage {
            caller: caller.to_owned(),
            model: model.map(str::to_owned),
            requests,
            tokens,
            cost: cost.parse().expect("decimal"),
        }
    }

    /// What a ledger holds from each of `starts` on, given rows received at
    /// known instants: one row per caller and model, as the ledger query
    /// groups them.
    fn usage_since(
        starts: &BTreeSet<i64>,
        rows: &[(i64, CallerUsage)],
    ) -> BTreeMap<i64, Vec<CallerUsage>> {
        starts
            .iter()
            .map(|start| {
                (
                    *start,
                    rows.iter()
                        .filter(|(at, _)| at >= start)
                        .map(|(_, row)| row.clone())
                        .collect(),
                )
            })
            .collect()
    }

    /// Two keys' windows over one ledger: laptop's day, week and 5-hour
    /// cycle, and phone's month, which reaches back before all of them.
    fn mixed_windows() -> (AuthConfig, Vec<BudgetWindow>, Vec<BudgetWindow>) {
        let laptop = vec![
            config_window(
                WindowPeriod::Day,
                None,
                WindowMetric::Tokens,
                "1100",
                &["claude-*"],
            ),
            config_window(
                WindowPeriod::Week,
                None,
                WindowMetric::Requests,
                "2",
                &["claude-*"],
            ),
            config_window(WindowPeriod::Hours, Some(5), WindowMetric::Cost, "0.7", &[]),
        ];
        let phone = vec![config_window(
            WindowPeriod::Month,
            None,
            WindowMetric::Requests,
            "9",
            &[],
        )];
        let mut auth = auth_with_windows("laptop", laptop.clone());
        auth.clients
            .insert("phone".to_owned(), policy_key(phone.clone()));
        (auth, laptop, phone)
    }

    /// What an earlier process left: laptop's two claude requests on Monday
    /// the 23rd, phone's nine the same day, and one gpt request on Wednesday
    /// the 25th at 08:30, each row received at the given instant.
    fn earlier_usage() -> [(i64, CallerUsage); 3] {
        [
            (
                at("2026-11-23T10:00:00Z"),
                recorded("laptop", Some("claude-sonnet-4-6"), 2, 1_000, "0.4"),
            ),
            (
                at("2026-11-23T11:00:00Z"),
                recorded("phone", Some("claude-sonnet-4-6"), 9, 9_000, "9"),
            ),
            (
                at("2026-11-25T08:30:00Z"),
                recorded("laptop", Some("gpt-4o"), 1, 500, "0.2"),
            ),
        ]
    }

    /// The admission over a backend whose windows were started from what
    /// `earlier_usage` holds, with each model priced at 0.001 USD a token, so
    /// a (100 in, 100 out) claim estimates 0.2 USD.
    fn rebuilt_admission(
        backend: Arc<MemoryAdmissionBackend>,
        laptop: &[BudgetWindow],
        phone: &[BudgetWindow],
        clock: &TestClock,
    ) -> PolicyAdmission {
        let rules = |windows: &[BudgetWindow]| {
            key_with_windows(windows.iter().map(WindowRule::from_config).collect())
        };
        clocked_over(
            PolicyAdmission::over_backend(
                HashMap::from([
                    ("laptop".to_owned(), rules(laptop)),
                    ("phone".to_owned(), rules(phone)),
                ]),
                HashMap::from([
                    (
                        ("p".to_owned(), "claude-sonnet-4-6".to_owned()),
                        pricing("0.001", "0.001"),
                    ),
                    (
                        ("p".to_owned(), "gpt-4o".to_owned()),
                        pricing("0.001", "0.001"),
                    ),
                ]),
                HashMap::new(),
                backend as Arc<dyn AdmissionBackend>,
            ),
            clock,
        )
    }

    #[test]
    fn the_ledger_is_read_from_where_each_windows_own_bucket_began() {
        // Wednesday 2026-11-25 09:00 UTC: this week began on Monday the
        // 23rd, today at 00:00 and the 5-hour cycle, counted from the epoch,
        // at 07:00.
        let instant =
            OffsetDateTime::from_unix_timestamp(at("2026-11-25T09:00:00Z")).expect("instant");
        let (auth, laptop, phone) = mixed_windows();
        assert_eq!(
            window_starts(&auth, instant).expect("placed"),
            BTreeSet::from([
                at("2026-11-01T00:00:00Z"),
                at("2026-11-23T00:00:00Z"),
                at("2026-11-25T00:00:00Z"),
                at("2026-11-25T07:00:00Z"),
            ]),
            "the month's, the week's, the day's and the cycle's starts, each once"
        );
        assert_eq!(
            window_starts(&auth_with_windows("laptop", laptop), instant).expect("placed"),
            BTreeSet::from([
                at("2026-11-23T00:00:00Z"),
                at("2026-11-25T00:00:00Z"),
                at("2026-11-25T07:00:00Z"),
            ]),
            "another key's month adds a start; it does not move laptop's"
        );
        assert_eq!(
            window_starts(&auth_with_windows("phone", phone), instant).expect("placed"),
            BTreeSet::from([at("2026-11-01T00:00:00Z")])
        );
        assert!(
            window_starts(&auth_with_windows("laptop", Vec::new()), instant)
                .expect("placed")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_rebuilt_window_holds_what_an_earlier_process_used() {
        let instant =
            OffsetDateTime::from_unix_timestamp(at("2026-11-25T09:00:00Z")).expect("instant");
        let (now, clock) = ticking(at("2026-11-25T09:00:00Z"));
        let (auth, laptop, phone) = mixed_windows();
        let starts = window_starts(&auth, instant).expect("placed");
        let backend = Arc::new(MemoryAdmissionBackend::new());
        assert_eq!(
            seed_windows(
                backend.as_ref(),
                &auth,
                &usage_since(&starts, &earlier_usage()),
                instant,
            )
            .expect("placed"),
            4
        );
        let admission = rebuilt_admission(Arc::clone(&backend), &laptop, &phone, &clock);
        let claude = |tokens: u64| {
            claim(
                "laptop",
                "p",
                "claude-sonnet-4-6",
                tokens / 2,
                Some(tokens / 2),
            )
        };
        let gpt = |tokens: u64| claim("laptop", "p", "gpt-4o", tokens / 2, Some(tokens / 2));
        let any = || claim("phone", "p", "claude-sonnet-4-6", 1, None);

        // The week holds Monday's two claude requests; the day, which began
        // this morning, holds none of their tokens.
        let (status, message, _) = refusal(admission.reserve(&claude(1_200)).await);
        assert_eq!(status, 429);
        assert!(
            message.contains("tokens limit 1100 per day on claude-*")
                && message.contains("(held 0, this request 1200)"),
            "got {message}"
        );
        let (status, message, _) = refusal(admission.reserve(&claude(1_000)).await);
        assert_eq!(status, 429);
        assert!(
            message.contains("requests limit 2 per week on claude-*"),
            "got {message}"
        );
        // The cycle began at 07:00 and holds this morning's 0.2 USD, not
        // Monday's 0.4: two 0.2 estimates fit beside it and a third does not.
        let first = admission.reserve(&gpt(200)).await.expect("0.2 + 0.2");
        let second = admission
            .reserve(&gpt(200))
            .await
            .expect("0.2 + 0.4 fills it");
        let (status, message, _) = refusal(admission.reserve(&gpt(200)).await);
        assert_eq!(status, 402);
        assert!(
            message.contains(
                "cost limit 0.7 USD per 5-hour cycle would be exceeded for this key \
                 (spent 0.2 USD, reserved in flight 0.4 USD"
            ),
            "got {message}"
        );
        // Nothing is reserved after a rebuild: a refund gives back only
        // the reservation the new process made.
        admission.settle(&first, &failed());
        admission.settle(&second, &failed());
        admission.reserve(&gpt(200)).await.expect("the refunds");
        // The month reaches back to Monday for the other key.
        let (_, message, _) = refusal(admission.reserve(&any()).await);
        assert!(
            message.contains("requests limit 9 per month"),
            "got {message}"
        );

        // The next week, day, cycle and month start empty: Tuesday
        // 2026-12-01, 09:00 UTC.
        now.store(at("2026-12-01T09:00:00Z"), Ordering::SeqCst);
        admission
            .reserve(&claude(200))
            .await
            .expect("nothing is carried over a boundary");
        admission.reserve(&gpt(200)).await.expect("a new cycle");
        admission.reserve(&any()).await.expect("a new month");
    }

    #[tokio::test]
    async fn no_window_is_started_from_rows_that_were_not_read() {
        // Started empty, the windows would let their key spend again: a
        // ledger that could not be read for one start starts none of them.
        let instant =
            OffsetDateTime::from_unix_timestamp(at("2026-11-25T09:00:00Z")).expect("instant");
        let (_now, clock) = ticking(at("2026-11-25T09:00:00Z"));
        let (auth, laptop, phone) = mixed_windows();
        let cycle = at("2026-11-25T07:00:00Z");
        let mut partial = usage_since(
            &window_starts(&auth, instant).expect("placed"),
            &earlier_usage(),
        );
        assert!(partial.remove(&cycle).is_some());
        let backend = Arc::new(MemoryAdmissionBackend::new());
        let error = seed_windows(backend.as_ref(), &auth, &partial, instant)
            .expect_err("one window's rows are missing");
        assert!(
            error.to_string().contains(&cycle.to_string()),
            "the refusal names the start: {error}"
        );
        let admission = rebuilt_admission(backend, &laptop, &phone, &clock);
        // Had the week started from its rows, this request were refused.
        admission
            .reserve(&claim("laptop", "p", "claude-sonnet-4-6", 100, Some(100)))
            .await
            .expect("no window was started");
    }

    #[tokio::test]
    async fn a_seeded_day_budget_refuses_when_spent() {
        // Fixed epoch for both the seed and the windows, so the day
        // boundary cannot move under the test (midnight UTC or otherwise).
        const NOW: i64 = 1_700_000_000;
        let today = OffsetDateTime::from_unix_timestamp(NOW).expect("timestamp");
        let backend = Arc::new(MemoryAdmissionBackend::new());
        // Startup seeding: today's ledger already shows the whole 1 USD
        // budget spent (1_000_000 micro-USD) across 4 requests.
        backend.seed_day(today, "key", 4, 1_000_000);
        let admission = PolicyAdmission::over_backend(
            HashMap::from([("key".to_owned(), budgeted("1"))]),
            HashMap::from([(("p".to_owned(), "m".to_owned()), pricing("0.001", "0.001"))]),
            HashMap::new(),
            Arc::clone(&backend) as Arc<dyn AdmissionBackend>,
        )
        .with_clock(move || OffsetDateTime::from_unix_timestamp(NOW).expect("timestamp"));

        let refused = admission
            .reserve(&claim("key", "p", "m", 500, Some(500)))
            .await
            .expect_err("the seeded spend consumed the whole day budget");
        assert!(matches!(refused, EngineError::BudgetExhausted { .. }));
        assert_eq!(refused.status_code(), 402);

        // The same seed dated yesterday rolls over: today starts empty.
        backend.seed_day(
            today - std::time::Duration::from_secs(86_400),
            "key",
            4,
            1_000_000,
        );
        admission
            .reserve(&claim("key", "p", "m", 500, Some(500)))
            .await
            .expect("yesterday's seeded spend must not carry into today");

        // The seeded request count feeds the rpd window: at its cap, refuse.
        let counted = Arc::new(MemoryAdmissionBackend::new());
        counted.seed_day(today, "key", 3, 0);
        let limited = PolicyAdmission::over_backend(
            HashMap::from([(
                "key".to_owned(),
                KeyPolicy {
                    limits: KeyWindowLimits {
                        rpd: Some(3),
                        ..KeyWindowLimits::default()
                    },
                    ..KeyPolicy::default()
                },
            )]),
            HashMap::new(),
            HashMap::new(),
            Arc::clone(&counted) as Arc<dyn AdmissionBackend>,
        )
        .with_clock(move || OffsetDateTime::from_unix_timestamp(NOW).expect("timestamp"));
        let refused = limited
            .reserve(&claim("key", "p", "m", 10, Some(10)))
            .await
            .expect_err("the seeded day already used every rpd slot");
        assert!(
            matches!(&refused, EngineError::RateLimited { message, .. } if message.contains("rpd")),
            "expected the seeded rpd counter to refuse, got {refused:?}"
        );
    }
}
