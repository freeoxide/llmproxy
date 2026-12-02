//! The order the ladder walks a pool's candidates in (plan 04 step 4):
//! members past their cooldown first, and the pool's strategy choosing which
//! of them goes first. `ordered` and `cheapest` keep no state; `rotate`,
//! `weighted` and `fastest` keep theirs here, in the engine, so it starts
//! afresh at a reload or a restart.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use llm_proxy_core::{ModelPricing, PoolConfig, PoolStrategy};
use rust_decimal::Decimal;
use time::OffsetDateTime;

use crate::EngineInner;
use crate::traits::RoutePlan;

/// Output tokens a request is priced at when it sets no `max_tokens`:
/// agent turns are mostly short answers.
const ASSUMED_OUTPUT_TOKENS: u64 = 1024;

/// How long a `fastest` sample takes to count half as much as a new one.
const HALF_LIFE: Duration = Duration::from_secs(20 * 60);
/// Past this since its last sample a member counts as not measured.
const STALE_AFTER: Duration = Duration::from_secs(60 * 60);
/// One `fastest` request in this many starts on a member left unmeasured.
const PROBE_EVERY: u8 = 5;
/// One `fastest` sample's weight, in the fixed point a [`Speed`] keeps.
const SAMPLE: u64 = 1 << 16;
/// The most a [`Speed`]'s samples together may weigh: sixteen of them.
const HISTORY_CAP: u64 = 16 * SAMPLE;

/// One plan candidate as a pool strategy sees it.
#[derive(Clone, Copy)]
struct Member<'a> {
    /// The member's provider name, as configured.
    name: &'a str,
    /// The candidate's index in the plan.
    candidate: usize,
    /// Whether the health sweep found the member past its cooldown.
    available: bool,
    /// What the member charges for the model the request encodes for on it.
    price: Option<&'a ModelPricing>,
}

/// The tokens a request is priced at.
#[derive(Clone, Copy)]
pub(crate) struct TokenEstimate {
    /// The engine's estimate of the prompt.
    input: u64,
    /// The request's `max_tokens`, else [`ASSUMED_OUTPUT_TOKENS`].
    output: u64,
}

impl TokenEstimate {
    pub(crate) fn new(input: u64, max_output: Option<u64>) -> Self {
        Self {
            input,
            output: max_output.unwrap_or(ASSUMED_OUTPUT_TOKENS),
        }
    }
}

/// The candidate indexes the ladder walks (plan 04 step 9): members past
/// their cooldown, the pool's strategy choosing which goes first. With every
/// member cooling the plan's order stands, since cooldowns reorder and never
/// refuse service, and no strategy state moves.
pub(crate) async fn candidate_order(
    inner: &EngineInner,
    session_id: Option<&str>,
    plan: &RoutePlan,
    estimate: TokenEstimate,
    now: OffsetDateTime,
    streaming: bool,
) -> Vec<usize> {
    let mut swept = Vec::with_capacity(plan.candidates.len());
    for (candidate, target) in plan.candidates.iter().enumerate() {
        let name = target.target.provider_name.as_str();
        swept.push(Member {
            name,
            candidate,
            available: inner.health.provider_available(name, now).await,
            price: inner
                .providers
                .pricing_for(name, &target.target.upstream_model),
        });
    }
    let pool = inner.providers.pool(&plan.route);
    let pinned = if let Some(pool) = pool.filter(|pool| pool.affinity.sticky)
        && let Some(session) = session_id
    {
        inner.affinity.pinned(session, &pool.affinity, now).await
    } else {
        None
    };
    order(
        &inner.ordering,
        pool,
        &swept,
        pinned.as_deref(),
        OrderContext {
            estimate,
            now,
            streaming,
        },
    )
}

/// Request facts shared by the strategy helpers inside [`order`].
#[derive(Clone, Copy)]
struct OrderContext {
    estimate: TokenEstimate,
    now: OffsetDateTime,
    streaming: bool,
}

/// Notes that a stream `route` served from `member` came to its first event
/// `first_event` into its attempt: a sample for a pool routed `fastest`, and
/// nothing to any other route.
pub(crate) fn note_first_event(
    inner: &EngineInner,
    route: &str,
    member: &str,
    first_event: Duration,
) {
    let Some(pool) = inner
        .providers
        .pool(route)
        .filter(|pool| pool.strategy == PoolStrategy::Fastest)
    else {
        return;
    };
    let sample = u64::try_from(first_event.as_micros()).unwrap_or(u64::MAX);
    inner.ordering.with_pool(&pool.name, |state| {
        state.note(member, sample, OffsetDateTime::now_utc());
    });
}

/// [`candidate_order`]'s decision, once every candidate has been swept.
fn order(
    ordering: &OrderingState,
    pool: Option<&PoolConfig>,
    swept: &[Member<'_>],
    pinned: Option<&str>,
    ctx: OrderContext,
) -> Vec<usize> {
    if !swept.iter().any(|member| member.available) {
        return (0..swept.len()).collect();
    }
    let plan_order = || -> Vec<usize> {
        swept
            .iter()
            .filter(|member| member.available)
            .map(|member| member.candidate)
            .collect()
    };
    let Some(pool) = pool else {
        return plan_order();
    };
    // The router sorts a pinned member to the front of the plan; a strategy
    // reads the members in their configured order.
    let Some(members) = configured_members(pool, swept) else {
        return plan_order();
    };
    match pool.strategy {
        PoolStrategy::Ordered => plan_order(),
        PoolStrategy::Rotate => {
            ordering.with_pool(&pool.name, |state| state.rotate(&members, pinned))
        }
        PoolStrategy::Weighted => ordering.with_pool(&pool.name, |state| {
            state.weighted(&members, &pool.weights, pinned)
        }),
        PoolStrategy::Cheapest => {
            let healthy = healthy(&members);
            let pinned = pinned_member(&healthy, pinned).map(|member| member.candidate);
            with_first(
                cheapest(&healthy, ctx.estimate).unwrap_or_else(plan_order),
                pinned,
            )
        }
        PoolStrategy::Fastest => ordering
            .with_pool(&pool.name, |state| {
                state.fastest(&members, pinned, ctx.now, ctx.streaming)
            })
            .unwrap_or_else(plan_order),
    }
}

/// `cheapest`'s order over the healthy `members`: the priced ones by what
/// the request costs them, ties in configured order, then the unpriced ones
/// as configured. `None` when none is priced. A cache price is never part of
/// the cost, since whether a request reads or writes a cache is not known
/// before it is sent.
fn cheapest(members: &[Member<'_>], estimate: TokenEstimate) -> Option<Vec<usize>> {
    let mut priced: Vec<(Decimal, usize)> = members
        .iter()
        .filter_map(|member| Some((expected_cost(member.price?, estimate), member.candidate)))
        .collect();
    if priced.is_empty() {
        return None;
    }
    priced.sort_by_key(|(cost, _)| *cost);
    let mut order: Vec<usize> = priced.iter().map(|(_, candidate)| *candidate).collect();
    order.extend(
        members
            .iter()
            .filter(|member| member.price.is_none())
            .map(|member| member.candidate),
    );
    Some(order)
}

/// What the request costs at `price`; past what a `Decimal` holds, it costs
/// the most there is.
fn expected_cost(price: &ModelPricing, estimate: TokenEstimate) -> Decimal {
    let term = |tokens: u64, per_token: Decimal| Decimal::from(tokens).saturating_mul(per_token);
    term(estimate.input, price.input).saturating_add(term(estimate.output, price.output))
}

/// The plan's candidates as `pool`'s members, in configured order. `None`
/// when the plan is not that pool's expansion (a custom router's plan), whose
/// own order then stands.
fn configured_members<'a>(pool: &PoolConfig, swept: &[Member<'a>]) -> Option<Vec<Member<'a>>> {
    let mut members = Vec::with_capacity(pool.members.len());
    for name in &pool.members {
        members.push(*swept.iter().find(|member| member.name == *name)?);
    }
    (members.len() == swept.len()).then_some(members)
}

/// The turn, running weights and first-event samples of every pool with a
/// strategy that keeps state.
#[derive(Debug, Default)]
pub(crate) struct OrderingState {
    pools: Mutex<HashMap<String, PerPool>>,
}

impl OrderingState {
    /// Runs one strategy step against `pool`'s state, which starts on first
    /// use. Synchronous: a caller finishes its awaits before coming here.
    fn with_pool<T>(&self, pool: &str, step: impl FnOnce(&mut PerPool) -> T) -> T {
        let mut pools = self
            .pools
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(state) = pools.get_mut(pool) {
            return step(state);
        }
        step(pools.entry(pool.to_owned()).or_default())
    }
}

/// One pool's strategy state.
#[derive(Debug, Default)]
struct PerPool {
    /// How many requests the pool has started in turn.
    cursor: u64,
    /// Each member's running weight (smooth weighted round robin).
    current: HashMap<String, i64>,
    /// Each member's time to its first event, once measured or probed.
    speeds: HashMap<String, Speed>,
    /// Requests counted towards the next probe.
    toward_probe: u8,
}

impl PerPool {
    /// Records that `member`'s stream reached its first event `sample`
    /// microseconds into its attempt.
    fn note(&mut self, member: &str, sample: u64, now: OffsetDateTime) {
        self.speeds
            .entry(member.to_owned())
            .or_default()
            .note(sample, now);
    }

    /// `fastest`: the measured members by their decayed mean time to a first
    /// event, then the others as configured. One streaming request in
    /// [`PROBE_EVERY`] that could explore starts on the member gone longest
    /// without a sample; non-streaming and pinned requests never consume a
    /// probe slot. `None` when nothing is measured.
    fn fastest(
        &mut self,
        members: &[Member<'_>],
        pinned: Option<&str>,
        now: OffsetDateTime,
        streaming: bool,
    ) -> Option<Vec<usize>> {
        let healthy = healthy(members);
        let pinned = pinned_member(&healthy, pinned);
        let mut measured = Vec::with_capacity(healthy.len());
        let mut unmeasured = Vec::new();
        for member in &healthy {
            match self
                .speeds
                .get(member.name)
                .filter(|speed| speed.measured(now))
            {
                Some(speed) => measured.push((speed.mean_us, member.candidate)),
                None => unmeasured.push(*member),
            }
        }
        if measured.is_empty() {
            return None;
        }
        measured.sort_by_key(|(mean_us, _)| *mean_us);
        let mut order: Vec<usize> = measured.iter().map(|(_, candidate)| *candidate).collect();
        order.extend(unmeasured.iter().map(|member| member.candidate));
        if streaming && pinned.is_none() && !unmeasured.is_empty() {
            self.toward_probe += 1;
            if self.toward_probe >= PROBE_EVERY {
                self.toward_probe = 0;
                let probed = unmeasured.iter().min_by_key(|member| {
                    self.speeds.get(member.name).and_then(|speed| speed.asked())
                });
                if let Some(probed) = probed {
                    self.speeds
                        .entry(probed.name.to_owned())
                        .or_default()
                        .probed = Some(now);
                    order = with_first(order, Some(probed.candidate));
                }
            }
        }
        Some(with_first(order, pinned.map(|member| member.candidate)))
    }

    /// Round robin: each request starts one healthy member further along. A
    /// pinned member goes first and leaves the cursor where it is.
    fn rotate(&mut self, members: &[Member<'_>], pinned: Option<&str>) -> Vec<usize> {
        let healthy = healthy(members);
        let pinned = pinned_member(&healthy, pinned);
        let start = rotate_start(self.cursor, healthy.len());
        if pinned.is_none() {
            self.cursor = self.cursor.wrapping_add(1);
        }
        let order = healthy
            .iter()
            .cycle()
            .skip(start)
            .take(healthy.len())
            .map(|member| member.candidate)
            .collect();
        with_first(order, pinned.map(|member| member.candidate))
    }

    /// Smooth weighted round robin: every healthy member's weight joins its
    /// running weight, the highest is picked, and the round's total is taken
    /// off the member that served. The pick goes first and the rest follow
    /// it in configured order.
    fn weighted(
        &mut self,
        members: &[Member<'_>],
        weights: &HashMap<String, u32>,
        pinned: Option<&str>,
    ) -> Vec<usize> {
        let healthy = healthy(members);
        let pinned = pinned_member(&healthy, pinned);
        // A member that left the pool takes its running weight with it; one
        // that is cooling keeps its own until it is back.
        self.current
            .retain(|name, _| members.iter().any(|member| member.name == name));
        let mut running = Vec::with_capacity(healthy.len());
        let mut total: i64 = 0;
        for member in &healthy {
            let weight = i64::from(weights.get(member.name).copied().unwrap_or(1));
            let current = self.current.entry(member.name.to_owned()).or_default();
            *current = current.saturating_add(weight);
            total = total.saturating_add(weight);
            running.push(*current);
        }
        // A pinned member pays in the pick's place: the share it served is
        // spent, and the others make up the difference.
        let picked = weighted_pick(&running).and_then(|pick| healthy.get(pick).copied());
        let charged = pinned.or(picked);
        if let Some(charged) = charged
            && let Some(current) = self.current.get_mut(charged.name)
        {
            *current = current.saturating_sub(total);
        }
        // The pick goes first and the rest after it as configured, a pinned
        // member ahead of them all.
        let order = healthy.iter().map(|member| member.candidate).collect();
        with_first(
            with_first(order, picked.map(|member| member.candidate)),
            pinned.map(|member| member.candidate),
        )
    }
}

/// Where a rotation over `len` members starts: the cursor counted modulo
/// `len`.
fn rotate_start(cursor: u64, len: usize) -> usize {
    let Some(len) = u64::try_from(len).ok().filter(|len| *len > 0) else {
        return 0;
    };
    usize::try_from(cursor % len).unwrap_or(0)
}

/// The member with the highest running weight, the first of equals.
fn weighted_pick(running: &[i64]) -> Option<usize> {
    let mut best: Option<(usize, i64)> = None;
    for (index, &weight) in running.iter().enumerate() {
        if best.is_none_or(|(_, top)| weight > top) {
            best = Some((index, weight));
        }
    }
    best.map(|(index, _)| index)
}

/// `order` with `first` moved to its front; `order` itself when `first` is
/// not in it.
fn with_first(order: Vec<usize>, first: Option<usize>) -> Vec<usize> {
    let Some(first) = first.filter(|first| order.contains(first)) else {
        return order;
    };
    let mut arranged = Vec::with_capacity(order.len());
    arranged.push(first);
    arranged.extend(order.into_iter().filter(|candidate| *candidate != first));
    arranged
}

/// The members past their cooldown.
fn healthy<'a>(members: &[Member<'a>]) -> Vec<Member<'a>> {
    members
        .iter()
        .filter(|member| member.available)
        .copied()
        .collect()
}

/// The pinned member, when it is one of `members`.
fn pinned_member<'a>(members: &[Member<'a>], pinned: Option<&str>) -> Option<Member<'a>> {
    members
        .iter()
        .copied()
        .find(|member| pinned.is_some_and(|pinned| pinned == member.name))
}

/// A member's time to its first event under `fastest`: a mean of its
/// samples, each weighing less the longer ago it was taken.
#[derive(Debug, Default)]
struct Speed {
    /// The decayed mean, in microseconds.
    mean_us: u64,
    /// How much the mean's samples weigh together, in [`SAMPLE`]ths of a
    /// sample.
    weight: u64,
    /// When the last sample was taken.
    sampled: Option<OffsetDateTime>,
    /// When a probe last started on the member, so the next goes to one
    /// left alone longer.
    probed: Option<OffsetDateTime>,
}

impl Speed {
    /// Whether the last sample is recent enough to rank the member by.
    fn measured(&self, now: OffsetDateTime) -> bool {
        self.sampled
            .is_some_and(|at| elapsed(at, now) <= STALE_AFTER)
    }

    /// When a sample or a probe last went to the member: never, when neither
    /// did.
    fn asked(&self) -> Option<OffsetDateTime> {
        self.sampled.max(self.probed)
    }

    /// Folds in a sample of `sample` microseconds taken at `now`.
    fn note(&mut self, sample: u64, now: OffsetDateTime) {
        let history = self.sampled.map_or(Duration::ZERO, |at| elapsed(at, now));
        // The new sample always weighs one, so the history makes room for it.
        let weight = decayed(self.weight, history).min(HISTORY_CAP.saturating_sub(SAMPLE));
        let sum =
            u128::from(self.mean_us) * u128::from(weight) + u128::from(sample) * u128::from(SAMPLE);
        self.mean_us = u64::try_from(sum / u128::from(weight + SAMPLE)).unwrap_or(u64::MAX);
        self.weight = weight + SAMPLE;
        self.sampled = Some(now);
    }
}

/// `weight` after `since`: halved for every whole [`HALF_LIFE`] in it, then
/// scaled down over what is left towards the next halving.
fn decayed(weight: u64, since: Duration) -> u64 {
    if since.is_zero() {
        return weight;
    }
    let (since, half_life) = (since.as_nanos(), HALF_LIFE.as_nanos());
    let halvings = u32::try_from(since / half_life).unwrap_or(u32::MAX);
    let Some(halved) = weight.checked_shr(halvings) else {
        return 0;
    };
    let scaled = u128::from(halved) * (2 * half_life - since % half_life) / (2 * half_life);
    u64::try_from(scaled).unwrap_or(u64::MAX)
}

/// How long before `now` `at` was: nothing at all when `at` lies ahead.
fn elapsed(at: OffsetDateTime, now: OffsetDateTime) -> Duration {
    Duration::try_from(now - at).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    const NAMES: [&str; 3] = ["a", "b", "c"];

    /// A request of a thousand input tokens that sets no `max_tokens`.
    fn estimate() -> TokenEstimate {
        TokenEstimate::new(1_000, None)
    }

    /// `secs` after the epoch.
    fn at(secs: i64) -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp(secs).expect("a valid time")
    }

    /// The moment every request of a test is made, unless it says otherwise.
    fn now() -> OffsetDateTime {
        at(1_800_000_000)
    }

    fn pool(
        name: &str,
        members: &[&str],
        strategy: PoolStrategy,
        weights: &[(&str, u32)],
    ) -> PoolConfig {
        PoolConfig {
            name: name.to_owned(),
            members: members.iter().map(|member| (*member).to_owned()).collect(),
            strategy,
            weights: weights
                .iter()
                .map(|(member, weight)| ((*member).to_owned(), *weight))
                .collect(),
            retry: Default::default(),
            affinity: Default::default(),
            health: Default::default(),
        }
    }

    /// A plan whose candidates are `names`, in that order; the `cooling`
    /// ones are still inside their cooldown.
    fn swept<'a>(names: &[&'a str], cooling: &[&str]) -> Vec<Member<'a>> {
        names
            .iter()
            .enumerate()
            .map(|(candidate, &name)| Member {
                name,
                candidate,
                available: !cooling.contains(&name),
                price: None,
            })
            .collect()
    }

    /// A price of `input` and `output` dollars per token, each in millionths.
    fn price(input: i64, output: i64) -> Option<ModelPricing> {
        Some(ModelPricing {
            input: Decimal::new(input, 6),
            output: Decimal::new(output, 6),
            ..ModelPricing::default()
        })
    }

    /// Healthy members `names` costing what `prices` says, in that order;
    /// `None` prices no model.
    fn costing<'a>(names: &[&'a str], prices: &'a [Option<ModelPricing>]) -> Vec<Member<'a>> {
        names
            .iter()
            .zip(prices)
            .enumerate()
            .map(|(candidate, (&name, price))| Member {
                name,
                candidate,
                available: true,
                price: price.as_ref(),
            })
            .collect()
    }

    /// Notes for `pool` that each member's stream reached its first event
    /// `millis` milliseconds into its attempt at `at`.
    fn samples(state: &OrderingState, pool: &str, samples: &[(&str, u64)], at: OffsetDateTime) {
        state.with_pool(pool, |state| {
            for (member, millis) in samples {
                state.note(member, millis * 1_000, at);
            }
        });
    }

    /// Streaming order helper for tests that exercise strategy ordering.
    fn order(
        ordering: &OrderingState,
        pool: Option<&PoolConfig>,
        swept: &[Member<'_>],
        pinned: Option<&str>,
        estimate: TokenEstimate,
        now: OffsetDateTime,
    ) -> Vec<usize> {
        super::order(
            ordering,
            pool,
            swept,
            pinned,
            OrderContext {
                estimate,
                now,
                streaming: true,
            },
        )
    }

    /// What `requests` requests through `pool` were ordered as at `at`, each
    /// finding the `cooling` members still inside their cooldown.
    fn requests_at(
        state: &OrderingState,
        pool: &PoolConfig,
        names: &[&str],
        cooling: &[&str],
        requests: usize,
        at: OffsetDateTime,
    ) -> Vec<Vec<usize>> {
        let swept = swept(names, cooling);
        (0..requests)
            .map(|_| order(state, Some(pool), &swept, None, estimate(), at))
            .collect()
    }

    /// [`requests_at`] at [`now`].
    fn requests(
        state: &OrderingState,
        pool: &PoolConfig,
        names: &[&str],
        cooling: &[&str],
        requests: usize,
    ) -> Vec<Vec<usize>> {
        requests_at(state, pool, names, cooling, requests, now())
    }

    /// What [`PerPool::fastest`] itself answers for `pool`'s healthy
    /// `names` at `at`, before the configured order stands in for a `None`.
    fn ranked(
        state: &OrderingState,
        pool: &PoolConfig,
        names: &[&str],
        at: OffsetDateTime,
    ) -> Option<Vec<usize>> {
        state.with_pool(&pool.name, |state| {
            state.fastest(&swept(names, &[]), None, at, true)
        })
    }

    /// The member each order starts with.
    fn firsts(orders: &[Vec<usize>]) -> Vec<usize> {
        orders.iter().map(|order| order[0]).collect()
    }

    /// The member each of `requests` weighted rounds picks, the members
    /// being `a` and `b` at `weights`.
    fn weighted_firsts(weights: &[(&str, u32)], requests: usize) -> Vec<usize> {
        let mut state = PerPool::default();
        let members = swept(&["a", "b"], &[]);
        let weights: HashMap<String, u32> = weights
            .iter()
            .map(|(member, weight)| ((*member).to_owned(), *weight))
            .collect();
        (0..requests)
            .map(|_| state.weighted(&members, &weights, None))
            .map(|order| order[0])
            .collect()
    }

    /// The most times in a row `member` is picked.
    fn longest_run(firsts: &[usize], member: usize) -> usize {
        let mut longest = 0;
        let mut run = 0;
        for first in firsts {
            run = if *first == member { run + 1 } else { 0 };
            longest = longest.max(run);
        }
        longest
    }

    /// How many of `firsts` are `member`'s.
    fn picks(firsts: &[usize], member: usize) -> usize {
        firsts.iter().filter(|first| **first == member).count()
    }

    #[test]
    fn rotate_starts_each_request_one_member_further_along() {
        let state = OrderingState::default();
        let pool = pool("turn", &NAMES, PoolStrategy::Rotate, &[]);
        let orders = requests(&state, &pool, &NAMES, &[], 9);
        assert_eq!(
            firsts(&orders),
            [0, 1, 2, 0, 1, 2, 0, 1, 2],
            "three turns over three members, in configured order"
        );
        assert_eq!(orders[0], [0, 1, 2]);
        assert_eq!(orders[1], [1, 2, 0]);
        assert_eq!(orders[2], [2, 0, 1]);
        assert!(
            orders
                .iter()
                .all(|order| order.iter().collect::<HashSet<_>>().len() == 3),
            "every member stays in the order, so failover still reaches it"
        );
    }

    #[test]
    fn rotate_skips_a_cooling_member_and_alternates_the_rest() {
        let state = OrderingState::default();
        let pool = pool("cooling", &NAMES, PoolStrategy::Rotate, &[]);
        let orders = requests(&state, &pool, &NAMES, &["c"], 6);
        assert_eq!(firsts(&orders), [0, 1, 0, 1, 0, 1]);
        assert!(
            orders.iter().all(|order| !order.contains(&2)),
            "a cooling member is in no order at all"
        );
    }

    #[test]
    fn weighted_gives_each_member_its_share_without_bursts() {
        // Heavy and light weight, and a number of picks that divides evenly
        // into shares.
        for (heavy, light, picks) in [(3, 1, 12), (5, 1, 24), (2, 1, 12), (4, 3, 35)] {
            let sequence = weighted_firsts(&[("a", heavy), ("b", light)], picks);
            let heavy_picks = sequence.iter().filter(|first| **first == 0).count();
            let total = (heavy + light) as usize;
            assert_eq!(
                (heavy_picks, picks - heavy_picks),
                (
                    picks / total * heavy as usize,
                    picks / total * light as usize
                ),
                "weights {heavy}:{light} over {picks} picks"
            );
            for (member, weight) in [(0, heavy), (1, light)] {
                let run = longest_run(&sequence, member);
                assert!(
                    run <= weight as usize,
                    "a member weighing {weight} was picked {run} times in a row"
                );
            }
        }
    }

    #[test]
    fn members_weighing_the_same_rotate() {
        let state = OrderingState::default();
        let turning = pool("turn", &NAMES, PoolStrategy::Rotate, &[]);
        let rotate = firsts(&requests(&state, &turning, &NAMES, &[], 9));
        let even: [Vec<(&str, u32)>; 3] = [
            vec![],
            vec![("a", 1), ("b", 1)],
            vec![("a", 2), ("b", 2), ("c", 2)],
        ];
        for weights in even {
            let state = OrderingState::default();
            let pool = pool("even", &NAMES, PoolStrategy::Weighted, &weights);
            assert_eq!(
                firsts(&requests(&state, &pool, &NAMES, &[], 9)),
                rotate,
                "equal weights {weights:?} start each request where rotating would"
            );
        }
    }

    #[test]
    fn weighted_puts_the_rest_after_the_pick_in_configured_order() {
        let state = OrderingState::default();
        let pool = pool(
            "tail",
            &NAMES,
            PoolStrategy::Weighted,
            &[("a", 1), ("b", 3), ("c", 2)],
        );
        assert_eq!(
            requests(&state, &pool, &NAMES, &[], 2),
            [[1, 0, 2], [2, 0, 1]],
            "the pick goes first; the others follow it in configured order, whatever they weigh"
        );
    }

    #[test]
    fn weighted_splits_a_cooling_members_requests_by_the_others_weights() {
        let state = OrderingState::default();
        let pool = pool(
            "cooling",
            &NAMES,
            PoolStrategy::Weighted,
            &[("a", 3), ("b", 3), ("c", 1)],
        );

        // a cools from the start: b and c share the requests 3 to 1.
        let while_cooling = requests(&state, &pool, &NAMES, &["a"], 8);
        assert!(
            while_cooling.iter().all(|order| !order.contains(&0)),
            "a cooling member is in no order at all"
        );
        let sequence = firsts(&while_cooling);
        assert_eq!(
            (picks(&sequence, 1), picks(&sequence, 2)),
            (6, 2),
            "the members left share the requests by their own weights"
        );

        // a is back and takes its share again, 3 of every 7.
        let back = firsts(&requests(&state, &pool, &NAMES, &[], 7));
        assert_eq!(
            (picks(&back, 0), picks(&back, 1), picks(&back, 2)),
            (3, 3, 1),
            "a member back from a cooldown takes up its share, not a burst"
        );
        let shares_of: [(&[usize], &[(usize, u32)]); 2] = [
            (&sequence, &[(1, 3), (2, 1)]),
            (&back, &[(0, 3), (1, 3), (2, 1)]),
        ];
        for (picked, shares) in shares_of {
            for (member, weight) in shares {
                let run = longest_run(picked, *member);
                assert!(
                    run <= *weight as usize,
                    "member {member} weighing {weight} was picked {run} times in a row"
                );
            }
        }
    }

    #[test]
    fn a_cooling_member_keeps_its_place_in_the_weighted_round() {
        let state = OrderingState::default();
        let pool = pool(
            "kept",
            &NAMES,
            PoolStrategy::Weighted,
            &[("a", 3), ("b", 3), ("c", 1)],
        );
        // One turn each leaves a and b level at the top and c behind.
        assert_eq!(firsts(&requests(&state, &pool, &NAMES, &[], 3)), [0, 1, 2]);
        assert_eq!(
            firsts(&requests(&state, &pool, &NAMES, &["a"], 1)),
            [1],
            "the round goes on without a"
        );

        // b has taken a turn since a left, so a is picked as soon as it is
        // back: its running weight was kept while it cooled.
        let back = firsts(&requests(&state, &pool, &NAMES, &[], 7));
        assert_eq!(
            back[0], 0,
            "a member back from a cooldown is not set back to the start of the round"
        );
        assert_eq!(
            (picks(&back, 0), picks(&back, 1), picks(&back, 2)),
            (3, 3, 1),
            "and it takes its share"
        );
    }

    #[test]
    fn a_request_that_finds_every_member_cooling_takes_no_turn() {
        for strategy in [PoolStrategy::Rotate, PoolStrategy::Weighted] {
            let state = OrderingState::default();
            let weights = [("b", 3)];
            let plain = pool("plain", &NAMES, strategy, &weights);
            let interrupted = pool("interrupted", &NAMES, strategy, &weights);

            let untouched = requests(&state, &plain, &NAMES, &[], 5);
            let mut sequence = requests(&state, &interrupted, &NAMES, &[], 2);
            assert_eq!(
                requests(&state, &interrupted, &NAMES, &NAMES, 1),
                [vec![0, 1, 2]],
                "{strategy:?}: the plan's order stands when nothing is healthy"
            );
            sequence.extend(requests(&state, &interrupted, &NAMES, &[], 3));
            assert_eq!(
                sequence, untouched,
                "{strategy:?}: the turns after it run on from where they were"
            );
        }
    }

    #[test]
    fn a_pinned_member_goes_first_and_takes_no_turn_under_rotate() {
        let state = OrderingState::default();
        let pool = pool("sticky", &NAMES, PoolStrategy::Rotate, &[]);
        let members = swept(&NAMES, &[]);
        let pinned = (0..4)
            .map(|_| order(&state, Some(&pool), &members, Some("c"), estimate(), now()))
            .collect::<Vec<_>>();
        assert_eq!(
            pinned,
            [[2, 0, 1], [2, 0, 1], [2, 0, 1], [2, 0, 1]],
            "the pinned member starts every one of its session's requests, the rest in turn"
        );

        let mut anonymous = Vec::new();
        for _ in 0..3 {
            order(&state, Some(&pool), &members, Some("c"), estimate(), now());
            anonymous.push(order(
                &state,
                Some(&pool),
                &members,
                None,
                estimate(),
                now(),
            ));
        }
        assert_eq!(
            firsts(&anonymous),
            [0, 1, 2],
            "requests without a session still take the turns in order"
        );
    }

    #[test]
    fn a_pinned_member_pays_the_round_under_weighted() {
        let state = OrderingState::default();
        let pool = pool(
            "sticky",
            &["a", "b"],
            PoolStrategy::Weighted,
            &[("a", 3), ("b", 1)],
        );
        let members = swept(&["a", "b"], &[]);

        assert_eq!(
            order(&state, Some(&pool), &members, Some("b"), estimate(), now()),
            [1, 0],
            "the pinned member goes first, ahead of the round's pick"
        );
        let after = requests(&state, &pool, &["a", "b"], &[], 6);
        assert_eq!(
            firsts(&after),
            [0, 0, 0, 0, 0, 1],
            "the weight-1 member spent its share on the pinned request, so the next five go to the weight-3 one"
        );
    }

    #[test]
    fn a_pinned_member_goes_first_and_the_weighted_pick_follows_it() {
        // c outweighs a and b, so every pick is c's while a pays for them.
        let state = OrderingState::default();
        let pool = pool(
            "sticky",
            &NAMES,
            PoolStrategy::Weighted,
            &[("a", 1), ("b", 1), ("c", 9)],
        );
        let members = swept(&NAMES, &[]);

        assert_eq!(
            order(&state, Some(&pool), &members, Some("a"), estimate(), now()),
            [0, 2, 1],
            "the pinned member, then the round's pick, then the rest as configured"
        );
        assert_eq!(
            order(&state, Some(&pool), &members, Some("c"), estimate(), now()),
            [2, 0, 1],
            "a pinned member that is the pick leads the order once"
        );
    }

    #[test]
    fn pools_keep_separate_state_and_a_removed_member_leaves_the_weights() {
        let state = OrderingState::default();
        let one = pool("one", &["a", "b"], PoolStrategy::Rotate, &[]);
        let two = pool("two", &["a", "b"], PoolStrategy::Rotate, &[]);
        let mut turns = Vec::new();
        for pool in [&one, &two, &one, &two] {
            turns.extend(requests(&state, pool, &["a", "b"], &[], 1));
        }
        assert_eq!(
            firsts(&turns),
            [0, 0, 1, 1],
            "each pool turns from its own cursor"
        );

        let weights = [("a", 1), ("b", 3)];
        let full = pool("w", &["a", "b"], PoolStrategy::Weighted, &weights);
        let without_a = pool("w", &["b"], PoolStrategy::Weighted, &[("b", 3)]);
        requests(&state, &full, &["a", "b"], &[], 1);
        requests(&state, &without_a, &["b"], &[], 1);
        assert_eq!(
            requests(&state, &full, &["a", "b"], &[], 1),
            [vec![1, 0]],
            "a member that left the pool and came back starts level, so the member that stayed, 2 against its 1, is picked"
        );
    }

    #[test]
    fn an_ordered_pool_a_direct_route_and_a_foreign_plan_keep_the_plan_order() {
        let state = OrderingState::default();
        // The router sorted a pinned member to the front; the last is cooling.
        let plan = swept(&["b", "a", "c"], &["c"]);
        let ordered = pool("ordered", &NAMES, PoolStrategy::Ordered, &[]);
        assert_eq!(
            order(&state, Some(&ordered), &plan, Some("b"), estimate(), now()),
            [0, 1],
            "ordered keeps the plan's order, the pinned member first"
        );
        assert_eq!(
            order(&state, None, &plan, None, estimate(), now()),
            [0, 1],
            "a route that is not a pool is tried as planned"
        );
        let custom = pool("custom", &["a", "b"], PoolStrategy::Rotate, &[]);
        assert_eq!(
            requests(&state, &custom, &["x", "a"], &[], 2),
            [[0, 1], [0, 1]],
            "a plan that is not the pool's members keeps its own order, turn after turn"
        );
    }

    /// What a `cheapest` pool orders its members `a`, `b` and `c` in, at
    /// `prices` and for a request of `estimate` tokens.
    fn cost_order(prices: &[Option<ModelPricing>], estimate: TokenEstimate) -> Vec<usize> {
        let state = OrderingState::default();
        let pool = pool("cost", &NAMES, PoolStrategy::Cheapest, &[]);
        order(
            &state,
            Some(&pool),
            &costing(&NAMES, prices),
            None,
            estimate,
            now(),
        )
    }

    #[test]
    fn cheapest_starts_on_the_member_the_request_costs_least() {
        // a charges twice b per input token; their output prices match.
        let split = [price(4, 10), price(2, 10), None];
        assert_eq!(
            cost_order(&split, estimate()),
            [1, 0, 2],
            "b's lower input price wins, and c, with no price, follows the priced ones"
        );
        let level = [price(2, 10), price(2, 10), price(2, 10)];
        assert_eq!(
            cost_order(&level, estimate()),
            [0, 1, 2],
            "equal prices keep the configured order"
        );
    }

    #[test]
    fn a_cheapest_pool_with_no_price_keeps_the_configured_order() {
        let unpriced = [None, None, None];
        assert_eq!(
            cost_order(&unpriced, estimate()),
            [0, 1, 2],
            "nothing is priced, so the failover order stands"
        );
        assert!(
            cheapest(&costing(&NAMES, &unpriced), estimate()).is_none(),
            "there is no cheapest order to take"
        );
    }

    #[test]
    fn the_input_and_the_output_price_both_count() {
        // a is dearer than b per output token and cheaper per input one.
        let prices = [price(1, 10), price(2, 1), None];
        let short = TokenEstimate::new(10_000, Some(1_024));
        assert_eq!(
            cost_order(&prices, short),
            [0, 1, 2],
            "ten thousand tokens in and a thousand out: a costs least"
        );
        let long = TokenEstimate::new(10_000, Some(100_000));
        assert_eq!(
            cost_order(&prices, long),
            [1, 0, 2],
            "a hundred thousand out: b's lower output price wins"
        );
    }

    #[test]
    fn a_request_without_max_tokens_is_priced_at_a_short_answer() {
        // The two cost the same at two thousand output tokens.
        let prices = [price(2, 4), price(4, 3), None];
        assert_eq!(
            cost_order(&prices, estimate()),
            [0, 1, 2],
            "with no max_tokens the answer is assumed short, where a costs least"
        );
        let longer = TokenEstimate::new(1_000, Some(4_096));
        assert_eq!(
            cost_order(&prices, longer),
            [1, 0, 2],
            "a longer answer than assumed flips the order to b"
        );
    }

    #[test]
    fn costs_that_are_equal_on_paper_tie_and_keep_the_configured_order() {
        let prices = [price(2, 4), price(4, 2), None];
        assert_eq!(
            cost_order(&prices, TokenEstimate::new(1_000, Some(1_000))),
            [0, 1, 2],
            "a thousand tokens at 0.000002 in and 0.000004 out cost what they do at 0.000004 \
             and 0.000002: an exact tie, so a stays first"
        );
    }

    #[test]
    fn fastest_starts_on_the_member_that_answered_soonest_lately() {
        let state = OrderingState::default();
        let pool = pool("swift", &NAMES, PoolStrategy::Fastest, &[]);
        let members = swept(&NAMES, &[]);
        assert_eq!(
            order(&state, Some(&pool), &members, None, estimate(), now()),
            [0, 1, 2],
            "nothing measured: the configured order"
        );
        assert!(
            ranked(&state, &pool, &NAMES, now()).is_none(),
            "with no sample there is no ranking to go by"
        );

        samples(&state, "swift", &[("b", 900), ("c", 500)], now());
        assert_eq!(
            order(&state, Some(&pool), &members, None, estimate(), now()),
            [2, 1, 0],
            "c answered soonest and b after it; a, never measured, follows them both"
        );

        // Twenty minutes on b answers in ten milliseconds. Its old sample
        // counts half against the new one, (900 × ½ + 10) ÷ 1½, so b now
        // leads c.
        let later = now() + HALF_LIFE;
        samples(&state, "swift", &[("b", 10)], later);
        assert_eq!(
            order(&state, Some(&pool), &members, None, estimate(), later),
            [1, 2, 0],
            "a newer sample moves b ahead of c"
        );
    }

    #[test]
    fn members_that_answer_as_fast_keep_the_configured_order() {
        let state = OrderingState::default();
        let pool = pool("swift", &NAMES, PoolStrategy::Fastest, &[]);
        samples(&state, "swift", &[("c", 500), ("b", 500)], now());
        assert_eq!(
            order(
                &state,
                Some(&pool),
                &swept(&NAMES, &[]),
                None,
                estimate(),
                now()
            ),
            [1, 2, 0],
            "b and c answer alike, so b goes first as configured; a follows unmeasured"
        );
    }

    #[test]
    fn a_member_silent_for_an_hour_is_unmeasured() {
        let state = OrderingState::default();
        let pool = pool("swift", &NAMES, PoolStrategy::Fastest, &[]);
        samples(&state, "swift", &[("b", 900), ("c", 500)], now());
        let later = now() + STALE_AFTER + Duration::from_secs(1);
        assert!(
            ranked(&state, &pool, &NAMES, later).is_none(),
            "every sample is an hour and a second old: none counts"
        );
        assert_eq!(
            order(
                &state,
                Some(&pool),
                &swept(&NAMES, &[]),
                None,
                estimate(),
                later
            ),
            [0, 1, 2],
            "so the configured order stands again"
        );
    }

    #[test]
    fn a_samples_weight_halves_every_twenty_minutes() {
        let whole = 8 * SAMPLE;
        assert_eq!(decayed(whole, Duration::ZERO), whole, "no time, no decay");
        assert_eq!(decayed(whole, HALF_LIFE), whole / 2, "one half-life on");
        assert_eq!(
            decayed(whole, 2 * HALF_LIFE),
            whole / 4,
            "two half-lives on"
        );
        let midway = decayed(whole, HALF_LIFE / 2);
        assert!(
            whole / 4 < midway && midway < whole,
            "between two halvings the weight scales down over the half-life left: {midway}"
        );
        assert_eq!(
            decayed(whole, 64 * HALF_LIFE),
            0,
            "halved sixty-four times, nothing is left"
        );
    }

    #[test]
    fn a_new_sample_is_averaged_against_the_decayed_history() {
        let mut speed = Speed::default();
        speed.note(1_000, at(0));
        assert_eq!(speed.mean_us, 1_000, "one sample is its own mean");
        speed.note(4_000, at(0) + HALF_LIFE);
        assert_eq!(
            speed.mean_us, 3_000,
            "the first sample weighs half a half-life on: (1000 × ½ + 4000) ÷ 1½"
        );
    }

    #[test]
    fn a_long_history_weighs_no_more_than_sixteen_samples() {
        let mut speed = Speed::default();
        for second in 0..40 {
            speed.note(1_000, at(second));
        }
        speed.note(41_000, at(40));
        assert_eq!(
            speed.mean_us, 3_500,
            "forty samples of 1000 weigh fifteen once the new one makes room: (15 × 1000 + 41000) ÷ 16"
        );
    }

    #[test]
    fn fastest_measures_an_unmeasured_member_one_request_in_five() {
        let state = OrderingState::default();
        let pool = pool("swift", &["a", "b"], PoolStrategy::Fastest, &[]);
        let members = ["a", "b"];

        assert_eq!(
            firsts(&requests(&state, &pool, &members, &[], 5)),
            [0; 5],
            "nothing measured: no probe, only the configured order"
        );

        samples(&state, "swift", &[("a", 100)], now());
        assert_eq!(
            firsts(&requests(&state, &pool, &members, &[], 10)),
            [0, 0, 0, 0, 1, 0, 0, 0, 0, 1],
            "a measured and b not: four requests start on a, the fifth probes b, and it repeats"
        );

        samples(&state, "swift", &[("b", 500)], now());
        assert_eq!(
            firsts(&requests(&state, &pool, &members, &[], 5)),
            [0; 5],
            "both measured, b the slower: every request starts on a, the fifth too"
        );

        // An hour and a second on, b's sample is stale and a has a new one.
        let later = now() + STALE_AFTER + Duration::from_secs(1);
        samples(&state, "swift", &[("a", 100)], later);
        assert_eq!(
            firsts(&requests_at(&state, &pool, &members, &[], 10, later)),
            [0, 0, 0, 0, 1, 0, 0, 0, 0, 1],
            "b's slow sample gone stale, it is left alone no longer"
        );
    }

    #[test]
    fn the_probe_goes_round_the_members_left_unmeasured() {
        let state = OrderingState::default();
        let pool = pool("swift", &NAMES, PoolStrategy::Fastest, &[]);
        samples(&state, "swift", &[("a", 100)], now());
        assert_eq!(
            firsts(&requests(&state, &pool, &NAMES, &[], 15)),
            [0, 0, 0, 0, 1, 0, 0, 0, 0, 2, 0, 0, 0, 0, 1],
            "every fifth request probes b, then c, then b again: a probe that \
             brought no sample does not keep the next one off the others"
        );
    }

    #[test]
    fn a_request_that_finds_every_member_cooling_is_no_probe() {
        let state = OrderingState::default();
        let plain = pool("plain", &["a", "b"], PoolStrategy::Fastest, &[]);
        let interrupted = pool("probed", &["a", "b"], PoolStrategy::Fastest, &[]);
        for pool in [&plain, &interrupted] {
            samples(&state, &pool.name, &[("a", 100)], now());
        }

        let untouched = firsts(&requests(&state, &plain, &["a", "b"], &[], 5));
        let mut sequence = requests(&state, &interrupted, &["a", "b"], &[], 2);
        assert_eq!(
            requests(&state, &interrupted, &["a", "b"], &["a", "b"], 1),
            [vec![0, 1]],
            "every member cooling: the plan's order stands"
        );
        sequence.extend(requests(&state, &interrupted, &["a", "b"], &[], 3));
        assert_eq!(
            firsts(&sequence),
            untouched,
            "the request that found everything cooling counted towards no probe"
        );
    }

    #[test]
    fn a_pinned_member_goes_first_under_cheapest_and_fastest() {
        let state = OrderingState::default();
        // a is the dearest of the two.
        let dear = [price(4, 4), price(1, 1)];
        let cheap = pool("cheap", &["a", "b"], PoolStrategy::Cheapest, &[]);
        assert_eq!(
            order(
                &state,
                Some(&cheap),
                &costing(&["a", "b"], &dear),
                None,
                estimate(),
                now()
            ),
            [1, 0],
            "b costs least, so it starts"
        );
        assert_eq!(
            order(
                &state,
                Some(&cheap),
                &costing(&["a", "b"], &dear),
                Some("a"),
                estimate(),
                now()
            ),
            [0, 1],
            "a session pinned to a stays on it, dear as it is"
        );

        // a is also the slower of the two.
        let members = swept(&["a", "b"], &[]);
        let swift = pool("swift", &["a", "b"], PoolStrategy::Fastest, &[]);
        samples(&state, "swift", &[("a", 900), ("b", 50)], now());
        assert_eq!(
            order(&state, Some(&swift), &members, None, estimate(), now()),
            [1, 0],
            "b answers sooner, so it starts"
        );
        assert_eq!(
            order(&state, Some(&swift), &members, Some("a"), estimate(), now()),
            [0, 1],
            "a session pinned to a starts there still"
        );
    }

    #[test]
    fn a_pinned_request_is_no_probe() {
        let state = OrderingState::default();
        let pool = pool("swift", &["a", "b"], PoolStrategy::Fastest, &[]);
        let members = swept(&["a", "b"], &[]);
        samples(&state, "swift", &[("a", 100)], now());

        let mut free = Vec::new();
        for _ in 0..4 {
            for _ in 0..3 {
                order(&state, Some(&pool), &members, Some("a"), estimate(), now());
            }
            free.push(order(
                &state,
                Some(&pool),
                &members,
                None,
                estimate(),
                now(),
            ));
        }
        assert_eq!(
            firsts(&free),
            [0; 4],
            "the twelve pinned requests counted towards no probe"
        );
        assert_eq!(
            order(&state, Some(&pool), &members, None, estimate(), now()),
            [1, 0],
            "so the fifth request free to explore is the probe"
        );
    }

    #[test]
    fn non_streaming_requests_do_not_consume_fastest_probes() {
        let state = OrderingState::default();
        let pool = pool("swift", &["a", "b"], PoolStrategy::Fastest, &[]);
        let members = swept(&["a", "b"], &[]);
        samples(&state, "swift", &[("a", 100)], now());

        // Ten non-streaming requests always go to the measured member and
        // never trigger or advance the streaming probe counter.
        let non_stream = OrderContext {
            estimate: estimate(),
            now: now(),
            streaming: false,
        };
        let stream = OrderContext {
            streaming: true,
            ..non_stream
        };
        for _ in 0..10 {
            assert_eq!(
                super::order(&state, Some(&pool), &members, None, non_stream),
                [0, 1],
                "non-streaming requests follow measured speed without probing"
            );
        }

        // The first four streaming requests go to a; the fifth probes b.
        let mut streams = Vec::new();
        for _ in 0..4 {
            streams.push(super::order(&state, Some(&pool), &members, None, stream));
        }
        assert_eq!(
            firsts(&streams),
            [0; 4],
            "non-streaming traffic left the probe counter at zero"
        );
        assert_eq!(
            super::order(&state, Some(&pool), &members, None, stream),
            [1, 0],
            "the fifth streaming request probes the unmeasured member"
        );
    }
}
