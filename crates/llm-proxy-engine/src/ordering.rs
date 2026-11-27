//! The order the ladder walks a pool's candidates in (plan 04 step 4):
//! members past their cooldown first, and the pool's strategy choosing which
//! of them goes first. `ordered` keeps no state; `rotate` and `weighted`
//! keep theirs here, in the engine, so it starts afresh at a reload or a
//! restart.

use std::collections::HashMap;
use std::sync::Mutex;

use llm_proxy_core::{PoolConfig, PoolStrategy};
use time::OffsetDateTime;

use crate::EngineInner;
use crate::traits::RoutePlan;

/// One plan candidate as a pool strategy sees it.
#[derive(Clone, Copy)]
struct Member<'a> {
    /// The member's provider name, as configured.
    name: &'a str,
    /// The candidate's index in the plan.
    candidate: usize,
    /// Whether the health sweep found the member past its cooldown.
    available: bool,
}

/// The candidate indexes the ladder walks (plan 04 step 9): members past
/// their cooldown, the pool's strategy choosing which goes first. With every
/// member cooling the plan's order stands, since cooldowns reorder and never
/// refuse service, and no strategy state moves.
pub(crate) async fn candidate_order(
    inner: &EngineInner,
    session_id: Option<&str>,
    plan: &RoutePlan,
    now: OffsetDateTime,
) -> Vec<usize> {
    let mut swept = Vec::with_capacity(plan.candidates.len());
    for (candidate, target) in plan.candidates.iter().enumerate() {
        let name = target.target.provider_name.as_str();
        swept.push(Member {
            name,
            candidate,
            available: inner.health.provider_available(name, now).await,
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
    order(&inner.ordering, pool, &swept, pinned.as_deref())
}

/// [`candidate_order`]'s decision, once every candidate has been swept.
fn order(
    ordering: &OrderingState,
    pool: Option<&PoolConfig>,
    swept: &[Member<'_>],
    pinned: Option<&str>,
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
    }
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

/// The rotate cursor and running weights of every pool with a strategy that
/// keeps state.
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
}

impl PerPool {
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

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    const NAMES: [&str; 3] = ["a", "b", "c"];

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
            })
            .collect()
    }

    /// What `requests` requests through `pool` were ordered as, each finding
    /// the `cooling` members still inside their cooldown.
    fn requests(
        state: &OrderingState,
        pool: &PoolConfig,
        names: &[&str],
        cooling: &[&str],
        requests: usize,
    ) -> Vec<Vec<usize>> {
        let swept = swept(names, cooling);
        (0..requests)
            .map(|_| order(state, Some(pool), &swept, None))
            .collect()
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
            .map(|_| order(&state, Some(&pool), &members, Some("c")))
            .collect::<Vec<_>>();
        assert_eq!(
            pinned,
            [[2, 0, 1], [2, 0, 1], [2, 0, 1], [2, 0, 1]],
            "the pinned member starts every one of its session's requests, the rest in turn"
        );

        let mut anonymous = Vec::new();
        for _ in 0..3 {
            order(&state, Some(&pool), &members, Some("c"));
            anonymous.push(order(&state, Some(&pool), &members, None));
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
            order(&state, Some(&pool), &members, Some("b")),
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
            order(&state, Some(&pool), &members, Some("a")),
            [0, 2, 1],
            "the pinned member, then the round's pick, then the rest as configured"
        );
        assert_eq!(
            order(&state, Some(&pool), &members, Some("c")),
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
            order(&state, Some(&ordered), &plan, Some("b")),
            [0, 1],
            "ordered keeps the plan's order, the pinned member first"
        );
        assert_eq!(
            order(&state, None, &plan, None),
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
}
