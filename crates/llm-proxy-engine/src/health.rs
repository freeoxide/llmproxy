//! Upstream health (plan 04 steps 3, 9, 10; shared across replicas by plan
//! 09 step 1): per-provider and per-credential cooldowns keyed to real
//! reset times, and the sticky-session pins. Both live behind the engine so
//! the server, the SDK and the bindings share one view of which member can
//! take the next request, and which one a session stays on.
//!
//! Cooldowns wall-clock times ([`OffsetDateTime`]) so the same view can be
//! held by another process: the default [`CooldownStore`] keeps them in
//! this process, and the optional replica-store crates implement
//! [`Cooldowns`] against a shared store so one replica's cooldown is every
//! replica's cooldown. [`Affinity`] follows the same shape.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use llm_proxy_core::AffinityConfig;
use time::OffsetDateTime;

/// Why a provider or one of its credentials rests, from the failure that
/// cooled it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum CooldownReason {
    /// The upstream throttled it (a 429).
    RateLimited,
    /// Any other upstream fault: a 5xx, a timeout or a connection failure.
    UpstreamError,
    /// The upstream rejected its credential (a 401 or a 403).
    AuthRejected,
}

impl CooldownReason {
    /// The spelling the replica stores keep a reason as.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::RateLimited => "rate_limited",
            Self::UpstreamError => "upstream_error",
            Self::AuthRejected => "auth_rejected",
        }
    }

    /// Reads back a stored spelling; `None` for one this build does not know.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "rate_limited" => Some(Self::RateLimited),
            "upstream_error" => Some(Self::UpstreamError),
            "auth_rejected" => Some(Self::AuthRejected),
            _ => None,
        }
    }
}

/// One provider or one of its credentials resting: skipped for new attempts
/// until `until`. Ordered by `until`, then provider, then credential, the
/// order [`Cooldowns::resting`] answers in.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct RestingCooldown {
    /// When it takes requests again.
    pub until: OffsetDateTime,
    /// The provider. A pool member is a provider to the store.
    pub provider: String,
    /// The credential resting, or `None` for the provider itself.
    pub credential_id: Option<String>,
    /// Why it rests. `None` for a cooldown recorded before reasons were
    /// kept, or with one this build does not know.
    pub reason: Option<CooldownReason>,
}

/// Cooldown bookkeeping for providers and individual credentials
/// (backlog 20: passive health tracking from real reset times).
///
/// A cooldown "until" moment is a wall-clock instant, and every method
/// takes `now`, so implementations are not tied to one process's clock.
#[async_trait]
pub trait Cooldowns: std::fmt::Debug + Send + Sync {
    /// Skip `provider` for new attempts until `until`, resting for
    /// `reason`. A later `until` replaces the record; an earlier one leaves
    /// it standing.
    async fn cooldown_provider(
        &self,
        provider: &str,
        until: OffsetDateTime,
        reason: CooldownReason,
    );

    /// Skip credential `credential_id` of `provider` until `until`
    /// (backlog 31: a key that just 429'd or 401'd yields to its
    /// siblings), resting for `reason`.
    async fn cooldown_credential(
        &self,
        provider: &str,
        credential_id: &str,
        until: OffsetDateTime,
        reason: CooldownReason,
    );

    /// Every provider and credential resting at `now`, in
    /// [`RestingCooldown`]'s order.
    async fn resting(&self, now: OffsetDateTime) -> Vec<RestingCooldown>;

    /// Ends `provider`'s cooldown now (a successful health probe):
    /// capacity returns immediately instead of when the advertised reset
    /// passes.
    async fn clear_provider(&self, provider: &str);

    /// Whether `provider` is past its cooldown at `now`.
    async fn provider_available(&self, provider: &str, now: OffsetDateTime) -> bool;

    /// The ids of `provider`'s credentials still cooling at `now`, sorted,
    /// for a credential pick to skip while another key exists.
    async fn cooling_credentials(&self, provider: &str, now: OffsetDateTime) -> Vec<String>;

    /// How much longer `provider` stays unavailable at `now`, if it is
    /// cooling.
    async fn provider_remaining(&self, provider: &str, now: OffsetDateTime) -> Option<Duration>;

    /// The soonest moment any of `providers` becomes available at `now`,
    /// ignoring members that never entered cooldown. Used to compute a
    /// `Retry-After` when a whole ladder is exhausted.
    async fn soonest_reset(&self, providers: &[&str], now: OffsetDateTime) -> Option<Duration>;
}

/// The default [`Cooldowns`]: one process's view, behind one lock. A
/// single node runs on it with no external services; a replica deployment
/// swaps in a shared backend through
/// [`EngineBuilder::cooldowns`](crate::EngineBuilder::cooldowns).
#[derive(Debug, Default)]
pub struct CooldownStore {
    providers: Mutex<HashMap<String, Cooldown>>,
    credentials: Mutex<HashMap<(String, String), Cooldown>>,
}

/// One record: when the cooldown lifts, and why it rests.
#[derive(Debug, Clone, Copy)]
struct Cooldown {
    until: OffsetDateTime,
    reason: CooldownReason,
}

impl Cooldown {
    /// Moves the reset later only: an earlier or equal `until` leaves the
    /// record, and so its reason, standing.
    fn extend(&mut self, until: OffsetDateTime, reason: CooldownReason) {
        if until > self.until {
            *self = Self { until, reason };
        }
    }
}

impl CooldownStore {
    /// An empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl Cooldowns for CooldownStore {
    async fn cooldown_provider(
        &self,
        provider: &str,
        until: OffsetDateTime,
        reason: CooldownReason,
    ) {
        let mut guard = self.providers.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .entry(provider.to_owned())
            .and_modify(|record| record.extend(until, reason))
            .or_insert(Cooldown { until, reason });
    }

    async fn cooldown_credential(
        &self,
        provider: &str,
        credential_id: &str,
        until: OffsetDateTime,
        reason: CooldownReason,
    ) {
        let mut guard = self.credentials.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .entry((provider.to_owned(), credential_id.to_owned()))
            .and_modify(|record| record.extend(until, reason))
            .or_insert(Cooldown { until, reason });
    }

    async fn resting(&self, now: OffsetDateTime) -> Vec<RestingCooldown> {
        let mut resting: Vec<RestingCooldown> = self
            .providers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|(_, record)| now < record.until)
            .map(|(provider, record)| RestingCooldown {
                until: record.until,
                provider: provider.clone(),
                credential_id: None,
                reason: Some(record.reason),
            })
            .collect();
        resting.extend(
            self.credentials
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .filter(|(_, record)| now < record.until)
                .map(|((provider, id), record)| RestingCooldown {
                    until: record.until,
                    provider: provider.clone(),
                    credential_id: Some(id.clone()),
                    reason: Some(record.reason),
                }),
        );
        resting.sort();
        resting
    }

    async fn clear_provider(&self, provider: &str) {
        let mut guard = self.providers.lock().unwrap_or_else(|e| e.into_inner());
        guard.remove(provider);
    }

    async fn provider_available(&self, provider: &str, now: OffsetDateTime) -> bool {
        let guard = self.providers.lock().unwrap_or_else(|e| e.into_inner());
        guard.get(provider).is_none_or(|record| now >= record.until)
    }

    async fn cooling_credentials(&self, provider: &str, now: OffsetDateTime) -> Vec<String> {
        let guard = self.credentials.lock().unwrap_or_else(|e| e.into_inner());
        let mut cooling: Vec<String> = guard
            .iter()
            .filter(|((owner, _), record)| owner == provider && now < record.until)
            .map(|((_, id), _)| id.clone())
            .collect();
        cooling.sort();
        cooling
    }

    async fn provider_remaining(&self, provider: &str, now: OffsetDateTime) -> Option<Duration> {
        let guard = self.providers.lock().unwrap_or_else(|e| e.into_inner());
        let record = guard.get(provider)?;
        (record.until - now).try_into().ok()
    }

    async fn soonest_reset(&self, providers: &[&str], now: OffsetDateTime) -> Option<Duration> {
        let guard = self.providers.lock().unwrap_or_else(|e| e.into_inner());
        providers
            .iter()
            .filter_map(|name| guard.get(*name))
            .filter_map(|record| -> Option<std::time::Duration> {
                (record.until - now).try_into().ok()
            })
            .min()
    }
}

/// One session's pin: the pool member that last served the session, when,
/// and the prompt cache tokens that response reported.
#[derive(Debug)]
pub struct AffinityPin {
    /// The member that last served the session.
    pub member: String,
    /// When it last did.
    pub last_served: OffsetDateTime,
    /// Tokens the response read from or wrote to the member's prompt cache.
    pub cache_tokens: u64,
}

impl AffinityPin {
    /// Whether `policy` holds a session on this pin at `now`: the cache
    /// tokens reach `pin_after_cache_tokens` (any number when unset) and the
    /// member served the session within `cold_after` (never lapsing when
    /// unset).
    #[must_use]
    pub fn holds(&self, policy: &AffinityConfig, now: OffsetDateTime) -> bool {
        if self.cache_tokens < policy.pin_after_cache_tokens.unwrap_or(0) {
            return false;
        }
        policy
            .cold_after
            .is_none_or(|cold| match Duration::try_from(now - self.last_served) {
                Ok(since) => since <= cold,
                // A record dated ahead of this clock was served just now.
                Err(_) => true,
            })
    }
}

/// Sticky-session pins (plan 04 step 10): which pool member a session is
/// held to. Every method takes `now`, as [`Cooldowns`] does, so one view can
/// be shared across processes: the default [`AffinityTable`] keeps pins in
/// this one, and a replica store keeps them in the shared store, where a pin
/// outlives the process that made it.
#[async_trait]
pub trait Affinity: std::fmt::Debug + Send + Sync {
    /// Records that `member` served `session` at `now`, its response
    /// reporting `cache_tokens`. The record replaces the session's earlier
    /// one, so a session that failed over follows the member that now holds
    /// its cache.
    async fn record(&self, session: &str, member: &str, cache_tokens: u64, now: OffsetDateTime);

    /// The member `policy` holds `session` on at `now`, if any.
    async fn pinned(
        &self,
        session: &str,
        policy: &AffinityConfig,
        now: OffsetDateTime,
    ) -> Option<String>;
}

/// The default [`Affinity`]: one process's view, behind one lock. Bounded:
/// when the table is full, the pin whose member served its session longest
/// ago is dropped rather than growing without limit, which under a cold
/// window is a lapsed pin whenever the table holds one. A single node runs
/// on it with no external services; a replica deployment swaps in a
/// shared-store backend through
/// [`EngineBuilder::affinity`](crate::EngineBuilder::affinity).
pub struct AffinityTable {
    sessions: Mutex<HashMap<String, AffinityPin>>,
    capacity: usize,
}

impl std::fmt::Debug for AffinityTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // A key is a client's session id; the count says as much as a log needs.
        let pins = self
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len();
        f.debug_struct("AffinityTable")
            .field("pins", &pins)
            .field("capacity", &self.capacity)
            .finish()
    }
}

const DEFAULT_AFFINITY_CAPACITY: usize = 4096;

impl Default for AffinityTable {
    fn default() -> Self {
        Self::new(DEFAULT_AFFINITY_CAPACITY)
    }
}

impl AffinityTable {
    /// An empty table holding at most `capacity` session pins.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            sessions: Mutex::new(HashMap::new()),
            capacity: capacity.max(1),
        }
    }
}

#[async_trait]
impl Affinity for AffinityTable {
    async fn record(&self, session: &str, member: &str, cache_tokens: u64, now: OffsetDateTime) {
        let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        if guard.len() >= self.capacity && !guard.contains_key(session) {
            evict_oldest(&mut guard);
        }
        guard.insert(
            session.to_owned(),
            AffinityPin {
                member: member.to_owned(),
                last_served: now,
                cache_tokens,
            },
        );
    }

    async fn pinned(
        &self,
        session: &str,
        policy: &AffinityConfig,
        now: OffsetDateTime,
    ) -> Option<String> {
        let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .get(session)
            .filter(|pin| pin.holds(policy, now))
            .map(|pin| pin.member.clone())
    }
}

/// Drops the pin whose member served its session longest ago.
fn evict_oldest(map: &mut HashMap<String, AffinityPin>) {
    let Some(oldest) = map
        .iter()
        .min_by_key(|(_, pin)| pin.last_served)
        .map(|(session, _)| session.clone())
    else {
        return;
    };
    map.remove(&oldest);
}

#[cfg(test)]
mod tests {
    use super::*;
    use llm_proxy_core::AffinityConflictPolicy;

    /// One fixed base instant per test, so `at(+n)` arithmetic never races
    /// the wall clock.
    fn base() -> OffsetDateTime {
        OffsetDateTime::now_utc()
    }

    fn at(base: OffsetDateTime, plus_secs: i64) -> OffsetDateTime {
        base + Duration::from_secs(u64::try_from(plus_secs.max(0)).unwrap_or(0))
    }

    #[tokio::test]
    async fn provider_cooldown_blocks_then_expires() {
        let store = CooldownStore::new();
        let now = base();
        store
            .cooldown_provider("p1", at(now, 10), CooldownReason::RateLimited)
            .await;
        assert!(!store.provider_available("p1", now).await);
        assert!(store.provider_available("p1", at(now, 11)).await);
        assert!(store.provider_available("never-cooled", now).await);
        assert_eq!(
            store.provider_remaining("p1", now).await,
            Some(Duration::from_secs(10))
        );
        assert_eq!(store.provider_remaining("p1", at(now, 60)).await, None);
    }

    #[tokio::test]
    async fn cooldown_extends_never_shortens() {
        let store = CooldownStore::new();
        let now = base();
        store
            .cooldown_provider("p", at(now, 60), CooldownReason::RateLimited)
            .await;
        store
            .cooldown_provider("p", at(now, 5), CooldownReason::UpstreamError)
            .await;
        assert!(
            !store.provider_available("p", at(now, 30)).await,
            "a shorter later cooldown must not shorten an active one"
        );
    }

    /// What the store holds for `p` and for its key `key-0` at `now`: each
    /// one's reset and reason, or nothing once it is no longer resting.
    async fn recorded(store: &CooldownStore, now: OffsetDateTime) -> Vec<RestingCooldown> {
        store
            .resting(now)
            .await
            .into_iter()
            .filter(|entry| entry.provider == "p")
            .collect()
    }

    #[tokio::test]
    async fn a_later_reset_takes_its_reason_along_and_an_earlier_or_equal_one_leaves_the_record() {
        let store = CooldownStore::new();
        let now = base();
        // Each write, then what the provider's record and the key's must
        // hold afterwards.
        let ladder = [
            (
                (60, CooldownReason::RateLimited),
                60,
                CooldownReason::RateLimited,
            ),
            (
                (5, CooldownReason::AuthRejected),
                60,
                CooldownReason::RateLimited,
            ),
            (
                (60, CooldownReason::UpstreamError),
                60,
                CooldownReason::RateLimited,
            ),
            (
                (120, CooldownReason::UpstreamError),
                120,
                CooldownReason::UpstreamError,
            ),
            (
                (90, CooldownReason::AuthRejected),
                120,
                CooldownReason::UpstreamError,
            ),
        ];
        for ((written, reason), held_secs, held) in ladder {
            store.cooldown_provider("p", at(now, written), reason).await;
            store
                .cooldown_credential("p", "key-0", at(now, written), reason)
                .await;
            assert_eq!(
                recorded(&store, now).await,
                vec![
                    RestingCooldown {
                        until: at(now, held_secs),
                        provider: "p".to_owned(),
                        credential_id: None,
                        reason: Some(held),
                    },
                    RestingCooldown {
                        until: at(now, held_secs),
                        provider: "p".to_owned(),
                        credential_id: Some("key-0".to_owned()),
                        reason: Some(held),
                    },
                ],
                "after a cooldown until +{written}s written as {reason:?}"
            );
        }
    }

    #[tokio::test]
    async fn resting_lists_what_is_cooling_and_leaves_out_what_never_cooled_or_has_passed() {
        let store = CooldownStore::new();
        let now = base();
        let entry =
            |provider: &str, credential_id: Option<&str>, secs: i64, reason| RestingCooldown {
                until: at(now, secs),
                provider: provider.to_owned(),
                credential_id: credential_id.map(str::to_owned),
                reason: Some(reason),
            };
        store
            .cooldown_provider("late", at(now, 30), CooldownReason::RateLimited)
            .await;
        store
            .cooldown_credential("early", "key-0", at(now, 10), CooldownReason::AuthRejected)
            .await;
        store
            .cooldown_provider("brief", at(now, 1), CooldownReason::UpstreamError)
            .await;

        // Earliest recovery first; `never-cooled` and `early` itself are
        // not resting.
        assert_eq!(
            store.resting(now).await,
            vec![
                entry("brief", None, 1, CooldownReason::UpstreamError),
                entry("early", Some("key-0"), 10, CooldownReason::AuthRejected),
                entry("late", None, 30, CooldownReason::RateLimited),
            ]
        );
        assert_eq!(
            store.resting(at(now, 2)).await,
            vec![
                entry("early", Some("key-0"), 10, CooldownReason::AuthRejected),
                entry("late", None, 30, CooldownReason::RateLimited),
            ],
            "a reset that has passed is no longer resting"
        );
        assert_eq!(
            store.resting(at(now, 31)).await,
            Vec::new(),
            "nothing rests once every reset has passed"
        );
    }

    #[tokio::test]
    async fn resting_breaks_a_tie_by_provider_then_credential() {
        let store = CooldownStore::new();
        let now = base();
        let reason = CooldownReason::AuthRejected;
        store.cooldown_provider("zeta", at(now, 10), reason).await;
        store.cooldown_provider("alpha", at(now, 10), reason).await;
        store
            .cooldown_credential("alpha", "key-1", at(now, 10), reason)
            .await;
        store
            .cooldown_credential("alpha", "key-0", at(now, 10), reason)
            .await;
        let listed: Vec<(String, Option<String>)> = store
            .resting(now)
            .await
            .into_iter()
            .map(|entry| (entry.provider, entry.credential_id))
            .collect();
        assert_eq!(
            listed,
            [
                ("alpha".to_owned(), None),
                ("alpha".to_owned(), Some("key-0".to_owned())),
                ("alpha".to_owned(), Some("key-1".to_owned())),
                ("zeta".to_owned(), None),
            ],
            "one reset for all four: the provider comes before its credentials"
        );
    }

    #[tokio::test]
    async fn credential_cooldowns_are_per_key() {
        let store = CooldownStore::new();
        let now = base();
        store
            .cooldown_credential("p", "key-0", at(now, 10), CooldownReason::AuthRejected)
            .await;
        assert_eq!(
            store.cooling_credentials("p", now).await,
            vec!["key-0".to_owned()],
            "only the rejected key is cooling"
        );
        assert!(
            store.cooling_credentials("p", at(now, 11)).await.is_empty(),
            "the cooldown passes"
        );
        assert!(
            store.cooling_credentials("other", now).await.is_empty(),
            "cooldowns are per provider"
        );
    }

    #[tokio::test]
    async fn clear_ends_a_cooldown_immediately() {
        let store = CooldownStore::new();
        let now = base();
        store
            .cooldown_provider("p", at(now, 600), CooldownReason::RateLimited)
            .await;
        assert!(!store.provider_available("p", now).await);
        store.clear_provider("p").await;
        assert!(store.provider_available("p", now).await);
    }

    #[tokio::test]
    async fn soonest_reset_reports_the_minimum_wait() {
        let store = CooldownStore::new();
        let now = base();
        store
            .cooldown_provider("a", at(now, 30), CooldownReason::RateLimited)
            .await;
        store
            .cooldown_provider("b", at(now, 5), CooldownReason::UpstreamError)
            .await;
        assert_eq!(
            store.soonest_reset(&["a", "b", "c"], now).await,
            Some(Duration::from_secs(5))
        );
        assert_eq!(store.soonest_reset(&["c"], now).await, None);
    }

    /// A sticky pool's policy: pinned from `threshold` cache tokens (any
    /// number when unset), for `cold_after` after the member last served
    /// the session (for as long as the table keeps the pin when unset).
    fn sticky(threshold: Option<u64>, cold_after: Option<Duration>) -> AffinityConfig {
        AffinityConfig {
            sticky: true,
            on_conflict: AffinityConflictPolicy::Strip,
            pin_after_cache_tokens: threshold,
            cold_after,
        }
    }

    #[tokio::test]
    async fn affinity_pins_and_retrieves_the_serving_member() {
        let table = AffinityTable::new(16);
        let now = base();
        let policy = AffinityConfig::default();
        assert_eq!(table.pinned("sess-1", &policy, now).await, None);
        table.record("sess-1", "primary", 0, now).await;
        assert_eq!(
            table.pinned("sess-1", &policy, now).await.as_deref(),
            Some("primary")
        );
        table.record("sess-1", "secondary", 0, now).await;
        assert_eq!(
            table.pinned("sess-1", &policy, now).await.as_deref(),
            Some("secondary"),
            "the latest serving member wins"
        );
    }

    #[tokio::test]
    async fn a_pin_holds_from_its_threshold_until_it_goes_cold() {
        const DAY: i64 = 86_400;
        let cold = Duration::from_secs(300);
        for (policy, tokens, since, holds) in [
            (sticky(None, None), 0, 0, true),
            (sticky(None, None), 0, 400 * DAY, true),
            (sticky(Some(1024), None), 1023, 0, false),
            (sticky(Some(1024), None), 1024, 0, true),
            (sticky(Some(1024), None), 2000, 400 * DAY, true),
            (sticky(None, Some(cold)), 0, 300, true),
            (sticky(None, Some(cold)), 0, 301, false),
            (sticky(Some(1024), Some(cold)), 2000, 300, true),
            (sticky(Some(1024), Some(cold)), 2000, 301, false),
        ] {
            let table = AffinityTable::new(16);
            let now = base();
            table.record("sess", "member", tokens, now).await;
            assert_eq!(
                table
                    .pinned("sess", &policy, at(now, since))
                    .await
                    .is_some(),
                holds,
                "{policy:?}, a response reporting {tokens} cache tokens, read {since}s later"
            );
        }
    }

    #[tokio::test]
    async fn a_later_response_keeps_a_pin_warm_past_the_earlier_cold_window() {
        let table = AffinityTable::new(16);
        let now = base();
        let policy = sticky(Some(1024), Some(Duration::from_secs(300)));
        table.record("sess", "member", 2000, now).await;
        table.record("sess", "member", 2000, at(now, 200)).await;
        assert_eq!(
            table.pinned("sess", &policy, at(now, 400)).await.as_deref(),
            Some("member"),
            "inside the window of the later response"
        );
        assert_eq!(
            table.pinned("sess", &policy, at(now, 501)).await,
            None,
            "past it"
        );
    }

    #[tokio::test]
    async fn affinity_table_evicts_when_full_instead_of_growing() {
        let table = AffinityTable::new(2);
        let now = base();
        let policy = AffinityConfig::default();
        table.record("s1", "a", 0, at(now, 0)).await;
        table.record("s2", "b", 0, at(now, 1)).await;
        table.record("s3", "c", 0, at(now, 2)).await;
        assert_eq!(
            table.pinned("s1", &policy, now).await,
            None,
            "the oldest pin is dropped"
        );
        assert_eq!(table.pinned("s2", &policy, now).await.as_deref(), Some("b"));
        assert_eq!(table.pinned("s3", &policy, now).await.as_deref(), Some("c"));
    }

    #[tokio::test]
    async fn a_full_table_drops_a_lapsed_pin_before_one_still_warm() {
        let table = AffinityTable::new(2);
        let now = base();
        let policy = sticky(None, Some(Duration::from_secs(300)));
        table.record("cold", "a", 0, at(now, 0)).await;
        table.record("warm", "b", 0, at(now, 400)).await;
        table.record("new", "c", 0, at(now, 450)).await;
        assert_eq!(
            table.pinned("warm", &policy, at(now, 450)).await.as_deref(),
            Some("b"),
            "the pin still inside its window stays"
        );
        assert_eq!(
            table.pinned("new", &policy, at(now, 450)).await.as_deref(),
            Some("c")
        );
    }

    #[tokio::test]
    async fn a_tables_debug_output_counts_its_pins_and_never_names_a_session() {
        let table = AffinityTable::new(16);
        table.record("sess-7f3a", "member", 2000, base()).await;
        let debug = format!("{table:?}");
        assert!(
            !debug.contains("sess-7f3a"),
            "a session id is a client's: {debug}"
        );
        assert!(
            debug.contains("pins: 1"),
            "the count is what a log needs: {debug}"
        );
    }
}
