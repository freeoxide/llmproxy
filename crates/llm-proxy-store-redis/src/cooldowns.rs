//! Shared upstream cooldowns in Redis (plan 09 step 1): one replica's
//! cooldown is every replica's cooldown, and extending one never shortens
//! it — writes are one server-side script, the Redis counterpart of the
//! Postgres store's `GREATEST` upserts.
//!
//! A cooldown record is two plain string keys with one TTL, written in one
//! script: the reset (value: unix-ms) and the reason beside it. Reads
//! delete expired records lazily, so storage stays bounded. A failed read
//! is logged and answered as if nothing were cooling.

use std::time::Duration;

use async_trait::async_trait;
use llm_proxy_engine::{CooldownReason, Cooldowns, RestingCooldown};
use time::OffsetDateTime;

use crate::RedisStore;

/// How long a cooldown record outlives its own reset; the record is
/// deleted lazily once read, and this bounds storage for members whose
/// cooldown is never read again.
const COOLDOWN_GRACE_MS: u64 = 3_600_000;

/// The cooldown write as one atomic server-side script: unless an equal or
/// later reset is already stored in `KEYS[1]`, store the reset `ARGV[1]`
/// there and the reason `ARGV[3]` in `KEYS[2]` beside it, both for `ARGV[2]`
/// seconds. Redis has no atomic set-if-greater command. The same script
/// also reads legacy values left by older builds (plain integer ms)
/// without change, and treats a non-numeric stored value as absent
/// rather than erroring.
pub(crate) const SET_IF_GREATER: &str = r#"
if redis.replicate_commands then redis.replicate_commands() end
local cur = redis.call('GET', KEYS[1])
local current = cur and tonumber(cur)
local want = tonumber(ARGV[1]) or 0
if current and current >= want then return 0 end
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
redis.call('SET', KEYS[2], ARGV[3], 'EX', ARGV[2])
return 1
"#;

/// Deletes an expired cooldown record conditionally: drops KEYS[1]
/// and its reason KEYS[2] only when the stored reset is still a number
/// at or before ARGV[1] (now, unix-ms). A fresh cooldown another
/// replica wrote after the reader's GET — its reset in the future —
/// is left standing. Returns 1 when deleted, 0 otherwise.
pub(crate) const DELETE_EXPIRED_COOLDOWN: &str = r#"
if redis.replicate_commands then redis.replicate_commands() end
local cur = redis.call('GET', KEYS[1])
if not cur then return 0 end
local current = tonumber(cur)
local now = tonumber(ARGV[1])
if current and now and current <= now then
  redis.call('DEL', KEYS[1], KEYS[2])
  return 1
end
return 0
"#;

fn unix_ms(at: OffsetDateTime) -> i64 {
    at.unix_timestamp_nanos().div_euclid(1_000_000) as i64
}

fn from_unix_ms(until_ms: i64) -> Option<OffsetDateTime> {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(until_ms) * 1_000_000).ok()
}

fn provider_key(prefix: &str, provider: &str) -> String {
    format!("{prefix}:cd:p:{provider}")
}

fn provider_why_key(prefix: &str, provider: &str) -> String {
    format!("{prefix}:cd:why:p:{provider}")
}

fn credential_key(prefix: &str, provider: &str, credential_id: &str) -> String {
    format!("{prefix}:cd:c:{provider}:{credential_id}")
}

fn credential_why_key(prefix: &str, provider: &str, credential_id: &str) -> String {
    format!("{prefix}:cd:why:c:{provider}:{credential_id}")
}

/// The providers that ever took a cooldown, their own or a key's (SADD is
/// idempotent); bounded by the configured names. `resting` enumerates it.
fn providers_key(prefix: &str) -> String {
    format!("{prefix}:cd:providers")
}

/// The ids that ever cooled for a provider (SADD is idempotent); bounded
/// by the member's credential pool size.
fn credential_ids_key(prefix: &str, provider: &str) -> String {
    format!("{prefix}:cd:ids:{provider}")
}

/// The Redis-backed [`Cooldowns`]: a provider or credential cooling on one
/// replica is skipped by every replica.
#[derive(Debug, Clone)]
pub struct RedisCooldowns {
    store: RedisStore,
}

impl RedisCooldowns {
    /// Over a connected store.
    #[must_use]
    pub fn new(store: RedisStore) -> Self {
        Self { store }
    }

    /// Reads one cooldown record, deleting it and its sibling reason key lazily
    /// once expired. A failed read reads as no record.
    async fn read_until(&self, key: &str, why_key: &str, now: OffsetDateTime) -> Option<i64> {
        use redis::AsyncCommands;
        let mut conn = self.store.conn.clone();
        let until_ms: Option<i64> = match conn.get(key).await {
            Ok(until_ms) => until_ms,
            Err(error) => {
                tracing::warn!(
                    %error,
                    key = %key,
                    "reading a cooldown record from Redis failed; treating it as absent"
                );
                return None;
            }
        };
        let until_ms = until_ms?;
        if until_ms <= unix_ms(now) {
            // Conditional on the stored reset still being expired: a
            // fresh cooldown another replica wrote after the GET above
            // carries a later reset and survives this delete.
            let deleted = redis::cmd("EVAL")
                .arg(DELETE_EXPIRED_COOLDOWN)
                .arg(2)
                .arg(key)
                .arg(why_key)
                .arg(unix_ms(now))
                .query_async::<i64>(&mut conn)
                .await;
            if let Err(error) = deleted {
                tracing::warn!(%error, "deleting an expired cooldown record failed");
            }
            None
        } else {
            Some(until_ms)
        }
    }

    /// Writes `until` with its reason unless a later reset is already
    /// stored (extend, never shorten): one atomic server-side script, so
    /// two replicas writing concurrently can never leave the shorter reset
    /// in place, and a reader never meets the reset without the reason it
    /// was written with. An equal or earlier reset leaves the stored pair
    /// standing.
    async fn write_until(
        &self,
        key: &str,
        why_key: &str,
        until: OffsetDateTime,
        reason: CooldownReason,
    ) {
        let now = OffsetDateTime::now_utc();
        let mut conn = self.store.conn.clone();
        let ttl = ttl_until(until, now);
        let result = redis::cmd("EVAL")
            .arg(SET_IF_GREATER)
            .arg(2)
            .arg(key)
            .arg(why_key)
            .arg(unix_ms(until))
            .arg(ttl.as_secs().max(1))
            .arg(reason.as_str())
            .query_async::<i64>(&mut conn)
            .await;
        if let Err(error) = result {
            tracing::warn!(%error, "writing a cooldown and its reason to Redis failed");
        }
    }

    /// Records `provider` among the names that ever took a cooldown, so
    /// [`Cooldowns::resting`] can enumerate it.
    async fn note_provider(&self, provider: &str) {
        use redis::AsyncCommands;
        let mut conn = self.store.conn.clone();
        let result: std::result::Result<usize, redis::RedisError> =
            conn.sadd(providers_key(&self.store.prefix), provider).await;
        if let Err(error) = result {
            tracing::warn!(%error, "recording a provider cooldown name failed");
        }
    }

    /// The reason stored beside a cooldown record; `None` when it kept none
    /// or keeps one this build does not know.
    async fn read_reason(&self, why_key: &str) -> Option<CooldownReason> {
        use redis::AsyncCommands;
        let stored: Option<String> = match self.store.conn.clone().get(why_key).await {
            Ok(stored) => stored,
            Err(error) => {
                tracing::warn!(%error, "reading a cooldown's reason from Redis failed");
                None
            }
        };
        stored.as_deref().and_then(CooldownReason::parse)
    }

    /// The credentials of `provider` cooling at `now`, sorted by id, each
    /// with its stored reset.
    async fn cooling_credentials_until(
        &self,
        provider: &str,
        now: OffsetDateTime,
    ) -> Vec<(String, i64)> {
        use redis::AsyncCommands;
        let mut conn = self.store.conn.clone();
        let ids: Vec<String> = match conn
            .smembers(credential_ids_key(&self.store.prefix, provider))
            .await
        {
            Ok(ids) => ids,
            Err(error) => {
                tracing::warn!(%error, "listing cooled credential ids in Redis failed");
                Vec::new()
            }
        };
        let now_ms = unix_ms(now);
        let mut cooling = Vec::new();
        for id in ids {
            let key = credential_key(&self.store.prefix, provider, &id);
            let until: Option<i64> = match conn.get(&key).await {
                Ok(until) => until,
                Err(error) => {
                    tracing::warn!(%error, "reading a credential cooldown from Redis failed");
                    continue;
                }
            };
            if let Some(until_ms) = until
                && until_ms > now_ms
            {
                cooling.push((id, until_ms));
            }
        }
        cooling.sort();
        cooling
    }
}

fn ttl_until(until: OffsetDateTime, now: OffsetDateTime) -> Duration {
    let remaining = (until - now).whole_milliseconds().max(0) + i128::from(COOLDOWN_GRACE_MS);
    Duration::from_millis(u64::try_from(remaining).unwrap_or(COOLDOWN_GRACE_MS))
}

#[async_trait]
impl Cooldowns for RedisCooldowns {
    async fn cooldown_provider(
        &self,
        provider: &str,
        until: OffsetDateTime,
        reason: CooldownReason,
    ) {
        let prefix = &self.store.prefix;
        self.note_provider(provider).await;
        self.write_until(
            &provider_key(prefix, provider),
            &provider_why_key(prefix, provider),
            until,
            reason,
        )
        .await;
    }

    async fn cooldown_credential(
        &self,
        provider: &str,
        credential_id: &str,
        until: OffsetDateTime,
        reason: CooldownReason,
    ) {
        use redis::AsyncCommands;
        let prefix = &self.store.prefix;
        let mut conn = self.store.conn.clone();
        if let Err(error) = conn
            .sadd::<_, _, usize>(credential_ids_key(prefix, provider), credential_id)
            .await
        {
            tracing::warn!(%error, "recording a credential cooldown id failed");
        }
        self.note_provider(provider).await;
        self.write_until(
            &credential_key(prefix, provider, credential_id),
            &credential_why_key(prefix, provider, credential_id),
            until,
            reason,
        )
        .await;
    }

    async fn resting(&self, now: OffsetDateTime) -> Vec<RestingCooldown> {
        use redis::AsyncCommands;
        let prefix = &self.store.prefix;
        let providers: Vec<String> = match self
            .store
            .conn
            .clone()
            .smembers(providers_key(prefix))
            .await
        {
            Ok(providers) => providers,
            Err(error) => {
                tracing::warn!(%error, "listing the providers that cooled in Redis failed");
                Vec::new()
            }
        };
        let mut resting = Vec::new();
        for provider in providers {
            let why_key = provider_why_key(prefix, &provider);
            let until = self
                .read_until(&provider_key(prefix, &provider), &why_key, now)
                .await
                .and_then(from_unix_ms);
            if let Some(until) = until {
                resting.push(RestingCooldown {
                    until,
                    provider: provider.clone(),
                    credential_id: None,
                    reason: self.read_reason(&why_key).await,
                });
            }
            for (id, until_ms) in self.cooling_credentials_until(&provider, now).await {
                let Some(until) = from_unix_ms(until_ms) else {
                    continue;
                };
                let why_key = credential_why_key(prefix, &provider, &id);
                resting.push(RestingCooldown {
                    until,
                    provider: provider.clone(),
                    credential_id: Some(id),
                    reason: self.read_reason(&why_key).await,
                });
            }
        }
        resting.sort();
        resting
    }

    async fn clear_provider(&self, provider: &str) {
        use redis::AsyncCommands;
        let prefix = &self.store.prefix;
        let mut conn = self.store.conn.clone();
        let result: std::result::Result<i64, redis::RedisError> = conn
            .del(&[
                provider_key(prefix, provider),
                provider_why_key(prefix, provider),
            ])
            .await;
        if let Err(error) = result {
            tracing::warn!(%error, "clearing provider cooldown in Redis failed");
        }
    }

    async fn provider_available(&self, provider: &str, now: OffsetDateTime) -> bool {
        let prefix = &self.store.prefix;
        let key = provider_key(prefix, provider);
        let why_key = provider_why_key(prefix, provider);
        self.read_until(&key, &why_key, now).await.is_none()
    }

    async fn cooling_credentials(&self, provider: &str, now: OffsetDateTime) -> Vec<String> {
        self.cooling_credentials_until(provider, now)
            .await
            .into_iter()
            .map(|(id, _)| id)
            .collect()
    }

    async fn provider_remaining(&self, provider: &str, now: OffsetDateTime) -> Option<Duration> {
        let prefix = &self.store.prefix;
        let key = provider_key(prefix, provider);
        let why_key = provider_why_key(prefix, provider);
        let until_ms = self.read_until(&key, &why_key, now).await?;
        let remaining = until_ms - unix_ms(now);
        (remaining > 0).then(|| Duration::from_millis(u64::try_from(remaining).unwrap_or(0)))
    }

    async fn soonest_reset(&self, providers: &[&str], now: OffsetDateTime) -> Option<Duration> {
        let prefix = &self.store.prefix;
        let now_ms = unix_ms(now);
        let mut soonest: Option<i64> = None;
        for provider in providers {
            let key = provider_key(prefix, provider);
            let why_key = provider_why_key(prefix, provider);
            if let Some(until_ms) = self.read_until(&key, &why_key, now).await
                && soonest.is_none_or(|best| until_ms < best)
            {
                soonest = Some(until_ms);
            }
        }
        soonest.map(|until_ms| {
            Duration::from_millis(u64::try_from((until_ms - now_ms).max(0)).unwrap_or(0))
        })
    }
}
