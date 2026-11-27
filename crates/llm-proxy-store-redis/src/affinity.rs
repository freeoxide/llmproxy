//! Sticky-session pins in Redis (plan 04 step 10): a session one replica
//! pinned to a member is held to it on every replica, and a pin outlives the
//! process that made it. One string key per session under the shared
//! prefix, rewritten with a day's expiry on every record, so a pin never
//! outlives its member's last answer for long.

use std::time::Duration;

use async_trait::async_trait;
use llm_proxy_core::AffinityConfig;
use llm_proxy_engine::{Affinity, AffinityPin};
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use crate::RedisStore;

/// How long after the record a pin expires.
const PIN_TTL: Duration = Duration::from_secs(24 * 3600);

/// A pin as its key holds it. The session id is the key, never the value.
#[derive(Debug, Serialize, Deserialize)]
struct PinRecord {
    member: String,
    /// Unix nanoseconds.
    last_served: i64,
    cache_tokens: u64,
}

fn pin_key(prefix: &str, session: &str) -> String {
    format!("{prefix}:aff:{session}")
}

fn unix_nanos(at: OffsetDateTime) -> i64 {
    i64::try_from(at.unix_timestamp_nanos()).unwrap_or(i64::MAX)
}

/// The Redis-backed [`Affinity`]: a session pinned on one replica is held to
/// the same member on every replica, and after a restart.
#[derive(Debug, Clone)]
pub struct RedisAffinity {
    store: RedisStore,
}

impl RedisAffinity {
    /// Over a connected store.
    #[must_use]
    pub fn new(store: RedisStore) -> Self {
        Self { store }
    }
}

#[async_trait]
impl Affinity for RedisAffinity {
    async fn record(&self, session: &str, member: &str, cache_tokens: u64, now: OffsetDateTime) {
        use redis::AsyncCommands;
        let record = PinRecord {
            member: member.to_owned(),
            last_served: unix_nanos(now),
            cache_tokens,
        };
        let value = match serde_json::to_string(&record) {
            Ok(value) => value,
            Err(error) => {
                tracing::warn!(%error, "encoding an affinity pin failed");
                return;
            }
        };
        let mut conn = self.store.conn.clone();
        let written: Result<(), redis::RedisError> = conn
            .set_ex(
                pin_key(&self.store.prefix, session),
                value,
                PIN_TTL.as_secs(),
            )
            .await;
        if let Err(error) = written {
            tracing::warn!(%error, "writing an affinity pin to Redis failed");
        }
    }

    async fn pinned(
        &self,
        session: &str,
        policy: &AffinityConfig,
        now: OffsetDateTime,
    ) -> Option<String> {
        use redis::AsyncCommands;
        let mut conn = self.store.conn.clone();
        let raw = match conn
            .get::<_, Option<String>>(pin_key(&self.store.prefix, session))
            .await
        {
            Ok(raw) => raw,
            Err(error) => {
                tracing::warn!(%error, "reading an affinity pin from Redis failed");
                return None;
            }
        };
        let record = match raw.map(|raw| serde_json::from_str::<PinRecord>(&raw)) {
            Some(Ok(record)) => record,
            Some(Err(error)) => {
                tracing::warn!(%error, "a stored affinity pin cannot be read");
                return None;
            }
            None => return None,
        };
        let pin = AffinityPin {
            member: record.member,
            last_served: OffsetDateTime::from_unix_timestamp_nanos(i128::from(record.last_served))
                .ok()?,
            cache_tokens: record.cache_tokens,
        };
        pin.holds(policy, now).then_some(pin.member)
    }
}
