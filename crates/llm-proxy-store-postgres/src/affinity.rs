//! Sticky-session pins in Postgres (plan 04 step 10): a session one replica
//! pinned to a member is held to it on every replica, and a pin outlives the
//! process that made it. [`PostgresStore::purge_expired`] drops a pin a day
//! after the member's last answer.

use async_trait::async_trait;
use llm_proxy_core::AffinityConfig;
use llm_proxy_engine::{Affinity, AffinityPin};
use time::OffsetDateTime;
use tokio_postgres::types::ToSql;

use crate::PostgresStore;

/// The Postgres-backed [`Affinity`]: a session pinned on one replica is held
/// to the same member on every replica, and after a restart.
#[derive(Debug, Clone)]
pub struct PostgresAffinity {
    store: PostgresStore,
}

impl PostgresAffinity {
    /// Over a connected store.
    #[must_use]
    pub fn new(store: PostgresStore) -> Self {
        Self { store }
    }
}

#[async_trait]
impl Affinity for PostgresAffinity {
    async fn record(&self, session: &str, member: &str, cache_tokens: u64, now: OffsetDateTime) {
        let sql = "INSERT INTO affinity_pins (session, member, last_served, cache_tokens) \
                   VALUES ($1, $2, $3, $4) \
                   ON CONFLICT (session) DO UPDATE \
                   SET member = EXCLUDED.member, last_served = EXCLUDED.last_served, \
                       cache_tokens = EXCLUDED.cache_tokens";
        let tokens = i64::try_from(cache_tokens).unwrap_or(i64::MAX);
        let Ok(client) = self.store.connection().await else {
            tracing::warn!("opening a Postgres connection for an affinity pin failed");
            return;
        };
        if let Err(error) = client
            .execute(
                sql,
                &[&session as &(dyn ToSql + Sync), &member, &now, &tokens],
            )
            .await
        {
            tracing::warn!(%error, "writing an affinity pin to Postgres failed");
        }
    }

    async fn pinned(
        &self,
        session: &str,
        policy: &AffinityConfig,
        now: OffsetDateTime,
    ) -> Option<String> {
        let sql = "SELECT member, last_served, cache_tokens FROM affinity_pins WHERE session = $1";
        let Ok(client) = self.store.connection().await else {
            tracing::warn!("opening a Postgres connection for an affinity pin failed");
            return None;
        };
        let row = match client
            .query_opt(sql, &[&session as &(dyn ToSql + Sync)])
            .await
        {
            Ok(row) => row,
            Err(error) => {
                tracing::warn!(%error, "reading an affinity pin from Postgres failed");
                return None;
            }
        };
        let row = row?;
        let tokens: i64 = row.get(2);
        let pin = AffinityPin {
            member: row.get(0),
            last_served: row.get(1),
            cache_tokens: u64::try_from(tokens).unwrap_or(0),
        };
        pin.holds(policy, now).then_some(pin.member)
    }
}
