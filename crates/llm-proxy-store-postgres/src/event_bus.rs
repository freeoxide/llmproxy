//! Usage events into a Postgres table (plan 09 step 1): every replica
//! appends to the same `usage_events` table, giving the fleet one durable
//! ledger feed. The events are the same [`ProxyEvent`]s the SQLite ledger
//! stores; the payload column holds the JSON.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use llm_proxy_storage::{EventBus, ProxyEvent};
use tokio::sync::mpsc;
const DEFAULT_CHANNEL_CAPACITY: usize = 1024;
const WRITE_BATCH_MAX: usize = 256;

/// How long `close` waits for the writer to drain the queued events
/// before returning anyway (and logging what may be lost).
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

/// [`EventBus`] appending every usage event to `usage_events` as one JSON
/// payload per row. `emit` never blocks — a full channel drops the event
/// and counts it in [`PostgresEventBus::dropped_events`]. `close` drops
/// the sender, waits (bounded by [`CLOSE_TIMEOUT`]) for the writer to
/// drain what is queued, and is harmless to call again. Open inside a
/// tokio runtime.
#[derive(Debug)]
pub struct PostgresEventBus {
    tx: std::sync::Mutex<Option<mpsc::Sender<ProxyEvent>>>,
    writer_done: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    dropped: Arc<AtomicU64>,
}

impl PostgresEventBus {
    /// Over a connected store. Call inside a tokio runtime (the writer
    /// task is spawned here).
    #[must_use]
    pub fn new(store: crate::PostgresStore) -> Self {
        Self::with_capacity(store, DEFAULT_CHANNEL_CAPACITY)
    }

    /// Same, with an explicit channel capacity (tests use a small one).
    #[must_use]
    pub fn with_capacity(store: crate::PostgresStore, capacity: usize) -> Self {
        let (tx, rx) = mpsc::channel(capacity.max(1));
        let dropped = Arc::new(AtomicU64::new(0));
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let writer_dropped = Arc::clone(&dropped);
        tokio::spawn(async move {
            writer_task(store, rx, writer_dropped).await;
            if let Err(error) = done_tx.send(()) {
                tracing::debug!(
                    %error,
                    "usage-table writer finished after its close receiver went away"
                );
            }
        });
        Self {
            tx: std::sync::Mutex::new(Some(tx)),
            writer_done: std::sync::Mutex::new(Some(done_rx)),
            dropped,
        }
    }

    /// Number of events dropped so far (channel full, writer gone, a
    /// failed batch or serialization, or emitted after close).
    #[must_use]
    pub fn dropped_events(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

async fn writer_task(
    store: crate::PostgresStore,
    mut rx: mpsc::Receiver<ProxyEvent>,
    dropped: Arc<AtomicU64>,
) {
    while let Some(first) = rx.recv().await {
        let mut batch = Vec::with_capacity(WRITE_BATCH_MAX);
        batch.push(first);
        while batch.len() < WRITE_BATCH_MAX
            && let Ok(event) = rx.try_recv()
        {
            batch.push(event);
        }
        let mut client = match store.connection().await {
            Ok(client) => client,
            Err(error) => {
                let lost =
                    dropped.fetch_add(batch.len() as u64, Ordering::Relaxed) + batch.len() as u64;
                tracing::warn!(%error, lost, "opening a Postgres connection for a usage batch failed");
                continue;
            }
        };
        let (result, serialization_failures) = write_batch(&mut client, &batch, &dropped).await;
        if result.is_err() {
            let uncounted = uncounted_batch_events(batch.len(), serialization_failures);
            let lost = dropped.fetch_add(uncounted, Ordering::Relaxed) + uncounted;
            tracing::warn!(
                lost,
                "appending a usage batch to Postgres failed; batch dropped"
            );
        }
    }
}

/// Counts one serialization failure in `dropped`, logs it, and returns
/// the new total. A `ProxyEvent` always serializes in practice; the count
/// keeps the failure visible in `dropped_events` rather than silent.
fn note_serialization_failure(dropped: &AtomicU64, error: &serde_json::Error) -> u64 {
    let lost = dropped.fetch_add(1, Ordering::Relaxed) + 1;
    tracing::error!(%error, lost, "serializing a usage event failed; row dropped");
    lost
}

/// Writes one batch in one transaction, counting each event that
/// cannot be serialized as dropped as it is skipped. Returns the
/// result and how many events were already counted that way, so a
/// caller whose batch then fails on insert or commit adds only the
/// remainder, never a second count for the same event.
async fn write_batch(
    client: &mut tokio_postgres::Client,
    batch: &[ProxyEvent],
    dropped: &AtomicU64,
) -> (Result<(), tokio_postgres::Error>, usize) {
    let tx = match client.transaction().await {
        Ok(tx) => tx,
        Err(error) => return (Err(error), 0),
    };
    let mut serialization_failures = 0_usize;
    for event in batch {
        let payload = match serde_json::to_value(event) {
            Ok(payload) => payload,
            Err(error) => {
                note_serialization_failure(dropped, &error);
                serialization_failures += 1;
                continue;
            }
        };
        if let Err(error) = tx
            .execute(
                "INSERT INTO usage_events (payload) VALUES ($1)",
                &[&payload],
            )
            .await
        {
            return (Err(error), serialization_failures);
        }
    }
    (tx.commit().await, serialization_failures)
}

/// The events of a batch of `batch_len` that a failed write has not
/// already counted, given the `already_counted` serialization drops
/// inside it. Saturates, so a miscount can never wrap into a fresh
/// addition.
fn uncounted_batch_events(batch_len: usize, already_counted: usize) -> u64 {
    u64::try_from(batch_len.saturating_sub(already_counted)).unwrap_or(u64::MAX)
}

impl EventBus for PostgresEventBus {
    fn emit(&self, event: &ProxyEvent) {
        let sender = match self.tx.lock() {
            Ok(guard) => guard.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        };
        let Some(sender) = sender else {
            let dropped = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
            tracing::warn!(dropped, "event bus is closed; event dropped");
            return;
        };
        match sender.try_send(event.clone()) {
            Ok(()) => {}
            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                let dropped = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
                tracing::warn!(
                    dropped,
                    "usage-table channel full; event dropped (never backpressure a response)"
                );
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                let dropped = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
                tracing::warn!(dropped, "usage-table writer is gone; event dropped");
            }
        }
    }

    fn close(&self) {
        // Take and drop the sender so the writer drains the queued
        // events and exits, then wait (bounded) for its done signal.
        // Taking the receiver out first makes a second close a no-op.
        // The guards drop before the wait, so neither lock is held
        // across it. Callers wrap close in spawn_blocking: it may block
        // the calling thread for up to CLOSE_TIMEOUT.
        let sender = match self.tx.lock() {
            Ok(mut guard) => guard.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        drop(sender);
        let receiver = match self.writer_done.lock() {
            Ok(mut guard) => guard.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        let Some(receiver) = receiver else {
            return;
        };
        match receiver.recv_timeout(CLOSE_TIMEOUT) {
            Ok(()) => {}
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                tracing::warn!(
                    timeout = ?CLOSE_TIMEOUT,
                    dropped = self.dropped_events(),
                    "usage-table writer did not drain within the close timeout; queued events may be lost"
                );
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                tracing::warn!(
                    dropped = self.dropped_events(),
                    "usage-table writer exited without signalling completion during close"
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    /// A serialization failure is counted in the drop counter (and
    /// reported back as the new total), never silently dropped. A map
    /// with a missing key cannot serialize to JSON, which gives the test
    /// a real `serde_json` failure to feed the counter.
    #[test]
    fn serialization_failures_are_counted_as_dropped() {
        let dropped = AtomicU64::new(0);
        let error = serde_json::to_value(HashMap::from([(None::<String>, 1)]))
            .expect_err("a missing map key cannot serialize to JSON");
        assert_eq!(note_serialization_failure(&dropped, &error), 1);
        assert_eq!(dropped.load(Ordering::Relaxed), 1);
        assert_eq!(note_serialization_failure(&dropped, &error), 2);
        assert_eq!(dropped.load(Ordering::Relaxed), 2);
    }

    /// A batch that fails after some events were already counted as
    /// serialization drops adds only the uncounted remainder: each
    /// dropped event is counted exactly once, and the count saturates
    /// instead of wrapping if the two numbers ever disagree.
    #[test]
    fn failed_batch_counts_only_the_events_not_already_counted() {
        assert_eq!(uncounted_batch_events(3, 1), 2);
        assert_eq!(uncounted_batch_events(3, 3), 0);
        assert_eq!(uncounted_batch_events(3, 4), 0);
        assert_eq!(uncounted_batch_events(0, 0), 0);
    }
}
