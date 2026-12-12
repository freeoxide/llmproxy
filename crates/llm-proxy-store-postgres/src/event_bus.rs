//! Usage events into a Postgres table (plan 09 step 1): every replica
//! appends to the same `usage_events` table, giving the fleet one durable
//! ledger feed. The events are the same [`ProxyEvent`]s the SQLite ledger
//! stores; the payload column holds the JSON.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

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
/// drain what is queued, and is idempotent: concurrent and repeated
/// calls all wait for the same completion. `close_async` runs the
/// same wait on the blocking pool, so awaiting it never parks the
/// calling task. Open inside a tokio runtime.
#[derive(Debug)]
pub struct PostgresEventBus {
    // Shared so `close_async` can move the sender lock onto the
    // blocking pool without borrowing `self` for a `'static` task.
    tx: Arc<std::sync::Mutex<Option<mpsc::Sender<ProxyEvent>>>>,
    writer_done: Arc<DoneSignal>,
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
        let writer_done = Arc::new(DoneSignal::new());
        let done_signal = Arc::clone(&writer_done);
        let writer_dropped = Arc::clone(&dropped);
        tokio::spawn(async move {
            writer_task(store, rx, writer_dropped).await;
            done_signal.mark_done();
        });
        Self {
            tx: Arc::new(std::sync::Mutex::new(Some(tx))),
            writer_done,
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

/// The writer's completion, shared by every `close` caller: the first
/// caller cannot consume it on the others' behalf, so a concurrent or
/// repeated `close` waits for the same drain instead of returning
/// while the writer is still flushing. A plain mutex and condvar,
/// because `close` is a synchronous, bounded wait (`close_async`
/// runs it via `spawn_blocking`); no receiver is taken out from
/// under a racer.
#[derive(Debug)]
struct DoneSignal {
    done: std::sync::Mutex<bool>,
    ready: std::sync::Condvar,
}

impl DoneSignal {
    fn new() -> Self {
        Self {
            done: std::sync::Mutex::new(false),
            ready: std::sync::Condvar::new(),
        }
    }

    fn mark_done(&self) {
        let mut done = match self.done.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        *done = true;
        self.ready.notify_all();
    }

    /// Waits up to `timeout` for completion; `true` when the writer
    /// finished. Every waiter wakes on the same `mark_done`.
    fn wait(&self, timeout: Duration) -> bool {
        let deadline = Instant::now().checked_add(timeout);
        let mut done = match self.done.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        loop {
            if *done {
                return true;
            }
            let Some(deadline) = deadline else {
                return *done;
            };
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return *done;
            };
            if remaining.is_zero() {
                return *done;
            }
            let (guard, _timed_out) = match self.ready.wait_timeout(done, remaining) {
                Ok(pair) => pair,
                Err(poisoned) => poisoned.into_inner(),
            };
            done = guard;
        }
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
        Self::close_parts(&self.tx, &self.writer_done, &self.dropped);
    }

    fn close_async<'a>(
        &'a self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        // The blocking wait runs on the blocking pool (the shared
        // sender lock, completion signal and drop counter move with
        // it), so awaiting this never parks the calling task — on a
        // current-thread runtime the writer still gets the thread it
        // needs to drain.
        let tx = Arc::clone(&self.tx);
        let writer_done = Arc::clone(&self.writer_done);
        let dropped = Arc::clone(&self.dropped);
        Box::pin(async move {
            if tokio::runtime::Handle::try_current().is_ok() {
                let waited = tokio::task::spawn_blocking(move || {
                    Self::close_parts(&tx, &writer_done, &dropped);
                })
                .await;
                if let Err(error) = waited {
                    tracing::warn!(
                        %error,
                        "usage-table close task failed; queued events may be lost"
                    );
                }
            } else {
                // No runtime to spare: nothing else can progress on
                // this thread either, so run the wait inline.
                Self::close_parts(&tx, &writer_done, &dropped);
            }
        })
    }
}

impl PostgresEventBus {
    /// The shared body of `close` and `close_async`: take and drop
    /// the sender so the writer drains the queued events and exits,
    /// then wait (bounded) for the shared done signal. Nothing is
    /// taken out of the signal, so a concurrent or repeated close
    /// waits for the same completion instead of returning while the
    /// first caller is still flushing. The sender guard drops before
    /// the wait, so no lock is held across it.
    fn close_parts(
        tx: &Arc<std::sync::Mutex<Option<mpsc::Sender<ProxyEvent>>>>,
        writer_done: &Arc<DoneSignal>,
        dropped: &Arc<AtomicU64>,
    ) {
        let sender = match tx.lock() {
            Ok(mut guard) => guard.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        drop(sender);
        if !writer_done.wait(CLOSE_TIMEOUT) {
            tracing::warn!(
                timeout = ?CLOSE_TIMEOUT,
                dropped = dropped.load(Ordering::Relaxed),
                "usage-table writer did not drain within the close timeout; queued events may be lost"
            );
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

    /// Every waiter on the shared completion signal observes the same
    /// drain: none returns before it is marked, all return after it,
    /// and a wait begun after completion returns at once. This is the
    /// signal `close` waits on, so concurrent closers cannot race
    /// ahead of the flush.
    #[test]
    fn concurrent_waiters_all_observe_the_same_completion() {
        let signal = Arc::new(DoneSignal::new());
        assert!(
            !signal.wait(Duration::from_millis(10)),
            "an unmarked completion times out instead of reporting done"
        );
        let waiters: Vec<_> = (0..3)
            .map(|_| {
                let signal = Arc::clone(&signal);
                std::thread::spawn(move || signal.wait(Duration::from_secs(5)))
            })
            .collect();
        std::thread::sleep(Duration::from_millis(50));
        signal.mark_done();
        for waiter in waiters {
            assert!(
                waiter.join().expect("waiter thread"),
                "every concurrent waiter observes the completion"
            );
        }
        assert!(
            signal.wait(Duration::from_millis(10)),
            "a wait after completion returns at once"
        );
    }

    fn usage_event(request_id: &str) -> ProxyEvent {
        ProxyEvent::RequestReceived(llm_proxy_storage::RequestReceived {
            request_id: request_id.to_owned(),
            timestamp: time::OffsetDateTime::now_utc(),
            caller: "key".to_owned(),
            provider: "p".to_owned(),
            route_kind: "messages".to_owned(),
            client_protocol: "anthropic".to_owned(),
            model: llm_proxy_protocol::core::ModelRef {
                requested: "m".to_owned(),
                upstream: None,
            },
            streaming: false,
            body_hash: "abc".to_owned(),
            session_id: None,
        })
    }

    /// `close_async().await` on a current-thread runtime must flush
    /// without parking the runtime thread: the blocking default waits
    /// out `CLOSE_TIMEOUT` here because the writer task can never run
    /// on the blocked thread. The writer is a counting drainer over
    /// the real channel and completion signal, so no live database is
    /// needed to observe the flush.
    #[tokio::test(flavor = "current_thread")]
    async fn close_async_on_a_current_thread_runtime_flushes_without_blocking() {
        use llm_proxy_storage::EventBus as _;
        let (tx, mut rx) = mpsc::channel(16);
        let writer_done = Arc::new(DoneSignal::new());
        let received = Arc::new(AtomicU64::new(0));
        let seen_by_writer = Arc::clone(&received);
        let done = Arc::clone(&writer_done);
        tokio::spawn(async move {
            while let Some(_event) = rx.recv().await {
                seen_by_writer.fetch_add(1, Ordering::Relaxed);
            }
            done.mark_done();
        });
        let bus = PostgresEventBus {
            tx: Arc::new(std::sync::Mutex::new(Some(tx))),
            writer_done,
            dropped: Arc::new(AtomicU64::new(0)),
        };
        for i in 0..10 {
            bus.emit(&usage_event(&format!("ca{i}")));
        }
        let started = Instant::now();
        bus.close_async().await;
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "close_async must not park a current-thread runtime, took {:?}",
            started.elapsed()
        );
        assert_eq!(
            received.load(Ordering::Relaxed),
            10,
            "close_async returned only after the writer drained the queue"
        );
        assert_eq!(bus.dropped_events(), 0);
        // A second close is harmless and returns at once.
        bus.close_async().await;
    }
}
