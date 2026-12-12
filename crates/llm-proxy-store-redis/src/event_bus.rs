//! Usage events into a Redis stream (plan 09 step 1): every replica
//! appends to the same stream, so one reader drains the fleet's ledger
//! feed. This is the shared-store counterpart of the SQLite ledger: the
//! events are the same ProxyEvents; storage is the operator's to
//! consume (a drain job, a projector into Postgres, an exporter).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use llm_proxy_storage::{EventBus, ProxyEvent};
use redis::aio::ConnectionManager;
use tokio::sync::mpsc;

const DEFAULT_CHANNEL_CAPACITY: usize = 1024;

/// How long close waits for the writer to drain the queued events
/// before returning anyway (and warning): shutdown stays bounded even
/// if Redis is unreachable and the writer is stuck retrying.
const CLOSE_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Default cap on the stream's length, in entries: every append trims
/// the stream to about this many entries (MAXLEN with the approximate
/// marker), so the stream cannot grow without bound. A configured
/// maxlen of 0 disables trimming (an unbounded stream).
pub const DEFAULT_STREAM_MAXLEN: u64 = 1_000_000;

/// Raised by the writer task once the channel has closed and every
/// queued event has been appended (or dropped): close waits on it.
#[derive(Debug, Default)]
struct DrainSignal {
    drained: Mutex<bool>,
    notified: Condvar,
}

impl DrainSignal {
    fn mark_drained(&self) {
        let mut drained = self
            .drained
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *drained = true;
        self.notified.notify_all();
    }

    fn wait_drained(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut drained = self
            .drained
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while !*drained {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let (next, outcome) = self
                .notified
                .wait_timeout(drained, deadline - now)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            drained = next;
            if outcome.timed_out() {
                return *drained;
            }
        }
        true
    }
}

/// EventBus appending every usage event to one Redis stream.
/// emit never blocks — a full channel drops the event and counts it in
/// RedisEventBus::dropped_events. Open inside a tokio runtime.
///
/// close takes the sender, so the writer drains everything queued,
/// appends it, and only then signals; close waits (bounded) for that
/// signal, so a returned close means the stream holds every event
/// that was not already counted as dropped. A second close is
/// harmless. Because close blocks, async callers use the
/// `close_async` override, which runs the same wait on the
/// blocking pool instead of parking the calling task.
#[derive(Debug)]
pub struct RedisEventBus {
    // Shared so `close_async` can move the sender lock onto the
    // blocking pool without borrowing `self` for a `'static` task.
    tx: Arc<Mutex<Option<mpsc::Sender<ProxyEvent>>>>,
    dropped: Arc<AtomicU64>,
    drained: Arc<DrainSignal>,
    stream_key: String,
    maxlen: u64,
}

impl RedisEventBus {
    /// Append to stream_key on the store's Redis, trimming the stream
    /// to about DEFAULT_STREAM_MAXLEN entries. Call inside a tokio
    /// runtime (the writer task is spawned here).
    #[must_use]
    pub fn new(store: crate::RedisStore, stream_key: &str) -> Self {
        Self::with_capacity_and_maxlen(
            store,
            stream_key,
            DEFAULT_CHANNEL_CAPACITY,
            DEFAULT_STREAM_MAXLEN,
        )
    }

    /// Same, with an explicit channel capacity (tests use a small one).
    #[must_use]
    pub fn with_capacity(store: crate::RedisStore, stream_key: &str, capacity: usize) -> Self {
        Self::with_capacity_and_maxlen(store, stream_key, capacity, DEFAULT_STREAM_MAXLEN)
    }

    /// Same, with explicit channel capacity and stream length cap.
    /// A maxlen of 0 leaves the stream unbounded: every append then
    /// sends a plain XADD with no MAXLEN clause.
    #[must_use]
    pub fn with_capacity_and_maxlen(
        store: crate::RedisStore,
        stream_key: &str,
        capacity: usize,
        maxlen: u64,
    ) -> Self {
        let (tx, rx) = mpsc::channel(capacity.max(1));
        let dropped = Arc::new(AtomicU64::new(0));
        let drained = Arc::new(DrainSignal::default());
        let stream_key = if stream_key.is_empty() {
            format!("{}:usage", store.prefix)
        } else {
            stream_key.to_owned()
        };
        let bus = Self {
            tx: Arc::new(Mutex::new(Some(tx))),
            dropped,
            drained,
            stream_key,
            maxlen,
        };
        tokio::spawn(writer_task(
            store.conn,
            rx,
            bus.stream_key.clone(),
            bus.maxlen,
            Arc::clone(&bus.dropped),
            Arc::clone(&bus.drained),
        ));
        bus
    }

    /// Number of events dropped so far (channel full, writer gone, or
    /// emitted after close).
    #[must_use]
    pub fn dropped_events(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// The stream events are appended to.
    #[must_use]
    pub fn stream_key(&self) -> &str {
        &self.stream_key
    }

    /// The stream length cap every append sends (MAXLEN): 0 means the
    /// configured stream is unbounded.
    #[must_use]
    pub fn stream_maxlen(&self) -> u64 {
        self.maxlen
    }
}

async fn writer_task(
    mut conn: ConnectionManager,
    mut rx: mpsc::Receiver<ProxyEvent>,
    stream_key: String,
    maxlen: u64,
    dropped: Arc<AtomicU64>,
    drained: Arc<DrainSignal>,
) {
    while let Some(event) = rx.recv().await {
        if let Err(error) = append(&mut conn, &stream_key, maxlen, &event, &dropped).await {
            let lost = dropped.fetch_add(1, Ordering::Relaxed) + 1;
            tracing::warn!(
                %error,
                lost,
                "appending a usage event to the Redis stream failed; event dropped"
            );
        }
    }
    drained.mark_drained();
}

async fn append(
    conn: &mut ConnectionManager,
    stream_key: &str,
    maxlen: u64,
    event: &ProxyEvent,
    dropped: &Arc<AtomicU64>,
) -> Result<(), redis::RedisError> {
    let payload = match serde_json::to_string(event) {
        Ok(payload) => payload,
        Err(error) => {
            // A ProxyEvent always serializes; this is a programming error,
            // paid for by dropping the event, never by blocking the caller.
            let lost = dropped.fetch_add(1, Ordering::Relaxed) + 1;
            tracing::error!(%error, lost, "serializing a usage event failed; dropped");
            return Ok(());
        }
    };
    let mut command = redis::cmd("XADD");
    command.arg(stream_key);
    if maxlen > 0 {
        command.arg("MAXLEN").arg("~").arg(maxlen);
    }
    command.arg("*").arg("event").arg(payload);
    let _: Option<String> = command.query_async(conn).await?;
    Ok(())
}

impl EventBus for RedisEventBus {
    fn emit(&self, event: &ProxyEvent) {
        let sender = self
            .tx
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(sender) = sender.as_ref() else {
            let dropped = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
            tracing::warn!(dropped, "usage-stream event emitted after close; dropped");
            return;
        };
        match sender.try_send(event.clone()) {
            Ok(()) => {}
            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                let dropped = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
                tracing::warn!(
                    dropped,
                    "usage-stream channel full; event dropped (never backpressure a response)"
                );
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                let dropped = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
                tracing::warn!(dropped, "usage-stream writer is gone; event dropped");
            }
        }
    }

    fn close(&self) {
        Self::close_parts(&self.tx, &self.drained);
    }

    fn close_async<'a>(
        &'a self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        // The blocking wait runs on the blocking pool (the shared
        // sender lock and drain signal move with it), so awaiting
        // this never parks the calling task — on a current-thread
        // runtime the writer still gets the thread it needs to drain.
        let tx = Arc::clone(&self.tx);
        let drained = Arc::clone(&self.drained);
        Box::pin(async move {
            if tokio::runtime::Handle::try_current().is_ok() {
                let waited =
                    tokio::task::spawn_blocking(move || Self::close_parts(&tx, &drained)).await;
                if let Err(error) = waited {
                    tracing::warn!(
                        %error,
                        "usage-stream close task failed; queued events may not be flushed"
                    );
                }
            } else {
                // No runtime to spare: nothing else can progress on
                // this thread either, so run the wait inline.
                Self::close_parts(&tx, &drained);
            }
        })
    }
}

impl RedisEventBus {
    /// The shared body of `close` and `close_async`: take (and drop)
    /// the sender, so the writer sees the channel close only after
    /// every queued event, drains those into the stream, and then
    /// raises the drain signal. A second close finds no sender and
    /// just waits for the same signal.
    fn close_parts(tx: &Arc<Mutex<Option<mpsc::Sender<ProxyEvent>>>>, drained: &Arc<DrainSignal>) {
        let sender = tx
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        drop(sender);
        if !drained.wait_drained(CLOSE_DRAIN_TIMEOUT) {
            tracing::warn!(
                timeout_secs = CLOSE_DRAIN_TIMEOUT.as_secs(),
                "usage-stream close timed out; queued events may not be flushed"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "test-server")]
    use super::*;
    #[cfg(feature = "test-server")]
    use llm_proxy_protocol::core::ModelRef;
    #[cfg(feature = "test-server")]
    use llm_proxy_storage::RequestReceived;
    #[cfg(feature = "test-server")]
    use time::OffsetDateTime;

    #[cfg(feature = "test-server")]
    fn usage_event(request_id: &str) -> ProxyEvent {
        ProxyEvent::RequestReceived(RequestReceived {
            request_id: request_id.to_owned(),
            timestamp: OffsetDateTime::now_utc(),
            caller: "key".to_owned(),
            provider: "p".to_owned(),
            route_kind: "messages".to_owned(),
            client_protocol: "anthropic".to_owned(),
            model: ModelRef {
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
    /// out the drain timeout here because the writer task can never
    /// run on the blocked thread.
    #[cfg(feature = "test-server")]
    #[tokio::test(flavor = "current_thread")]
    async fn close_async_on_a_current_thread_runtime_flushes_without_blocking() {
        let server =
            crate::test_server::TestRedis::start().expect("bind the in-process test Redis");
        let store = crate::RedisStore::connect(&server.url(), "test")
            .await
            .expect("connect");
        let bus = RedisEventBus::new(store, "test:close-async");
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
            server.stream_len("test:close-async"),
            10,
            "close_async returned only after every queued event landed"
        );
        assert_eq!(bus.dropped_events(), 0);
        // A second close is harmless and returns at once.
        bus.close_async().await;
    }
}
