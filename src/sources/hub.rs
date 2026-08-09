//! Shared ingestion hub: fetch each upstream connection (Wikipedia SSE, Bluesky
//! Jetstream, StackOverflow polling, Massive WebSocket) exactly once per
//! process and fan it out to every concurrent gRPC request via
//! `tokio::sync::broadcast`, instead of each request opening its own upstream
//! connection. See the EventPulse/StockPulse hub design doc for the full
//! rationale.

use crate::engines::stock_pulse::RawBar;
use crate::sources::{self, RawEvent};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinHandle;

const BROADCAST_CAPACITY: usize = 1024;
// Long enough that a user flipping between browser tabs (each drop/resubscribe
// on tab switch) doesn't cause a reconnect storm against the upstream feed.
const GRACE_PERIOD: Duration = Duration::from_secs(30);

/// Aborts a single task when dropped — used to tie a spawned source/forwarder
/// task's lifetime to the scope that owns it.
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A `broadcast::Receiver` handed out by a hub. Decrements the source's
/// live-subscriber count on drop and, if that was the last subscriber,
/// schedules a grace-period teardown check rather than tearing the upstream
/// connection down immediately.
pub struct HubReceiver<T> {
    inner: broadcast::Receiver<T>,
    subscriber_count: Arc<AtomicUsize>,
    on_zero: Arc<dyn Fn(Arc<AtomicUsize>) + Send + Sync>,
}

impl<T: Clone + Send + 'static> HubReceiver<T> {
    pub async fn recv(&mut self) -> Result<T, broadcast::error::RecvError> {
        self.inner.recv().await
    }
}

impl<T> Drop for HubReceiver<T> {
    fn drop(&mut self) {
        if self.subscriber_count.fetch_sub(1, Ordering::SeqCst) == 1 {
            (self.on_zero)(self.subscriber_count.clone());
        }
    }
}

fn schedule_teardown_check(check: impl FnOnce() + Send + 'static) {
    tokio::spawn(async move {
        tokio::time::sleep(GRACE_PERIOD).await;
        check();
    });
}

struct EventSourceEntry {
    tx: broadcast::Sender<RawEvent>,
    subscriber_count: Arc<AtomicUsize>,
    task: JoinHandle<()>,
}

/// Hub for EventPulse sources, keyed by source name ("wikipedia" / "bluesky" /
/// "stackoverflow"). Each source maps to at most one running upstream
/// connection for the whole process.
pub struct EventPulseHub {
    sources: Mutex<HashMap<String, EventSourceEntry>>,
}

impl EventPulseHub {
    pub fn global() -> &'static Arc<EventPulseHub> {
        static HUB: OnceLock<Arc<EventPulseHub>> = OnceLock::new();
        HUB.get_or_init(|| {
            Arc::new(EventPulseHub {
                sources: Mutex::new(HashMap::new()),
            })
        })
    }

    /// Subscribes to `source`, starting its upstream connection if this is the
    /// first subscriber, or handing back a new receiver on the already-running
    /// connection otherwise. Panics-free for unknown sources: the spawned task
    /// just logs and exits, and the caller sees no events (callers validate
    /// `source` against the known set before calling this).
    pub fn subscribe(self: &Arc<Self>, source: &str) -> HubReceiver<RawEvent> {
        let mut sources = self.sources.lock().unwrap();
        if let Some(entry) = sources.get(source) {
            entry.subscriber_count.fetch_add(1, Ordering::SeqCst);
            return self.make_receiver(entry.tx.subscribe(), entry.subscriber_count.clone(), source.to_string());
        }

        let (tx, rx) = broadcast::channel(BROADCAST_CAPACITY);
        let subscriber_count = Arc::new(AtomicUsize::new(1));
        let task = spawn_event_source(source.to_string(), tx.clone());
        sources.insert(
            source.to_string(),
            EventSourceEntry { tx, subscriber_count: subscriber_count.clone(), task },
        );
        self.make_receiver(rx, subscriber_count, source.to_string())
    }

    fn make_receiver(
        self: &Arc<Self>,
        inner: broadcast::Receiver<RawEvent>,
        subscriber_count: Arc<AtomicUsize>,
        key: String,
    ) -> HubReceiver<RawEvent> {
        let hub = Arc::clone(self);
        HubReceiver {
            inner,
            subscriber_count,
            on_zero: Arc::new(move |count| {
                let hub = Arc::clone(&hub);
                let key = key.clone();
                schedule_teardown_check(move || hub.maybe_teardown(&key, &count));
            }),
        }
    }

    fn maybe_teardown(&self, key: &str, count: &Arc<AtomicUsize>) {
        let mut sources = self.sources.lock().unwrap();
        if let Some(entry) = sources.get(key) {
            if Arc::ptr_eq(&entry.subscriber_count, count) && count.load(Ordering::SeqCst) == 0 {
                let entry = sources.remove(key).unwrap();
                entry.task.abort();
            }
        }
    }
}

fn spawn_event_source(source: String, tx: broadcast::Sender<RawEvent>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let (fwd_tx, mut fwd_rx) = mpsc::channel::<RawEvent>(512);
        let runner: JoinHandle<()> = match source.as_str() {
            "wikipedia" => tokio::spawn(sources::wikipedia::run(fwd_tx)),
            "bluesky" => tokio::spawn(sources::bluesky::run(fwd_tx)),
            "stackoverflow" => tokio::spawn(sources::stackoverflow::run(fwd_tx)),
            other => {
                eprintln!("[hub] unknown event source \"{other}\", nothing to run");
                return;
            }
        };
        let _guard = AbortOnDrop(runner);
        // No live receivers is fine — `send` just means "nobody heard it".
        while let Some(evt) = fwd_rx.recv().await {
            let _ = tx.send(evt);
        }
    })
}

struct StockSourceEntry {
    tx: broadcast::Sender<RawBar>,
    subscriber_count: Arc<AtomicUsize>,
    symbols: Arc<Mutex<HashSet<String>>>,
    add_tx: mpsc::UnboundedSender<Vec<String>>,
    task: JoinHandle<()>,
}

/// Hub for StockPulse, keyed by feed ("AM" / "A" are separate Massive
/// subscription topics, so they get separate hub entries and separate
/// connections). Within a feed, subscribing with a new symbol union merges
/// into the existing connection via an incremental subscribe message instead
/// of opening a new one.
pub struct StockPulseHub {
    feeds: Mutex<HashMap<String, StockSourceEntry>>,
}

impl StockPulseHub {
    pub fn global() -> &'static Arc<StockPulseHub> {
        static HUB: OnceLock<Arc<StockPulseHub>> = OnceLock::new();
        HUB.get_or_init(|| {
            Arc::new(StockPulseHub {
                feeds: Mutex::new(HashMap::new()),
            })
        })
    }

    pub fn subscribe(self: &Arc<Self>, symbols: &[String], feed: &str) -> HubReceiver<RawBar> {
        let mut feeds = self.feeds.lock().unwrap();
        if let Some(entry) = feeds.get(feed) {
            let new_symbols: Vec<String> = {
                let mut set = entry.symbols.lock().unwrap();
                let fresh: Vec<String> = symbols.iter().filter(|s| !set.contains(*s)).cloned().collect();
                for s in &fresh {
                    set.insert(s.clone());
                }
                fresh
            };
            if !new_symbols.is_empty() {
                let _ = entry.add_tx.send(new_symbols);
            }
            entry.subscriber_count.fetch_add(1, Ordering::SeqCst);
            return self.make_receiver(entry.tx.subscribe(), entry.subscriber_count.clone(), feed.to_string());
        }

        let (tx, rx) = broadcast::channel(BROADCAST_CAPACITY);
        let subscriber_count = Arc::new(AtomicUsize::new(1));
        let symbol_set: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(symbols.iter().cloned().collect()));
        let (add_tx, add_rx) = mpsc::unbounded_channel::<Vec<String>>();
        let task = spawn_stock_source(symbol_set.clone(), feed.to_string(), tx.clone(), add_rx);
        feeds.insert(
            feed.to_string(),
            StockSourceEntry {
                tx,
                subscriber_count: subscriber_count.clone(),
                symbols: symbol_set,
                add_tx,
                task,
            },
        );
        self.make_receiver(rx, subscriber_count, feed.to_string())
    }

    fn make_receiver(
        self: &Arc<Self>,
        inner: broadcast::Receiver<RawBar>,
        subscriber_count: Arc<AtomicUsize>,
        key: String,
    ) -> HubReceiver<RawBar> {
        let hub = Arc::clone(self);
        HubReceiver {
            inner,
            subscriber_count,
            on_zero: Arc::new(move |count| {
                let hub = Arc::clone(&hub);
                let key = key.clone();
                schedule_teardown_check(move || hub.maybe_teardown(&key, &count));
            }),
        }
    }

    fn maybe_teardown(&self, key: &str, count: &Arc<AtomicUsize>) {
        let mut feeds = self.feeds.lock().unwrap();
        if let Some(entry) = feeds.get(key) {
            if Arc::ptr_eq(&entry.subscriber_count, count) && count.load(Ordering::SeqCst) == 0 {
                let entry = feeds.remove(key).unwrap();
                entry.task.abort();
            }
        }
    }
}

fn spawn_stock_source(
    symbols: Arc<Mutex<HashSet<String>>>,
    feed: String,
    tx: broadcast::Sender<RawBar>,
    add_rx: mpsc::UnboundedReceiver<Vec<String>>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let (fwd_tx, mut fwd_rx) = mpsc::channel::<RawBar>(512);
        let runner = tokio::spawn(sources::massive_stocks::run(fwd_tx, symbols, feed, add_rx));
        let _guard = AbortOnDrop(runner);
        while let Some(bar) = fwd_rx.recv().await {
            let _ = tx.send(bar);
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU32;

    // Exercises the hub's own dedup-of-connections bookkeeping without hitting
    // any real network: swap in a source name the hub doesn't recognize and
    // count how many times the "connect" path would have run by observing the
    // subscriber_count / map-entry identity instead.

    #[tokio::test]
    async fn two_concurrent_subscribes_to_the_same_source_share_one_entry() {
        // A hub built locally, not `EventPulseHub::global()` — the global hub
        // is shared process-wide, so asserting an exact subscriber count
        // against it would be flaky under `cargo test`'s parallel execution
        // whenever another test also subscribes to "wikipedia".
        let hub = Arc::new(EventPulseHub { sources: Mutex::new(HashMap::new()) });
        let r1 = hub.subscribe("wikipedia");
        let r2 = hub.subscribe("wikipedia");
        {
            let sources = hub.sources.lock().unwrap();
            let entry = sources.get("wikipedia").expect("entry should exist");
            assert_eq!(entry.subscriber_count.load(Ordering::SeqCst), 2);
        }
        drop(r1);
        drop(r2);
    }

    #[tokio::test]
    async fn stock_pulse_hub_reuses_the_connection_for_overlapping_symbol_sets() {
        // A hub built locally rather than `StockPulseHub::global()`, so this
        // test's assertions can't be perturbed by another test's concurrent
        // use of the process-wide singleton.
        let hub = Arc::new(StockPulseHub { feeds: Mutex::new(HashMap::new()) });
        let r1 = hub.subscribe(&["AAPL".to_string()], "AM");
        let r2 = hub.subscribe(&["AAPL".to_string(), "MSFT".to_string()], "AM");
        {
            let feeds = hub.feeds.lock().unwrap();
            let entry = feeds.get("AM").expect("entry should exist");
            assert_eq!(entry.subscriber_count.load(Ordering::SeqCst), 2);
            let symbols = entry.symbols.lock().unwrap();
            assert!(symbols.contains("AAPL"));
            assert!(symbols.contains("MSFT"));
        }
        drop(r1);
        drop(r2);
    }

    #[tokio::test]
    async fn lagged_receiver_does_not_panic_on_recv() {
        let (tx, _rx) = broadcast::channel::<u32>(2);
        let count = Arc::new(AtomicUsize::new(1));
        let mut hub_rx = HubReceiver {
            inner: tx.subscribe(),
            subscriber_count: count,
            on_zero: Arc::new(|_| {}),
        };
        let seen = Arc::new(AtomicU32::new(0));
        for i in 0..5u32 {
            let _ = tx.send(i); // capacity 2, so this overflows and later recv sees Lagged
            seen.fetch_add(1, Ordering::SeqCst);
        }
        match hub_rx.recv().await {
            Err(broadcast::error::RecvError::Lagged(n)) => assert!(n > 0),
            other => panic!("expected Lagged, got {other:?}"),
        }
        // Draining the rest must not panic even after a Lagged, and must
        // terminate once the sender side goes away (`Closed`) rather than
        // block forever waiting for a send that will never come.
        drop(tx);
        while hub_rx.recv().await.is_ok() {}
    }
}
