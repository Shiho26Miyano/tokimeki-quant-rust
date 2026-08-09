use crate::engines::event_pulse::{Aggregator, Deduper, IngestedItem};
use crate::engines::sentiment;
use crate::event_pulse::{EventPulseRequest, PulseBatch, PulseEvent, TrendingTopic};
use crate::sources::hub::EventPulseHub;
use crate::sources::RawEvent;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::broadcast;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

const TRENDING_WINDOW_MS: i64 = 30_000;
// Covers a firehose reconnect/redelivery, not the trending window itself —
// duplicates from Wikimedia/Jetstream redelivery land within seconds of the
// original, not minutes later.
const DEDUP_TTL_MS: i64 = 60_000;

#[derive(Default)]
pub struct EventPulseServiceImpl;

#[tonic::async_trait]
impl crate::event_pulse::event_pulse_service_server::EventPulseService for EventPulseServiceImpl {
    type RunEventPulseStream = ReceiverStream<Result<PulseBatch, Status>>;

    async fn run_event_pulse(
        &self,
        request: Request<EventPulseRequest>,
    ) -> Result<Response<Self::RunEventPulseStream>, Status> {
        let req = request.into_inner();
        let (tx, rx) = mpsc::channel(128);

        tokio::spawn(async move {
            run_pulse(&req, &tx).await;
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

/// Aborts every per-request forwarding task when dropped, so a disconnected
/// client (or a max_events cutoff) can never leave one running in the
/// background forever. The upstream Wikipedia/Bluesky/StackOverflow
/// connections themselves live in `sources::hub::EventPulseHub`, shared
/// across requests, and outlive any single forwarding task's abort — the hub
/// tears them down on its own grace-period timer once the last subscriber
/// (tracked via `HubReceiver`'s drop) goes away.
struct AbortOnDrop(Vec<tokio::task::JoinHandle<()>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        for h in &self.0 {
            h.abort();
        }
    }
}

async fn send_error(tx: &mpsc::Sender<Result<PulseBatch, Status>>, msg: String) {
    let evt = PulseBatch {
        is_final: true,
        error: msg,
        ..Default::default()
    };
    let _ = tx.send(Ok(evt)).await;
}

/// Mean `sentiment_score` across a batch's events — a real-time signal
/// computed for free off the per-event scores that were already produced by
/// the classifier's hot-path inline call, no extra pass over the firehose.
fn avg_sentiment_score(events: &[PulseEvent]) -> f64 {
    if events.is_empty() {
        return 0.0;
    }
    events.iter().map(|e| e.sentiment_score as f64).sum::<f64>() / events.len() as f64
}

fn trending_topics(aggregator: &Aggregator, top_n: usize) -> Vec<TrendingTopic> {
    aggregator
        .trending(top_n)
        .into_iter()
        .map(|(topic, count)| TrendingTopic {
            topic,
            count,
            velocity: 0.0,
        })
        .collect()
}

/// Same window as `trending_topics`, ranked by acceleration instead of raw
/// count — see `Aggregator::accelerating` for the recent-half-vs-older-half
/// rate comparison this is built on.
fn accelerating_topics(aggregator: &Aggregator, top_n: usize) -> Vec<TrendingTopic> {
    aggregator
        .accelerating(top_n)
        .into_iter()
        .map(|(topic, count, velocity)| TrendingTopic {
            topic,
            count,
            velocity,
        })
        .collect()
}

async fn run_pulse(req: &EventPulseRequest, tx: &mpsc::Sender<Result<PulseBatch, Status>>) {
    let wanted: Vec<String> = if req.sources.is_empty() {
        vec!["bluesky".to_string(), "wikipedia".to_string()]
    } else {
        req.sources.clone()
    };
    for s in &wanted {
        if s != "bluesky" && s != "wikipedia" && s != "stackoverflow" {
            send_error(
                tx,
                format!(
                    "unknown source \"{s}\" \u{2014} expected \"bluesky\", \"wikipedia\", or \"stackoverflow\""
                ),
            )
            .await;
            return;
        }
    }

    let batch_ms = if req.batch_ms > 0 { req.batch_ms as u64 } else { 250 };
    let top_n = if req.trending_top_n > 0 {
        req.trending_top_n as usize
    } else {
        5
    };
    let max_events = if req.max_events > 0 {
        req.max_events as u64
    } else {
        u64::MAX
    };

    let hub = EventPulseHub::global();
    let (raw_tx, mut raw_rx) = mpsc::channel::<RawEvent>(512);
    let mut handles = Vec::new();
    let lag_dropped = Arc::new(AtomicU64::new(0));

    for source in &wanted {
        let mut hub_rx = hub.subscribe(source);
        let t = raw_tx.clone();
        let lag = lag_dropped.clone();
        handles.push(tokio::spawn(async move {
            loop {
                match hub_rx.recv().await {
                    Ok(evt) => {
                        if t.send(evt).await.is_err() {
                            break; // this request's aggregation loop is gone
                        }
                    }
                    // A slow consumer fell behind the broadcast channel's ring
                    // buffer — surface the drop count instead of erroring the
                    // whole stream out.
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        lag.fetch_add(n, Ordering::Relaxed);
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }));
    }
    let _guard = AbortOnDrop(handles);
    drop(raw_tx);

    let mut aggregator = Aggregator::new(TRENDING_WINDOW_MS);
    let mut deduper = Deduper::new(DEDUP_TTL_MS);
    let mut duplicates_dropped: u64 = 0;
    let mut batch_events: Vec<PulseEvent> = Vec::new();
    let mut batch_seq: u64 = 0;
    let mut ticker = tokio::time::interval(Duration::from_millis(batch_ms));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let start = Instant::now();

    loop {
        tokio::select! {
            maybe_raw = raw_rx.recv() => {
                let raw = match maybe_raw {
                    Some(r) => r,
                    None => break, // both source tasks ended (they normally retry forever)
                };
                if !deduper.check_and_insert(&raw.id, raw.ts_ms) {
                    duplicates_dropped += 1;
                    continue; // redelivered event — already counted, don't count or forward it again
                }
                aggregator.ingest(&IngestedItem { text: raw.summary.clone(), ts_ms: raw.ts_ms });
                let (label, sentiment_score) = sentiment::classify(&raw.summary);
                batch_events.push(PulseEvent {
                    source: raw.source.to_string(),
                    kind: raw.kind,
                    summary: raw.summary,
                    ts_ms: raw.ts_ms,
                    sentiment: label.as_str().to_string(),
                    sentiment_score,
                });
                if aggregator.total_ingested() >= max_events {
                    break;
                }
                // Eager flush so the UI lights up without waiting for the next timer tick.
                if batch_events.len() >= 8 {
                    batch_seq += 1;
                    let trending = trending_topics(&aggregator, top_n);
                    let accelerating = accelerating_topics(&aggregator, top_n);
                    let elapsed_s = start.elapsed().as_secs_f64().max(0.001);
                    let events = std::mem::take(&mut batch_events);
                    let avg_sentiment_score = avg_sentiment_score(&events);
                    let batch = PulseBatch {
                        batch_seq,
                        events,
                        trending,
                        current_rate_per_sec: aggregator.total_ingested() as f64 / elapsed_s,
                        total_ingested: aggregator.total_ingested(),
                        is_final: false,
                        error: String::new(),
                        duplicates_dropped,
                        avg_sentiment_score,
                        accelerating,
                        lag_dropped: lag_dropped.load(Ordering::Relaxed),
                    };
                    if tx.send(Ok(batch)).await.is_err() {
                        return;
                    }
                }
            }
            _ = ticker.tick() => {
                batch_seq += 1;
                let trending = trending_topics(&aggregator, top_n);
                let accelerating = accelerating_topics(&aggregator, top_n);
                let elapsed_s = start.elapsed().as_secs_f64().max(0.001);
                let events = std::mem::take(&mut batch_events);
                let avg_sentiment_score = avg_sentiment_score(&events);
                let batch = PulseBatch {
                    batch_seq,
                    events,
                    trending,
                    current_rate_per_sec: aggregator.total_ingested() as f64 / elapsed_s,
                    total_ingested: aggregator.total_ingested(),
                    is_final: false,
                    error: String::new(),
                    duplicates_dropped,
                    avg_sentiment_score,
                    accelerating,
                    lag_dropped: lag_dropped.load(Ordering::Relaxed),
                };
                if tx.send(Ok(batch)).await.is_err() {
                    return; // client disconnected — AbortOnDrop cleans up the source tasks
                }
            }
        }
    }

    let final_events = std::mem::take(&mut batch_events);
    let final_avg_sentiment_score = avg_sentiment_score(&final_events);
    let final_batch = PulseBatch {
        batch_seq: batch_seq + 1,
        events: final_events,
        trending: vec![],
        current_rate_per_sec: 0.0,
        total_ingested: aggregator.total_ingested(),
        is_final: true,
        error: String::new(),
        duplicates_dropped,
        avg_sentiment_score: final_avg_sentiment_score,
        accelerating: vec![],
        lag_dropped: lag_dropped.load(Ordering::Relaxed),
    };
    let _ = tx.send(Ok(final_batch)).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event_pulse::event_pulse_service_server::EventPulseService;
    use tokio_stream::StreamExt as _;

    // These exercise the tonic handler in-process — no real socket, no external
    // network. `sources::wikipedia::run`/`sources::bluesky::run` are spawned as
    // usual and will just sit in their retry loop since this sandbox can't reach
    // the real endpoints, which is fine: these tests only assert on the framing/
    // batching/error-path behavior of `run_pulse` itself.

    #[tokio::test]
    async fn unknown_source_returns_a_terminal_error_batch_immediately() {
        let svc = EventPulseServiceImpl;
        let req = Request::new(EventPulseRequest {
            sources: vec!["not-a-real-source".to_string()],
            batch_ms: 50,
            trending_top_n: 5,
            max_events: 0,
        });

        let mut stream = svc.run_event_pulse(req).await.unwrap().into_inner();
        let first = stream.next().await.expect("expected one batch").unwrap();
        assert!(first.is_final);
        assert!(first.error.contains("not-a-real-source"));
    }

    #[tokio::test]
    async fn ticker_emits_non_final_batches_even_with_zero_ingested_events() {
        let svc = EventPulseServiceImpl;
        let req = Request::new(EventPulseRequest {
            sources: vec!["wikipedia".to_string()],
            batch_ms: 20,
            trending_top_n: 5,
            max_events: 0,
        });

        let mut stream = svc.run_event_pulse(req).await.unwrap().into_inner();
        let first = stream.next().await.expect("expected a batch").unwrap();
        assert!(!first.is_final);
        assert_eq!(first.total_ingested, 0);
        assert!(first.events.is_empty());
        // Dropping `stream` here simulates a client disconnect; the AbortOnDrop
        // guard inside run_pulse's spawned task must not panic on teardown.
    }
}
