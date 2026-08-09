use crate::engines::stock_pulse::{RawBar, Tracker};
use crate::sources::hub::StockPulseHub;
use crate::stock_pulse::{Mover, StockPulseBatch, StockPulseRequest, SymbolMetrics};
use std::time::{Duration, Instant};
use tokio::sync::broadcast;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

#[derive(Default)]
pub struct StockPulseServiceImpl;

#[tonic::async_trait]
impl crate::stock_pulse::stock_pulse_service_server::StockPulseService for StockPulseServiceImpl {
    type RunStockPulseStream = ReceiverStream<Result<StockPulseBatch, Status>>;

    async fn run_stock_pulse(
        &self,
        request: Request<StockPulseRequest>,
    ) -> Result<Response<Self::RunStockPulseStream>, Status> {
        let req = request.into_inner();
        let (tx, rx) = mpsc::channel(128);

        tokio::spawn(async move {
            run_pulse(&req, &tx).await;
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

/// Aborts this request's forwarding task when dropped, so a disconnected
/// client (or a max_bars cutoff) never leaves it running in the background
/// forever. The Massive WebSocket connection itself lives in
/// `sources::hub::StockPulseHub`, shared across requests for the same feed,
/// and is torn down on the hub's own grace-period timer instead. Mirrors
/// `services::event_pulse::AbortOnDrop`.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn send_error(tx: &mpsc::Sender<Result<StockPulseBatch, Status>>, msg: String) {
    let batch = StockPulseBatch {
        is_final: true,
        error: msg,
        ..Default::default()
    };
    let _ = tx.send(Ok(batch)).await;
}

fn to_movers(ranked: Vec<(String, f64)>) -> Vec<Mover> {
    ranked
        .into_iter()
        .map(|(symbol, pct_change_session)| Mover {
            symbol,
            pct_change_session,
        })
        .collect()
}

async fn run_pulse(req: &StockPulseRequest, tx: &mpsc::Sender<Result<StockPulseBatch, Status>>) {
    if req.symbols.is_empty() {
        send_error(tx, "symbols must not be empty".to_string()).await;
        return;
    }

    let feed = if req.feed.is_empty() {
        "AM".to_string()
    } else {
        req.feed.clone()
    };
    if feed != "AM" && feed != "A" {
        send_error(tx, format!("unknown feed \"{feed}\" \u{2014} expected \"AM\" or \"A\"")).await;
        return;
    }

    let sma_window = if req.sma_window > 0 { req.sma_window as usize } else { 20 };
    let rsi_window = if req.rsi_window > 0 { req.rsi_window as usize } else { 14 };
    let top_n = if req.top_n > 0 { req.top_n as usize } else { 5 };
    let max_bars = if req.max_bars > 0 { req.max_bars as u64 } else { u64::MAX };

    let hub = StockPulseHub::global();
    let mut hub_rx = hub.subscribe(&req.symbols, &feed);

    let (raw_tx, mut raw_rx) = mpsc::channel::<RawBar>(512);
    let handle = tokio::spawn(async move {
        loop {
            match hub_rx.recv().await {
                Ok(bar) => {
                    if raw_tx.send(bar).await.is_err() {
                        break; // this request's tracking loop is gone
                    }
                }
                // A slow consumer fell behind the broadcast channel's ring
                // buffer — just skip ahead rather than erroring the stream out.
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    eprintln!("[stock_pulse] consumer lagged, dropped {n} bars");
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    });
    let _guard = AbortOnDrop(handle);

    let mut tracker = Tracker::new(sma_window, rsi_window);
    let mut pending: Vec<SymbolMetrics> = Vec::new();
    let mut batch_seq: u64 = 0;
    let batch_interval = Duration::from_millis(500);
    let mut ticker = tokio::time::interval(batch_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let _start = Instant::now();

    loop {
        tokio::select! {
            maybe_bar = raw_rx.recv() => {
                let bar = match maybe_bar {
                    Some(b) => b,
                    None => break, // source task ended (it normally retries forever)
                };
                let m = tracker.ingest(bar);
                pending.push(SymbolMetrics {
                    symbol: m.symbol,
                    last_price: m.last_price,
                    sma: m.sma,
                    rsi: m.rsi,
                    volume: m.volume,
                    volume_ratio: m.volume_ratio,
                    pct_change_session: m.pct_change_session,
                    ts_ms: m.ts_ms,
                });
                if tracker.total_bars() >= max_bars {
                    break;
                }
            }
            _ = ticker.tick() => {
                if pending.is_empty() {
                    continue; // nothing new since the last tick, skip the batch
                }
                batch_seq += 1;
                let updates = std::mem::take(&mut pending);
                let batch = StockPulseBatch {
                    batch_seq,
                    updates,
                    gainers: to_movers(tracker.gainers(top_n)),
                    losers: to_movers(tracker.losers(top_n)),
                    total_bars_ingested: tracker.total_bars(),
                    is_final: false,
                    error: String::new(),
                };
                if tx.send(Ok(batch)).await.is_err() {
                    return; // client disconnected — AbortOnDrop cleans up the source task
                }
            }
        }
    }

    let final_batch = StockPulseBatch {
        batch_seq: batch_seq + 1,
        updates: std::mem::take(&mut pending),
        gainers: to_movers(tracker.gainers(top_n)),
        losers: to_movers(tracker.losers(top_n)),
        total_bars_ingested: tracker.total_bars(),
        is_final: true,
        error: String::new(),
    };
    let _ = tx.send(Ok(final_batch)).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stock_pulse::stock_pulse_service_server::StockPulseService;
    use tokio_stream::StreamExt as _;

    // Like `services::event_pulse`'s tests: the spawned `massive_stocks::run`
    // task can't reach a real socket in this sandbox (and has no API key set
    // either), so it just logs and sits in its retry loop. These tests only
    // assert on `run_pulse`'s own validation/framing behavior.

    #[tokio::test]
    async fn empty_symbols_returns_a_terminal_error_batch_immediately() {
        let svc = StockPulseServiceImpl;
        let req = Request::new(StockPulseRequest {
            symbols: vec![],
            feed: "AM".to_string(),
            sma_window: 20,
            rsi_window: 14,
            top_n: 5,
            max_bars: 0,
        });

        let mut stream = svc.run_stock_pulse(req).await.unwrap().into_inner();
        let first = stream.next().await.expect("expected one batch").unwrap();
        assert!(first.is_final);
        assert!(first.error.contains("symbols"));
    }

    #[tokio::test]
    async fn unknown_feed_returns_a_terminal_error_batch_immediately() {
        let svc = StockPulseServiceImpl;
        let req = Request::new(StockPulseRequest {
            symbols: vec!["AAPL".to_string()],
            feed: "T".to_string(), // trades aren't supported by this service
            sma_window: 20,
            rsi_window: 14,
            top_n: 5,
            max_bars: 0,
        });

        let mut stream = svc.run_stock_pulse(req).await.unwrap().into_inner();
        let first = stream.next().await.expect("expected one batch").unwrap();
        assert!(first.is_final);
        assert!(first.error.contains('T'));
    }
}
