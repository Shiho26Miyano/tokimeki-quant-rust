use crate::engines::stock_pulse::RawBar;
use futures_util::{SinkExt, StreamExt};
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc::{Sender, UnboundedReceiver};
use tokio_tungstenite::tungstenite::Message;

const RETRY_DELAY: std::time::Duration = std::time::Duration::from_secs(3);

/// Base WebSocket URL for Massive's stocks feed, overridable via
/// `MASSIVE_WS_URL` for whichever host/path your plan's dashboard shows
/// (this default follows Massive's documented `wss://.../stocks` layout).
fn ws_url() -> String {
    std::env::var("MASSIVE_WS_URL").unwrap_or_else(|_| "wss://socket.massive.com/stocks".to_string())
}

fn subscribe_message(feed: &str, symbols: &[String]) -> String {
    let params: Vec<String> = symbols.iter().map(|s| format!("{feed}.{s}")).collect();
    serde_json::json!({ "action": "subscribe", "params": params.join(",") }).to_string()
}

/// Connects to Massive's stocks WebSocket, authenticates, subscribes to
/// `{feed}.{symbol}` for every symbol currently in `symbols` (`feed` is
/// `"AM"` or `"A"`), and forwards parsed bars onto `tx`. Runs until the task
/// is aborted by the caller, reconnecting (and re-subscribing to the full
/// current symbol set) on any stream error — mirrors
/// `sources::bluesky::run`'s retry shape.
///
/// `symbols` is shared with the hub that owns this connection: the hub adds
/// to it directly when a new request brings new symbols, and pushes the
/// incremental addition through `add_rx` so a live connection can send just
/// the new `subscribe` params instead of tearing down and reconnecting.
pub async fn run(
    tx: Sender<RawBar>,
    symbols: Arc<Mutex<HashSet<String>>>,
    feed: String,
    mut add_rx: UnboundedReceiver<Vec<String>>,
) {
    if symbols.lock().unwrap().is_empty() {
        eprintln!("[massive_stocks] no symbols requested, nothing to stream");
        return;
    }
    let api_key = match std::env::var("MASSIVE_API_KEY") {
        Ok(k) if !k.is_empty() => k,
        _ => {
            eprintln!("[massive_stocks] MASSIVE_API_KEY is not set, cannot authenticate");
            return;
        }
    };

    loop {
        if let Err(e) = connect_and_stream(&tx, &symbols, &feed, &api_key, &mut add_rx).await {
            eprintln!("[massive_stocks] stream error: {e}, retrying in {RETRY_DELAY:?}");
        }
        tokio::time::sleep(RETRY_DELAY).await;
    }
}

async fn connect_and_stream(
    tx: &Sender<RawBar>,
    symbols: &Arc<Mutex<HashSet<String>>>,
    feed: &str,
    api_key: &str,
    add_rx: &mut UnboundedReceiver<Vec<String>>,
) -> Result<(), String> {
    let (ws_stream, _) = tokio_tungstenite::connect_async(ws_url())
        .await
        .map_err(|e| e.to_string())?;
    let (mut write, mut read) = ws_stream.split();

    let auth_msg = serde_json::json!({ "action": "auth", "params": api_key }).to_string();
    write
        .send(Message::Text(auth_msg.into()))
        .await
        .map_err(|e| e.to_string())?;

    // Reconnects re-subscribe to the *current* full symbol set, not just the
    // symbols this task started with — the hub may have merged more in since.
    let snapshot: Vec<String> = symbols.lock().unwrap().iter().cloned().collect();
    write
        .send(Message::Text(subscribe_message(feed, &snapshot).into()))
        .await
        .map_err(|e| e.to_string())?;

    loop {
        tokio::select! {
            msg = read.next() => {
                let msg = match msg {
                    Some(m) => m.map_err(|e| e.to_string())?,
                    None => return Err("stream ended".to_string()),
                };
                if let Message::Text(text) = msg {
                    for bar in parse_message(text.as_str(), feed) {
                        if tx.send(bar).await.is_err() {
                            return Ok(()); // receiver gone, nothing left to do
                        }
                    }
                }
            }
            added = add_rx.recv() => {
                match added {
                    Some(new_symbols) if !new_symbols.is_empty() => {
                        write
                            .send(Message::Text(subscribe_message(feed, &new_symbols).into()))
                            .await
                            .map_err(|e| e.to_string())?;
                    }
                    Some(_) => {}
                    None => {} // hub dropped the sender; keep streaming on the existing symbol set
                }
            }
        }
    }
}

/// Massive delivers each frame as a JSON array of events (status frames and
/// data frames interleaved on the same socket). This extracts only the
/// aggregate-bar events matching `feed` ("AM" or "A"); status/auth
/// acknowledgements and any other event type are silently skipped.
fn parse_message(text: &str, feed: &str) -> Vec<RawBar> {
    let events: Vec<serde_json::Value> = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(_) => return Vec::new(),
    };

    events
        .into_iter()
        .filter_map(|v| {
            if v.get("ev").and_then(|x| x.as_str()) != Some(feed) {
                return None;
            }
            let symbol = v.get("sym")?.as_str()?.to_string();
            let open = v.get("o")?.as_f64()?;
            let high = v.get("h")?.as_f64()?;
            let low = v.get("l")?.as_f64()?;
            let close = v.get("c")?.as_f64()?;
            let volume = v.get("v")?.as_f64()?;
            let ts_ms = v.get("s").and_then(|x| x.as_i64()).unwrap_or_else(super::now_ms);
            Some(RawBar {
                symbol,
                open,
                high,
                low,
                close,
                volume,
                ts_ms,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn am_event(sym: &str, close: f64) -> String {
        format!(
            "[{{\"ev\":\"AM\",\"sym\":\"{sym}\",\"v\":12345,\"o\":100.0,\"h\":101.0,\"l\":99.0,\"c\":{close},\"s\":1700000000000,\"e\":1700000060000}}]"
        )
    }

    #[test]
    fn parses_a_realistic_am_bar() {
        let msg = am_event("AAPL", 100.5);
        let bars = parse_message(&msg, "AM");
        assert_eq!(bars.len(), 1);
        assert_eq!(bars[0].symbol, "AAPL");
        assert_eq!(bars[0].close, 100.5);
        assert_eq!(bars[0].ts_ms, 1700000000000);
    }

    #[test]
    fn bars_for_a_different_feed_type_are_ignored() {
        let msg = am_event("AAPL", 100.5);
        let bars = parse_message(&msg, "A"); // requested per-second, message is per-minute
        assert!(bars.is_empty());
    }

    #[test]
    fn status_frames_are_ignored() {
        let msg = "[{\"ev\":\"status\",\"status\":\"auth_success\",\"message\":\"authenticated\"}]";
        assert!(parse_message(msg, "AM").is_empty());
    }

    #[test]
    fn a_frame_can_carry_multiple_symbols() {
        let msg = format!(
            "[{},{}]",
            am_event("AAPL", 100.0).trim_start_matches('[').trim_end_matches(']'),
            am_event("MSFT", 200.0).trim_start_matches('[').trim_end_matches(']')
        );
        let bars = parse_message(&msg, "AM");
        assert_eq!(bars.len(), 2);
        assert_eq!(bars[0].symbol, "AAPL");
        assert_eq!(bars[1].symbol, "MSFT");
    }

    #[test]
    fn malformed_json_is_ignored_not_panicking() {
        assert!(parse_message("{not valid json", "AM").is_empty());
    }

    #[test]
    fn missing_required_field_drops_the_event_instead_of_panicking() {
        let msg = "[{\"ev\":\"AM\",\"sym\":\"AAPL\"}]"; // no o/h/l/c/v
        assert!(parse_message(msg, "AM").is_empty());
    }
}
