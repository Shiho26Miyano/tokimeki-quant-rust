pub mod bluesky;
pub mod hub;
pub mod massive_stocks;
pub mod stackoverflow;
pub mod wikipedia;

/// A source-agnostic event, normalized before it reaches the aggregator/service layer.
#[derive(Clone, Debug)]
pub struct RawEvent {
    pub source: &'static str, // "bluesky" | "wikipedia" | "stackoverflow"
    pub kind: String,
    pub summary: String,
    pub ts_ms: i64,
    /// Idempotency key for this event, stable across redelivery (e.g. a Wikimedia
    /// `meta.id`, a Bluesky `did:rev` pair, or an Atom entry id). Used by the
    /// aggregation pipeline to drop duplicates the upstream firehose re-sends.
    pub id: String,
}

pub fn now_ms() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
