use std::collections::{HashMap, HashSet, VecDeque};

/// A single ingested item: free text to tokenize for trending topics, plus the
/// millisecond timestamp it arrived. Source-agnostic — the service layer is
/// responsible for turning a Bluesky post or a Wikipedia edit into one of these.
#[derive(Clone, Debug)]
pub struct IngestedItem {
    pub text: String,
    pub ts_ms: i64,
}

const DEFAULT_STOP_WORDS: &[&str] = &[
    "the", "and", "for", "that", "with", "this", "from", "have", "are", "was", "were", "you",
    "your", "http", "https", "www", "com", "org", "net", "not", "but", "his", "her", "she", "him",
];

/// Rolling-window word-frequency + throughput aggregator. Pure, synchronous, no I/O —
/// the service layer feeds it items as they arrive off the network.
pub struct Aggregator {
    window_ms: i64,
    stop_words: HashSet<&'static str>,
    counts: HashMap<String, u64>,
    history: VecDeque<(i64, Vec<String>)>,
    total_ingested: u64,
}

impl Aggregator {
    pub fn new(window_ms: i64) -> Self {
        Aggregator {
            window_ms,
            stop_words: DEFAULT_STOP_WORDS.iter().copied().collect(),
            counts: HashMap::new(),
            history: VecDeque::new(),
            total_ingested: 0,
        }
    }

    pub fn total_ingested(&self) -> u64 {
        self.total_ingested
    }

    /// Tokenizes `item.text`, folds the tokens into the rolling window, and evicts
    /// anything older than `window_ms` relative to `item.ts_ms`.
    pub fn ingest(&mut self, item: &IngestedItem) {
        self.total_ingested += 1;
        let tokens = tokenize(&item.text, &self.stop_words);
        for t in &tokens {
            *self.counts.entry(t.clone()).or_insert(0) += 1;
        }
        self.history.push_back((item.ts_ms, tokens));
        self.evict_before(item.ts_ms - self.window_ms);
    }

    fn evict_before(&mut self, cutoff_ms: i64) {
        while let Some((ts, _)) = self.history.front() {
            if *ts >= cutoff_ms {
                break;
            }
            let (_, tokens) = self.history.pop_front().unwrap();
            for t in tokens {
                if let Some(c) = self.counts.get_mut(&t) {
                    if *c <= 1 {
                        self.counts.remove(&t);
                    } else {
                        *c -= 1;
                    }
                }
            }
        }
    }

    pub fn trending(&self, top_n: usize) -> Vec<(String, u64)> {
        let mut v: Vec<(String, u64)> = self.counts.iter().map(|(k, c)| (k.clone(), *c)).collect();
        v.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        v.truncate(top_n);
        v
    }

    /// Topics ranked by acceleration rather than raw count: splits the rolling
    /// window in half at its midpoint and compares each topic's rate (count /
    /// half-window seconds) in the recent half against the older half. A topic
    /// that's flat at a high count scores ~0; a topic that just started
    /// appearing scores high even if its total count is still small — that's
    /// the point, it surfaces topics as they start heating up rather than
    /// only after they've accumulated enough volume to top the raw-count list.
    pub fn accelerating(&self, top_n: usize) -> Vec<(String, u64, f64)> {
        let latest_ts = match self.history.back() {
            Some((ts, _)) => *ts,
            None => return Vec::new(),
        };
        let half_ms = (self.window_ms / 2).max(1);
        let mid_cutoff = latest_ts - half_ms;
        let half_secs = (half_ms as f64 / 1000.0).max(0.001);

        let mut recent: HashMap<&str, u64> = HashMap::new();
        let mut older: HashMap<&str, u64> = HashMap::new();
        for (ts, tokens) in &self.history {
            let bucket = if *ts >= mid_cutoff { &mut recent } else { &mut older };
            for t in tokens {
                *bucket.entry(t.as_str()).or_insert(0) += 1;
            }
        }

        let mut scored: Vec<(String, u64, f64)> = self
            .counts
            .iter()
            .map(|(topic, &total)| {
                let r = *recent.get(topic.as_str()).unwrap_or(&0);
                let o = *older.get(topic.as_str()).unwrap_or(&0);
                let velocity = (r as f64 / half_secs) - (o as f64 / half_secs);
                (topic.clone(), total, velocity)
            })
            .collect();
        scored.sort_by(|a, b| {
            b.2.partial_cmp(&a.2)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| b.1.cmp(&a.1))
                .then_with(|| a.0.cmp(&b.0))
        });
        scored.truncate(top_n);
        scored
    }

    /// Items currently inside the rolling window, expressed as an approximate rate.
    pub fn rate_per_sec(&self) -> f64 {
        if self.window_ms <= 0 {
            return 0.0;
        }
        self.history.len() as f64 / (self.window_ms as f64 / 1000.0)
    }
}

/// Time-bounded idempotency filter: drops events whose `id` was already seen
/// within the last `ttl_ms`. Mirrors the classic "SETNX + TTL" dedup pattern
/// used against an external store (e.g. Redis), collapsed to a single
/// process-local HashSet since Event Pulse has exactly one consumer of the
/// firehose and no concurrent writers to race against.
///
/// The TTL only needs to cover the upstream's redelivery window, not the
/// whole trending window — Wikimedia's EventStreams docs note duplicates are
/// possible on reconnect, and a firehose resuming after a network blip is the
/// realistic worst case, not an indefinite replay.
pub struct Deduper {
    ttl_ms: i64,
    seen: HashSet<String>,
    order: VecDeque<(i64, String)>,
}

impl Deduper {
    pub fn new(ttl_ms: i64) -> Self {
        Deduper {
            ttl_ms,
            seen: HashSet::new(),
            order: VecDeque::new(),
        }
    }

    /// Returns `true` if `id` is new (and records it), `false` if it's a
    /// duplicate seen within the TTL window as of `ts_ms`.
    pub fn check_and_insert(&mut self, id: &str, ts_ms: i64) -> bool {
        self.evict_before(ts_ms - self.ttl_ms);
        if self.seen.contains(id) {
            return false;
        }
        self.seen.insert(id.to_string());
        self.order.push_back((ts_ms, id.to_string()));
        true
    }

    fn evict_before(&mut self, cutoff_ms: i64) {
        while let Some((ts, _)) = self.order.front() {
            if *ts >= cutoff_ms {
                break;
            }
            let (_, id) = self.order.pop_front().unwrap();
            self.seen.remove(&id);
        }
    }
}

fn tokenize(text: &str, stop_words: &HashSet<&'static str>) -> Vec<String> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|w| w.len() >= 3)
        .map(|w| w.to_lowercase())
        .filter(|w| !stop_words.contains(w.as_str()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trending_counts_most_frequent_token() {
        let mut agg = Aggregator::new(60_000);
        agg.ingest(&IngestedItem {
            text: "Rust rocks, Rust is fast".into(),
            ts_ms: 0,
        });
        agg.ingest(&IngestedItem {
            text: "rust everywhere".into(),
            ts_ms: 10,
        });
        let top = agg.trending(3);
        assert_eq!(top[0].0, "rust");
        assert_eq!(top[0].1, 3);
    }

    #[test]
    fn eviction_drops_stale_tokens_outside_window() {
        let mut agg = Aggregator::new(1_000);
        agg.ingest(&IngestedItem {
            text: "ancient river kingdom".into(),
            ts_ms: 0,
        });
        agg.ingest(&IngestedItem {
            text: "digital protocol".into(),
            ts_ms: 5_000,
        });
        let top = agg.trending(10);
        assert!(top.iter().all(|(w, _)| w != "ancient"));
        assert!(top.iter().all(|(w, _)| w != "river"));
        assert!(top.iter().all(|(w, _)| w != "kingdom"));
    }

    #[test]
    fn total_ingested_tracks_every_item() {
        let mut agg = Aggregator::new(60_000);
        for i in 0..5 {
            agg.ingest(&IngestedItem {
                text: "x".into(),
                ts_ms: i,
            });
        }
        assert_eq!(agg.total_ingested(), 5);
    }

    #[test]
    fn accelerating_ranks_a_newly_emerging_topic_above_a_flat_high_count_topic() {
        let mut agg = Aggregator::new(10_000);
        // "steady" appears throughout the window at a constant rate.
        for ts in [0, 2_000, 4_000, 6_000, 8_000, 9_000] {
            agg.ingest(&IngestedItem {
                text: "steady".into(),
                ts_ms: ts,
            });
        }
        // "burst" only shows up in the recent half of the window.
        for ts in [6_500, 7_000, 7_500, 8_500, 9_500] {
            agg.ingest(&IngestedItem {
                text: "burst".into(),
                ts_ms: ts,
            });
        }
        let top = agg.accelerating(5);
        let burst_rank = top.iter().position(|(w, _, _)| w == "burst").unwrap();
        let steady_rank = top.iter().position(|(w, _, _)| w == "steady").unwrap();
        assert!(burst_rank < steady_rank);
        let (_, _, burst_velocity) = top[burst_rank];
        assert!(burst_velocity > 0.0);
    }

    #[test]
    fn accelerating_on_empty_history_returns_no_topics() {
        let agg = Aggregator::new(10_000);
        assert!(agg.accelerating(5).is_empty());
    }

    #[test]
    fn stop_words_and_short_tokens_are_excluded() {
        let mut agg = Aggregator::new(60_000);
        agg.ingest(&IngestedItem {
            text: "the cat and a dog with fastcars".into(),
            ts_ms: 0,
        });
        let top = agg.trending(10);
        assert!(top.iter().all(|(w, _)| w != "the"));
        assert!(top.iter().all(|(w, _)| w != "and"));
        assert!(top.iter().all(|(w, _)| w != "a"));
        assert!(top.iter().any(|(w, _)| w == "fastcars"));
    }

    #[test]
    fn first_sighting_of_an_id_is_accepted() {
        let mut dedup = Deduper::new(1_000);
        assert!(dedup.check_and_insert("abc-123", 0));
    }

    #[test]
    fn repeat_id_within_ttl_is_rejected() {
        let mut dedup = Deduper::new(1_000);
        assert!(dedup.check_and_insert("abc-123", 0));
        assert!(!dedup.check_and_insert("abc-123", 500));
    }

    #[test]
    fn repeat_id_after_ttl_expires_is_accepted_again() {
        let mut dedup = Deduper::new(1_000);
        assert!(dedup.check_and_insert("abc-123", 0));
        // 1_500ms later is past the 1_000ms TTL relative to the new arrival.
        assert!(dedup.check_and_insert("abc-123", 1_500));
    }

    #[test]
    fn distinct_ids_do_not_collide() {
        let mut dedup = Deduper::new(1_000);
        assert!(dedup.check_and_insert("a", 0));
        assert!(dedup.check_and_insert("b", 0));
    }
}
