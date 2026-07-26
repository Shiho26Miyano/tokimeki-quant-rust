use std::collections::{HashMap, VecDeque};

/// One OHLCV bar for a single symbol, normalized before it reaches the
/// aggregator/service layer. Produced by `sources::massive_stocks` from a
/// Massive `AM`/`A` WebSocket aggregate message.
#[derive(Clone, Debug)]
pub struct RawBar {
    pub symbol: String,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    pub ts_ms: i64,
}

/// Per-symbol rolling state: closes/volumes for the SMA and volume-ratio
/// windows, Wilder-smoothed gain/loss averages for RSI, and the first price
/// seen this session (for the session % change used to rank movers).
struct SymbolState {
    closes: VecDeque<f64>,
    volumes: VecDeque<f64>,
    sma_window: usize,
    rsi_window: usize,
    prev_close: Option<f64>,
    avg_gain: f64,
    avg_loss: f64,
    rsi_seed_count: usize, // deltas folded into avg_gain/avg_loss before Wilder smoothing kicks in
    first_price: f64,
    last: RawBar,
}

impl SymbolState {
    fn new(bar: RawBar, sma_window: usize, rsi_window: usize) -> Self {
        let mut closes = VecDeque::with_capacity(sma_window);
        closes.push_back(bar.close);
        let mut volumes = VecDeque::with_capacity(sma_window);
        volumes.push_back(bar.volume);
        SymbolState {
            closes,
            volumes,
            sma_window: sma_window.max(1),
            rsi_window: rsi_window.max(1),
            prev_close: Some(bar.close),
            avg_gain: 0.0,
            avg_loss: 0.0,
            rsi_seed_count: 0,
            first_price: bar.open, // today's open, not just the first tick we happened to observe
            last: bar,
        }
    }

    fn ingest(&mut self, bar: RawBar) {
        if let Some(prev) = self.prev_close {
            let delta = bar.close - prev;
            let gain = delta.max(0.0);
            let loss = (-delta).max(0.0);
            if self.rsi_seed_count < self.rsi_window {
                // Seed phase: accumulate a simple average of the first
                // `rsi_window` deltas, per Wilder's original method.
                self.avg_gain += gain;
                self.avg_loss += loss;
                self.rsi_seed_count += 1;
                if self.rsi_seed_count == self.rsi_window {
                    self.avg_gain /= self.rsi_window as f64;
                    self.avg_loss /= self.rsi_window as f64;
                }
            } else {
                let n = self.rsi_window as f64;
                self.avg_gain = (self.avg_gain * (n - 1.0) + gain) / n;
                self.avg_loss = (self.avg_loss * (n - 1.0) + loss) / n;
            }
        }
        self.prev_close = Some(bar.close);

        self.closes.push_back(bar.close);
        if self.closes.len() > self.sma_window {
            self.closes.pop_front();
        }
        self.volumes.push_back(bar.volume);
        if self.volumes.len() > self.sma_window {
            self.volumes.pop_front();
        }
        self.last = bar;
    }

    fn sma(&self) -> f64 {
        if self.closes.is_empty() {
            return 0.0;
        }
        self.closes.iter().sum::<f64>() / self.closes.len() as f64
    }

    fn avg_volume(&self) -> f64 {
        if self.volumes.is_empty() {
            return 0.0;
        }
        self.volumes.iter().sum::<f64>() / self.volumes.len() as f64
    }

    fn volume_ratio(&self) -> f64 {
        let avg = self.avg_volume();
        if avg <= 0.0 {
            0.0
        } else {
            self.last.volume / avg
        }
    }

    /// 0 until `rsi_window` deltas have been folded in (seed phase not complete).
    fn rsi(&self) -> f64 {
        if self.rsi_seed_count < self.rsi_window {
            return 0.0;
        }
        if self.avg_loss <= 0.0 {
            return 100.0;
        }
        let rs = self.avg_gain / self.avg_loss;
        100.0 - (100.0 / (1.0 + rs))
    }

    fn pct_change_session(&self) -> f64 {
        if self.first_price <= 0.0 {
            return 0.0;
        }
        (self.last.close - self.first_price) / self.first_price * 100.0
    }
}

/// Tracks rolling technical-indicator state across every subscribed symbol.
/// Pure, synchronous, no I/O — the service layer feeds it bars as they arrive
/// off the Massive WebSocket.
pub struct Tracker {
    sma_window: usize,
    rsi_window: usize,
    symbols: HashMap<String, SymbolState>,
    total_bars: u64,
}

pub struct SymbolMetrics {
    pub symbol: String,
    pub last_price: f64,
    pub sma: f64,
    pub rsi: f64,
    pub volume: f64,
    pub volume_ratio: f64,
    pub pct_change_session: f64,
    pub ts_ms: i64,
}

impl Tracker {
    pub fn new(sma_window: usize, rsi_window: usize) -> Self {
        Tracker {
            sma_window: sma_window.max(1),
            rsi_window: rsi_window.max(1),
            symbols: HashMap::new(),
            total_bars: 0,
        }
    }

    pub fn total_bars(&self) -> u64 {
        self.total_bars
    }

    /// Folds a new bar into that symbol's rolling state and returns the
    /// refreshed metrics snapshot.
    pub fn ingest(&mut self, bar: RawBar) -> SymbolMetrics {
        self.total_bars += 1;
        let symbol = bar.symbol.clone();
        let state = self
            .symbols
            .entry(symbol.clone())
            .and_modify(|s| s.ingest(bar.clone()))
            .or_insert_with(|| SymbolState::new(bar.clone(), self.sma_window, self.rsi_window));
        // `or_insert_with` already folds in the first bar; avoid double-counting
        // by only calling `ingest` above for symbols that already existed.
        SymbolMetrics {
            symbol,
            last_price: state.last.close,
            sma: state.sma(),
            rsi: state.rsi(),
            volume: state.last.volume,
            volume_ratio: state.volume_ratio(),
            pct_change_session: state.pct_change_session(),
            ts_ms: state.last.ts_ms,
        }
    }

    /// Top `top_n` symbols by session % change, descending.
    pub fn gainers(&self, top_n: usize) -> Vec<(String, f64)> {
        self.ranked(top_n, false)
    }

    /// Bottom `top_n` symbols by session % change (worst performers first).
    pub fn losers(&self, top_n: usize) -> Vec<(String, f64)> {
        self.ranked(top_n, true)
    }

    fn ranked(&self, top_n: usize, ascending: bool) -> Vec<(String, f64)> {
        let mut v: Vec<(String, f64)> = self
            .symbols
            .iter()
            .map(|(sym, s)| (sym.clone(), s.pct_change_session()))
            .collect();
        if ascending {
            v.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
        } else {
            v.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
        }
        v.truncate(top_n);
        v
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bar(symbol: &str, ts_ms: i64, open: f64, close: f64, volume: f64) -> RawBar {
        RawBar {
            symbol: symbol.to_string(),
            open,
            high: close.max(open),
            low: close.min(open),
            close,
            volume,
            ts_ms,
        }
    }

    #[test]
    fn first_bar_seeds_state_with_zero_rsi_and_flat_sma() {
        let mut t = Tracker::new(5, 3);
        let m = t.ingest(bar("AAPL", 0, 100.0, 100.0, 1000.0));
        assert_eq!(m.sma, 100.0);
        assert_eq!(m.rsi, 0.0);
        assert_eq!(m.pct_change_session, 0.0);
        assert_eq!(t.total_bars(), 1);
    }

    #[test]
    fn sma_averages_the_trailing_window_only() {
        let mut t = Tracker::new(3, 14);
        t.ingest(bar("AAPL", 0, 100.0, 100.0, 100.0));
        t.ingest(bar("AAPL", 1, 100.0, 102.0, 100.0));
        t.ingest(bar("AAPL", 2, 100.0, 104.0, 100.0));
        let m = t.ingest(bar("AAPL", 3, 100.0, 106.0, 100.0));
        // window of 3 most recent closes: 102, 104, 106
        assert!((m.sma - 104.0).abs() < 1e-9);
    }

    #[test]
    fn rsi_is_zero_during_seed_phase_then_populates() {
        let mut t = Tracker::new(20, 2);
        t.ingest(bar("AAPL", 0, 100.0, 100.0, 100.0));
        let m1 = t.ingest(bar("AAPL", 1, 100.0, 101.0, 100.0));
        assert_eq!(m1.rsi, 0.0); // only 1 delta folded in, window is 2
        let m2 = t.ingest(bar("AAPL", 2, 100.0, 102.0, 100.0));
        assert!(m2.rsi > 0.0);
    }

    #[test]
    fn all_gains_yields_rsi_of_100() {
        let mut t = Tracker::new(20, 2);
        t.ingest(bar("AAPL", 0, 100.0, 100.0, 100.0));
        t.ingest(bar("AAPL", 1, 100.0, 101.0, 100.0));
        let m = t.ingest(bar("AAPL", 2, 100.0, 102.0, 100.0));
        assert!((m.rsi - 100.0).abs() < 1e-9);
    }

    #[test]
    fn volume_ratio_reflects_spike_above_rolling_average() {
        let mut t = Tracker::new(4, 14);
        t.ingest(bar("AAPL", 0, 100.0, 100.0, 100.0));
        t.ingest(bar("AAPL", 1, 100.0, 100.0, 100.0));
        t.ingest(bar("AAPL", 2, 100.0, 100.0, 100.0));
        let m = t.ingest(bar("AAPL", 3, 100.0, 100.0, 400.0));
        // avg volume over [100,100,100,400] = 175; ratio = 400/175
        assert!((m.volume_ratio - (400.0 / 175.0)).abs() < 1e-9);
    }

    #[test]
    fn pct_change_session_is_relative_to_the_days_open() {
        let mut t = Tracker::new(5, 14);
        t.ingest(bar("AAPL", 0, 100.0, 100.0, 100.0));
        let m = t.ingest(bar("AAPL", 1, 100.0, 110.0, 100.0));
        assert!((m.pct_change_session - 10.0).abs() < 1e-9);
    }

    #[test]
    fn gainers_and_losers_rank_across_symbols() {
        let mut t = Tracker::new(5, 14);
        t.ingest(bar("AAPL", 0, 100.0, 100.0, 100.0));
        t.ingest(bar("MSFT", 0, 100.0, 100.0, 100.0));
        t.ingest(bar("TSLA", 0, 100.0, 100.0, 100.0));
        t.ingest(bar("AAPL", 1, 100.0, 105.0, 100.0)); // +5%
        t.ingest(bar("MSFT", 1, 100.0, 95.0, 100.0)); // -5%
        t.ingest(bar("TSLA", 1, 100.0, 120.0, 100.0)); // +20%

        let gainers = t.gainers(2);
        assert_eq!(gainers[0].0, "TSLA");
        assert_eq!(gainers[1].0, "AAPL");

        let losers = t.losers(1);
        assert_eq!(losers[0].0, "MSFT");
    }

    #[test]
    fn distinct_symbols_maintain_independent_state() {
        let mut t = Tracker::new(5, 14);
        t.ingest(bar("AAPL", 0, 100.0, 100.0, 100.0));
        t.ingest(bar("AAPL", 1, 100.0, 150.0, 100.0));
        let m = t.ingest(bar("MSFT", 0, 200.0, 200.0, 100.0));
        // MSFT's first bar shouldn't inherit AAPL's session baseline
        assert_eq!(m.pct_change_session, 0.0);
    }
}
