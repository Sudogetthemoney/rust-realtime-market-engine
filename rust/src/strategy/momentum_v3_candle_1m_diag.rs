//! 5m-window diagnostics for V3 local 1m candle closes (no per-candle spam).

use std::sync::Mutex;

use once_cell::sync::OnceCell;
use rustc_hash::FxHashSet;

struct Inner {
    window_start_ms: u64,
    closed_candles_5m: u64,
    symbols: FxHashSet<String>,
    min_bars: usize,
    max_bars: usize,
    have_minmax: bool,
}

impl Default for Inner {
    fn default() -> Self {
        Self {
            window_start_ms: 0,
            closed_candles_5m: 0,
            symbols: FxHashSet::default(),
            min_bars: 0,
            max_bars: 0,
            have_minmax: false,
        }
    }
}

static AGG: OnceCell<Mutex<Inner>> = OnceCell::new();

fn lock() -> &'static Mutex<Inner> {
    AGG.get_or_init(|| Mutex::new(Inner::default()))
}

#[cfg(test)]
pub(crate) fn reset_v3_candle_1m_diag_for_test() {
    let Ok(mut g) = lock().lock() else {
        return;
    };
    *g = Inner::default();
}

/// `now_ms` — wall clock (aligned with other 5m strategy flushes).
pub fn record_v3_local_1m_close(now_ms: u64, symbol: &str, bars_len: usize) {
    let Ok(mut g) = lock().lock() else {
        return;
    };
    if g.window_start_ms == 0 {
        g.window_start_ms = now_ms;
    }
    g.closed_candles_5m = g.closed_candles_5m.saturating_add(1);
    g.symbols.insert(symbol.to_string());
    if !g.have_minmax {
        g.min_bars = bars_len;
        g.max_bars = bars_len;
        g.have_minmax = true;
    } else {
        g.min_bars = g.min_bars.min(bars_len);
        g.max_bars = g.max_bars.max(bars_len);
    }
}

/// If `win_ms` elapsed since window start and at least one close was recorded, return one log line and reset.
pub fn try_flush_v3_candle_1m_summary(now_ms: u64, win_ms: u64) -> Option<String> {
    let Ok(mut g) = lock().lock() else {
        return None;
    };
    if g.window_start_ms == 0 || g.closed_candles_5m == 0 {
        return None;
    }
    if now_ms.saturating_sub(g.window_start_ms) < win_ms {
        return None;
    }
    let closed = g.closed_candles_5m;
    let n_sym = g.symbols.len() as u64;
    let min_b = if g.have_minmax { g.min_bars } else { 0usize };
    let max_b = if g.have_minmax { g.max_bars } else { 0usize };
    *g = Inner::default();
    Some(format!(
        "[MOMENTUM_V3_CANDLE_1M_SUMMARY] closed_candles_5m={} symbols_with_candles_5m={} min_bars_current={} max_bars_current={}",
        closed, n_sym, min_b, max_b
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn candle_1m_summary_flushes_after_window_and_resets() {
        reset_v3_candle_1m_diag_for_test();
        record_v3_local_1m_close(1_000_000, "BTC/USDT:USDT", 30);
        assert!(try_flush_v3_candle_1m_summary(1_000_000 + 299_000, 300_000).is_none());
        let line = try_flush_v3_candle_1m_summary(1_000_000 + 300_000, 300_000).expect("line");
        assert!(line.contains("[MOMENTUM_V3_CANDLE_1M_SUMMARY]"));
        assert!(line.contains("closed_candles_5m=1"));
        assert!(try_flush_v3_candle_1m_summary(2_000_000, 300_000).is_none());
        reset_v3_candle_1m_diag_for_test();
    }
}
