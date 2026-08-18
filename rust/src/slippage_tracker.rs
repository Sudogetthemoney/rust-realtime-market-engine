//! Sentinel 3.0 Phase 2: телеметрия проскальзывания (paper trading) — signal_price vs fill_price.

use std::sync::Mutex;
use std::time::{Duration, Instant};

const SUMMARY_WINDOW_MS: u64 = 4 * 3600 * 1000; // 4h
const LOG_SUMMARY_INTERVAL_SEC: u64 = 30 * 60; // 30 min

#[derive(Clone, Debug)]
pub struct SlippageRecord {
    pub symbol: String,
    pub strategy: String,
    pub signal_price: f64,
    pub fill_price: f64,
    pub direction_long: bool,
    pub ts_ms: u64,
}

impl SlippageRecord {
    pub fn slippage_pct(&self) -> f64 {
        if self.direction_long {
            (self.fill_price - self.signal_price) / self.signal_price.max(1e-12) * 100.0
        } else {
            (self.signal_price - self.fill_price) / self.signal_price.max(1e-12) * 100.0
        }
    }
}

pub struct SlippageTracker {
    records: Mutex<Vec<SlippageRecord>>,
    skip_ts_ms: Mutex<Vec<u64>>,
    last_log: Mutex<Instant>,
}

impl SlippageTracker {
    pub fn new() -> Self {
        Self {
            records: Mutex::new(Vec::new()),
            skip_ts_ms: Mutex::new(Vec::new()),
            last_log: Mutex::new(Instant::now()),
        }
    }

    pub fn record(&self, rec: SlippageRecord) {
        if let Ok(mut r) = self.records.lock() {
            r.push(rec);
            while r.len() > 10_000 {
                r.remove(0);
            }
        }
    }

    pub fn record_skip(&self, ts_ms: u64) {
        if let Ok(mut s) = self.skip_ts_ms.lock() {
            s.push(ts_ms);
            while s.len() > 10_000 {
                s.remove(0);
            }
        }
    }

    fn stats_in_window(&self, cutoff_ms: u64) -> (usize, f64, f64, usize) {
        let records = match self.records.lock() {
            Ok(r) => r.clone(),
            Err(_) => return (0, 0.0, 0.0, 0),
        };
        let skips = match self.skip_ts_ms.lock() {
            Ok(s) => s.clone(),
            Err(_) => return (0, 0.0, 0.0, 0),
        };
        let in_window: Vec<SlippageRecord> = records
            .into_iter()
            .filter(|r| r.ts_ms >= cutoff_ms)
            .collect();
        let skip_count = skips.iter().filter(|&&t| t >= cutoff_ms).count();
        let n = in_window.len();
        if n == 0 {
            return (0, 0.0, 0.0, skip_count);
        }
        let avg = in_window
            .iter()
            .map(SlippageRecord::slippage_pct)
            .sum::<f64>()
            / n as f64;
        let max = in_window
            .iter()
            .map(SlippageRecord::slippage_pct)
            .fold(0.0_f64, |a, b| a.max(b));
        (n, avg, max, skip_count)
    }

    pub fn avg_slippage_pct(&self) -> f64 {
        let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
        let cutoff = now_ms.saturating_sub(SUMMARY_WINDOW_MS);
        self.stats_in_window(cutoff).1
    }

    /// Каждые 30 мин логирует [SLIPPAGE_SUMMARY]. Вызывать из главного цикла.
    pub fn try_log_summary(&self) {
        let mut last = match self.last_log.lock() {
            Ok(l) => l,
            Err(_) => return,
        };
        if last.elapsed() < Duration::from_secs(LOG_SUMMARY_INTERVAL_SEC) {
            return;
        }
        *last = Instant::now();
        let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
        let cutoff = now_ms.saturating_sub(SUMMARY_WINDOW_MS);
        let (n, avg, max, skips) = self.stats_in_window(cutoff);
        let total = n + skips;
        tracing::info!(
            "[SLIPPAGE_SUMMARY] n={} avg={:.4}% max={:.4}% ioc_skips={}/{}",
            n,
            avg,
            max,
            skips,
            total
        );
    }

    /// Для Telegram heartbeat: (n, avg%, max%, skips, total_attempts) за последние 4h.
    pub fn summary_4h(&self) -> (usize, f64, f64, usize, usize) {
        let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
        let cutoff = now_ms.saturating_sub(SUMMARY_WINDOW_MS);
        let (n, avg, max, skips) = self.stats_in_window(cutoff);
        (n, avg, max, skips, n + skips)
    }

    /// После отправки 4h-аудита: сброс накопленных данных для следующего окна (5.0 отчётность).
    pub fn reset_after_audit(&self) {
        if let Ok(mut r) = self.records.lock() {
            r.clear();
        }
        if let Ok(mut s) = self.skip_ts_ms.lock() {
            s.clear();
        }
    }
}

impl Default for SlippageTracker {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Тест метрик: record + summary_4h в окне 4h; reset_after_audit обнуляет.
    #[test]
    fn slippage_tracker_record_and_summary_4h() {
        let t = SlippageTracker::new();
        let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
        t.record(SlippageRecord {
            symbol: "BTC/USDT:USDT".into(),
            strategy: "ABSORPTION".into(),
            signal_price: 100_000.0,
            fill_price: 100_010.0,
            direction_long: true,
            ts_ms: now_ms,
        });
        t.record(SlippageRecord {
            symbol: "ETH/USDT:USDT".into(),
            strategy: "IOC".into(),
            signal_price: 3_000.0,
            fill_price: 2_997.0,
            direction_long: false,
            ts_ms: now_ms,
        });
        let (n, avg, max, skips, total) = t.summary_4h();
        assert_eq!(n, 2);
        assert!(avg > 0.0 && avg < 0.1);
        assert!(max > 0.0);
        assert_eq!(skips, 0);
        assert_eq!(total, 2);
    }

    #[test]
    fn slippage_tracker_record_skip_and_total_attempts() {
        let t = SlippageTracker::new();
        let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
        t.record_skip(now_ms);
        t.record_skip(now_ms);
        t.record(SlippageRecord {
            symbol: "BTC/USDT:USDT".into(),
            strategy: "IOC".into(),
            signal_price: 50_000.0,
            fill_price: 50_000.0,
            direction_long: true,
            ts_ms: now_ms,
        });
        let (_n, _avg, _max, skips, total) = t.summary_4h();
        assert_eq!(skips, 2);
        assert_eq!(total, 3);
    }

    #[test]
    fn slippage_tracker_reset_after_audit() {
        let t = SlippageTracker::new();
        let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
        t.record(SlippageRecord {
            symbol: "BTC/USDT:USDT".into(),
            strategy: "IOC".into(),
            signal_price: 1.0,
            fill_price: 1.0,
            direction_long: true,
            ts_ms: now_ms,
        });
        t.reset_after_audit();
        let (n, _, _, skips, total) = t.summary_4h();
        assert_eq!(n, 0);
        assert_eq!(skips, 0);
        assert_eq!(total, 0);
    }
}
