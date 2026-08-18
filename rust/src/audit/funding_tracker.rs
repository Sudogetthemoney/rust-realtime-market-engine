use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

/// Трекер funding payments.
/// Суммарный funding в микро-USDT: отрицательное = расход, положительное = доход.
pub struct FundingTracker {
    total_funding_micro: AtomicI64,
    last_sync_ts_ms: AtomicI64,
}

impl FundingTracker {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            total_funding_micro: AtomicI64::new(0),
            last_sync_ts_ms: AtomicI64::new(0),
        })
    }

    /// Добавить funding amount (положительный = получили, отрицательный = заплатили).
    pub fn record(&self, amount_usdt: f64) {
        let micro = (amount_usdt * 1_000_000.0) as i64;
        self.total_funding_micro.fetch_add(micro, Ordering::Relaxed);
    }

    /// Установить суммарный funding (после загрузки снимка).
    pub fn set_total_usdt(&self, total_usdt: f64) {
        let micro = (total_usdt * 1_000_000.0) as i64;
        self.total_funding_micro.store(micro, Ordering::Relaxed);
    }

    pub fn total_usdt(&self) -> f64 {
        self.total_funding_micro.load(Ordering::Relaxed) as f64 / 1_000_000.0
    }

    pub fn set_last_sync(&self, ts_ms: i64) {
        self.last_sync_ts_ms.store(ts_ms, Ordering::Relaxed);
    }

    pub fn last_sync_ts_ms(&self) -> i64 {
        self.last_sync_ts_ms.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn funding_tracker_record() {
        let t = FundingTracker::new();
        t.record(-1.5);
        t.record(0.5);
        assert!((t.total_usdt() + 1.0).abs() < 1e-9);
    }
}
