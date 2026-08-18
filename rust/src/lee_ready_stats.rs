//! P2-2: global Lee–Ready divergence counters (Strategy shards → reporting heartbeat).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

#[derive(Default)]
pub struct LeeReadyStats {
    pub divergence: AtomicU64,
    pub total: AtomicU64,
}

impl LeeReadyStats {
    pub fn new_arc() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn record(&self, diverged: bool) {
        self.total.fetch_add(1, Ordering::Relaxed);
        if diverged {
            self.divergence.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Returns (divergence, total) and resets both to zero.
    pub fn take_and_reset(&self) -> (u64, u64) {
        let div = self.divergence.swap(0, Ordering::Relaxed);
        let tot = self.total.swap(0, Ordering::Relaxed);
        (div, tot)
    }
}
