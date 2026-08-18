//! V3.2 concurrency gates: atomic risk reservation, drain race, TokenBucket.
//!
//! Does not change numeric risk / OPS thresholds.

use crate::risk_gate::{BlockReason, RiskGate};
use crate::token_bucket::TokenBucket;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// Simulated entry worker: reserve → optional barrier → place gate → confirm/release.
pub struct EntryWorkerSim {
    pub gate: Arc<RiskGate>,
    pub reserved: f64,
    pub placed: AtomicBool,
}

impl EntryWorkerSim {
    pub fn new(gate: Arc<RiskGate>, notional: f64) -> Result<Self, BlockReason> {
        gate.try_reserve_exposure(notional)?;
        Ok(Self {
            gate,
            reserved: notional,
            placed: AtomicBool::new(false),
        })
    }

    /// Attempt place after optional wait; respects drain.
    pub fn try_place_after_drain_check(&self) -> bool {
        if !self.gate.entry_place_allowed() {
            return false;
        }
        self.placed.store(true, Ordering::SeqCst);
        true
    }

    pub fn abort_release(&self) {
        if self.reserved > 0.0 && !self.placed.load(Ordering::SeqCst) {
            self.gate.release_reserved_exposure(self.reserved);
        }
    }

    pub fn confirm_fill(&self, filled: f64) {
        self.gate
            .confirm_reserved_exposure(self.reserved, filled);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::thread;
    use tokio::sync::{Mutex as TokioMutex, Notify};

    /// 0A: two symbols near max_exposure — only one reserve succeeds.
    #[test]
    fn phase0a_two_symbols_atomic_pending_exposure() {
        let gate = Arc::new(RiskGate::new(50_000.0, 10, 0.0, 1_200.0));
        gate.add_exposure(500.0); // already filled
        // Room for exactly one 600 reserve (500+600=1100 ≤ 1200); second 600 would be 1700.
        let a = gate.clone();
        let b = gate.clone();
        let t1 = thread::spawn(move || a.try_reserve_exposure(600.0));
        let t2 = thread::spawn(move || b.try_reserve_exposure(600.0));
        let r1 = t1.join().unwrap();
        let r2 = t2.join().unwrap();
        let ok = matches!(r1, Ok(())) as u8 + matches!(r2, Ok(())) as u8;
        assert_eq!(ok, 1, "aggregate filled+pending must not exceed max");
        assert!(matches!(r1, Err(BlockReason::MaxExposure)) || matches!(r2, Err(BlockReason::MaxExposure)));
        assert!((gate.pending_exposure_usdt() - 600.0).abs() < 1e-6);
        gate.release_reserved_exposure(600.0);
        assert!(gate.pending_exposure_usdt() < 1e-9);
        gate.try_reserve_exposure(600.0).unwrap();
        gate.confirm_reserved_exposure(600.0, 600.0);
        assert!((gate.total_exposure_usdt() - 1_100.0).abs() < 1e-6);
    }

    /// WS+REST duplicate cannot double-release beyond zero pending.
    #[test]
    fn phase0a_duplicate_release_idempotent_floor() {
        let gate = RiskGate::new(10_000.0, 5, 0.0, 5_000.0);
        gate.try_reserve_exposure(200.0).unwrap();
        gate.release_reserved_exposure(200.0);
        gate.release_reserved_exposure(200.0); // duplicate
        assert!(gate.pending_exposure_usdt() < 1e-9);
        assert_eq!(gate.pending_opens(), 0);
    }

    /// 0B: drain before place → no new exposure HTTP.
    #[tokio::test]
    async fn phase0b_no_new_entry_after_drain() {
        let gate = Arc::new(RiskGate::new(10_000.0, 5, 0.0, 5_000.0));
        let hold = Arc::new(TokioMutex::new(()));
        let guard = hold.clone().lock_owned().await;
        let entered = Arc::new(Notify::new());
        let entered2 = entered.clone();

        let g1 = gate.clone();
        let hold2 = hold.clone();
        let placed = Arc::new(AtomicBool::new(false));
        let placed2 = placed.clone();
        let worker = tokio::spawn(async move {
            let w = EntryWorkerSim::new(g1, 400.0).unwrap();
            entered2.notify_waiters();
            let _block = hold2.lock().await; // wait until drain begun + barrier released
            if w.try_place_after_drain_check() {
                placed2.store(true, Ordering::SeqCst);
                w.confirm_fill(400.0);
            } else {
                w.abort_release();
            }
        });

        entered.notified().await;
        assert!((gate.pending_exposure_usdt() - 400.0).abs() < 1e-6);
        gate.begin_entries_drain();
        assert!(!gate.entry_place_allowed());
        drop(guard); // release worker
        worker.await.unwrap();
        assert!(
            !placed.load(Ordering::SeqCst),
            "NO_NEW_ENTRY_AFTER_DRAIN: must not place after drain"
        );
        assert!(gate.pending_exposure_usdt() < 1e-9);
        assert!(!gate.can_create_new_entry_exposure());
    }

    /// Protective path still allowed conceptually during drain (place gate is entry-only).
    #[test]
    fn phase0b_drain_does_not_block_non_entry_checks() {
        let gate = RiskGate::new(10_000.0, 5, 0.0, 5_000.0);
        gate.begin_entries_drain();
        // UpdateSl / protective do not call try_reserve_exposure / entry_place_allowed.
        assert!(!gate.entry_place_allowed());
        assert_eq!(gate.try_reserve_exposure(1.0), Err(BlockReason::EntriesDrain));
    }

    /// 0C: TokenBucket Mutex is concurrency-safe (no over-consume).
    #[test]
    fn phase0c_token_bucket_concurrency_safe() {
        let bucket = Arc::new(TokenBucket::new(10, 0.0)); // no refill
        let ok = Arc::new(AtomicUsize::new(0));
        let mut hs = vec![];
        for _ in 0..40 {
            let b = bucket.clone();
            let okc = ok.clone();
            hs.push(thread::spawn(move || {
                if b.consume(1) {
                    okc.fetch_add(1, Ordering::SeqCst);
                }
            }));
        }
        for h in hs {
            h.join().unwrap();
        }
        assert_eq!(ok.load(Ordering::SeqCst), 10);
    }
}
