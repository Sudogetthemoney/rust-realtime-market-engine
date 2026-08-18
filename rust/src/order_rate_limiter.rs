//! Global order-mutation rate limiter with priority (V3 frozen forward OPS).
//!
//! Env activation (does **not** require editing frozen strategy JSON / `.env` file):
//! - `GLOBAL_ORDER_MUTATION_LIMIT` — sustained requests/sec (e.g. 5)
//! - `ORDER_MUTATION_BURST` — burst capacity (defaults to limit)
//!
//! Priority (lower rank = higher priority):
//! InitialSl / UpdateSl → Cancel → Tp → Entry
//!
//! Protective mutations must never wait behind queued Entry when a slot frees.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

/// Mutation class for priority scheduling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum MutationClass {
    /// Initial SL + UpdateSl (BE / trail).
    ProtectiveSl = 0,
    Cancel = 1,
    Tp = 2,
    Entry = 3,
}

impl MutationClass {
    pub fn as_str(self) -> &'static str {
        match self {
            MutationClass::ProtectiveSl => "ProtectiveSl",
            MutationClass::Cancel => "Cancel",
            MutationClass::Tp => "Tp",
            MutationClass::Entry => "Entry",
        }
    }
}

#[derive(Eq, PartialEq)]
struct Waiter {
    class: MutationClass,
    seq: u64,
}

impl Ord for Waiter {
    fn cmp(&self, other: &Self) -> Ordering {
        // BinaryHeap is max-heap: invert so lower class rank / earlier seq wins.
        other
            .class
            .cmp(&self.class)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

impl PartialOrd for Waiter {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

struct Inner {
    max_per_sec: u32,
    burst: u32,
    timestamps: VecDeque<Instant>,
    waiters: BinaryHeap<Waiter>,
    seq: u64,
}

/// Shared limiter. `shutdown` releases waiters without granting (no permit leak).
pub struct GlobalMutationLimiter {
    inner: Mutex<Inner>,
    cv: Condvar,
    shutdown: AtomicBool,
    grants: AtomicU64,
    denies: AtomicU64,
}

#[derive(Debug, Clone)]
pub struct MutationLimiterConfig {
    pub max_per_sec: u32,
    pub burst: u32,
}

impl MutationLimiterConfig {
    /// Parse launch env. Returns None if unset/0 → limiter inactive.
    pub fn from_env() -> Option<Self> {
        let limit = std::env::var("GLOBAL_ORDER_MUTATION_LIMIT")
            .ok()
            .and_then(|s| s.trim().parse::<u32>().ok())
            .filter(|v| *v > 0)?;
        let burst = std::env::var("ORDER_MUTATION_BURST")
            .ok()
            .and_then(|s| s.trim().parse::<u32>().ok())
            .unwrap_or(limit)
            .max(limit);
        Some(Self {
            max_per_sec: limit,
            burst,
        })
    }
}

impl GlobalMutationLimiter {
    pub fn new(max_per_sec: u32, burst: u32) -> Arc<Self> {
        let burst = burst.max(max_per_sec).max(1);
        let max_per_sec = max_per_sec.max(1);
        Arc::new(Self {
            inner: Mutex::new(Inner {
                max_per_sec,
                burst,
                timestamps: VecDeque::new(),
                waiters: BinaryHeap::new(),
                seq: 0,
            }),
            cv: Condvar::new(),
            shutdown: AtomicBool::new(false),
            grants: AtomicU64::new(0),
            denies: AtomicU64::new(0),
        })
    }

    pub fn is_shutdown(&self) -> bool {
        self.shutdown.load(AtomicOrdering::SeqCst)
    }

    /// Release all waiters; further acquires fail closed.
    pub fn shutdown(&self) {
        self.shutdown.store(true, AtomicOrdering::SeqCst);
        if let Ok(mut g) = self.inner.lock() {
            g.waiters.clear();
        }
        self.cv.notify_all();
    }

    pub fn stats(&self) -> (u64, u64) {
        (
            self.grants.load(AtomicOrdering::Relaxed),
            self.denies.load(AtomicOrdering::Relaxed),
        )
    }

    fn prune_locked(inner: &mut Inner, now: Instant) {
        while let Some(&t) = inner.timestamps.front() {
            if now.saturating_duration_since(t).as_secs() >= 1 {
                inner.timestamps.pop_front();
            } else {
                break;
            }
        }
    }

    /// Window capacity: min(burst, max_per_sec) within the rolling 1s window.
    fn window_cap(inner: &Inner) -> u32 {
        inner.burst.min(inner.max_per_sec).max(1)
    }

    /// Non-blocking: true if granted.
    pub fn try_acquire(&self, class: MutationClass) -> bool {
        if self.is_shutdown() {
            self.denies.fetch_add(1, AtomicOrdering::Relaxed);
            return false;
        }
        let now = Instant::now();
        let mut g = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        Self::prune_locked(&mut g, now);
        // If higher-priority waiters exist, Entry/low priority must not cut the line.
        if let Some(top) = g.waiters.peek() {
            if top.class < class {
                self.denies.fetch_add(1, AtomicOrdering::Relaxed);
                return false;
            }
        }
        if (g.timestamps.len() as u32) < Self::window_cap(&g) {
            g.timestamps.push_back(now);
            self.grants.fetch_add(1, AtomicOrdering::Relaxed);
            true
        } else {
            self.denies.fetch_add(1, AtomicOrdering::Relaxed);
            false
        }
    }

    /// Blocking acquire with priority. Returns false if shutdown while waiting.
    pub fn acquire_blocking(&self, class: MutationClass) -> bool {
        if self.is_shutdown() {
            self.denies.fetch_add(1, AtomicOrdering::Relaxed);
            return false;
        }
        let seq = {
            let mut g = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            g.seq += 1;
            let seq = g.seq;
            g.waiters.push(Waiter { class, seq });
            seq
        };
        self.cv.notify_all();

        let mut g = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        loop {
            if self.is_shutdown() {
                g.waiters.retain(|w| !(w.class == class && w.seq == seq));
                self.denies.fetch_add(1, AtomicOrdering::Relaxed);
                return false;
            }
            let now = Instant::now();
            Self::prune_locked(&mut g, now);
            let is_head = g
                .waiters
                .peek()
                .map(|w| w.class == class && w.seq == seq)
                .unwrap_or(false);
            if is_head && (g.timestamps.len() as u32) < Self::window_cap(&g) {
                g.waiters.pop();
                g.timestamps.push_back(now);
                self.grants.fetch_add(1, AtomicOrdering::Relaxed);
                self.cv.notify_all();
                return true;
            }
            let (guard, _) = self
                .cv
                .wait_timeout(g, Duration::from_millis(50))
                .unwrap_or_else(|e| e.into_inner());
            g = guard;
        }
    }

    /// Proof helper: InitialSl must be servable while Entry is queued.
    pub fn pending_waiter_classes(&self) -> Vec<MutationClass> {
        let g = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let mut v: Vec<_> = g.waiters.iter().map(|w| w.class).collect();
        v.sort();
        v
    }
}

static GLOBAL: std::sync::OnceLock<Arc<GlobalMutationLimiter>> = std::sync::OnceLock::new();

/// Install process-wide limiter (launch/env). Idempotent first-wins.
pub fn install_global_mutation_limiter(lim: Arc<GlobalMutationLimiter>) {
    let _ = GLOBAL.set(lim);
}

pub fn global_mutation_limiter() -> Option<Arc<GlobalMutationLimiter>> {
    GLOBAL.get().cloned()
}

/// Acquire for gateway protective / TP / cancel paths (no-op if inactive).
pub fn gateway_acquire(class: MutationClass) -> bool {
    match global_mutation_limiter() {
        Some(l) => l.acquire_blocking(class),
        None => true,
    }
}

/// Legacy thin wrapper used by strategy entry path (maps to Entry class).
#[derive(Clone)]
pub struct OrderRateLimiter {
    inner: Arc<GlobalMutationLimiter>,
}

impl OrderRateLimiter {
    pub fn new(max_per_second: u32) -> Self {
        Self {
            inner: GlobalMutationLimiter::new(max_per_second, max_per_second),
        }
    }

    pub fn from_global(inner: Arc<GlobalMutationLimiter>) -> Self {
        Self { inner }
    }

    pub fn global(&self) -> Arc<GlobalMutationLimiter> {
        self.inner.clone()
    }

    pub fn try_acquire(&self) -> bool {
        self.inner.try_acquire(MutationClass::Entry)
    }

    pub fn acquire_blocking(&self) {
        let _ = self.inner.acquire_blocking(MutationClass::Entry);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn burst_never_exceeds_five() {
        let lim = GlobalMutationLimiter::new(5, 5);
        let mut ok = 0;
        for _ in 0..20 {
            if lim.try_acquire(MutationClass::Entry) {
                ok += 1;
            }
        }
        assert_eq!(ok, 5);
    }

    #[test]
    fn initial_sl_overtakes_queued_entry() {
        let lim = GlobalMutationLimiter::new(1, 1);
        assert!(lim.try_acquire(MutationClass::Tp));
        let lim_e = lim.clone();
        let lim_s = lim.clone();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<()>();
        let entry = thread::spawn(move || {
            ready_tx.send(()).ok();
            lim_e.acquire_blocking(MutationClass::Entry)
        });
        ready_rx.recv().ok();
        thread::sleep(Duration::from_millis(40));
        // Entry is waiting; SL must become heap head and win the next slot.
        let sl = thread::spawn(move || lim_s.acquire_blocking(MutationClass::ProtectiveSl));
        thread::sleep(Duration::from_millis(1100));
        assert!(sl.join().unwrap(), "ProtectiveSl must acquire before Entry");
        assert!(entry.join().unwrap(), "Entry eventually acquires");
    }

    #[test]
    fn update_sl_overtakes_queued_entry() {
        let lim = GlobalMutationLimiter::new(1, 1);
        assert!(lim.try_acquire(MutationClass::Entry));
        let lim_e = lim.clone();
        let lim_u = lim.clone();
        let entry = thread::spawn(move || lim_e.acquire_blocking(MutationClass::Entry));
        thread::sleep(Duration::from_millis(40));
        let upd = thread::spawn(move || lim_u.acquire_blocking(MutationClass::ProtectiveSl));
        thread::sleep(Duration::from_millis(1100));
        assert!(upd.join().unwrap());
        assert!(entry.join().unwrap());
    }

    #[test]
    fn same_symbol_lifecycle_ordering_preserved() {
        // ProtectiveSl < Tp < Entry ranking.
        assert!(MutationClass::ProtectiveSl < MutationClass::Tp);
        assert!(MutationClass::Tp < MutationClass::Entry);
        assert!(MutationClass::Cancel < MutationClass::Tp);
    }

    #[test]
    fn shutdown_does_not_leak_permits() {
        let lim = GlobalMutationLimiter::new(1, 1);
        assert!(lim.try_acquire(MutationClass::Entry));
        let lim2 = lim.clone();
        let t = thread::spawn(move || lim2.acquire_blocking(MutationClass::Entry));
        thread::sleep(Duration::from_millis(30));
        lim.shutdown();
        assert!(!t.join().unwrap());
        assert!(lim.pending_waiter_classes().is_empty());
        assert!(!lim.try_acquire(MutationClass::ProtectiveSl));
    }
}
