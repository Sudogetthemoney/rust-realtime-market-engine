//! Per-symbol gateway scheduling (V3.2).
//!
//! Goal: preserve per-symbol command ordering while allowing unrelated symbols
//! to progress independently. Protective commands are preferred over normal work
//! on the same symbol. Slow HTTP on symbol A must not block protective work on B.
//!
//! **Production HOL fix:** see [`crate::gateway_hol_fix`] — global gateway recv
//! dispatches long lifecycles via `NonblockingHolDispatcher` (does not await V3 IO).
//!
//! Rate limiting remains the existing shared TokenBucket — this module does **not**
//! invent a new max_orders_per_second threshold. If production load requires a
//! different global policy, that is a separate ops decision.

use crate::v3_2_execution_risk_integrity::{gateway_cmd_priority_label, GatewayCmdPriority};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScheduledCmdKind {
    Protective,
    Normal,
}

impl From<GatewayCmdPriority> for ScheduledCmdKind {
    fn from(p: GatewayCmdPriority) -> Self {
        match p {
            GatewayCmdPriority::Protective => ScheduledCmdKind::Protective,
            GatewayCmdPriority::Normal => ScheduledCmdKind::Normal,
        }
    }
}

/// Classify OrderCommand-like labels without depending on full enum in unit tests.
pub fn classify_label(label: &str) -> ScheduledCmdKind {
    let l = label.to_ascii_lowercase();
    let protective = l.contains("updatesl")
        || l.contains("update_sl")
        || l.contains("close")
        || l.contains("cleanup")
        || l.contains("cancel")
        || l.contains("protection")
        || l.contains("initial_sl");
    gateway_cmd_priority_label(protective).into()
}

#[derive(Debug)]
struct SymbolQueues<T> {
    protective: VecDeque<T>,
    normal: VecDeque<T>,
    /// Serial lock owner simulation for tests / sync scheduler.
    busy: bool,
}

impl<T> Default for SymbolQueues<T> {
    fn default() -> Self {
        Self {
            protective: VecDeque::new(),
            normal: VecDeque::new(),
            busy: false,
        }
    }
}

/// Sync multi-symbol scheduler used by tests and as the algorithm reference for
/// the async gateway dispatcher.
#[derive(Debug, Default)]
pub struct SymbolCommandScheduler<T> {
    inner: Mutex<HashMap<String, SymbolQueues<T>>>,
}

impl<T> SymbolCommandScheduler<T> {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(HashMap::new()),
        }
    }

    pub fn enqueue(&self, symbol: &str, kind: ScheduledCmdKind, cmd: T) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let q = g.entry(symbol.to_string()).or_default();
        match kind {
            ScheduledCmdKind::Protective => q.protective.push_back(cmd),
            ScheduledCmdKind::Normal => q.normal.push_back(cmd),
        }
    }

    /// Pop next command for a symbol (protective first).
    pub fn pop_next(&self, symbol: &str) -> Option<(ScheduledCmdKind, T)> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let q = g.get_mut(symbol)?;
        if let Some(c) = q.protective.pop_front() {
            return Some((ScheduledCmdKind::Protective, c));
        }
        q.normal
            .pop_front()
            .map(|c| (ScheduledCmdKind::Normal, c))
    }

    pub fn pending(&self, symbol: &str) -> usize {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.get(symbol)
            .map(|q| q.protective.len() + q.normal.len())
            .unwrap_or(0)
    }

    pub fn set_busy(&self, symbol: &str, busy: bool) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.entry(symbol.to_string()).or_default().busy = busy;
    }

    pub fn is_busy(&self, symbol: &str) -> bool {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.get(symbol).map(|q| q.busy).unwrap_or(false)
    }
}

/// Async worker handle registry: one serial task per symbol.
pub struct SymbolWorkerRegistry {
    workers: Mutex<HashMap<String, SymbolWorkerHandle>>,
}

struct SymbolWorkerHandle {
    protective_tx: flume::Sender<Box<dyn FnOnce() + Send>>,
    normal_tx: flume::Sender<Box<dyn FnOnce() + Send>>,
}

impl SymbolWorkerRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            workers: Mutex::new(HashMap::new()),
        })
    }

    /// Ensure a symbol worker exists. Jobs are `FnOnce` closures so the gateway
    /// can capture cloned Arcs without moving the giant match yet.
    pub fn dispatch_job<F>(&self, symbol: &str, protective: bool, job: F)
    where
        F: FnOnce() + Send + 'static,
    {
        let mut g = self.workers.lock().unwrap_or_else(|e| e.into_inner());
        if !g.contains_key(symbol) {
            let (ptx, prx) = flume::unbounded::<Box<dyn FnOnce() + Send>>();
            let (ntx, nrx) = flume::unbounded::<Box<dyn FnOnce() + Send>>();
            let sym = symbol.to_string();
            std::thread::Builder::new()
                .name(format!("gw-sym-{}", sym.replace('/', "_")))
                .spawn(move || symbol_worker_loop(sym, prx, nrx))
                .expect("spawn symbol worker");
            g.insert(
                symbol.to_string(),
                SymbolWorkerHandle {
                    protective_tx: ptx,
                    normal_tx: ntx,
                },
            );
        }
        let h = g.get(symbol).expect("worker just inserted");
        let tx = if protective {
            &h.protective_tx
        } else {
            &h.normal_tx
        };
        let _ = tx.send(Box::new(job));
    }
}

fn symbol_worker_loop(
    _symbol: String,
    protective_rx: flume::Receiver<Box<dyn FnOnce() + Send>>,
    normal_rx: flume::Receiver<Box<dyn FnOnce() + Send>>,
) {
    loop {
        // Prefer protective; block on either.
        match protective_rx.try_recv() {
            Ok(job) => {
                job();
                continue;
            }
            Err(flume::TryRecvError::Disconnected) => {
                if normal_rx.is_disconnected() {
                    break;
                }
            }
            Err(flume::TryRecvError::Empty) => {}
        }
        flume::Selector::new()
            .recv(&protective_rx, |r| {
                if let Ok(job) = r {
                    job();
                }
            })
            .recv(&normal_rx, |r| {
                if let Ok(job) = r {
                    job();
                }
            })
            .wait();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    #[test]
    fn protective_preferred_same_symbol() {
        let s = SymbolCommandScheduler::new();
        s.enqueue("ADA", ScheduledCmdKind::Normal, "entry");
        s.enqueue("ADA", ScheduledCmdKind::Protective, "updatesl");
        let (k, v) = s.pop_next("ADA").unwrap();
        assert_eq!(k, ScheduledCmdKind::Protective);
        assert_eq!(v, "updatesl");
        let (k2, v2) = s.pop_next("ADA").unwrap();
        assert_eq!(k2, ScheduledCmdKind::Normal);
        assert_eq!(v2, "entry");
    }

    #[test]
    fn unrelated_symbol_progresses_while_other_busy() {
        let s = Arc::new(SymbolCommandScheduler::<&'static str>::new());
        s.set_busy("HBAR", true);
        s.enqueue("ADA", ScheduledCmdKind::Protective, "ada_sl");
        // ADA can pop even while HBAR busy.
        assert!(!s.is_busy("ADA"));
        let (_k, v) = s.pop_next("ADA").unwrap();
        assert_eq!(v, "ada_sl");
    }

    #[test]
    fn registry_protective_not_blocked_by_slow_normal_other_symbol() {
        let reg = SymbolWorkerRegistry::new();
        let slow_done = Arc::new(AtomicBool::new(false));
        let fast_seen = Arc::new(AtomicUsize::new(0));

        let slow_done2 = slow_done.clone();
        reg.dispatch_job("HBAR", false, move || {
            std::thread::sleep(Duration::from_millis(100));
            slow_done2.store(true, Ordering::SeqCst);
        });

        let fast_seen2 = fast_seen.clone();
        std::thread::sleep(Duration::from_millis(10));
        reg.dispatch_job("ADA", true, move || {
            fast_seen2.fetch_add(1, Ordering::SeqCst);
        });

        let start = std::time::Instant::now();
        while fast_seen.load(Ordering::SeqCst) == 0 && start.elapsed() < Duration::from_millis(80) {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(fast_seen.load(Ordering::SeqCst), 1);
        assert!(
            !slow_done.load(Ordering::SeqCst),
            "ADA protective completed before slow HBAR finished"
        );
        // wait for slow to finish to avoid leak noise
        while !slow_done.load(Ordering::SeqCst) && start.elapsed() < Duration::from_millis(500) {
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn classify_update_sl_protective() {
        assert_eq!(classify_label("UpdateSl"), ScheduledCmdKind::Protective);
        assert_eq!(
            classify_label("MomentumV3LimitPullback"),
            ScheduledCmdKind::Normal
        );
    }
}
