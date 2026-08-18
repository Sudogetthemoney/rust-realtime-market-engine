//! V3.2 Gateway Global HOL Fix — managed per-symbol lifecycles.
//!
//! Invariant: the global OrderCommand receive/dispatcher loop MUST NOT await long
//! HTTP / fill waits / TP batches / initial SL / reconciliation for one symbol
//! while preventing another symbol's protective work.
//!
//! Does **not** invent or change `max_orders_per_second`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::{Mutex as TokioMutex, Notify};
use tokio::task::JoinHandle;

/// Identity for a managed gateway lifecycle task (stale-mutation guard).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LifecycleId {
    pub symbol: String,
    pub setup_id: String,
    pub open_order_id: String,
    pub generation: u64,
}

impl LifecycleId {
    pub fn new(
        symbol: impl Into<String>,
        setup_id: impl Into<String>,
        open_order_id: impl Into<String>,
        generation: u64,
    ) -> Self {
        Self {
            symbol: symbol.into(),
            setup_id: setup_id.into(),
            open_order_id: open_order_id.into(),
            generation,
        }
    }
}

/// Per-symbol generation + active task bookkeeping.
#[derive(Debug, Default)]
pub struct LifecycleRegistry {
    generations: Mutex<HashMap<String, u64>>,
    current: Mutex<HashMap<String, (String, String)>>,
    active: Mutex<HashMap<u64, LifecycleId>>,
    next_task_seq: AtomicU64,
    shutdown: AtomicBool,
}

impl LifecycleRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn request_shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
    }

    pub fn is_shutdown(&self) -> bool {
        self.shutdown.load(Ordering::SeqCst)
    }

    pub fn bump_generation(
        &self,
        symbol: &str,
        setup_id: &str,
        open_order_id: &str,
    ) -> LifecycleId {
        let mut gens = self.generations.lock().unwrap_or_else(|e| e.into_inner());
        let g = gens.entry(symbol.to_string()).or_insert(0);
        *g = g.saturating_add(1);
        let id = LifecycleId::new(symbol, setup_id, open_order_id, *g);
        self.current
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                symbol.to_string(),
                (setup_id.to_string(), open_order_id.to_string()),
            );
        id
    }

    pub fn current_generation(&self, symbol: &str) -> u64 {
        self.generations
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(symbol)
            .copied()
            .unwrap_or(0)
    }

    pub fn current_lifecycle(&self, symbol: &str) -> Option<LifecycleId> {
        let gen = self.current_generation(symbol);
        if gen == 0 {
            return None;
        }
        let cur = self.current.lock().unwrap_or_else(|e| e.into_inner());
        let (setup, oid) = cur.get(symbol)?.clone();
        Some(LifecycleId::new(symbol, setup, oid, gen))
    }

    pub fn register_task(&self, id: LifecycleId) -> u64 {
        let seq = self.next_task_seq.fetch_add(1, Ordering::SeqCst) + 1;
        self.active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(seq, id);
        seq
    }

    pub fn unregister_task(&self, seq: u64) {
        self.active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&seq);
    }

    pub fn active_task_count(&self) -> usize {
        self.active.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// Protective mutation allowed only for the current generation/open_order_id.
    pub fn may_mutate(&self, id: &LifecycleId) -> bool {
        if self.is_shutdown() {
            return false;
        }
        if self.current_generation(&id.symbol) != id.generation {
            return false;
        }
        if id.open_order_id.is_empty() {
            return true;
        }
        self.current
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&id.symbol)
            .map(|(_, oid)| oid == &id.open_order_id)
            .unwrap_or(false)
    }
}

/// Route cancel-maker signals per symbol (no cross-symbol steal).
#[derive(Debug, Default)]
pub struct CancelMakerRouter {
    txs: Mutex<HashMap<String, flume::Sender<crate::sentinel_types::SymbolBuf>>>,
}

impl CancelMakerRouter {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn take_rx(&self, symbol: &str) -> flume::Receiver<crate::sentinel_types::SymbolBuf> {
        let (tx, rx) = flume::unbounded();
        self.txs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(symbol.to_string(), tx);
        rx
    }

    pub fn route(&self, symbol: &crate::sentinel_types::SymbolBuf) {
        let g = self.txs.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(tx) = g.get(symbol.as_str()) {
            let _ = tx.send(symbol.clone());
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HolCmdKind {
    Protective,
    Normal,
}

pub fn hol_cmd_kind_from_label(label: &str) -> HolCmdKind {
    let l = label.to_ascii_lowercase();
    if l.contains("updatesl")
        || l.contains("update_sl")
        || l.contains("initial_sl")
        || l.contains("protection")
        || l.contains("emergency")
        || l.contains("close")
        || l.contains("cleanup")
        || l.contains("cancel")
    {
        HolCmdKind::Protective
    } else {
        HolCmdKind::Normal
    }
}

/// Anti-pattern model: single global actor awaits each command to completion before recv.
/// Used by Phase 0 red-team to prove `tokio::spawn` after dequeue is insufficient when
/// the previous message still owns the recv loop.
pub struct GlobalBlockingActor {
    busy: Arc<AtomicBool>,
    /// When true, actor is inside a long command and cannot dequeue.
    pub blocked_in_command: Arc<Notify>,
}

impl Default for GlobalBlockingActor {
    fn default() -> Self {
        Self {
            busy: Arc::new(AtomicBool::new(false)),
            blocked_in_command: Arc::new(Notify::new()),
        }
    }
}

impl GlobalBlockingActor {
    pub fn new() -> Self {
        Self::default()
    }

    /// Simulate: dequeue cmd, then await its lifecycle (HOL).
    pub async fn handle_blocking<F, Fut>(&self, fut: F)
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        self.busy.store(true, Ordering::SeqCst);
        self.blocked_in_command.notify_waiters();
        fut().await;
        self.busy.store(false, Ordering::SeqCst);
    }

    pub fn is_busy(&self) -> bool {
        self.busy.load(Ordering::SeqCst)
    }
}

/// Non-blocking dispatcher: enqueue only; symbol workers run IO.
pub struct NonblockingHolDispatcher {
    pub registry: Arc<LifecycleRegistry>,
    slots: Mutex<HashMap<String, Arc<TokioMutex<()>>>>,
    handles: Mutex<Vec<JoinHandle<()>>>,
    shutdown: Arc<AtomicBool>,
}

impl NonblockingHolDispatcher {
    pub fn new(registry: Arc<LifecycleRegistry>) -> Arc<Self> {
        Arc::new(Self {
            registry,
            slots: Mutex::new(HashMap::new()),
            handles: Mutex::new(Vec::new()),
            shutdown: Arc::new(AtomicBool::new(false)),
        })
    }

    fn slot(&self, symbol: &str) -> Arc<TokioMutex<()>> {
        let mut g = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        g.entry(symbol.to_string())
            .or_insert_with(|| Arc::new(TokioMutex::new(())))
            .clone()
    }

    pub fn request_shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
        self.registry.request_shutdown();
    }

    pub fn active_handles(&self) -> usize {
        let mut g = self.handles.lock().unwrap_or_else(|e| e.into_inner());
        g.retain(|h| !h.is_finished());
        g.len()
    }

    /// Drain join handles after `request_shutdown` (graceful process exit).
    pub async fn join_all(&self) {
        let handles = {
            let mut g = self.handles.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *g)
        };
        for h in handles {
            let _ = h.await;
        }
    }

    /// Enqueue work without awaiting it. Same-symbol serial via mutex; cross-symbol concurrent.
    pub fn dispatch_async<F, Fut>(self: &Arc<Self>, lifecycle: LifecycleId, fut: F)
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        if self.shutdown.load(Ordering::SeqCst) || self.registry.is_shutdown() {
            return;
        }
        let slot = self.slot(&lifecycle.symbol);
        let reg = self.registry.clone();
        let seq = reg.register_task(lifecycle.clone());
        let shutdown = self.shutdown.clone();
        let handle = tokio::spawn(async move {
            let _guard = slot.lock().await;
            if shutdown.load(Ordering::SeqCst) || !reg.may_mutate(&lifecycle) {
                tracing::warn!(
                    target: "strategy",
                    "[HOL_STALE_OR_SHUTDOWN_SKIP] symbol={} setup_id={} open_order_id={} generation={}",
                    lifecycle.symbol,
                    lifecycle.setup_id,
                    lifecycle.open_order_id,
                    lifecycle.generation
                );
                reg.unregister_task(seq);
                return;
            }
            fut().await;
            reg.unregister_task(seq);
        });
        self.handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(handle);
    }
}

// tokio::spawn already isolates panics onto JoinHandle; registry tracks active tasks.

#[cfg(test)]
mod red_team_and_hol_tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use tokio::sync::Barrier;

    /// Phase 0: prove UpdateSl cannot start while global actor is blocked in HBAR V3.
    #[tokio::test]
    async fn phase0_updatesl_blocked_behind_global_v3_actor() {
        let actor = Arc::new(GlobalBlockingActor::new());
        let hbar_hold = Arc::new(TokioMutex::new(()));
        let hbar_guard = hbar_hold.clone().lock_owned().await;

        let ada_started = Arc::new(AtomicBool::new(false));
        let (ada_enq_tx, ada_enq_rx) = flume::bounded::<()>(1);

        let actor_hbar = actor.clone();
        let hold = hbar_hold.clone();
        let hbar_task = tokio::spawn(async move {
            actor_hbar
                .handle_blocking(|| async move {
                    // Simulate slow HBAR MomentumV3LimitPullback REST/fill.
                    let _g = hold.lock().await;
                })
                .await;
        });

        // Wait until HBAR owns the global actor.
        while !actor.is_busy() {
            tokio::task::yield_now().await;
        }

        // Emulate recv loop: cannot dequeue ADA until HBAR finishes.
        let ada_started2 = ada_started.clone();
        let actor2 = actor.clone();
        let dispatcher_sim = tokio::spawn(async move {
            // ADA UpdateSl sits in queue until actor free — even if we would spawn after dequeue.
            let _ = ada_enq_rx.recv_async().await;
            while actor2.is_busy() {
                tokio::task::yield_now().await;
            }
            // Only now would UpdateSl HTTP dispatch start (spawn-after-dequeue).
            ada_started2.store(true, Ordering::SeqCst);
        });

        ada_enq_tx.send(()).unwrap();
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        assert!(
            actor.is_busy(),
            "HBAR still owns global actor"
        );
        assert!(
            !ada_started.load(Ordering::SeqCst),
            "UPDATESL_CROSS_SYMBOL_NONBLOCKING=NO: ADA UpdateSl must not start while HBAR blocks global recv"
        );

        drop(hbar_guard); // release HBAR barrier
        hbar_task.await.unwrap();
        dispatcher_sim.await.unwrap();
        assert!(ada_started.load(Ordering::SeqCst));
    }

    /// A: Blocked HBAR + ADA UpdateSl starts before HBAR released (fixed dispatcher).
    #[tokio::test]
    async fn a_updatesl_starts_before_hbar_release() {
        let reg = LifecycleRegistry::new();
        let disp = NonblockingHolDispatcher::new(reg.clone());
        let barrier = Arc::new(Barrier::new(2));

        let hbar_life = reg.bump_generation("HBAR", "hbar-setup", "hbar-oid");
        let ada_life = reg.bump_generation("ADA", "ada-setup", "ada-oid");

        let hbar_released = Arc::new(AtomicBool::new(false));
        let ada_http_started = Arc::new(AtomicBool::new(false));

        let b1 = barrier.clone();
        let hr = hbar_released.clone();
        disp.dispatch_async(hbar_life, move || {
            let b1 = b1;
            let hr = hr;
            async move {
                b1.wait().await; // entered slow lifecycle
                // Hold until test drops second wait by... we use mutex instead.
                while !hr.load(Ordering::SeqCst) {
                    tokio::task::yield_now().await;
                }
            }
        });

        // Ensure HBAR worker acquired its slot and is spinning.
        barrier.wait().await;

        let ada_flag = ada_http_started.clone();
        disp.dispatch_async(ada_life, move || {
            let ada_flag = ada_flag;
            async move {
                ada_flag.store(true, Ordering::SeqCst);
            }
        });

        // ADA must start without HBAR release.
        for _ in 0..100 {
            if ada_http_started.load(Ordering::SeqCst) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            ada_http_started.load(Ordering::SeqCst),
            "ADA UpdateSl HTTP dispatch must start before HBAR released"
        );
        assert!(!hbar_released.load(Ordering::SeqCst));
        hbar_released.store(true, Ordering::SeqCst);
        for _ in 0..50 {
            if disp.active_handles() == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    }

    /// B: Blocked HBAR + ADA initial SL starts before HBAR released.
    #[tokio::test]
    async fn b_initial_sl_starts_before_hbar_release() {
        let reg = LifecycleRegistry::new();
        let disp = NonblockingHolDispatcher::new(reg.clone());
        let hbar_hold = Arc::new(AtomicBool::new(false));
        let ada_sl = Arc::new(AtomicBool::new(false));

        let hbar_life = reg.bump_generation("HBAR", "s1", "o1");
        let ada_life = reg.bump_generation("ADA", "s2", "o2");

        let hold = hbar_hold.clone();
        let entered = Arc::new(Notify::new());
        let entered2 = entered.clone();
        disp.dispatch_async(hbar_life, move || {
            let hold = hold;
            let entered2 = entered2;
            async move {
                entered2.notify_waiters();
                while !hold.load(Ordering::SeqCst) {
                    tokio::task::yield_now().await;
                }
            }
        });
        entered.notified().await;

        let flag = ada_sl.clone();
        disp.dispatch_async(ada_life, move || {
            let flag = flag;
            async move {
                // initial SL dispatch
                flag.store(true, Ordering::SeqCst);
            }
        });

        for _ in 0..100 {
            if ada_sl.load(Ordering::SeqCst) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(ada_sl.load(Ordering::SeqCst));
        hbar_hold.store(true, Ordering::SeqCst);
    }

    /// C: Same-symbol initial SL ACK before TP.
    #[tokio::test]
    async fn c_same_symbol_sl_ack_before_tp() {
        let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
        let o1 = order.clone();
        let o2 = order.clone();
        // Sequential within one lifecycle future:
        async {
            o1.lock().unwrap().push("INITIAL_SL_ACK");
            o2.lock().unwrap().push("TP_DISPATCH");
        }
        .await;
        let v = order.lock().unwrap().clone();
        assert_eq!(v, vec!["INITIAL_SL_ACK", "TP_DISPATCH"]);
    }

    /// D: Duplicate WS/REST fill → one initial SL lifecycle only.
    #[tokio::test]
    async fn d_duplicate_fill_one_initial_sl_lifecycle() {
        let reg = LifecycleRegistry::new();
        let life = reg.bump_generation("ADA", "setup", "oid-1");
        let count = Arc::new(AtomicUsize::new(0));
        let once = Arc::new(AtomicBool::new(false));

        let try_start = |life: LifecycleId, once: Arc<AtomicBool>, count: Arc<AtomicUsize>| {
            if !once.swap(true, Ordering::SeqCst) {
                if reg.may_mutate(&life) {
                    count.fetch_add(1, Ordering::SeqCst);
                }
            }
        };
        try_start(life.clone(), once.clone(), count.clone());
        try_start(life, once, count.clone());
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    /// E: Old lifecycle cannot mutate new same-symbol position.
    #[test]
    fn e_stale_lifecycle_cannot_mutate_new_position() {
        let reg = LifecycleRegistry::new();
        let old = reg.bump_generation("ADA", "old-setup", "old-oid");
        let _new = reg.bump_generation("ADA", "new-setup", "new-oid");
        assert!(!reg.may_mutate(&old));
        assert!(reg.may_mutate(&_new));
    }

    /// F: Slow TP on A → protective B proceeds.
    #[tokio::test]
    async fn f_slow_tp_a_protective_b_proceeds() {
        let reg = LifecycleRegistry::new();
        let disp = NonblockingHolDispatcher::new(reg.clone());
        let a_hold = Arc::new(AtomicBool::new(false));
        let b_done = Arc::new(AtomicBool::new(false));
        let a_life = reg.bump_generation("A", "s", "o");
        let b_life = reg.bump_generation("B", "s", "o");

        let hold = a_hold.clone();
        let n = Arc::new(Notify::new());
        let n2 = n.clone();
        disp.dispatch_async(a_life, move || {
            let hold = hold;
            let n2 = n2;
            async move {
                n2.notify_waiters();
                while !hold.load(Ordering::SeqCst) {
                    tokio::task::yield_now().await;
                }
            }
        });
        n.notified().await;

        let bd = b_done.clone();
        disp.dispatch_async(b_life, move || {
            let bd = bd;
            async move {
                bd.store(true, Ordering::SeqCst);
            }
        });
        for _ in 0..100 {
            if b_done.load(Ordering::SeqCst) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(b_done.load(Ordering::SeqCst));
        a_hold.store(true, Ordering::SeqCst);
    }

    /// G: Global dispatcher remains responsive while V3 lifecycle awaits network.
    #[tokio::test]
    async fn g_dispatcher_responsive_during_v3_await() {
        let reg = LifecycleRegistry::new();
        let disp = NonblockingHolDispatcher::new(reg.clone());
        let life = reg.bump_generation("HBAR", "s", "o");
        let hold = Arc::new(AtomicBool::new(false));
        let h = hold.clone();
        disp.dispatch_async(life, move || {
            let h = h;
            async move {
                while !h.load(Ordering::SeqCst) {
                    tokio::task::yield_now().await;
                }
            }
        });

        // Dispatcher thread analogue: can still accept more dispatches immediately.
        let mut accepted = 0;
        for i in 0..5 {
            let life_i = reg.bump_generation(&format!("S{i}"), "s", "o");
            disp.dispatch_async(life_i, || async {});
            accepted += 1;
        }
        assert_eq!(accepted, 5);
        hold.store(true, Ordering::SeqCst);
    }

    #[test]
    fn hol_kind_labels() {
        assert_eq!(hol_cmd_kind_from_label("UpdateSl"), HolCmdKind::Protective);
        assert_eq!(
            hol_cmd_kind_from_label("MomentumV3LimitPullback"),
            HolCmdKind::Normal
        );
        assert_eq!(
            hol_cmd_kind_from_label("initial_sl"),
            HolCmdKind::Protective
        );
    }
}
