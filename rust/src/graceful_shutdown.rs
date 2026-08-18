//! Two-phase graceful shutdown: entries drain first, worker join only when flat.
//!
//! Phase 1 (SIGTERM): `begin_entries_drain` — block new entries; keep TP/SL/BE/trail/reconcile.
//! Phase 2: when exchange exposure is flat and no lifecycle mutations, drain/join workers and exit.

use crate::gateway_hol_fix::{LifecycleRegistry, NonblockingHolDispatcher};
use crate::risk_gate::RiskGate;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Arc;
use tokio::sync::Notify;

/// Structured shutdown stages (logged verbatim).
pub mod stage {
    pub const DRAIN_BEGIN: &str = "SHUTDOWN_DRAIN_BEGIN";
    pub const WAITING_EXPOSURE: &str = "SHUTDOWN_WAITING_EXPOSURE";
    pub const EXCHANGE_FLAT: &str = "SHUTDOWN_EXCHANGE_FLAT";
    pub const WORKERS_DRAINING: &str = "SHUTDOWN_WORKERS_DRAINING";
    pub const WORKERS_JOINED: &str = "SHUTDOWN_WORKERS_JOINED";
    pub const COMPLETE: &str = "SHUTDOWN_COMPLETE";
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ShutdownPhase {
    Running = 0,
    DrainBegin = 1,
    WaitingExposure = 2,
    ExchangeFlat = 3,
    WorkersDraining = 4,
    WorkersJoined = 5,
    Complete = 6,
}

impl ShutdownPhase {
    fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::DrainBegin,
            2 => Self::WaitingExposure,
            3 => Self::ExchangeFlat,
            4 => Self::WorkersDraining,
            5 => Self::WorkersJoined,
            6 => Self::Complete,
            _ => Self::Running,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "Running",
            Self::DrainBegin => stage::DRAIN_BEGIN,
            Self::WaitingExposure => stage::WAITING_EXPOSURE,
            Self::ExchangeFlat => stage::EXCHANGE_FLAT,
            Self::WorkersDraining => stage::WORKERS_DRAINING,
            Self::WorkersJoined => stage::WORKERS_JOINED,
            Self::Complete => stage::COMPLETE,
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ExposureSnapshot {
    pub positions: usize,
    pub open_orders: usize,
    pub pending_exposure: f64,
    pub active_lifecycle_mutations: usize,
    pub active_worker_count: usize,
    pub queued_worker_count: usize,
}

impl ExposureSnapshot {
    pub fn is_exchange_flat(&self) -> bool {
        self.positions == 0
            && self.open_orders == 0
            && self.pending_exposure < 1e-9
            && self.active_lifecycle_mutations == 0
    }
}

/// Coordinates SIGTERM → drain → wait flat → join workers → complete.
pub struct GracefulShutdown {
    phase: AtomicU8,
    drain_started: AtomicBool,
    /// Notify waiters when phase advances (tests / main loop).
    pub notify: Notify,
    /// When true, new entry HTTP must not proceed (mirrors risk_gate drain).
    entries_blocked: AtomicBool,
    /// After flat: worker registry must refuse stale lifecycle mutation.
    workers_stopping: AtomicBool,
}

impl GracefulShutdown {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            phase: AtomicU8::new(ShutdownPhase::Running as u8),
            drain_started: AtomicBool::new(false),
            notify: Notify::new(),
            entries_blocked: AtomicBool::new(false),
            workers_stopping: AtomicBool::new(false),
        })
    }

    pub fn phase(&self) -> ShutdownPhase {
        ShutdownPhase::from_u8(self.phase.load(Ordering::SeqCst))
    }

    pub fn is_entries_blocked(&self) -> bool {
        self.entries_blocked.load(Ordering::SeqCst)
    }

    pub fn is_workers_stopping(&self) -> bool {
        self.workers_stopping.load(Ordering::SeqCst)
    }

    pub fn is_complete(&self) -> bool {
        self.phase() == ShutdownPhase::Complete
    }

    fn set_phase(&self, p: ShutdownPhase) {
        self.phase.store(p as u8, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    fn log_stage(stage: &str, snap: &ExposureSnapshot) {
        tracing::warn!(
            target: "strategy",
            "[{}] active_worker_count={} queued_worker_count={} pending_exposure={:.4} positions={} open_orders={} active_lifecycle_mutations={}",
            stage,
            snap.active_worker_count,
            snap.queued_worker_count,
            snap.pending_exposure,
            snap.positions,
            snap.open_orders,
            snap.active_lifecycle_mutations
        );
    }

    /// SIGTERM / SIGINT handler entry — idempotent.
    pub fn on_signal_begin_drain(&self, risk_gate: &RiskGate) {
        if self
            .drain_started
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            // Repeated SIGTERM: keep drain, do not regress phase.
            tracing::warn!(
                target: "strategy",
                "[SHUTDOWN_SIGNAL_IDEMPOTENT] phase={} entries_blocked=true",
                self.phase().as_str()
            );
            risk_gate.begin_entries_drain();
            self.entries_blocked.store(true, Ordering::SeqCst);
            return;
        }
        risk_gate.begin_entries_drain();
        self.entries_blocked.store(true, Ordering::SeqCst);
        let snap = ExposureSnapshot {
            pending_exposure: risk_gate.pending_exposure_usdt(),
            ..ExposureSnapshot::default()
        };
        self.set_phase(ShutdownPhase::DrainBegin);
        Self::log_stage(stage::DRAIN_BEGIN, &snap);
        self.set_phase(ShutdownPhase::WaitingExposure);
        Self::log_stage(stage::WAITING_EXPOSURE, &snap);
    }

    /// Poll exposure; when flat, advance to workers-draining (does not join yet).
    /// Returns true if callers should start worker join.
    pub fn poll_exposure(&self, snap: &ExposureSnapshot) -> bool {
        match self.phase() {
            ShutdownPhase::Running => false,
            ShutdownPhase::DrainBegin | ShutdownPhase::WaitingExposure => {
                if snap.is_exchange_flat() {
                    self.set_phase(ShutdownPhase::ExchangeFlat);
                    Self::log_stage(stage::EXCHANGE_FLAT, snap);
                    self.workers_stopping.store(true, Ordering::SeqCst);
                    self.set_phase(ShutdownPhase::WorkersDraining);
                    Self::log_stage(stage::WORKERS_DRAINING, snap);
                    true
                } else {
                    false
                }
            }
            ShutdownPhase::ExchangeFlat => {
                self.workers_stopping.store(true, Ordering::SeqCst);
                self.set_phase(ShutdownPhase::WorkersDraining);
                Self::log_stage(stage::WORKERS_DRAINING, snap);
                true
            }
            ShutdownPhase::WorkersDraining
            | ShutdownPhase::WorkersJoined
            | ShutdownPhase::Complete => true,
        }
    }

    /// Mark workers joined + complete (after dispatcher join / channel close).
    pub fn mark_workers_joined(&self, snap: &ExposureSnapshot) {
        if matches!(
            self.phase(),
            ShutdownPhase::WorkersJoined | ShutdownPhase::Complete
        ) {
            return;
        }
        self.set_phase(ShutdownPhase::WorkersJoined);
        Self::log_stage(stage::WORKERS_JOINED, snap);
        self.set_phase(ShutdownPhase::Complete);
        Self::log_stage(stage::COMPLETE, snap);
    }

    /// Protective / exit commands remain allowed while draining entries (not yet workers_stopping).
    pub fn protection_allowed(&self) -> bool {
        !self.workers_stopping.load(Ordering::SeqCst)
    }

    /// Entry place / reserve blocked once drain begins.
    pub fn entry_allowed(&self) -> bool {
        !self.entries_blocked.load(Ordering::SeqCst)
    }
}

/// Apply worker-stop to HOL registry + dispatcher; await handle completion.
pub async fn drain_and_join_workers(
    shutdown: &GracefulShutdown,
    registry: &LifecycleRegistry,
    dispatcher: &NonblockingHolDispatcher,
    snap: &ExposureSnapshot,
) {
    registry.request_shutdown();
    dispatcher.request_shutdown();
    dispatcher.join_all().await;
    shutdown.mark_workers_joined(snap);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gateway_hol_fix::LifecycleId;
    use crate::risk_gate::BlockReason;
    use crate::v3_2_concurrency_gates::EntryWorkerSim;
    use std::sync::atomic::AtomicUsize;

    fn flat_snap() -> ExposureSnapshot {
        ExposureSnapshot::default()
    }

    /// A. SIGTERM while already flat → process/task graph terminates.
    #[tokio::test]
    async fn a_sigterm_while_flat_terminates() {
        let gate = Arc::new(RiskGate::new(50_000.0, 10, 0.0, 5_000.0));
        let sd = GracefulShutdown::new();
        let reg = LifecycleRegistry::new();
        let disp = NonblockingHolDispatcher::new(reg.clone());

        sd.on_signal_begin_drain(&gate);
        assert!(!sd.entry_allowed());
        assert!(sd.protection_allowed());
        assert!(gate.is_entries_drain());

        let snap = flat_snap();
        assert!(sd.poll_exposure(&snap));
        drain_and_join_workers(&sd, &reg, &disp, &snap).await;
        assert_eq!(sd.phase(), ShutdownPhase::Complete);
        assert!(reg.is_shutdown());
    }

    /// B. SIGTERM while position open → entry blocked, protection remains alive.
    #[test]
    fn b_sigterm_with_position_blocks_entry_keeps_protection() {
        let gate = Arc::new(RiskGate::new(50_000.0, 10, 0.0, 5_000.0));
        gate.update_positions_count(1);
        let sd = GracefulShutdown::new();
        sd.on_signal_begin_drain(&gate);
        assert!(!sd.entry_allowed());
        assert!(!gate.entry_place_allowed());
        assert!(sd.protection_allowed(), "TP/SL/BE must stay alive during drain");
        assert_eq!(
            gate.try_reserve_exposure(100.0),
            Err(BlockReason::EntriesDrain)
        );
        let snap = ExposureSnapshot {
            positions: 1,
            ..ExposureSnapshot::default()
        };
        assert!(!sd.poll_exposure(&snap));
        assert_eq!(sd.phase(), ShutdownPhase::WaitingExposure);
        assert!(!sd.is_workers_stopping());
    }

    /// C. Position becomes flat → workers join → exit.
    #[tokio::test]
    async fn c_flat_then_workers_join_complete() {
        let gate = Arc::new(RiskGate::new(50_000.0, 10, 0.0, 5_000.0));
        let sd = GracefulShutdown::new();
        let reg = LifecycleRegistry::new();
        let disp = NonblockingHolDispatcher::new(reg.clone());
        sd.on_signal_begin_drain(&gate);

        assert!(!sd.poll_exposure(&ExposureSnapshot {
            positions: 1,
            ..Default::default()
        }));

        let snap = flat_snap();
        assert!(sd.poll_exposure(&snap));
        assert!(sd.is_workers_stopping());
        assert!(!sd.protection_allowed());
        drain_and_join_workers(&sd, &reg, &disp, &snap).await;
        assert_eq!(sd.phase(), ShutdownPhase::Complete);
    }

    /// D. Queued entry at drain boundary → NO HTTP place.
    #[test]
    fn d_queued_entry_at_drain_no_http_place() {
        let gate = Arc::new(RiskGate::new(50_000.0, 10, 0.0, 5_000.0));
        let w = EntryWorkerSim::new(gate.clone(), 100.0).expect("reserve before drain");
        let sd = GracefulShutdown::new();
        sd.on_signal_begin_drain(&gate);
        assert!(!w.try_place_after_drain_check(), "must not HTTP place after drain");
        w.abort_release();
        assert!(gate.pending_exposure_usdt() < 1e-9);
    }

    /// E. UpdateSl / protective already in flight handled safely (not aborted by entry drain).
    #[tokio::test]
    async fn e_protective_inflight_survives_entry_drain() {
        let gate = Arc::new(RiskGate::new(50_000.0, 10, 0.0, 5_000.0));
        let sd = GracefulShutdown::new();
        let reg = LifecycleRegistry::new();
        let disp = NonblockingHolDispatcher::new(reg.clone());
        let life = reg.bump_generation("ADA", "setup", "oid-1");
        let done = Arc::new(AtomicBool::new(false));
        let done2 = done.clone();
        disp.dispatch_async(life, move || {
            let done2 = done2;
            async move {
                // Simulate UpdateSl HTTP in flight.
                tokio::task::yield_now().await;
                done2.store(true, Ordering::SeqCst);
            }
        });
        sd.on_signal_begin_drain(&gate);
        assert!(sd.protection_allowed());
        // Do not request worker shutdown yet (position still "open").
        while !done.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
        assert!(done.load(Ordering::SeqCst));
        assert!(!reg.is_shutdown());
        let _ = disp;
    }

    /// F. No reservation leak on shutdown.
    #[test]
    fn f_no_reservation_leak_on_shutdown() {
        let gate = Arc::new(RiskGate::new(50_000.0, 10, 0.0, 5_000.0));
        let w = EntryWorkerSim::new(gate.clone(), 250.0).unwrap();
        let sd = GracefulShutdown::new();
        sd.on_signal_begin_drain(&gate);
        assert!(!w.try_place_after_drain_check());
        w.abort_release();
        assert!(
            gate.pending_exposure_usdt() < 1e-9,
            "pending must release on drain abort"
        );
        assert_eq!(gate.pending_opens(), 0);
    }

    /// G. Per-symbol worker cannot mutate stale lifecycle after shutdown.
    #[tokio::test]
    async fn g_no_stale_lifecycle_mutate_after_shutdown() {
        let gate = Arc::new(RiskGate::new(50_000.0, 10, 0.0, 5_000.0));
        let sd = GracefulShutdown::new();
        let reg = LifecycleRegistry::new();
        let disp = NonblockingHolDispatcher::new(reg.clone());
        let old = reg.bump_generation("ETH", "s1", "oid-old");
        sd.on_signal_begin_drain(&gate);
        assert!(sd.poll_exposure(&flat_snap()));
        drain_and_join_workers(&sd, &reg, &disp, &flat_snap()).await;
        assert!(!reg.may_mutate(&old));
        let mutations = Arc::new(AtomicUsize::new(0));
        let m2 = mutations.clone();
        // New dispatch must no-op under shutdown.
        disp.dispatch_async(old, move || {
            let m2 = m2;
            async move {
                m2.fetch_add(1, Ordering::SeqCst);
            }
        });
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        assert_eq!(mutations.load(Ordering::SeqCst), 0);
    }

    /// H. Repeated SIGTERM is idempotent.
    #[test]
    fn h_repeated_sigterm_idempotent() {
        let gate = Arc::new(RiskGate::new(50_000.0, 10, 0.0, 5_000.0));
        let sd = GracefulShutdown::new();
        sd.on_signal_begin_drain(&gate);
        let p1 = sd.phase();
        sd.on_signal_begin_drain(&gate);
        sd.on_signal_begin_drain(&gate);
        assert_eq!(sd.phase(), p1);
        assert!(sd.is_entries_blocked());
        assert!(gate.is_entries_drain());
    }

    #[test]
    fn exposure_flat_requires_zero_mutations() {
        let mut s = flat_snap();
        assert!(s.is_exchange_flat());
        s.active_lifecycle_mutations = 1;
        assert!(!s.is_exchange_flat());
        s.active_lifecycle_mutations = 0;
        s.open_orders = 1;
        assert!(!s.is_exchange_flat());
    }

    #[test]
    fn lifecycle_id_unused_warn_silence() {
        let _ = LifecycleId::new("X", "s", "o", 1);
    }
}
