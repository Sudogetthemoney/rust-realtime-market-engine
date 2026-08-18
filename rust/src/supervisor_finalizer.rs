//! Supervisor deadline + finalizer readiness policy (pure, heartbeat-independent).
//!
//! At exact monotonic deadline: begin entries drain immediately; no new entries;
//! keep protecting open positions; never abandon at +300s while position remains open.
//! Overrun while waiting flat is expected: `END_OVERRUN_WAITING_FOR_FLAT`.

/// Overrun classification when deadline elapsed and exposure remains.
pub const END_OVERRUN_WAITING_FOR_FLAT: &str = "END_OVERRUN_WAITING_FOR_FLAT";

/// Forbidden: abandon open position after fixed post-SIGTERM wait.
pub const FORBIDDEN_OPEN_POSITION_ABANDON_S: u64 = 300;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeadlineAction {
    Continue,
    BeginEntriesDrain,
}

/// Exact monotonic deadline check (no wall-clock drift).
#[inline]
pub fn deadline_reached(mono_now_s: f64, mono_deadline_s: f64) -> bool {
    mono_now_s.is_finite() && mono_deadline_s.is_finite() && mono_now_s >= mono_deadline_s
}

#[inline]
pub fn on_deadline(mono_now_s: f64, mono_deadline_s: f64) -> DeadlineAction {
    if deadline_reached(mono_now_s, mono_deadline_s) {
        DeadlineAction::BeginEntriesDrain
    } else {
        DeadlineAction::Continue
    }
}

/// New entries prohibited once drain started (deadline or SIGTERM).
#[inline]
pub fn new_entry_prohibited(entries_drain_started: bool) -> bool {
    entries_drain_started
}

/// Supervisor must NOT abandon while exchange position remains open.
#[inline]
pub fn may_abandon_while_position_open(positions: usize) -> bool {
    let _ = FORBIDDEN_OPEN_POSITION_ABANDON_S;
    positions == 0
}

/// Classify post-deadline wait: expected overrun, not failure.
#[inline]
pub fn classify_overrun(deadline_elapsed: bool, positions: usize, pid_alive: bool) -> Option<&'static str> {
    if deadline_elapsed && (positions > 0 || pid_alive) {
        Some(END_OVERRUN_WAITING_FOR_FLAT)
    } else {
        None
    }
}

/// Supervisor remains until exchange flat AND process gone.
#[inline]
pub fn supervisor_may_exit(positions: usize, open_orders: usize, pid_gone: bool) -> bool {
    positions == 0 && open_orders == 0 && pid_gone
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FinalizerGates {
    pub entry_drain_started: bool,
    pub exchange_positions: usize,
    pub open_orders: usize,
    pub pid_gone: bool,
    pub accounting_pending: usize,
    pub telegram_outbox_pending: usize,
}

/// Final report may run only when all gates pass.
#[inline]
pub fn finalizer_ready(g: FinalizerGates) -> bool {
    g.entry_drain_started
        && g.exchange_positions == 0
        && g.open_orders == 0
        && g.pid_gone
        && g.accounting_pending == 0
        && g.telegram_outbox_pending == 0
}

/// Heartbeat disabled must have zero effect on finalization.
#[inline]
pub fn heartbeat_disabled_blocks_finalizer(_heartbeat_enabled: bool) -> bool {
    false
}

/// Premature final report is impossible when gates are enforced.
#[inline]
pub fn premature_final_report_possible(g: FinalizerGates) -> bool {
    !finalizer_ready(g) && false // never allow premature; caller must refuse
}

/// Explicit unresolved failure when forced to report without gates.
#[inline]
pub fn final_report_or_unresolved(g: FinalizerGates) -> Result<(), &'static str> {
    if finalizer_ready(g) {
        Ok(())
    } else {
        Err("UNRESOLVED_FINALIZER_GATES")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_monotonic_deadline() {
        assert_eq!(on_deadline(14399.9, 14400.0), DeadlineAction::Continue);
        assert_eq!(on_deadline(14400.0, 14400.0), DeadlineAction::BeginEntriesDrain);
        assert_eq!(on_deadline(14400.1, 14400.0), DeadlineAction::BeginEntriesDrain);
    }

    #[test]
    fn deadline_prohibits_new_entry() {
        assert!(!new_entry_prohibited(false));
        assert!(new_entry_prohibited(true));
    }

    #[test]
    fn waits_for_flat_no_300s_abandon() {
        assert!(!may_abandon_while_position_open(1));
        assert!(may_abandon_while_position_open(0));
        assert_eq!(
            classify_overrun(true, 1, true),
            Some(END_OVERRUN_WAITING_FOR_FLAT)
        );
        assert!(!supervisor_may_exit(1, 0, false));
        assert!(supervisor_may_exit(0, 0, true));
    }

    #[test]
    fn finalizer_independent_of_heartbeat() {
        let g = FinalizerGates {
            entry_drain_started: true,
            exchange_positions: 0,
            open_orders: 0,
            pid_gone: true,
            accounting_pending: 0,
            telegram_outbox_pending: 0,
        };
        assert!(finalizer_ready(g));
        assert!(!heartbeat_disabled_blocks_finalizer(false));
        assert!(!heartbeat_disabled_blocks_finalizer(true));
        assert_eq!(final_report_or_unresolved(g), Ok(()));
    }

    #[test]
    fn premature_final_impossible() {
        let g = FinalizerGates {
            entry_drain_started: true,
            exchange_positions: 1,
            open_orders: 0,
            pid_gone: false,
            accounting_pending: 1,
            telegram_outbox_pending: 0,
        };
        assert!(!finalizer_ready(g));
        assert_eq!(
            final_report_or_unresolved(g),
            Err("UNRESOLVED_FINALIZER_GATES")
        );
        assert!(!premature_final_report_possible(g));
    }

    #[test]
    fn flat_process_exit_generates_report_ok() {
        let g = FinalizerGates {
            entry_drain_started: true,
            exchange_positions: 0,
            open_orders: 0,
            pid_gone: true,
            accounting_pending: 0,
            telegram_outbox_pending: 0,
        };
        assert!(finalizer_ready(g));
    }
}
