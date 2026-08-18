//! Тесты workflow: RiskGate — max_positions, drawdown, max_exposure, emergency_only. order blocked.

use neuro_surgeon_core::risk_gate::{BlockReason, RiskGate};

#[test]
fn workflow_risk_max_positions() {
    let g = RiskGate::new(100_000.0, 2, 0.01, 50_000.0);
    g.update_positions_count(2);
    assert_eq!(g.check_before_open(1_000.0), Err(BlockReason::MaxPositions));
}

#[test]
fn workflow_risk_drawdown() {
    let g = RiskGate::new(100_000.0, 10, 0.05, 50_000.0);
    g.add_realized_pnl_only(-6_000.0);
    assert!(g.check_before_open(1_000.0).is_err());
}

#[test]
fn workflow_risk_max_exposure() {
    let g = RiskGate::new(100_000.0, 10, 0.0, 10_000.0);
    g.add_exposure(9_000.0);
    assert!(g.check_before_open(2_000.0).is_err());
}

#[test]
fn workflow_risk_emergency_only() {
    let g = RiskGate::new(100_000.0, 10, 0.0, 50_000.0);
    g.set_emergency_only_for_test(true);
    assert_eq!(g.check_before_open(100.0), Err(BlockReason::EmergencyOnly));
}
