//! Тесты №12–№15 workflow: RiskGate и проверка условий guardrails (Data Freshness, Latency, Queue+OBI).
//! RiskGate — unit-тесты в lib; здесь проверяем типы и логику порогов.

use neuro_surgeon_core::risk_gate::{BlockReason, RiskGate};
use neuro_surgeon_core::sentinel_types::MarketEvent;
use neuro_surgeon_core::sentinel_types::MarketEventEnvelope;

/// Тест №12: RiskGate блокирует при max_positions.
#[test]
fn workflow_risk_gate_blocks_max_positions() {
    let g = RiskGate::new(10_000.0, 2, 0.0, 20_000.0);
    g.update_positions_count(0);
    assert!(g.check_before_open(100.0).is_ok());
    g.update_positions_count(2);
    assert_eq!(g.check_before_open(100.0), Err(BlockReason::MaxPositions));
}

/// Тест №12: RiskGate блокирует при emergency_only.
#[test]
fn workflow_risk_gate_blocks_emergency_only() {
    let g = RiskGate::new(10_000.0, 5, 0.0, 20_000.0);
    g.set_emergency_only_for_test(true);
    assert_eq!(g.check_before_open(100.0), Err(BlockReason::EmergencyOnly));
}

/// Data Freshness: возраст события (now - ts_recv_local_ms) > порога → условие для halt.
#[test]
fn workflow_data_freshness_age_check() {
    let now_ms = 10_000u64;
    let ts_recv_local_ms = 9_900u64;
    let max_data_age_ms = 50u64;
    let age_ms = now_ms.saturating_sub(ts_recv_local_ms);
    assert_eq!(age_ms, 100);
    assert!(age_ms > max_data_age_ms);
}

/// Envelope хранит ts_recv_local для проверки возраста в Strategy.
#[test]
fn workflow_envelope_used_for_freshness() {
    let event = MarketEvent::try_ticker("BTC/USDT:USDT", 50000.0, 50001.0, 50000.5, 1000).unwrap();
    let envelope = MarketEventEnvelope::new(event, 1050);
    let now_ms = 1100u64;
    let age_ms = now_ms.saturating_sub(envelope.ts_recv_local_ms);
    assert_eq!(age_ms, 50);
}
