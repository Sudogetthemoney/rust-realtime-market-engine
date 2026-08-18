//! Live: emergency_only = true, try place order. Проверка: order blocked (RiskGate блокирует открытие).

#![cfg(feature = "live_test")]

use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_env;
use neuro_surgeon_core::risk_gate::{BlockReason, RiskGate};
use std::sync::Arc;

#[tokio::test]
async fn test_kill_switch_blocks_new_orders() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let _ = require_env("BYBIT_API_KEY");

    let gate = Arc::new(RiskGate::new(10_000.0, 5, 0.01, 20_000.0));
    assert!(
        gate.check_before_open(100.0).is_ok(),
        "before kill switch: allow"
    );
    gate.set_emergency_only_for_test(true);
    let result = gate.check_before_open(100.0);
    assert_eq!(
        result,
        Err(BlockReason::EmergencyOnly),
        "order blocked when emergency_only=true"
    );
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] kill_switch: order blocked");
    }
}
