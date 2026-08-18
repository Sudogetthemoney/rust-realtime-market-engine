//! Live: открыть большую экспозицию, risk gate. Проверка: new orders blocked (MaxExposure).

#![cfg(feature = "live_test")]

use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_env;
use neuro_surgeon_core::risk_gate::{BlockReason, RiskGate};
use std::sync::Arc;

#[tokio::test]
async fn test_max_exposure_blocks_new_orders() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let _ = require_env("BYBIT_API_KEY");

    let max_exposure = 5_000.0;
    let gate = Arc::new(RiskGate::new(10_000.0, 5, 0.0, max_exposure));
    gate.add_exposure(4_500.0);
    assert!(
        gate.check_before_open(400.0).is_ok(),
        "400 notional still under limit"
    );
    let result = gate.check_before_open(600.0);
    assert_eq!(
        result,
        Err(BlockReason::MaxExposure),
        "new orders blocked when over max_exposure"
    );
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] max_exposure: blocked");
    }
}
