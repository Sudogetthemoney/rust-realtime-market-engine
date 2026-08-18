//! Runtime safety: open position, risk_gate check — exposure учтена.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use neuro_surgeon_core::risk_gate::RiskGate;
use std::sync::Arc;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";

#[tokio::test]
async fn test_risk_gate_exposure_after_position() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );

    let gate = Arc::new(RiskGate::new(10_000.0, 5, 0.0, 100_000.0));
    gate.update_positions_count(0);
    assert!(gate.check_before_open(1_000.0).is_ok(), "before: allow");

    gate.add_exposure(5_000.0);
    gate.increment_positions();
    assert!(
        gate.check_before_open(2_000.0).is_ok(),
        "exposure 5k + 2k under 100k"
    );
    gate.add_exposure(95_000.0);
    assert!(
        gate.check_before_open(1_000.0).is_err(),
        "exposure over limit blocks"
    );
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] risk_gate_position: exposure accounted");
    }
}
