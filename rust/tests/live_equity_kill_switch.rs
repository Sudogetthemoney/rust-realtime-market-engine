//! Kill switch на уровне депозита: equity_drop > limit → trading disabled.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use neuro_surgeon_core::risk_gate::{BlockReason, RiskGate};
use std::sync::Arc;

const MAX_DAILY_DRAWDOWN: f64 = 0.05;

#[tokio::test]
async fn test_equity_kill_switch_blocks_when_drawdown_exceeded() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(client.is_testnet() || client.is_demo());

    let (total_eq, _, _, _) = client.get_balance().await.unwrap();
    let initial_equity = total_eq.max(1000.0);

    let gate = Arc::new(RiskGate::new(
        initial_equity,
        5,
        MAX_DAILY_DRAWDOWN,
        100_000.0,
    ));
    gate.update_current_equity(initial_equity);
    assert!(
        gate.check_before_open(100.0).is_ok(),
        "before drawdown: allow"
    );

    let simulated_equity_below = initial_equity * (1.0 - MAX_DAILY_DRAWDOWN) - 1.0;
    gate.update_current_equity(simulated_equity_below);
    let result = gate.check_before_open(100.0);
    assert_eq!(
        result,
        Err(BlockReason::EquityDrawdown),
        "equity_drop > limit → trading disabled"
    );

    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] equity_kill_switch: OK (drawdown block)");
    }
}
