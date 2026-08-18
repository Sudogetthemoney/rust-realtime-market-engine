//! Capital Protection Guard: max_position_notional = 2% equity → risk gate blocks large position.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use neuro_surgeon_core::risk_gate::{BlockReason, RiskGate};
use std::sync::Arc;

const MAX_POSITION_PCT: f64 = 0.02;

#[tokio::test]
async fn test_capital_protection_blocks_large_position() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;

    let (total_eq, _, _, _) = client.get_balance().await.unwrap();
    let equity = total_eq.max(1000.0);

    let gate = Arc::new(RiskGate::new_with_capital_protection(
        equity,
        5,
        0.0,
        100_000.0,
        MAX_POSITION_PCT,
    ));
    gate.update_current_equity(equity);

    let max_one = equity * MAX_POSITION_PCT;
    assert!(gate.check_before_open(max_one * 0.5).is_ok());
    assert_eq!(
        gate.check_before_open(max_one + 1.0),
        Err(BlockReason::MaxPositionNotional),
        "risk gate blocks notional > 2% equity"
    );

    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] capital_protection: OK");
    }
}
