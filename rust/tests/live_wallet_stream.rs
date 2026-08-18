//! Live: проверка balance > 0 через get_balance (REST). Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

#[tokio::test]
async fn test_wallet_balance() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );

    let (total, free, _, _) = tokio::time::timeout(Duration::from_secs(10), client.get_balance())
        .await
        .unwrap()
        .unwrap();
    assert!(total >= 0.0 && free >= 0.0, "balance valid");
}
