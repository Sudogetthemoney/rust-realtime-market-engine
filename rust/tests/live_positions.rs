//! Live integration: get_positions через реальный API. Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

#[tokio::test]
async fn test_get_positions() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(client.is_live(), "Mock exchange used in live test");
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );
    let list = tokio::time::timeout(Duration::from_secs(10), client.get_positions())
        .await
        .map_err(|_| "timeout")
        .unwrap()
        .map_err(|e| e.to_string())
        .unwrap();
    for (symbol, side, size, entry_price, _imr, _mgn, _upl, _mark, _liq, _created) in &list {
        assert!(!symbol.is_empty(), "symbol valid");
        assert!(*size >= 0.0, "size >= 0");
        assert!(*entry_price >= 0.0, "entry_price >= 0");
        let _ = side;
    }
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] get_positions count={}", list.len());
    }
}
