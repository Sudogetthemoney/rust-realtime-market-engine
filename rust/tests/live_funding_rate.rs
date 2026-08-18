//! Runtime safety: GET /v5/market/funding/history — funding_rate != null.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";

#[tokio::test]
async fn test_funding_rate_history() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );

    let (rate, _next_ms) = tokio::time::timeout(
        Duration::from_secs(10),
        client.fetch_funding_rate_and_next(SYMBOL),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(rate.abs() < 0.1, "funding rate in reasonable range");
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] funding_rate: rate={}", rate);
    }
}
