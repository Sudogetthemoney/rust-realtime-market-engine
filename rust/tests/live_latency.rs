//! Live: проверка latency get_balance() < 500ms. Fail если > 1s. Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Instant;

#[tokio::test]
async fn test_rest_latency() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );

    let start = Instant::now();
    let _ = client
        .get_balance()
        .await
        .map_err(|e| e.to_string())
        .unwrap();
    let elapsed = start.elapsed();
    let ms = elapsed.as_millis() as u64;
    eprintln!(
        "[LIVE_TEST] get_balance latency: {} ms (pass < 500ms, fail if > 1s)",
        ms
    );
    assert!(ms < 1000, "get_balance latency must be < 1s, got {}ms", ms);
    assert!(
        ms < 500,
        "get_balance latency must be < 500ms, got {}ms",
        ms
    );
}
