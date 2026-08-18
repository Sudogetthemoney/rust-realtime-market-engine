//! Live integration: реальный баланс через REST. Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use std::time::Duration;

#[tokio::test]
async fn test_get_real_balance() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
    neuro_surgeon_core::live_test_guard::load_env();
    let client = bybit_live_client::new_live_client_from_env()
        .expect("BYBIT_API_KEY, BYBIT_API_SECRET, BYBIT_DEMO или BYBIT_TESTNET в .env");
    assert!(client.is_live(), "Mock exchange used in live test");
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet, not mainnet"
    );
    let result = tokio::time::timeout(Duration::from_secs(10), client.get_balance()).await;
    let (total_eq, free, _equity, _usdt) = match result {
        Ok(Ok(b)) => b,
        Ok(Err(e)) => panic!("get_balance error: {}. Демо → BYBIT_DEMO=true; testnet → BYBIT_TESTNET=true. Проверьте ключи в .env", e),
        Err(_) => panic!("Timeout 10s"),
    };
    assert!(total_eq >= 0.0, "balance.total >= 0");
    assert!(free >= 0.0, "balance.wallet >= 0");
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] balance total={} wallet={}", total_eq, free);
    }
}
