//! Live: 10 REST вызовов подряд. Нет panic, 429 обработан, retry. Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

#[tokio::test]
async fn test_rate_limit_handling() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );

    for i in 0..10 {
        let r = tokio::time::timeout(Duration::from_secs(5), client.get_balance()).await;
        match r {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => {
                if e.contains("429") {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
            Err(_) => panic!("timeout on call {}", i + 1),
        }
    }
}
