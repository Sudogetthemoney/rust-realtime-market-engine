//! Live: size = 0 → reject. Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";

#[tokio::test]
async fn test_invalid_order_reject() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );

    let (bid, _, _) = client.fetch_ticker(SYMBOL).await.unwrap();
    let r = tokio::time::timeout(
        Duration::from_secs(10),
        client.place_limit_order(SYMBOL, "Buy", 0.0, bid * 0.5, None),
    )
    .await;
    let rejected = match r {
        Ok(Ok(None)) => true,
        Ok(Err(_)) => true,
        Ok(Ok(Some(_))) => false,
        Err(_) => false,
    };
    assert!(rejected, "reject received for size=0");
}
