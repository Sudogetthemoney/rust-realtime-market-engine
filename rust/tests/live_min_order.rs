//! Live: order size = минимальный. Проверка: accepted. Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";

#[tokio::test]
async fn test_min_order_accepted() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );

    let (_, _, _, _, min_sz, _, _) = client.get_instrument_info_cached(SYMBOL).await.unwrap();
    let (bid, _, _) = client.fetch_ticker(SYMBOL).await.unwrap();
    let price = bid * 0.5;
    let id = tokio::time::timeout(
        Duration::from_secs(10),
        client.place_limit_order(SYMBOL, "Buy", min_sz, price, None),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(id.is_some(), "min order accepted");
    if let Some(ord_id) = id {
        let _ = client.cancel_order(SYMBOL, &ord_id).await;
    }
}
