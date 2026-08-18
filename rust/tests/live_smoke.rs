//! Live smoke: полный цикл — connect ws, orderbook, balance, place order, cancel, positions. Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::bybit_ws_feed;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn test_full_exchange_cycle() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(client.is_live(), "Mock exchange used in live test");
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );

    let stats = Arc::new(bybit_ws_feed::WsFeedStats::new());
    let _ = tokio::time::timeout(
        Duration::from_secs(5),
        bybit_ws_feed::run_public_feed("BTCUSDT", false, &stats.clone(), 3),
    )
    .await;
    assert!(stats.updates_received() > 0, "receive orderbook");

    let _balance = tokio::time::timeout(Duration::from_secs(10), client.get_balance())
        .await
        .unwrap()
        .unwrap();

    let (bid, _ask, _) = client.fetch_ticker("BTC/USDT:USDT").await.unwrap();
    let (_, _, _, _, min_sz, _, _) = client
        .get_instrument_info_cached("BTC/USDT:USDT")
        .await
        .unwrap();
    let price = bid * 0.5;
    let size = min_sz.max(0.001);
    let order_id = tokio::time::timeout(
        Duration::from_secs(10),
        client.place_limit_order("BTC/USDT:USDT", "Buy", size, price, None),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    tokio::time::timeout(
        Duration::from_secs(10),
        client.cancel_order("BTC/USDT:USDT", &order_id),
    )
    .await
    .unwrap()
    .unwrap();

    let _positions = tokio::time::timeout(Duration::from_secs(10), client.get_positions())
        .await
        .unwrap()
        .unwrap();

    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] full exchange cycle OK");
    }
}
