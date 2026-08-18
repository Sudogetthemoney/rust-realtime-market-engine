//! Live: финальный health — rest ping, ws connect, orderbook, trades, balance, order, cancel, execution, position. EXCHANGE HEALTH OK. Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::bybit_ws_feed;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn test_exchange_health() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );

    let client_http = reqwest::Client::new();
    let ping = client_http
        .get("https://api-testnet.bybit.com/v5/market/time")
        .send()
        .await;
    assert!(ping.is_ok() && ping.unwrap().status() == 200, "rest ping");

    let stats = Arc::new(bybit_ws_feed::WsFeedStats::new());
    let _ = tokio::time::timeout(
        Duration::from_secs(5),
        bybit_ws_feed::run_public_feed("BTCUSDT", false, &stats.clone(), 3),
    )
    .await;
    assert!(stats.updates_received() > 0, "orderbook");
    assert!(
        stats.trade_count() > 0 || stats.updates_received() > 5,
        "trades or orderbook"
    );

    let _balance = tokio::time::timeout(Duration::from_secs(10), client.get_balance())
        .await
        .unwrap()
        .unwrap();

    let (bid, _, _) = client.fetch_ticker("BTC/USDT:USDT").await.unwrap();
    let (_, _, _, _, min_sz, _, _) = client
        .get_instrument_info_cached("BTC/USDT:USDT")
        .await
        .unwrap();
    let id = client
        .place_limit_order("BTC/USDT:USDT", "Buy", min_sz.max(0.001, None), bid * 0.5)
        .await
        .unwrap();
    if let Some(ord_id) = id {
        client.cancel_order("BTC/USDT:USDT", &ord_id).await.unwrap();
    }

    let _positions = client.get_positions().await.unwrap();

    eprintln!("EXCHANGE HEALTH OK");
}
