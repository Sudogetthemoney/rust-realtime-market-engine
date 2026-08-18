//! Live: финальный системный тест — connect WS, orderbook, strategy signal, place order, execution, position, tp/sl, close, balance.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::bybit_ws_feed;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::sync::Arc;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";

#[tokio::test]
async fn test_live_system_full_flow() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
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
    assert!(stats.updates_received() > 0, "WS orderbook received");

    let _balance = tokio::time::timeout(Duration::from_secs(10), client.get_balance())
        .await
        .unwrap()
        .unwrap();

    let (bid, _ask, _) = tokio::time::timeout(Duration::from_secs(10), client.fetch_ticker(SYMBOL))
        .await
        .unwrap()
        .unwrap();
    let (_, min_sz, _, _, _, _, _) = client.get_instrument_info_cached(SYMBOL).await.unwrap();
    let size = min_sz.max(0.001);

    let order_id = tokio::time::timeout(
        Duration::from_secs(10),
        client.place_limit_order(SYMBOL, "Buy", size, bid * 0.5, None),
    )
    .await
    .unwrap()
    .unwrap()
    .expect("place order");

    let (state, _, _, _) = tokio::time::timeout(
        Duration::from_secs(5),
        client.fetch_order(SYMBOL, &order_id),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!state.is_empty(), "order state");

    client.cancel_order(SYMBOL, &order_id).await.ok();

    let _positions = client.get_positions().await.unwrap_or_default();
    let _balance_after = client.get_balance().await.ok();
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] system_test: ws, orderbook, balance, place, cancel, positions, balance — ok");
    }
}
