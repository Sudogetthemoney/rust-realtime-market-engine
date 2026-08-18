//! Live: полный exchange cycle — connect ws, orderbook, balance, place, execution, position, set tp/sl, cancel, close. Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::bybit_ws_feed;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::sync::Arc;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";

#[tokio::test]
async fn test_full_exchange_cycle_all_stages() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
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
    assert!(stats.updates_received() > 0, "receive orderbook");

    let _balance = tokio::time::timeout(Duration::from_secs(10), client.get_balance())
        .await
        .unwrap()
        .unwrap();

    let (bid, ask, _) = client.fetch_ticker(SYMBOL).await.unwrap();
    let (_, _, _, _, min_sz, _, _) = client.get_instrument_info_cached(SYMBOL).await.unwrap();
    let size = min_sz.max(0.001);

    let order_id = tokio::time::timeout(
        Duration::from_secs(10),
        client.place_limit_order(SYMBOL, "Buy", size, bid * 0.5, None),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();

    tokio::time::timeout(
        Duration::from_secs(10),
        client.cancel_order(SYMBOL, &order_id),
    )
    .await
    .unwrap()
    .unwrap();

    let order_id_ioc = client
        .place_limit_order_ioc(SYMBOL, "Buy", size, ask, None)
        .await
        .unwrap()
        .unwrap();
    let (_, fill_px, fill_sz, _) = tokio::time::timeout(
        Duration::from_secs(10),
        client.verify_order_filled_with_timeout(SYMBOL, &order_id_ioc, 8, None),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(fill_sz > 0.0 && fill_px > 0.0, "execution received");

    let _pos = client.get_position_for_symbol(SYMBOL).await.unwrap();
    let tp = fill_px * 1.02;
    let sl = fill_px * 0.98;
    client
        .set_trading_stop(SYMBOL, Some(tp), Some(sl), None)
        .await
        .unwrap();

    client
        .close_position_order(SYMBOL, "long", size, Some("cross"), None)
        .await
        .unwrap()
        .unwrap();

    let _positions = client.get_positions().await.unwrap();
}
