//! Live Market + Demo: full workflow — WS orderbook (live optional), place order (testnet), fetch execution, cancel.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::bybit_ws_feed;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::{cap_size_by_usd, require_api_ok, MAX_ORDER_SIZE_USD};
use neuro_surgeon_core::runtime_env::RuntimeEnv;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn test_live_full_workflow() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let env = RuntimeEnv::from_env().expect("RuntimeEnv");
    let symbol_ccxt = env.symbol_ccxt();
    let symbol_bybit = env.symbol.as_str();

    let stats = Arc::new(bybit_ws_feed::WsFeedStats::new());
    let _ = tokio::time::timeout(
        Duration::from_secs(6),
        bybit_ws_feed::run_public_feed_with_retry(symbol_bybit, env.market_live, &*stats, 4, 3),
    )
    .await;
    assert!(stats.updates_received() > 0, "WS orderbook received");

    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    let (bid, _, _) =
        tokio::time::timeout(Duration::from_secs(10), client.fetch_ticker(&symbol_ccxt))
            .await
            .unwrap()
            .unwrap();
    let (_, min_sz, lot_sz, _, _, _, _) = client
        .get_instrument_info_cached(&symbol_ccxt)
        .await
        .unwrap();
    let price = (bid * 0.5).max(0.01);
    let size = cap_size_by_usd(min_sz.max(lot_sz), price, MAX_ORDER_SIZE_USD).max(min_sz);

    let order_id = tokio::time::timeout(
        Duration::from_secs(10),
        client.place_limit_order(&symbol_ccxt, "Buy", size, price, None),
    )
    .await
    .unwrap()
    .unwrap()
    .expect("place order");

    let (state, _, _, _) = client.fetch_order(&symbol_ccxt, &order_id).await.unwrap();
    assert!(!state.is_empty(), "fetch execution/state");

    client.cancel_order(&symbol_ccxt, &order_id).await.unwrap();
    let _ = client.cancel_all_orders(&symbol_ccxt).await;
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] live_full_workflow: market_feed + demo trade OK");
    }
}
