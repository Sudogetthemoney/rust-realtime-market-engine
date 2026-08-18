//! Live: реальный fill lifecycle — place IOC, execution, position update, closed pnl. Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";

#[tokio::test]
async fn test_order_lifecycle() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );

    let (_bid, ask, _) = tokio::time::timeout(Duration::from_secs(10), client.fetch_ticker(SYMBOL))
        .await
        .unwrap()
        .unwrap();
    let (_, _, _, _, min_sz, _, _) = client.get_instrument_info_cached(SYMBOL).await.unwrap();
    let size = min_sz.max(0.001);
    let order_id = client
        .place_limit_order_ioc(SYMBOL, "Buy", size, ask, None)
        .await
        .unwrap()
        .unwrap();

    let (state, fill_px, fill_sz, _) = tokio::time::timeout(
        Duration::from_secs(10),
        client.verify_order_filled_with_timeout(SYMBOL, &order_id, 8, None),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        state == "filled" || state == "partially_filled",
        "execution received"
    );
    assert!(fill_sz > 0.0 && fill_px > 0.0);

    let pos = tokio::time::timeout(
        Duration::from_secs(10),
        client.get_position_for_symbol(SYMBOL),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(pos.is_some(), "position updated");
    let (_, contracts, _) = pos.unwrap();
    assert!(contracts > 0.0, "position size > 0");

    let _pnl = client
        .get_recent_closed_pnl(SYMBOL, Some(&order_id))
        .await
        .ok();
}
