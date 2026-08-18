//! Live integration: открыть лимитный ордер (price = best_bid * 0.5), отменить. Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";

#[tokio::test]
async fn test_open_and_cancel_real_order() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(client.is_live(), "Mock exchange used in live test");
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );
    let (bid, _ask, _last) =
        tokio::time::timeout(Duration::from_secs(10), client.fetch_ticker(SYMBOL))
            .await
            .map_err(|_| "timeout fetch_ticker")
            .unwrap()
            .map_err(|e| e.to_string())
            .unwrap();
    let (_, _, _, _, min_sz, _, _) = client.get_instrument_info_cached(SYMBOL).await.unwrap();
    let price = bid * 0.5;
    let size = min_sz.max(0.001);
    let order_id = match tokio::time::timeout(
        Duration::from_secs(10),
        client.place_limit_order(SYMBOL, "Buy", size, price, None),
    )
    .await
    {
        Ok(Ok(Some(id))) => id,
        Ok(Ok(None)) => panic!("order not accepted"),
        Ok(Err(e)) => panic!("place_limit_order error: {}", e),
        Err(_) => panic!("Timeout 10s"),
    };
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] order placed order_id={}", order_id);
    }
    tokio::time::timeout(
        Duration::from_secs(10),
        client.cancel_order(SYMBOL, &order_id),
    )
    .await
    .map_err(|_| ())
    .unwrap()
    .map_err(|e| e.to_string())
    .unwrap();
    let (state, _, _, _) = client.fetch_order(SYMBOL, &order_id).await.unwrap();
    assert!(
        state == "canceled" || state == "cancelled",
        "status = cancelled, got {}",
        state
    );
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] order cancelled");
    }
}
