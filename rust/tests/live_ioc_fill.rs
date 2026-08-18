//! Live integration: IOC ордер по best_ask — проверка fill и execution. Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";

#[tokio::test]
async fn test_ioc_fill() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(client.is_live(), "Mock exchange used in live test");
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );
    let (_bid, ask, _last) =
        tokio::time::timeout(Duration::from_secs(10), client.fetch_ticker(SYMBOL))
            .await
            .map_err(|_| "timeout fetch_ticker")
            .unwrap()
            .map_err(|e| e.to_string())
            .unwrap();
    let (_, _, _, _, min_sz, _, _) = client.get_instrument_info_cached(SYMBOL).await.unwrap();
    let size = min_sz.max(0.001);
    let order_id = match tokio::time::timeout(
        Duration::from_secs(10),
        client.place_limit_order_ioc(SYMBOL, "Buy", size, ask, None),
    )
    .await
    {
        Ok(Ok(Some(id))) => id,
        Ok(Ok(None)) => panic!("IOC order not accepted"),
        Ok(Err(e)) => panic!("place_limit_order_ioc error: {}", e),
        Err(_) => panic!("Timeout 10s"),
    };
    let (state, fill_px, fill_sz, _) = tokio::time::timeout(
        Duration::from_secs(10),
        client.verify_order_filled_with_timeout(SYMBOL, &order_id, 5, None),
    )
    .await
    .map_err(|_| ())
    .unwrap()
    .map_err(|e| e.to_string())
    .unwrap();
    assert!(fill_sz > 0.0, "filled_size > 0");
    assert!(fill_px > 0.0, "execution price > 0");
    assert!(
        state == "filled" || state == "partially_filled",
        "execution received"
    );
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!(
            "[LIVE_TEST] execution received price={} size={}",
            fill_px,
            fill_sz
        );
    }
}
