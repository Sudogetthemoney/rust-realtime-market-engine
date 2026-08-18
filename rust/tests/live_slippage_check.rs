//! Runtime safety: IOC order — |execution_price - expected_price| < 1%.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";
const MAX_SLIPPAGE_PCT: f64 = 1.0;

#[tokio::test]
async fn test_ioc_slippage_bounded() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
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
    let (_, min_sz, _, _, _, _, _) = client.get_instrument_info_cached(SYMBOL).await.unwrap();
    let size = min_sz.max(0.001);
    let expected_price = ask;

    let order_id = tokio::time::timeout(
        Duration::from_secs(10),
        client.place_limit_order_ioc(SYMBOL, "Buy", size, ask, None),
    )
    .await
    .unwrap()
    .unwrap()
    .expect("IOC accepted");

    let (_state, exec_price, _fill_sz, _) = tokio::time::timeout(
        Duration::from_secs(10),
        client.verify_order_filled_with_timeout(SYMBOL, &order_id, 8, None),
    )
    .await
    .unwrap()
    .unwrap();

    if expected_price > 0.0 && exec_price > 0.0 {
        let slippage_pct = ((exec_price - expected_price).abs() / expected_price) * 100.0;
        eprintln!(
            "[LIVE_TEST] IOC slippage: {:.4}% (expected={}, exec={}, pass < {}%)",
            slippage_pct, expected_price, exec_price, MAX_SLIPPAGE_PCT
        );
        assert!(
            slippage_pct < MAX_SLIPPAGE_PCT,
            "slippage {:.4}% < 1%",
            slippage_pct
        );
    }
}
