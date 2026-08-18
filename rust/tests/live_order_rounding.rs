//! Live: проверка округления ордера по tick_size и lot_size. Order accepted.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";
const SYMBOL_BYBIT: &str = "BTCUSDT";
const INSTRUMENTS_URL: &str = "https://api-testnet.bybit.com/v5/market/instruments-info";

fn parse_f64(v: Option<&serde_json::Value>) -> Option<f64> {
    v.and_then(|x| {
        x.as_str()
            .and_then(|s| s.parse().ok())
            .or_else(|| x.as_f64())
    })
}

#[tokio::test]
async fn test_order_rounding_accepted() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );

    let (bid, _ask, _) = tokio::time::timeout(Duration::from_secs(10), client.fetch_ticker(SYMBOL))
        .await
        .unwrap()
        .unwrap();
    let (_, min_sz, lot_sz, _, _, _, _) = client.get_instrument_info_cached(SYMBOL).await.unwrap();

    let url = format!(
        "{}?category=linear&symbol={}",
        INSTRUMENTS_URL, SYMBOL_BYBIT
    );
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let v: serde_json::Value = http.get(&url).send().await.unwrap().json().await.unwrap();
    assert_eq!(v.get("retCode").and_then(|c| c.as_i64()).unwrap_or(-1), 0);
    let o = v["result"]["list"].as_array().unwrap().first().unwrap();
    let tick_size: f64 = parse_f64(o["priceFilter"].get("tickSize")).expect("tickSize");
    let lot_size_from_api: f64 = parse_f64(o["lotSizeFilter"].get("qtyStep")).expect("qtyStep");
    assert!(tick_size > 0.0 && lot_size_from_api > 0.0);

    let raw_price = bid - 100.0 * tick_size;
    let raw_size = min_sz + lot_sz * 0.7;
    let price = (raw_price / tick_size).round() * tick_size;
    let size = (raw_size / lot_sz).round() * lot_sz;
    let size = size.max(min_sz).max(lot_sz);

    let order_id = tokio::time::timeout(
        Duration::from_secs(10),
        client.place_limit_order(SYMBOL, "Buy", size, price, None),
    )
    .await
    .unwrap()
    .unwrap()
    .expect("order accepted");

    tokio::time::timeout(
        Duration::from_secs(10),
        client.cancel_order(SYMBOL, &order_id),
    )
    .await
    .unwrap()
    .unwrap();
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!(
            "[LIVE_TEST] order_rounding placed and cancelled order_id={}",
            order_id
        );
    }
}
