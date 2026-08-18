//! Live: проверка реального symbol metadata (instruments-info). tick_size, lot_size, min_order_qty > 0.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_env;
use std::time::Duration;

const SYMBOL_BYBIT: &str = "BTCUSDT";
const INSTRUMENTS_URL: &str = "https://api-testnet.bybit.com/v5/market/instruments-info";

#[tokio::test]
async fn test_symbol_metadata_tick_lot_min() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let _ = require_env("BYBIT_API_KEY");

    let url = format!(
        "{}?category=linear&symbol={}",
        INSTRUMENTS_URL, SYMBOL_BYBIT
    );
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("reqwest client");
    let resp = client.get(&url).send().await.expect("GET instruments-info");
    assert!(
        resp.status().is_success(),
        "instruments-info must return 200"
    );
    let v: serde_json::Value = resp.json().await.expect("json");
    let ret = v.get("retCode").and_then(|c| c.as_i64()).unwrap_or(-1);
    assert_eq!(ret, 0, "retCode 0: {:?}", v.get("retMsg"));

    let list = v["result"]["list"].as_array().expect("result.list array");
    let o = list.first().expect("at least one instrument");
    let price_filter = o["priceFilter"].as_object().expect("priceFilter");
    let lot_filter = o["lotSizeFilter"].as_object().expect("lotSizeFilter");

    fn parse_f64(v: Option<&serde_json::Value>) -> Option<f64> {
        v.and_then(|x| {
            x.as_str()
                .and_then(|s| s.parse().ok())
                .or_else(|| x.as_f64())
        })
    }
    let tick_size: f64 = parse_f64(price_filter.get("tickSize")).expect("tickSize");
    let min_order_qty: f64 = parse_f64(lot_filter.get("minOrderQty")).expect("minOrderQty");
    let lot_size: f64 = parse_f64(lot_filter.get("qtyStep")).expect("qtyStep (lot_size)");

    assert!(tick_size > 0.0, "tick_size > 0 for rounding");
    assert!(lot_size > 0.0, "lot_size > 0 for rounding");
    assert!(min_order_qty > 0.0, "min_order_qty > 0");
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!(
            "[LIVE_TEST] {} tick_size={} lot_size={} min_order_qty={}",
            SYMBOL_BYBIT,
            tick_size,
            lot_size,
            min_order_qty
        );
    }
}
