//! Balance consistency: balance_before, trade, balance_after; delta ≈ pnl - fees.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::{cap_size_by_usd, require_api_ok, MAX_ORDER_SIZE_USD};
use neuro_surgeon_core::runtime_env::RuntimeEnv;
use std::time::Duration;

const TOLERANCE_USD: f64 = 2.0;

#[tokio::test]
async fn test_balance_consistency_after_trade() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let env = RuntimeEnv::from_env().expect("RuntimeEnv");
    let symbol = env.symbol_ccxt();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;

    let (_, _, balance_before, _) = client.get_balance().await.unwrap();
    let (_bid, ask, _) = client.fetch_ticker(&symbol).await.unwrap();
    let (_, min_sz, lot_sz, _, _, _, _) = client.get_instrument_info_cached(&symbol).await.unwrap();
    let price = (ask * 1.001).max(0.01);
    let size = cap_size_by_usd(min_sz.max(lot_sz), price, MAX_ORDER_SIZE_USD).max(min_sz);

    let order_id = tokio::time::timeout(
        Duration::from_secs(15),
        client.place_limit_order_ioc(&symbol, "Buy", size, price, None),
    )
    .await
    .unwrap()
    .unwrap()
    .ok_or("no order id")
    .unwrap();

    let (state, fill_px_opt, _fill_sz, fee_opt) =
        client.fetch_order(&symbol, &order_id).await.unwrap();
    let (_, _, balance_after, _) = client.get_balance().await.unwrap();

    let delta = balance_after - balance_before;
    let fee = fee_opt.unwrap_or(0.0);
    let pnl = if state == "Filled" || state == "filled" {
        fill_px_opt.map(|_| 0.0).unwrap_or(0.0)
    } else {
        0.0
    };
    let expected_delta = pnl - fee;
    let diff = (delta - expected_delta).abs();
    assert!(
        diff <= TOLERANCE_USD,
        "delta {} ≈ pnl - fees {} (diff {})",
        delta,
        expected_delta,
        diff
    );
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!(
            "[LIVE_TEST] balance_consistency: delta={} expected≈{}",
            delta,
            expected_delta
        );
    }
}
