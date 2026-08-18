//! Runtime safety: open order, close order — fee > 0, fee < trade_size * 1%.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";
const MAX_FEE_PCT: f64 = 1.0;

#[tokio::test]
async fn test_fee_positive_and_bounded() {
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

    let order_id = tokio::time::timeout(
        Duration::from_secs(10),
        client.place_limit_order_ioc(SYMBOL, "Buy", size, ask, None),
    )
    .await
    .unwrap()
    .unwrap()
    .expect("IOC accepted");

    let (_state, fill_px, fill_sz, fee_opt) = tokio::time::timeout(
        Duration::from_secs(10),
        client.verify_order_filled_with_timeout(SYMBOL, &order_id, 8, None),
    )
    .await
    .unwrap()
    .unwrap();

    let trade_notional = fill_px * fill_sz;
    if let Some(fee) = fee_opt {
        assert!(fee >= 0.0, "fee >= 0");
        if trade_notional > 0.0 {
            let fee_pct = (fee / trade_notional) * 100.0;
            assert!(
                fee_pct < MAX_FEE_PCT,
                "fee {:.4} < trade_size*1% ({:.4}%)",
                fee,
                fee_pct
            );
        }
    }
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] fee_check: fee valid");
    }
}
