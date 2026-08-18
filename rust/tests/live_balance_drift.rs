//! Live: balance_before, open order, close order, balance_after. Проверка: drift < fee + slippage.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";
const MAX_DRIFT_PCT: f64 = 0.5;

#[tokio::test]
async fn test_balance_drift_after_round_trip() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );

    let (total_before, _, _, _) =
        tokio::time::timeout(Duration::from_secs(10), client.get_balance())
            .await
            .unwrap()
            .unwrap();

    let (_bid, ask, _) = tokio::time::timeout(Duration::from_secs(10), client.fetch_ticker(SYMBOL))
        .await
        .unwrap()
        .unwrap();
    let (_, min_sz, _, _, _, _, _) = client.get_instrument_info_cached(SYMBOL).await.unwrap();
    let size = min_sz.max(0.001);

    let _order_id = tokio::time::timeout(
        Duration::from_secs(10),
        client.place_limit_order_ioc(SYMBOL, "Buy", size, ask, None),
    )
    .await
    .unwrap()
    .unwrap();

    tokio::time::sleep(Duration::from_secs(1)).await;

    let _ = tokio::time::timeout(
        Duration::from_secs(10),
        client.close_position_order(SYMBOL, "Buy", size, Some("cross"), None),
    )
    .await;

    tokio::time::sleep(Duration::from_secs(1)).await;
    let (total_after, _, _, _) =
        tokio::time::timeout(Duration::from_secs(10), client.get_balance())
            .await
            .unwrap()
            .unwrap();

    let drift = (total_after - total_before).abs();
    let allowed = total_before * (MAX_DRIFT_PCT / 100.0);
    assert!(
        drift <= allowed || total_before <= 0.0,
        "balance drift {} <= {} (fee+slippage)",
        drift,
        allowed
    );
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!(
            "[LIVE_TEST] balance_drift before={} after={} drift={}",
            total_before,
            total_after,
            drift
        );
    }
}
