//! Runtime safety: get position — liq_price > 0 (или отсутствует для cross/portfolio).

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";

#[tokio::test]
async fn test_position_liq_price_present_or_empty() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );

    let list = tokio::time::timeout(Duration::from_secs(10), client.get_positions())
        .await
        .unwrap()
        .unwrap();

    for (sym, _side, _contracts, _entry, _imr, _mgn, _upl, _mark, liq_price) in list {
        assert!(
            liq_price.is_none() || liq_price.unwrap_or(0.0) > 0.0,
            "liq_price > 0 or empty for {}",
            sym
        );
    }
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] liquidation_check: positions liq_price valid");
    }
}
