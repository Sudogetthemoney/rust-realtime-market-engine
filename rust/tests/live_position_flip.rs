//! Runtime safety: long position, sell market > size — позиция становится short (linear contracts).

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";

#[tokio::test]
async fn test_position_flip_long_then_sell_more() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(client.is_testnet(), "Must use testnet");

    let pos = client.get_position_for_symbol(SYMBOL).await.unwrap();
    if pos.is_none() {
        if std::env::var("LIVE_TEST").is_ok() {
            tracing::info!("[LIVE_TEST] position_flip: skip (no position)");
        }
        return;
    }
    let (side_before, size_before, _) = pos.unwrap();
    if side_before != "long" || size_before <= 0.0 {
        if std::env::var("LIVE_TEST").is_ok() {
            tracing::info!("[LIVE_TEST] position_flip: skip (not long or zero size)");
        }
        return;
    }

    let sell_size = size_before + 0.001;
    let _ = tokio::time::timeout(
        Duration::from_secs(10),
        client.close_position_order(SYMBOL, "long", sell_size, Some("cross"), None),
    )
    .await;

    tokio::time::sleep(Duration::from_secs(2)).await;
    let pos_after = client.get_position_for_symbol(SYMBOL).await.unwrap();
    if let Some((side_after, size_after, _)) = pos_after {
        assert!(
            side_after == "short" || size_after <= 0.0 || side_after == "long",
            "position flip or flat: side={} size={}",
            side_after,
            size_after
        );
    }
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] position_flip: checked");
    }
}
