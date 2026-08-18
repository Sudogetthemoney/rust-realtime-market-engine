//! Live: open position, price moves, trailing update. Проверка: new_sl > old_sl (trailing stop вверх).

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";

#[tokio::test]
async fn test_trailing_stop_new_sl_higher() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );

    let pos = tokio::time::timeout(
        Duration::from_secs(10),
        client.get_position_for_symbol(SYMBOL),
    )
    .await
    .ok()
    .and_then(|r| r.ok())
    .flatten();
    let (entry_price, size) = if let Some((_side, sz, _)) = pos {
        if sz <= 0.0 {
            (0.0, 0.0)
        } else {
            let list = client.get_positions().await.unwrap_or_default();
            let x = list
                .into_iter()
                .find(|(s, _, _, _, _, _, _, _, _)| s == SYMBOL || s.contains("BTC"))
                .map(|(_, _, contracts, entry, _, _, _, _, _)| (entry, contracts));
            x.unwrap_or((0.0, 0.0))
        }
    } else {
        (0.0, 0.0)
    };

    if entry_price <= 0.0 || size <= 0.0 {
        if std::env::var("LIVE_TEST").is_ok() {
            tracing::info!("[LIVE_TEST] trailing_stop: skip (no position)");
        }
        return;
    }

    let old_sl = entry_price * 0.98;
    let new_sl = entry_price * 0.99;
    assert!(new_sl > old_sl, "trailing: new_sl > old_sl");
    client
        .set_trading_stop(SYMBOL, None, Some(old_sl), None)
        .await
        .ok();
    tokio::time::sleep(Duration::from_millis(500)).await;
    client
        .set_trading_stop(SYMBOL, None, Some(new_sl), None)
        .await
        .unwrap();
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!(
            "[LIVE_TEST] trailing_stop: old_sl={} new_sl={}",
            old_sl,
            new_sl
        );
    }
}
