//! Live integration: открыть минимальную позицию, вызвать set_trading_stop (TP/SL). Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";

#[tokio::test]
async fn test_set_trading_stop() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(client.is_live(), "Mock exchange used in live test");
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

    let (entry_price, _size) = if let Some((_side, sz, _mgn)) = pos {
        if sz <= 0.0 {
            open_minimal_position(client.as_ref()).await
        } else {
            let list = client.get_positions().await.ok().unwrap_or_default();
            let entry = list
                .into_iter()
                .find(|(s, _, _, _, _, _, _, _, _)| s == SYMBOL || s.contains("BTC"))
                .map(|(_, _, contracts, entry, _, _, _, _, _)| (entry, contracts))
                .unwrap_or((0.0, 0.0));
            entry
        }
    } else {
        open_minimal_position(client.as_ref()).await
    };

    assert!(
        entry_price > 0.0,
        "could not get entry price (open position or place IOC)"
    );

    let tp = entry_price * 1.02;
    let sl = entry_price * 0.98;
    tokio::time::timeout(
        Duration::from_secs(10),
        client.set_trading_stop(SYMBOL, Some(tp), Some(sl), None),
    )
    .await
    .map_err(|_| ())
    .unwrap()
    .map_err(|e| e.to_string())
    .unwrap();
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] tp set={} sl set={}", tp, sl);
    }
}

async fn open_minimal_position(client: &dyn ExchangeClient) -> (f64, f64) {
    let (_bid, ask, _) = client
        .fetch_ticker(SYMBOL)
        .await
        .ok()
        .unwrap_or((0.0, 0.0, 0.0));
    if ask <= 0.0 {
        return (0.0, 0.0);
    }
    let (_, _, _, _, min_sz, _, _) = client
        .get_instrument_info_cached(SYMBOL)
        .await
        .ok()
        .unwrap_or((0.0, 0.001, 0.001, 0.0, 0.001, 0.0, 0.0));
    let size = min_sz.max(0.001);
    let id = match client
        .place_limit_order_ioc(SYMBOL, "Buy", size, ask, None)
        .await
        .ok()
        .flatten()
    {
        Some(x) => x,
        None => return (0.0, 0.0),
    };
    let _ = client
        .verify_order_filled_with_timeout(SYMBOL, &id, 5, None)
        .await
        .ok();
    (ask, size)
}
