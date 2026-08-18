//! Live: проверка reconnect WebSocket — подключиться, получить orderbook, закрыть, переподключиться. Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_ws_feed;
use neuro_surgeon_core::live_test_helpers::require_env;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn test_ws_reconnect() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
    let _ = require_env("BYBIT_API_KEY");
    let _ = require_env("BYBIT_API_SECRET");

    let stats1 = Arc::new(bybit_ws_feed::WsFeedStats::new());
    let _ = tokio::time::timeout(
        Duration::from_secs(10),
        bybit_ws_feed::run_public_feed("BTCUSDT", false, &stats1.clone(), 3),
    )
    .await;
    assert!(
        stats1.updates_received() > 0,
        "first connection: receive orderbook"
    );

    drop(stats1);

    let stats2 = Arc::new(bybit_ws_feed::WsFeedStats::new());
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        bybit_ws_feed::run_public_feed("BTCUSDT", false, &stats2.clone(), 4),
    )
    .await;
    match result {
        Ok(Ok(())) => {}
        Ok(Err(e)) => panic!("reconnect error: {}", e),
        Err(_) => panic!("reconnect timeout"),
    }
    assert!(
        stats2.updates_received() > 5,
        "updates_received_after_reconnect > 5"
    );
}
