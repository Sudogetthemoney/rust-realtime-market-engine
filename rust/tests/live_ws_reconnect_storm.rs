//! Live: 10 reconnect подряд. Проверка: нет panic, feed восстановлен.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_ws_feed;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_env;
use std::sync::Arc;
use std::time::Duration;

const RECONNECTS: u32 = 10;

#[tokio::test]
async fn test_ws_reconnect_storm() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let _ = require_env("BYBIT_API_KEY");
    let _ = require_env("BYBIT_API_SECRET");

    for i in 0..RECONNECTS {
        let stats = Arc::new(bybit_ws_feed::WsFeedStats::new());
        let result = tokio::time::timeout(
            Duration::from_secs(8),
            bybit_ws_feed::run_public_feed("BTCUSDT", false, &stats.clone(), 2),
        )
        .await;
        match result {
            Ok(Ok(())) => {}
            Ok(Err(e)) => panic!("reconnect {} error: {}", i + 1, e),
            Err(_) => {}
        }
    }
    let final_stats = Arc::new(bybit_ws_feed::WsFeedStats::new());
    let _ = tokio::time::timeout(
        Duration::from_secs(6),
        bybit_ws_feed::run_public_feed("BTCUSDT", false, &final_stats.clone(), 4),
    )
    .await;
    assert!(
        final_stats.updates_received() > 0,
        "feed restored after storm"
    );
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] reconnect_storm: {} reconnects ok", RECONNECTS);
    }
}
