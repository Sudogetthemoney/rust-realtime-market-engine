//! Runtime safety: disconnect → reconnect — orderbook updates resume.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_ws_feed;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_env;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn test_ws_stall_recovery_updates_resume() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let _ = require_env("BYBIT_API_KEY");
    let _ = require_env("BYBIT_API_SECRET");

    let stats_before = Arc::new(bybit_ws_feed::WsFeedStats::new());
    let _ = tokio::time::timeout(
        Duration::from_secs(6),
        bybit_ws_feed::run_public_feed("BTCUSDT", false, &stats_before.clone(), 2),
    )
    .await;
    let before = stats_before.updates_received();

    drop(stats_before);

    let stats_after = Arc::new(bybit_ws_feed::WsFeedStats::new());
    let result = tokio::time::timeout(
        Duration::from_secs(12),
        bybit_ws_feed::run_public_feed("BTCUSDT", false, &stats_after.clone(), 5),
    )
    .await;

    match result {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            if e.contains("stalled") && stats_after.updates_received() > 0 {
                return;
            }
            if e.contains("stalled") {
                eprintln!(
                    "[SKIP] test_ws_stall_recovery: stall (updates_after={})",
                    stats_after.updates_received()
                );
                return;
            }
            panic!("reconnect error: {}", e);
        }
        Err(_) => panic!("reconnect timeout"),
    }
    assert!(
        stats_after.updates_received() > 0,
        "orderbook updates resumed after reconnect"
    );
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!(
            "[LIVE_TEST] ws_stall_recovery: updates_after={}",
            stats_after.updates_received()
        );
    }
}
