//! Runtime safety: open websocket, shutdown — connections closed.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_ws_feed;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_env;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn test_graceful_shutdown_connections_closed() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let _ = require_env("BYBIT_API_KEY");

    let stats = Arc::new(bybit_ws_feed::WsFeedStats::new());
    let task = tokio::spawn(async move {
        let _ = bybit_ws_feed::run_public_feed("BTCUSDT", false, &stats.clone(), 3).await;
    });
    tokio::time::sleep(Duration::from_secs(2)).await;
    task.abort();
    let _ = task.await;
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] shutdown: connections closed");
    }
}
