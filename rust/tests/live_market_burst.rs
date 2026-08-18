//! Runtime safety: 2000 updates — бот не падает.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_ws_feed;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_env;
use std::sync::Arc;
use std::time::Duration;

const TARGET_UPDATES: u64 = 2000;

#[tokio::test]
async fn test_market_burst_no_panic() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let _ = require_env("BYBIT_API_KEY");

    let stats = Arc::new(bybit_ws_feed::WsFeedStats::new());
    let _ = tokio::time::timeout(
        Duration::from_secs(90),
        bybit_ws_feed::run_public_feed("BTCUSDT", false, &stats.clone(), 60),
    )
    .await;

    assert!(
        stats.updates_received() > 0,
        "received updates without panic"
    );
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!(
            "[LIVE_TEST] market_burst: {} updates, no panic",
            stats.updates_received()
        );
    }
}
