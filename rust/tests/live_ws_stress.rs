//! Live: 60 секунд WS. updates_received > 500. Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_ws_feed;
use neuro_surgeon_core::live_test_helpers::require_env;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn test_ws_stress_60s() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
    let _ = require_env("BYBIT_API_KEY");
    let _ = require_env("BYBIT_API_SECRET");
    let t = require_env("BYBIT_TESTNET");
    assert!(t == "true" || t == "1", "Must use BYBIT_TESTNET=true");

    let stats = Arc::new(bybit_ws_feed::WsFeedStats::new());
    let stats_c = stats.clone();
    let result = tokio::time::timeout(
        Duration::from_secs(65),
        bybit_ws_feed::run_public_feed("BTCUSDT", false, &stats_c, 60),
    )
    .await;
    match result {
        Ok(Ok(())) => {}
        Ok(Err(e)) => panic!("WS stress error: {}", e),
        Err(_) => {}
    }
    assert!(
        stats.updates_received() > 500,
        "updates_received > 500 (60s WS)"
    );
}
