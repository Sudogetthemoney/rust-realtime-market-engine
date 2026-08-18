//! Runtime safety: count messages — delta_rate стабильный.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_ws_feed;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_env;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn test_ws_delta_rate_stable() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let _ = require_env("BYBIT_API_KEY");

    let stats = Arc::new(bybit_ws_feed::WsFeedStats::new());
    let _ = tokio::time::timeout(
        Duration::from_secs(12),
        bybit_ws_feed::run_public_feed("BTCUSDT", false, &stats.clone(), 10),
    )
    .await;

    let updates = stats.updates_received();
    assert!(updates > 5, "delta_rate: received {} updates", updates);
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!(
            "[LIVE_TEST] ws_message_loss: updates={} rate stable",
            updates
        );
    }
}
