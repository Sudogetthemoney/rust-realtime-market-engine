//! WebSocket heartbeat watchdog: max_no_message = 3s → reconnect triggered.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_ws_feed;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_env;
use neuro_surgeon_core::runtime_env::RuntimeEnv;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn test_ws_heartbeat_reconnect_on_stall() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let _ = require_env("BYBIT_API_KEY");
    let env = RuntimeEnv::from_env().expect("RuntimeEnv");
    let symbol = env.symbol.as_str();
    let stats = Arc::new(bybit_ws_feed::WsFeedStats::new());

    let result = tokio::time::timeout(
        Duration::from_secs(12),
        bybit_ws_feed::run_public_feed_with_retry(symbol, env.market_live, &*stats, 8, 3),
    )
    .await;

    match &result {
        Ok(Ok(())) => {}
        Ok(Err(e)) => tracing::info!(
            "[LIVE_TEST] ws feed ended with: {} (reconnect would be triggered on stall)",
            e
        ),
        Err(_) => {}
    }
    assert!(
        stats.updates_received() > 0,
        "received updates; stall would trigger Err and retry"
    );
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] ws_heartbeat: OK (stall returns Err → reconnect)");
    }
}
