//! Live Market + Demo: connect WS live, subscribe orderbook, receive messages. updates > 0.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_ws_feed;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_env;
use neuro_surgeon_core::runtime_env::RuntimeEnv;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn test_live_market_feed_updates() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let _ = require_env("BYBIT_API_KEY");
    let env = RuntimeEnv::from_env().expect("RuntimeEnv");
    let symbol = env.symbol.as_str();

    let stats = Arc::new(bybit_ws_feed::WsFeedStats::new());
    let market_live = env.market_live;
    let result = tokio::time::timeout(
        Duration::from_secs(15),
        bybit_ws_feed::run_public_feed_with_retry(symbol, market_live, &*stats, 8, 3),
    )
    .await;

    match result {
        Ok(Ok(())) => {}
        Ok(Err(e)) => panic!("live market feed error: {}", e),
        Err(_) => {}
    }
    assert!(
        stats.updates_received() > 0,
        "live market feed: updates > 0"
    );
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!(
            "[LIVE_TEST] live_market_feed: updates={} market_live={}",
            stats.updates_received(),
            market_live
        );
    }
}
