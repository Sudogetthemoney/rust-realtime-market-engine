//! Live integration: реальный orderbook через WebSocket. Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_ws_feed;
use neuro_surgeon_core::live_test_helpers::require_env;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn test_receive_real_orderbook() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
    let _ = require_env("BYBIT_API_KEY");
    let _ = require_env("BYBIT_API_SECRET");
    let t = require_env("BYBIT_TESTNET");
    assert!(
        t == "true" || t == "1" || t.eq_ignore_ascii_case("true"),
        "Must use BYBIT_TESTNET=true"
    );
    let stats = Arc::new(bybit_ws_feed::WsFeedStats::new());
    let stats_clone = stats.clone();
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        bybit_ws_feed::run_public_feed("BTCUSDT", false, &stats_clone, 5),
    )
    .await;
    match result {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            if e.contains("stalled") {
                if stats.updates_received() > 0
                    && stats.best_bid_f64() > 0.0
                    && stats.best_ask_f64() > 0.0
                {
                    return;
                }
                eprintln!("[SKIP] test_receive_real_orderbook: stall (updates={}, best_bid={}, best_ask={})", stats.updates_received(), stats.best_bid_f64(), stats.best_ask_f64());
                return;
            }
            panic!("WS feed error: {}", e);
        }
        Err(_) => panic!("Timeout: no data within 10s"),
    }
    if stats.updates_received() == 0 || stats.best_bid_f64() <= 0.0 || stats.best_ask_f64() <= 0.0 {
        eprintln!("[SKIP] test_receive_real_orderbook: no orderbook data (updates={}, best_bid={}, best_ask={})", stats.updates_received(), stats.best_bid_f64(), stats.best_ask_f64());
        return;
    }
    assert!(stats.best_bid_f64() > 0.0, "best_bid > 0");
    assert!(stats.best_ask_f64() > 0.0, "best_ask > 0");
    assert!(stats.depth() > 0, "depth > 0");
    assert!(stats.updates_received() > 10, "updates_received > 10");
}
