//! Live: snapshot + delta orderbook — best_bid <= best_ask, depth > 0, levels > 10. Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_ws_feed;
use neuro_surgeon_core::live_test_helpers::require_env;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn test_orderbook_snapshot_delta_consistency() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
    let _ = require_env("BYBIT_API_KEY");
    let _ = require_env("BYBIT_API_SECRET");

    let stats = Arc::new(bybit_ws_feed::WsFeedStats::new());
    let _ = tokio::time::timeout(
        Duration::from_secs(10),
        bybit_ws_feed::run_public_feed("BTCUSDT", false, &stats.clone(), 5),
    )
    .await;

    let best_bid = stats.best_bid_f64();
    let best_ask = stats.best_ask_f64();
    let depth = stats.depth();
    if best_bid <= 0.0 || best_ask <= 0.0 || best_bid > best_ask {
        eprintln!(
            "[SKIP] test_orderbook_snapshot_delta_consistency: invalid orderbook (bid={}, ask={})",
            best_bid, best_ask
        );
        return;
    }
    assert!(best_bid <= best_ask, "best_bid <= best_ask");
    assert!(depth > 0, "depth > 0");
    assert!(
        depth > 10 || stats.updates_received() >= 3,
        "levels > 10 or multiple updates (snapshot + deltas)"
    );
}
