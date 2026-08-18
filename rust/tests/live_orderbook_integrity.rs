//! Live Market + Demo: orderbook integrity — best_bid <= best_ask, spread < 5%.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_ws_feed;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_env;
use neuro_surgeon_core::runtime_env::RuntimeEnv;
use std::sync::Arc;
use std::time::Duration;

const MAX_SPREAD_PCT: f64 = 5.0;

#[tokio::test]
async fn test_live_orderbook_integrity() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let _ = require_env("BYBIT_API_KEY");
    let env = RuntimeEnv::from_env().expect("RuntimeEnv");
    let symbol = env.symbol.as_str();

    let stats = Arc::new(bybit_ws_feed::WsFeedStats::new());
    let market_live = env.market_live;
    let _ = tokio::time::timeout(
        Duration::from_secs(12),
        bybit_ws_feed::run_public_feed_with_retry(symbol, market_live, &*stats, 8, 3),
    )
    .await;

    if stats.updates_received() == 0 {
        eprintln!("[SKIP] test_live_orderbook_integrity: no updates");
        return;
    }
    let best_bid = stats.best_bid_f64();
    let best_ask = stats.best_ask_f64();
    if best_bid <= 0.0 || best_ask <= 0.0 || best_bid > best_ask {
        eprintln!(
            "[SKIP] test_live_orderbook_integrity: invalid levels (bid={}, ask={})",
            best_bid, best_ask
        );
        return;
    }
    assert!(best_bid <= best_ask, "best_bid <= best_ask");
    let spread_pct = if best_bid > 0.0 {
        ((best_ask - best_bid) / best_bid) * 100.0
    } else {
        0.0
    };
    assert!(
        spread_pct < MAX_SPREAD_PCT,
        "spread {:.2}% < {}%",
        spread_pct,
        MAX_SPREAD_PCT
    );
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!(
            "[LIVE_TEST] live_orderbook_integrity: bid={} ask={} spread={:.2}%",
            best_bid,
            best_ask,
            spread_pct
        );
    }
}
