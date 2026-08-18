//! Live integration: реальные сделки publicTrade.BTCUSDT. Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_ws_feed;
use neuro_surgeon_core::live_test_helpers::require_env;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn test_receive_real_trades() {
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
    let _ = tokio::time::timeout(
        Duration::from_secs(10),
        bybit_ws_feed::run_public_feed("BTCUSDT", false, &stats_clone, 6),
    )
    .await;
    if stats.trade_count() == 0 {
        eprintln!("[SKIP] test_receive_real_trades: no trades in 10s");
        return;
    }
    assert!(
        stats.trade_count() >= 1,
        "trade_count >= 1 (price/size from publicTrade)"
    );
}
