//! Runtime safety: local_time vs server_time — drift < 2 seconds.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_env;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const TESTNET_API: &str = "https://api-testnet.bybit.com";
const MAX_DRIFT_SEC: i64 = 2;

#[tokio::test]
async fn test_time_sync_drift() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let _ = require_env("BYBIT_API_KEY");

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let resp = client
        .get(format!("{}/v5/market/time", TESTNET_API))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success());
    let v: serde_json::Value = resp.json().await.unwrap();
    let server_sec: i64 = v["result"]["timeSecond"]
        .as_i64()
        .or_else(|| {
            v["result"]["timeSecond"]
                .as_str()
                .and_then(|s| s.parse().ok())
        })
        .unwrap_or(0);
    let local_sec = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let drift_sec = (server_sec - local_sec).abs();
    assert!(
        drift_sec < MAX_DRIFT_SEC,
        "time drift {}s < {}s",
        drift_sec,
        MAX_DRIFT_SEC
    );
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] time_sync: drift_sec={}", drift_sec);
    }
}
