//! Live: проверка реального REST endpoint GET /v5/market/time. Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::live_test_helpers::require_env;
use std::time::Duration;

const TESTNET_API: &str = "https://api-testnet.bybit.com";

#[tokio::test]
async fn test_bybit_rest_ping() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
    let _ = require_env("BYBIT_API_KEY");
    let _ = require_env("BYBIT_API_SECRET");

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let url = format!("{}/v5/market/time", TESTNET_API);
    let resp = tokio::time::timeout(Duration::from_secs(10), client.get(&url).send())
        .await
        .map_err(|_| "timeout")
        .unwrap()
        .map_err(|e| e.to_string())
        .unwrap();
    assert_eq!(resp.status(), 200, "status = 200");
    let body: serde_json::Value = resp.json().await.map_err(|e| e.to_string()).unwrap();
    let server_time = body["result"]["timeSecond"]
        .as_i64()
        .or_else(|| {
            body["result"]["timeSecond"]
                .as_str()
                .and_then(|s| s.parse::<i64>().ok())
        })
        .unwrap_or(0);
    assert!(server_time > 0, "server_time > 0");
}
