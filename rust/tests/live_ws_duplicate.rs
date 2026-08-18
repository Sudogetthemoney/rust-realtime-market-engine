//! Runtime safety: collect trade ids — no duplicates.

#![cfg(feature = "live_test")]

use futures_util::{SinkExt, StreamExt};
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_env;
use std::collections::HashSet;
use std::time::Duration;
use tokio_tungstenite::{connect_async, tungstenite::Message};

const WS_URL: &str = "wss://stream-testnet.bybit.com/v5/public/linear";

#[tokio::test]
async fn test_ws_trade_ids_no_duplicates() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let _ = require_env("BYBIT_API_KEY");

    let (ws, _) = connect_async(WS_URL).await.expect("connect");
    let (mut write, mut read) = ws.split();
    let sub = serde_json::json!({"op": "subscribe", "args": ["publicTrade.BTCUSDT"]});
    write
        .send(Message::Text(sub.to_string()))
        .await
        .expect("subscribe");

    let mut trade_ids = HashSet::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(8);
    while std::time::Instant::now() < deadline {
        let timeout = tokio::time::timeout(Duration::from_secs(1), read.next());
        match timeout.await {
            Ok(Some(Ok(Message::Text(text)))) => {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) {
                    if let Some(arr) = v.get("data").and_then(|d| d.as_array()) {
                        for row in arr {
                            let id = row.get("i").and_then(|t| t.as_str()).unwrap_or("");
                            if !id.is_empty() {
                                assert!(
                                    trade_ids.insert(id.to_string()),
                                    "duplicate trade id: {}",
                                    id
                                );
                            }
                        }
                    }
                }
            }
            Ok(Some(Ok(Message::Ping(d)))) => {
                let _ = write.send(Message::Pong(d)).await;
            }
            _ => {}
        }
    }
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!(
            "[LIVE_TEST] ws_duplicate: {} trade ids, no duplicates",
            trade_ids.len()
        );
    }
}
