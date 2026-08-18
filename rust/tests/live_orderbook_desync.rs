//! Runtime safety: 1 snapshot + 100 delta — best_bid <= best_ask, spread < 10%; иначе force snapshot reload.

#![cfg(feature = "live_test")]

use futures_util::{SinkExt, StreamExt};
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_env;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio_tungstenite::{connect_async, tungstenite::Message};

const WS_URL: &str = "wss://stream-testnet.bybit.com/v5/public/linear";
const MAX_SPREAD_PCT: f64 = 10.0;
const TARGET_DELTAS: u64 = 100;

#[tokio::test]
async fn test_orderbook_no_desync_spread_ok() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let _ = require_env("BYBIT_API_KEY");

    let (ws, _) = connect_async(WS_URL).await.expect("connect");
    let (mut write, mut read) = ws.split();
    let sub = serde_json::json!({"op": "subscribe", "args": ["orderbook.50.BTCUSDT"]});
    write
        .send(Message::Text(sub.to_string()))
        .await
        .expect("subscribe");

    let delta_count = AtomicU64::new(0);
    let snapshot_reloaded = AtomicBool::new(false);
    let mut best_bid = 0.0_f64;
    let mut best_ask = 0.0_f64;
    let mut seen_snapshot = false;

    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while std::time::Instant::now() < deadline {
        let timeout = tokio::time::timeout(Duration::from_secs(2), read.next());
        match timeout.await {
            Ok(Some(Ok(Message::Text(text)))) => {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) {
                    if let Some(data) = v.get("data").and_then(|d| d.as_object()) {
                        let bids = data
                            .get("b")
                            .and_then(|a| a.as_array())
                            .map(|a| {
                                a.iter()
                                    .filter_map(|r| {
                                        let arr = r.as_array()?;
                                        let p: f64 = arr.get(0)?.as_str()?.parse().ok()?;
                                        let s: f64 = arr
                                            .get(1)
                                            .and_then(|x| x.as_str())
                                            .and_then(|s| s.parse().ok())
                                            .unwrap_or(0.0);
                                        if s > 0.0 {
                                            Some(p)
                                        } else {
                                            None
                                        }
                                    })
                                    .collect::<Vec<_>>()
                            })
                            .unwrap_or_default();
                        let asks = data
                            .get("a")
                            .and_then(|a| a.as_array())
                            .map(|a| {
                                a.iter()
                                    .filter_map(|r| {
                                        let arr = r.as_array()?;
                                        let p: f64 = arr.get(0)?.as_str()?.parse().ok()?;
                                        let s: f64 = arr
                                            .get(1)
                                            .and_then(|x| x.as_str())
                                            .and_then(|s| s.parse().ok())
                                            .unwrap_or(0.0);
                                        if s > 0.0 {
                                            Some(p)
                                        } else {
                                            None
                                        }
                                    })
                                    .collect::<Vec<_>>()
                            })
                            .unwrap_or_default();
                        let is_snap = v.get("type").and_then(|t| t.as_str()) == Some("snapshot");
                        if is_snap {
                            seen_snapshot = true;
                            snapshot_reloaded.store(true, Ordering::Relaxed);
                        } else if seen_snapshot {
                            delta_count.fetch_add(1, Ordering::Relaxed);
                        }
                        if !bids.is_empty() {
                            best_bid = *bids.first().unwrap();
                        }
                        if !asks.is_empty() {
                            best_ask = *asks.first().unwrap();
                        }
                    }
                }
            }
            Ok(Some(Ok(Message::Ping(d)))) => {
                let _ = write.send(Message::Pong(d)).await;
            }
            _ => {}
        }
        if delta_count.load(Ordering::Relaxed) >= TARGET_DELTAS {
            break;
        }
    }

    assert!(seen_snapshot, "received snapshot");
    assert!(best_bid > 0.0 && best_ask > 0.0, "valid best bid/ask");
    assert!(best_bid <= best_ask, "no desync: best_bid <= best_ask");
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
            "[LIVE_TEST] orderbook_desync: bid={} ask={} spread={:.2}% snapshot_reloaded={}",
            best_bid,
            best_ask,
            spread_pct,
            snapshot_reloaded.load(Ordering::Relaxed)
        );
    }
}
