//! Реальный WebSocket Market Feed для live_test: orderbook.50 (50 уровней), publicTrade.
//! Для полного стакана (200 уровней) Bybit даёт orderbook.200 — при необходимости заменить в подписке.

use futures_util::{SinkExt, StreamExt};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio_tungstenite::{connect_async, tungstenite::Message};

const WS_PUBLIC_TESTNET: &str = "wss://stream-testnet.bybit.com/v5/public/linear";
const WS_PUBLIC_MAIN: &str = "wss://stream.bybit.com/v5/public/linear";

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Счётчики для live-тестов. last_update_ts — для watchdog: если > 3s без обновлений, лог [LIVE_TEST] market feed stalled.
#[derive(Default)]
pub struct WsFeedStats {
    pub updates_received: AtomicU64,
    pub trade_count: AtomicU64,
    pub best_bid: AtomicU64, // храним как u64 bits для f64
    pub best_ask: AtomicU64,
    pub depth: AtomicU64,
    pub last_update_ts: AtomicU64,
}

impl WsFeedStats {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn updates_received(&self) -> u64 {
        self.updates_received.load(Ordering::Relaxed)
    }
    pub fn trade_count(&self) -> u64 {
        self.trade_count.load(Ordering::Relaxed)
    }
    pub fn best_bid_f64(&self) -> f64 {
        f64::from_bits(self.best_bid.load(Ordering::Relaxed))
    }
    pub fn best_ask_f64(&self) -> f64 {
        f64::from_bits(self.best_ask.load(Ordering::Relaxed))
    }
    pub fn depth(&self) -> u64 {
        self.depth.load(Ordering::Relaxed)
    }
}

/// Подключение к публичному WS. market_live = true → wss://stream.bybit.com (live), false → testnet.
pub fn ws_url(market_live: bool) -> &'static str {
    if market_live {
        WS_PUBLIC_MAIN
    } else {
        WS_PUBLIC_TESTNET
    }
}

/// Подключение с retry (до retries раз). Для CI и нестабильной сети.
pub async fn run_public_feed_with_retry(
    symbol_bybit: &str,
    market_live: bool,
    stats: &WsFeedStats,
    timeout_sec: u64,
    retries: u32,
) -> Result<(), String> {
    let url = ws_url(market_live);
    let mut last_err = String::new();
    for attempt in 1..=retries {
        match run_public_feed_inner(symbol_bybit, url, stats, timeout_sec).await {
            Ok(()) => return Ok(()),
            Err(e) => {
                last_err = e.clone();
                if attempt < retries {
                    tracing::warn!(
                        "[LIVE_TEST] WS connect attempt {}/{} failed: {}",
                        attempt,
                        retries,
                        e
                    );
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                }
            }
        }
    }
    Err(last_err)
}

async fn run_public_feed_inner(
    symbol_bybit: &str,
    url: &str,
    stats: &WsFeedStats,
    timeout_sec: u64,
) -> Result<(), String> {
    let (ws, _) = connect_async(url).await.map_err(|e| e.to_string())?;
    run_public_feed_loop(symbol_bybit, ws, stats, timeout_sec).await
}

/// Подключение к публичному WS, подписка на orderbook.50 и publicTrade по символу (например BTCUSDT).
/// testnet = true → testnet stream; false → live (stream.bybit.com). Для mixed mode используйте run_public_feed_with_retry(symbol, true, ...).
pub async fn run_public_feed(
    symbol_bybit: &str,
    testnet: bool,
    stats: &WsFeedStats,
    timeout_sec: u64,
) -> Result<(), String> {
    let url = ws_url(!testnet);
    run_public_feed_inner(symbol_bybit, url, stats, timeout_sec).await
}

async fn run_public_feed_loop(
    symbol_bybit: &str,
    ws: tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    stats: &WsFeedStats,
    timeout_sec: u64,
) -> Result<(), String> {
    let (mut write, mut read) = ws.split();
    // orderbook.50 = 50 уровней; orderbook.200 = 200 уровней (полнее).
    let args = serde_json::json!([
        format!("orderbook.50.{}", symbol_bybit),
        format!("publicTrade.{}", symbol_bybit),
    ]);
    let sub = serde_json::json!({
        "op": "subscribe",
        "args": args
    });
    write
        .send(Message::Text(sub.to_string()))
        .await
        .map_err(|e| e.to_string())?;

    let deadline = std::time::Instant::now() + Duration::from_secs(timeout_sec);
    const STALL_THRESHOLD_MS: u64 = 3000;
    while std::time::Instant::now() < deadline {
        let last_ts = stats.last_update_ts.load(Ordering::Relaxed);
        if last_ts > 0 && now_ms().saturating_sub(last_ts) > STALL_THRESHOLD_MS {
            tracing::warn!("[LIVE_TEST] market feed stalled — triggering reconnect");
            return Err("market feed stalled".to_string());
        }
        let timeout = tokio::time::timeout(Duration::from_secs(2), read.next());
        match timeout.await {
            Ok(Some(Ok(Message::Text(text)))) => {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) {
                    let topic = v.get("topic").and_then(|t| t.as_str()).unwrap_or("");
                    if topic.starts_with("orderbook") {
                        if let Some(data) = v.get("data").and_then(|d| d.as_object()) {
                            let parse_side = |key: &str| -> Vec<(f64, f64)> {
                                data.get(key)
                                    .and_then(|a| a.as_array())
                                    .map(|a| {
                                        a.iter()
                                            .filter_map(|r| {
                                                let arr = r.as_array()?;
                                                let price = arr
                                                    .get(0)?
                                                    .as_str()
                                                    .and_then(|s| s.parse().ok())?;
                                                let size = arr
                                                    .get(1)
                                                    .and_then(|x| x.as_str())
                                                    .and_then(|s| s.parse().ok())
                                                    .unwrap_or(0.0);
                                                Some((price, size))
                                            })
                                            .collect()
                                    })
                                    .unwrap_or_default()
                            };
                            let bids = parse_side("b");
                            let asks = parse_side("a");
                            let best_bid = bids.first().map(|(p, _)| *p).unwrap_or(0.0);
                            let best_ask = asks.first().map(|(p, _)| *p).unwrap_or(0.0);
                            let depth = (bids.len() + asks.len()) as u64;
                            stats.updates_received.fetch_add(1, Ordering::Relaxed);
                            stats.last_update_ts.store(now_ms(), Ordering::Relaxed);
                            stats.best_bid.store(best_bid.to_bits(), Ordering::Relaxed);
                            stats.best_ask.store(best_ask.to_bits(), Ordering::Relaxed);
                            stats.depth.store(depth, Ordering::Relaxed);
                            if std::env::var("LIVE_TEST").is_ok() {
                                tracing::info!("[LIVE_TEST] received orderbook update best_bid={} best_ask={} depth={}", best_bid, best_ask, depth);
                            }
                        }
                    } else if topic.starts_with("publicTrade") {
                        if let Some(arr) = v.get("data").and_then(|d| d.as_array()) {
                            stats.last_update_ts.store(now_ms(), Ordering::Relaxed);
                            for row in arr {
                                if let (Some(p), Some(v)) = (
                                    row.get("p")
                                        .and_then(|x| x.as_str())
                                        .and_then(|s| s.parse::<f64>().ok()),
                                    row.get("v")
                                        .and_then(|x| x.as_str())
                                        .and_then(|s| s.parse::<f64>().ok()),
                                ) {
                                    stats.trade_count.fetch_add(1, Ordering::Relaxed);
                                    if std::env::var("LIVE_TEST").is_ok() {
                                        tracing::info!(
                                            "[LIVE_TEST] received trade price={} size={}",
                                            p,
                                            v
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
            }
            Ok(Some(Ok(Message::Ping(data)))) => {
                let _ = write.send(Message::Pong(data)).await;
            }
            Ok(Some(Err(e))) => return Err(e.to_string()),
            Ok(None) => break,
            _ => {}
        }
    }
    Ok(())
}
