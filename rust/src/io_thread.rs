//! Sentinel 3.0: IO Thread — WebSocket Bybit → парсинг → PooledEvent (P5) в crossbeam bounded → Strategy.
//! Подписки: tickers, orderbook.50, publicTrade. При разрыве — переподключение с backoff.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arrayvec::ArrayVec;
use crossbeam_channel::Sender as CrossbeamSender;
use dashmap::DashMap;
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::{connect_async, tungstenite::Message};

use crate::config::Config;
use crate::pool_manager::{EventPool, PooledEvent};
use crate::sentinel_types::{
    MarketDataV2, MarketEventEnvelopeV2, PriceLevel, TradeSide, MAX_BOOK_DEPTH, MAX_SYMBOL_LEN,
};
use crate::strategy::momentum_v3_no_trade_diag::V3NoTradeDiagInner;

const WS_URL_BYBIT_MAIN: &str = "wss://stream.bybit.com/v5/public/linear";
const WS_URL_BYBIT_TEST: &str = "wss://stream-testnet.bybit.com/v5/public/linear";
const RECONNECT_DELAY_SEC: u64 = 1;
const RECONNECT_DELAY_MAX_SEC: u64 = 60;
const PING_INTERVAL_SEC: u64 = 15;

/// CCXT linear → топик `orderbook.50.{BASE}USDT` для переподписки при рассинхроне стакана.
fn orderbook_topic_ccxt_linear(symbol_ccxt: &str) -> Option<String> {
    let base = symbol_ccxt.split('/').next()?.trim();
    if base.is_empty() {
        return None;
    }
    Some(format!("orderbook.50.{}USDT", base))
}

async fn resubscribe_orderbook_topic<W>(write: &mut W, symbol_ccxt: &str) -> bool
where
    W: SinkExt<Message> + Unpin,
{
    let Some(topic) = orderbook_topic_ccxt_linear(symbol_ccxt) else {
        tracing::warn!(
            target: "alerts",
            "[ORDERBOOK_RESYNC] skip — bad symbol_ccxt={}",
            symbol_ccxt
        );
        return false;
    };
    let unsub = serde_json::json!({ "op": "unsubscribe", "args": [&topic] });
    if write
        .send(Message::Text(unsub.to_string().into()))
        .await
        .is_err()
    {
        return false;
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    let sub = serde_json::json!({ "op": "subscribe", "args": [&topic] });
    write
        .send(Message::Text(sub.to_string().into()))
        .await
        .is_ok()
}

/// Bybit V5 linear public WS: `orderbook.50.{SYMBOL}` (не legacy publicOrderbook), `publicTrade.{SYMBOL}`, tickers, liquidation.
fn subscribe_topics_linear(symbols: &[String]) -> Vec<String> {
    let mut topics = Vec::new();
    for s in symbols {
        let base = s.split('/').next().unwrap_or("");
        topics.push(format!("tickers.{}USDT", base));
        topics.push(format!("orderbook.50.{}USDT", base));
        topics.push(format!("publicTrade.{}USDT", base));
        topics.push(format!("allLiquidation.{}USDT", base));
    }
    topics
}

/// Bybit лимит на число `args` в одном subscribe — шлём чанками, иначе publicTrade может не подписаться.
const SUBSCRIBE_ARGS_CHUNK: usize = 10;

async fn send_subscribe_chunks<W>(write: &mut W, topics: &[String]) -> bool
where
    W: SinkExt<Message> + Unpin,
{
    for chunk in topics.chunks(SUBSCRIBE_ARGS_CHUNK) {
        for topic in chunk {
            tracing::info!("Subscribing to: {}", topic);
        }
        let subscribe = serde_json::json!({ "op": "subscribe", "args": chunk });
        let text = subscribe.to_string();
        if write.send(Message::Text(text)).await.is_err() {
            return false;
        }
    }
    true
}

/// CCXT-стиль линейного контракта: `{base}/USDT:USDT` без heap.
fn fill_ccxt_linear_symbol(out: &mut arrayvec::ArrayString<MAX_SYMBOL_LEN>, base: &str) -> bool {
    out.clear();
    const SUF: &str = "/USDT:USDT";
    if base.len().saturating_add(SUF.len()) > MAX_SYMBOL_LEN {
        return false;
    }
    if out.try_push_str(base).is_err() {
        return false;
    }
    out.try_push_str(SUF).is_ok()
}

fn parse_json_side_into_arrayvec(
    arr: &serde_json::Value,
    out: &mut ArrayVec<PriceLevel, MAX_BOOK_DEPTH>,
) {
    out.clear();
    let Some(rows) = arr.as_array() else {
        return;
    };
    for row in rows.iter().take(MAX_BOOK_DEPTH) {
        let Some(r) = row.as_array() else {
            continue;
        };
        let (Some(price), Some(size)) = (
            r.get(0)
                .and_then(|x| x.as_str())
                .and_then(|s| s.parse().ok()),
            r.get(1)
                .and_then(|x| x.as_str())
                .and_then(|s| s.parse().ok()),
        ) else {
            continue;
        };
        let _ = out.try_push(PriceLevel { price, size });
    }
}

fn try_fill_orderbook(ev: &mut MarketEventEnvelopeV2, v: &serde_json::Value) -> bool {
    let topic = match v.get("topic").and_then(|x| x.as_str()) {
        Some(t) => t,
        None => return false,
    };
    let symbol_bybit = match topic
        .strip_prefix("orderbook.")
        .and_then(|s| s.split('.').nth(1))
    {
        Some(s) => s,
        None => return false,
    };
    let base = symbol_bybit.strip_suffix("USDT").unwrap_or(symbol_bybit);
    if !fill_ccxt_linear_symbol(&mut ev.symbol, base) {
        return false;
    }
    let ts_ms = v.get("ts").and_then(|x| x.as_i64()).unwrap_or(0).max(0) as u64;
    ev.ts_exchange = ts_ms;
    let data = match v.get("data").and_then(|x| x.as_object()) {
        Some(d) => d,
        None => return false,
    };
    let b_val = match data.get("b") {
        Some(x) => x,
        None => return false,
    };
    let a_val = match data.get("a") {
        Some(x) => x,
        None => return false,
    };
    let mut bids = ArrayVec::new();
    let mut asks = ArrayVec::new();
    parse_json_side_into_arrayvec(b_val, &mut bids);
    parse_json_side_into_arrayvec(a_val, &mut asks);
    let msg_type = v.get("type").and_then(|x| x.as_str()).unwrap_or("delta");
    let is_snapshot = msg_type == "snapshot";
    let update_id = data.get("u").and_then(|x| x.as_u64());
    let cross_seq = data.get("seq").and_then(|x| x.as_u64());
    ev.data = MarketDataV2::OrderBook {
        bids,
        asks,
        is_snapshot,
        update_id,
        cross_seq,
    };
    true
}

/// Bybit v5 `tickers.{symbol}` → `MarketDataV2::Ticker` (только цены; объёмы/оборот не читаются).
/// Mapping: `data.lastPrice` (str) → `last` (обязательно); `bid1Price` / `ask1Price` (str) → `bid`/`ask` или fallback `last`;
/// envelope `ts` → `ts_exchange`.
fn try_fill_ticker(ev: &mut MarketEventEnvelopeV2, v: &serde_json::Value) -> bool {
    let topic = match v.get("topic").and_then(|x| x.as_str()) {
        Some(t) => t,
        None => return false,
    };
    let symbol_bybit = match topic.strip_prefix("tickers.") {
        Some(s) => s,
        None => return false,
    };
    let base = symbol_bybit.strip_suffix("USDT").unwrap_or(symbol_bybit);
    if !fill_ccxt_linear_symbol(&mut ev.symbol, base) {
        return false;
    }
    let data = match v.get("data").and_then(|x| x.as_object()) {
        Some(d) => d,
        None => return false,
    };
    let last: f64 = match data
        .get("lastPrice")
        .and_then(|x| x.as_str())
        .and_then(|s| s.parse().ok())
    {
        Some(x) => x,
        None => return false,
    };
    if last <= 0.0 {
        return false;
    }
    let bid = data
        .get("bid1Price")
        .and_then(|x| x.as_str())
        .and_then(|s| s.parse().ok())
        .unwrap_or(last);
    let ask = data
        .get("ask1Price")
        .and_then(|x| x.as_str())
        .and_then(|s| s.parse().ok())
        .unwrap_or(last);
    let ts_ms = v.get("ts").and_then(|x| x.as_i64()).unwrap_or(0).max(0) as u64;
    ev.ts_exchange = ts_ms;
    ev.data = MarketDataV2::Ticker { bid, ask, last };
    true
}

fn try_fill_trade_row(
    ev: &mut MarketEventEnvelopeV2,
    symbol_base: &str,
    row: &serde_json::Value,
) -> bool {
    if !fill_ccxt_linear_symbol(&mut ev.symbol, symbol_base) {
        return false;
    }
    let obj = match row.as_object() {
        Some(o) => o,
        None => return false,
    };
    let ts_ms = match obj.get("T").and_then(|x| x.as_i64()) {
        Some(t) => t.max(0) as u64,
        None => return false,
    };
    ev.ts_exchange = ts_ms;
    let price: f64 = match obj
        .get("p")
        .and_then(|x| x.as_str())
        .and_then(|s| s.parse().ok())
    {
        Some(p) => p,
        None => return false,
    };
    let size: f64 = obj
        .get("v")
        .and_then(|x| x.as_str())
        .and_then(|s| s.parse().ok())
        .unwrap_or(0.0);
    let side_str = obj.get("S").and_then(|x| x.as_str()).unwrap_or("");
    let side = if side_str.eq_ignore_ascii_case("Sell") {
        TradeSide::Sell
    } else {
        TradeSide::Buy
    };
    ev.data = MarketDataV2::Trade { price, size, side };
    true
}

fn try_fill_liquidation_row(
    ev: &mut MarketEventEnvelopeV2,
    row: &serde_json::Value,
    fallback_ts_ms: u64,
) -> bool {
    let obj = match row.as_object() {
        Some(o) => o,
        None => return false,
    };
    let sym = match obj.get("s").and_then(|x| x.as_str()) {
        Some(s) => s,
        None => return false,
    };
    let base = sym.strip_suffix("USDT").unwrap_or(sym);
    if !fill_ccxt_linear_symbol(&mut ev.symbol, base) {
        return false;
    }
    let side_str = obj.get("S").and_then(|x| x.as_str()).unwrap_or("");
    let side = if side_str.eq_ignore_ascii_case("Sell") {
        TradeSide::Sell
    } else {
        TradeSide::Buy
    };
    let size: f64 = obj
        .get("v")
        .and_then(|x| x.as_str())
        .and_then(|s| s.parse().ok())
        .unwrap_or(0.0);
    let price: f64 = obj
        .get("p")
        .and_then(|x| x.as_str())
        .and_then(|s| s.parse().ok())
        .unwrap_or(0.0);
    ev.ts_exchange = obj
        .get("T")
        .and_then(|x| x.as_i64())
        .unwrap_or(fallback_ts_ms as i64)
        .max(0) as u64;
    ev.data = MarketDataV2::Liquidation {
        side,
        size_usd: size * price,
    };
    true
}

/// P1-1: per-symbol счётчики дропов, общий счётчик, каналы «stale» по шардам (длина = `SENTINEL_NUM_SHARDS`).
pub struct IoBackpressureHandles {
    pub drop_counts: Arc<DashMap<String, AtomicU64>>,
    pub total_drops: Arc<AtomicU64>,
    pub stale_tx: Arc<Vec<CrossbeamSender<String>>>,
}

/// Отправка события: `try_send` (не блокирует IO). `false` = канал отключён — выйти из цикла чтения WS.
fn send_pooled_market(
    pool: &Arc<EventPool>,
    tx: &CrossbeamSender<PooledEvent>,
    ts_local_ms: u64,
    io_bp: Option<&IoBackpressureHandles>,
    stale_threshold: u64,
    fill: impl FnOnce(&mut MarketEventEnvelopeV2) -> bool,
) -> bool {
    let mut p = pool.pull();
    p.ts_local = ts_local_ms;
    if !fill(&mut *p) {
        return true;
    }
    let symbol_ccxt = p.symbol.as_str().to_string();
    match tx.try_send(p) {
        Ok(()) => {
            if let Some(h) = io_bp {
                if let Some(mut e) = h.drop_counts.get_mut(&symbol_ccxt) {
                    e.value_mut().store(0, Ordering::Relaxed);
                }
            }
            true
        }
        Err(crossbeam_channel::TrySendError::Full(evt)) => {
            let sym = evt.symbol.as_str().to_string();
            drop(evt);
            if let Some(h) = io_bp {
                let total = h.total_drops.fetch_add(1, Ordering::Relaxed) + 1;
                let cnt = h
                    .drop_counts
                    .entry(sym.clone())
                    .or_insert_with(|| AtomicU64::new(0))
                    .fetch_add(1, Ordering::Relaxed)
                    + 1;
                tracing::warn!(
                    target: "alerts",
                    "[IO_DROP] symbol={} consecutive_drops={} total={}",
                    sym,
                    cnt,
                    total
                );
                if stale_threshold > 0 && cnt >= stale_threshold && !h.stale_tx.is_empty() {
                    let n = h.stale_tx.len().max(1);
                    let shard = crate::sharding::shard_for(&sym, n);
                    tracing::error!(
                        target: "alerts",
                        "[IO_STALE] symbol={} drops={} >= threshold={} — signaling shard {}",
                        sym,
                        cnt,
                        stale_threshold,
                        shard
                    );
                    if let Some(tx_stale) = h.stale_tx.get(shard) {
                        match tx_stale.try_send(sym) {
                            Ok(()) => {}
                            Err(e) => {
                                let err = e.to_string();
                                let sym_lost = e.into_inner();
                                tracing::error!(
                                    target: "io",
                                    "[IO_THREAD_TRYSEND_FAILED] channel=tx_stale event=io_stale action=drop_control_event symbol={} err={}",
                                    sym_lost,
                                    err,
                                );
                            }
                        }
                    }
                }
            } else {
                tracing::warn!(target: "alerts", "[IO_DROP] symbol={} (no IoBackpressureHandles)", sym);
            }
            true
        }
        Err(crossbeam_channel::TrySendError::Disconnected(_)) => {
            tracing::error!("[IO] market channel disconnected — stopping IO read loop");
            false
        }
    }
}

/// Запуск IO Thread: WS → парсинг в `MarketEventEnvelopeV2` внутри `PooledEvent` → crossbeam bounded.
pub async fn run_io_thread(
    symbols: Vec<String>,
    tx: CrossbeamSender<PooledEvent>,
    event_pool: Arc<EventPool>,
    config: Arc<Config>,
    tx_connection_lost: Option<flume::Sender<()>>,
    io_bp: Option<Arc<IoBackpressureHandles>>,
    tx_reconcile_wake: Option<flume::Sender<()>>,
    rx_orderbook_resync: Option<crossbeam_channel::Receiver<String>>,
    v3_no_trade_diag: Option<Arc<V3NoTradeDiagInner>>,
) {
    if let Some(core) = config.thread_affinity_io_core {
        crate::thread_affinity::pin_current_thread_to_core(core);
    }
    if !config
        .app
        .exchange_settings
        .exchange
        .eq_ignore_ascii_case("bybit")
    {
        tracing::info!("[SENTINEL_IO] exchange != bybit, IO thread idle");
        return;
    }
    let ex = &config.app.exchange_settings;
    let ws_url = if ex.bybit_demo {
        WS_URL_BYBIT_MAIN
    } else if ex.bybit_testnet {
        WS_URL_BYBIT_TEST
    } else {
        WS_URL_BYBIT_MAIN
    };
    let mut delay_sec = RECONNECT_DELAY_SEC;
    loop {
        if let Some(ref d) = v3_no_trade_diag {
            d.bybit_ws_alive.store(false, Ordering::Relaxed);
        }
        match connect_async(ws_url).await {
            Ok((ws, _)) => {
                delay_sec = RECONNECT_DELAY_SEC;
                let (mut write, mut read) = ws.split();
                let topics = subscribe_topics_linear(&symbols);
                if !send_subscribe_chunks(&mut write, &topics).await {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
                tracing::info!(
                    "[SENTINEL_IO] WS connected, subscribed {} symbols; P5 pooled → crossbeam bounded",
                    symbols.len()
                );
                if let Some(ref d) = v3_no_trade_diag {
                    d.bybit_ws_alive.store(true, Ordering::Relaxed);
                }
                let stale_th = config.app.sentinel.io_drop_stale_threshold;
                let io_h = io_bp.as_deref();
                let mut ping_interval =
                    tokio::time::interval(Duration::from_secs(PING_INTERVAL_SEC));
                ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        _ = ping_interval.tick() => {
                            if let Some(ref rx_r) = rx_orderbook_resync {
                                while let Ok(sym) = rx_r.try_recv() {
                                    tracing::warn!(
                                        target: "alerts",
                                        "[ORDERBOOK_RESYNC] IO unsubscribe/subscribe for {}",
                                        sym
                                    );
                                    let _ = resubscribe_orderbook_topic(&mut write, &sym).await;
                                }
                            }
                            if write.send(Message::Text(r#"{"op":"ping"}"#.into())).await.is_err() {
                                break;
                            }
                        }
                        msg = read.next() => {
                            if let Some(ref rx_r) = rx_orderbook_resync {
                                while let Ok(sym) = rx_r.try_recv() {
                                    tracing::warn!(
                                        target: "alerts",
                                        "[ORDERBOOK_RESYNC] IO unsubscribe/subscribe for {}",
                                        sym
                                    );
                                    let _ = resubscribe_orderbook_topic(&mut write, &sym).await;
                                }
                            }
                            let msg = match msg {
                                Some(Ok(Message::Ping(data))) => {
                                    let _ = write.send(Message::Pong(data)).await;
                                    continue;
                                }
                                Some(Ok(Message::Text(t))) => t,
                                Some(Ok(Message::Pong(_))) => continue,
                                Some(Err(_)) | None => {
                                    tracing::warn!("[SENTINEL_IO] WS read error or stream end — connection lost");
                                    if let Some(ref t) = tx_reconcile_wake {
                                        match t.try_send(()) {
                                            Ok(()) => {}
                                            Err(e) => {
                                                tracing::error!(
                                                    target: "io",
                                                    "[IO_THREAD_TRYSEND_FAILED] channel=tx_reconcile_wake event=ws_connection_lost action=drop_wake_event err={}",
                                                    e
                                                );
                                            }
                                        }
                                    }
                                    if let Some(ref txl) = tx_connection_lost {
                                        match txl.try_send(()) {
                                            Ok(()) => {}
                                            Err(e) => {
                                                tracing::error!(
                                                    target: "io",
                                                    "[IO_THREAD_TRYSEND_FAILED] channel=tx_connection_lost event=ws_connection_lost action=drop_control_event err={}",
                                                    e
                                                );
                                            }
                                        }
                                    }
                                    break;
                                }
                                _ => continue,
                            };
                            let v: serde_json::Value = match serde_json::from_str(&msg) {
                                Ok(x) => x,
                                Err(_) => continue,
                            };
                            if v.get("event").and_then(|e| e.as_str()) == Some("pong") {
                                continue;
                            }
                            if v.get("event").and_then(|e| e.as_str()) == Some("ping") {
                                let reply = serde_json::json!({"op":"pong","ts": v.get("ts")});
                                let _ = write.send(Message::Text(reply.to_string())).await;
                                continue;
                            }
                            if v.get("event").and_then(|e| e.as_str()) == Some("notice")
                                && v.get("code").and_then(|c| c.as_str()) == Some("64008")
                            {
                                tracing::warn!("[SENTINEL_IO] upgrade notice 64008, reconnecting");
                                if let Some(ref t) = tx_reconcile_wake {
                                    match t.try_send(()) {
                                        Ok(()) => {}
                                        Err(e) => {
                                            tracing::error!(
                                                target: "io",
                                                "[IO_THREAD_TRYSEND_FAILED] channel=tx_reconcile_wake event=ws_connection_lost action=drop_wake_event err={}",
                                                e
                                            );
                                        }
                                    }
                                }
                                if let Some(ref txl) = tx_connection_lost {
                                    match txl.try_send(()) {
                                        Ok(()) => {}
                                        Err(e) => {
                                            tracing::error!(
                                                target: "io",
                                                "[IO_THREAD_TRYSEND_FAILED] channel=tx_connection_lost event=ws_connection_lost action=drop_control_event err={}",
                                                e
                                            );
                                        }
                                    }
                                }
                                break;
                            }
                            let ts_recv_ms = std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .map(|d| d.as_millis() as u64)
                                .unwrap_or(0);
                            if let Some(topic) = v.get("topic").and_then(|x| x.as_str()) {
                                if topic.starts_with("orderbook.") {
                                    if !send_pooled_market(
                                        &event_pool,
                                        &tx,
                                        ts_recv_ms,
                                        io_h,
                                        stale_th,
                                        |ev| try_fill_orderbook(ev, &v),
                                    ) {
                                        break;
                                    }
                                    if let Some(ref d) = v3_no_trade_diag {
                                        d.orderbook_updates.fetch_add(1, Ordering::Relaxed);
                                    }
                                    continue;
                                }
                                if topic.starts_with("publicTrade.") {
                                    let symbol_bybit = match topic.strip_prefix("publicTrade.") {
                                        Some(s) => s,
                                        None => continue,
                                    };
                                    let base = symbol_bybit.strip_suffix("USDT").unwrap_or(symbol_bybit);
                                    if let Some(data) = v.get("data").and_then(|x| x.as_array()) {
                                        let mut disconnect = false;
                                        for row in data.iter() {
                                            if !send_pooled_market(
                                                &event_pool,
                                                &tx,
                                                ts_recv_ms,
                                                io_h,
                                                stale_th,
                                                |ev| try_fill_trade_row(ev, base, row),
                                            ) {
                                                disconnect = true;
                                                break;
                                            }
                                        }
                                        if disconnect {
                                            break;
                                        }
                                    }
                                    if let Some(ref d) = v3_no_trade_diag {
                                        d.trade_updates.fetch_add(1, Ordering::Relaxed);
                                    }
                                    continue;
                                }
                                if topic.starts_with("tickers.") {
                                    if !send_pooled_market(
                                        &event_pool,
                                        &tx,
                                        ts_recv_ms,
                                        io_h,
                                        stale_th,
                                        |ev| try_fill_ticker(ev, &v),
                                    ) {
                                        break;
                                    }
                                    if let Some(ref d) = v3_no_trade_diag {
                                        d.ticker_updates.fetch_add(1, Ordering::Relaxed);
                                    }
                                    continue;
                                }
                                if topic.starts_with("allLiquidation.") {
                                    let ts_ms = v.get("ts").and_then(|x| x.as_i64()).unwrap_or(0).max(0) as u64;
                                    if let Some(data) = v.get("data").and_then(|x| x.as_array()) {
                                        let mut disconnect = false;
                                        for row in data.iter() {
                                            if !send_pooled_market(
                                                &event_pool,
                                                &tx,
                                                ts_recv_ms,
                                                io_h,
                                                stale_th,
                                                |ev| try_fill_liquidation_row(ev, row, ts_ms),
                                            ) {
                                                disconnect = true;
                                                break;
                                            }
                                        }
                                        if disconnect {
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            Err(e) => {
                tracing::warn!(
                    "[SENTINEL_IO] connect error: {}, reconnect in {}s",
                    e,
                    delay_sec
                );
            }
        }
        tokio::time::sleep(Duration::from_secs(delay_sec)).await;
        delay_sec = (delay_sec * 2).min(RECONNECT_DELAY_MAX_SEC);
    }
}
