//! Step 7: Real-time Wallet & Position — приватный WebSocket Bybit (wallet, position).
//! Обновляет ShadowLedger и WalletPositionState без REST. Stale > 10s → вызывающий код выставляет EmergencyOnly.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::error;

use crate::execution_dedup::FillEventDedup;
use crate::gateway_thread::{push_gateway_result_ws_try, IocFillWaiters};
use crate::order_rtt_tracker::OrderRttTracker;
use crate::risk_coordinator::RiskEmergencyHandle;
use crate::sentinel_types::{
    copy_str_stack, order_id_buf, symbol_buf, GatewayResult, MakerFillEvent, MAX_EXEC_ID_LEN,
    MAX_ORDER_LINK_ID_LEN,
};
use crate::sequence_manager::{LedgerState, SequenceManager};
use crate::shadow_ledger::ShadowLedger;

type HmacSha256 = Hmac<Sha256>;

const WS_PRIVATE_MAIN: &str = "wss://stream.bybit.com/v5/private";
const WS_PRIVATE_TEST: &str = "wss://stream-testnet.bybit.com/v5/private";
/// Demo trading private streams only (Bybit docs): REST api-demo ↔ WS stream-demo.
const WS_PRIVATE_DEMO: &str = "wss://stream-demo.bybit.com/v5/private";
const WALLET_STALE_MS: u64 = 10_000;
/// JSON `{"op":"ping"}` — Bybit private WS; интервал не привязан к входящим сообщениям (иначе при «тихом» wallet потоке сервер рвёт сокет по таймауту).
const PING_INTERVAL_SEC: u64 = 20;
/// Пауза после нормального обрыва read (reset / EOF) перед новым connect.
const RECONNECT_DELAY_MS: u64 = 2_000;
const RECONNECT_BACKOFF_MAX_MS: u64 = 60_000;

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Состояние баланса/позиций из приватного WS. Обновляется в реальном времени; main loop читает и проверяет stale.
#[derive(Default)]
pub struct WalletPositionState {
    pub last_update_ts_ms: AtomicU64,
    /// totalEquity (USD), f64 as bits.
    pub equity_bits: AtomicU64,
    pub positions_count: AtomicUsize,
}

impl WalletPositionState {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn last_update_ts_ms(&self) -> u64 {
        self.last_update_ts_ms.load(Ordering::Relaxed)
    }

    pub fn equity(&self) -> f64 {
        f64::from_bits(self.equity_bits.load(Ordering::Relaxed))
    }

    pub fn positions_count(&self) -> usize {
        self.positions_count.load(Ordering::Relaxed)
    }

    /// true если данных не было больше WALLET_STALE_MS.
    pub fn is_stale(&self) -> bool {
        let last = self.last_update_ts_ms.load(Ordering::Relaxed);
        if last == 0 {
            return true;
        }
        now_ms().saturating_sub(last) > WALLET_STALE_MS
    }
}

/// Resolve private WS endpoint. Demo must use `stream-demo`, never testnet/mainnet private.
/// Priority: `demo` > `testnet` > mainnet.
pub fn ws_private_url(testnet: bool, demo: bool) -> &'static str {
    if demo {
        WS_PRIVATE_DEMO
    } else if testnet {
        WS_PRIVATE_TEST
    } else {
        WS_PRIVATE_MAIN
    }
}

/// Bybit private WS `auth` signature. Caller must ensure `api_secret` is trimmed and non-empty
/// before calling (see `run_private_ws_loop` entry check).
fn sign_ws_auth(api_secret: &str, expires_ms: i64) -> Option<String> {
    debug_assert!(
        !api_secret.is_empty(),
        "sign_ws_auth: api_secret must be non-empty"
    );
    let msg = format!("GET/realtime{}", expires_ms);
    let mut mac = match HmacSha256::new_from_slice(api_secret.as_bytes()) {
        Ok(m) => m,
        Err(e) => {
            error!(
                target: "bybit_private_ws",
                "[BYBIT_PRIVATE_WS_HMAC_INIT_FAILED] reason={:?}",
                e
            );
            return None;
        }
    };
    mac.update(msg.as_bytes());
    Some(hex::encode(mac.finalize().into_bytes()))
}

/// Bybit symbol (e.g. BTCUSDT) → наш формат (BTC/USDT:USDT).
fn bybit_symbol_to_ours(s: &str) -> String {
    let base = s.strip_suffix("USDT").unwrap_or(s);
    format!("{}/USDT:USDT", base)
}

/// Парсит crossSeq из JSON: Bybit может присылать число или строку (u64/i64/string). Устойчиво к обоим форматам.
fn parse_cross_seq(obj: &serde_json::Map<String, serde_json::Value>) -> Option<u64> {
    let v = obj.get("crossSeq").or_else(|| obj.get("cross_seq"))?;
    if let Some(n) = v.as_u64() {
        return Some(n);
    }
    if let Some(n) = v.as_i64() {
        if n >= 0 {
            return Some(n as u64);
        }
    }
    if let Some(s) = v.as_str() {
        if let Ok(n) = s.parse::<u64>() {
            return Some(n);
        }
    }
    None
}

async fn run_private_ws_loop(
    api_key: String,
    api_secret: String,
    testnet: bool,
    demo: bool,
    shadow_ledger: Arc<ShadowLedger>,
    state: Arc<WalletPositionState>,
    tx_result: Option<flume::Sender<GatewayResult>>,
    sequence_manager: Option<Arc<SequenceManager>>,
    fill_event_dedup: Arc<FillEventDedup>,
    risk_emergency: Option<RiskEmergencyHandle>,
    ws_result_drop_panic_threshold: u32,
    tx_maker_fill: Option<flume::Sender<MakerFillEvent>>,
    tx_reconcile_wake: Option<flume::Sender<()>>,
    order_rtt: Option<Arc<OrderRttTracker>>,
    ioc_fill_waiters: Option<Arc<IocFillWaiters>>,
) {
    let api_secret = api_secret.trim().to_string();
    if api_secret.is_empty() {
        tracing::error!(
            "[WALLET_WS] Bybit private WS api_secret is empty after trim; cannot start private WS loop"
        );
        return;
    }
    let url = ws_private_url(testnet, demo);
    let host = url
        .trim_start_matches("wss://")
        .trim_start_matches("ws://")
        .split('/')
        .next()
        .unwrap_or("unknown");
    tracing::info!(
        target: "strategy",
        "[WALLET_WS] connecting url={} host={} testnet={} demo={}",
        url,
        host,
        testnet,
        demo
    );
    let mut connect_fail_backoff_ms = RECONNECT_DELAY_MS;
    loop {
        match connect_async(url).await {
            Ok((ws, _)) => {
                connect_fail_backoff_ms = RECONNECT_DELAY_MS;
                tracing::info!(
                    target: "strategy",
                    "[PRIVATE_WS_CONNECTED] host={} url={}",
                    host,
                    url
                );
                let (mut write, mut read) = ws.split();
                let expires_ms = chrono::Utc::now().timestamp_millis() + 10_000;
                let Some(sig) = sign_ws_auth(&api_secret, expires_ms) else {
                    tokio::time::sleep(Duration::from_millis(RECONNECT_DELAY_MS)).await;
                    continue;
                };
                let auth = serde_json::json!({
                    "op": "auth",
                    "args": [api_key, expires_ms, sig]
                });
                if write.send(Message::Text(auth.to_string())).await.is_err() {
                    tracing::warn!("[WALLET_WS] auth send failed");
                    tokio::time::sleep(Duration::from_millis(RECONNECT_DELAY_MS)).await;
                    continue;
                }
                let sub = serde_json::json!({
                    "op": "subscribe",
                    "args": ["wallet", "position", "execution", "order"]
                });
                if write.send(Message::Text(sub.to_string())).await.is_err() {
                    tracing::warn!("[WALLET_WS] subscribe send failed");
                    tokio::time::sleep(Duration::from_millis(RECONNECT_DELAY_MS)).await;
                    continue;
                }
                tracing::info!(
                    target: "strategy",
                    "[WALLET_WS] auth+subscribe sent url={} topics=wallet,position,execution,order",
                    url
                );
                let mut ping_interval =
                    tokio::time::interval(Duration::from_secs(PING_INTERVAL_SEC));
                ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                let connected_at = std::time::Instant::now();
                let mut recovery_reset_done = false;
                // Первый wallet после reconnect: reconcile shadow (equity − pending), не только totalAvailableBalance.
                let mut first_wallet_after_connect = true;
                let mut ws_result_drop_streak: u32 = 0;
                'ws_read: loop {
                    tokio::select! {
                        biased;
                        msg = read.next() => {
                            let Some(msg) = msg else {
                                break 'ws_read;
                            };
                            match msg {
                        Ok(Message::Text(text)) => {
                            if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) {
                                let topic = v.get("topic").and_then(|t| t.as_str()).unwrap_or("");
                                let op = v.get("op").and_then(|o| o.as_str()).unwrap_or("");
                                // Ответ на наш JSON `{"op":"ping"}` — тоже активность канала; иначе при редком push
                                // `wallet` поле `last_update_ts_ms` не обновляется и is_stale(true) при живом сокете.
                                if op == "pong" {
                                    let ts = now_ms();
                                    state.last_update_ts_ms.store(ts, Ordering::Relaxed);
                                    continue;
                                }
                                if op == "auth" || (op == "subscribe" && topic.is_empty()) {
                                    let success = v
                                        .get("success")
                                        .and_then(|x| x.as_bool())
                                        .unwrap_or(false);
                                    let ret_msg = v
                                        .get("ret_msg")
                                        .or_else(|| v.get("retMsg"))
                                        .and_then(|x| x.as_str())
                                        .unwrap_or("");
                                    if op == "auth" {
                                        if success {
                                            tracing::info!(
                                                target: "strategy",
                                                "[PRIVATE_WS_AUTH_OK] host={}",
                                                host
                                            );
                                        } else {
                                            tracing::error!(
                                                target: "strategy",
                                                "[PRIVATE_WS_AUTH_FAIL] host={} ret_msg={}",
                                                host,
                                                ret_msg
                                            );
                                        }
                                    } else if op == "subscribe" {
                                        // Bybit may ack subscribe as one message or per-topic.
                                        let args = v
                                            .get("args")
                                            .and_then(|a| a.as_array())
                                            .cloned()
                                            .unwrap_or_default();
                                        let topics: Vec<&str> = if args.is_empty() {
                                            vec!["wallet", "position", "execution", "order"]
                                        } else {
                                            args.iter().filter_map(|x| x.as_str()).collect()
                                        };
                                        if success {
                                            for t in topics {
                                                if t == "execution"
                                                    || t == "order"
                                                    || t.starts_with("execution")
                                                    || t.starts_with("order")
                                                {
                                                    tracing::info!(
                                                        target: "strategy",
                                                        "[PRIVATE_WS_SUBSCRIBED] {}",
                                                        if t.starts_with("execution") {
                                                            "execution"
                                                        } else if t.starts_with("order") {
                                                            "order"
                                                        } else {
                                                            t
                                                        }
                                                    );
                                                }
                                            }
                                        } else {
                                            tracing::error!(
                                                target: "strategy",
                                                "[PRIVATE_WS_SUBSCRIBE_FAIL] host={} ret_msg={}",
                                                host,
                                                ret_msg
                                            );
                                        }
                                    }
                                    continue;
                                }
                                let ts = now_ms();
                                state.last_update_ts_ms.store(ts, Ordering::Relaxed);
                                if let Some(ref sm) = sequence_manager {
                                    if !recovery_reset_done
                                        && connected_at.elapsed() >= Duration::from_secs(5)
                                        && sm.state() != LedgerState::Nominal
                                    {
                                        sm.reset_nominal();
                                        recovery_reset_done = true;
                                        tracing::info!("[SEQUENCE] Recovery: 5s after connect → reset_nominal()");
                                    }
                                }
                                if topic == "wallet" {
                                    if let Some(arr) = v.get("data").and_then(|d| d.as_array()) {
                                        if let Some(acc) = arr.first().and_then(|o| o.as_object()) {
                                            let available: f64 = acc
                                                .get("totalAvailableBalance")
                                                .and_then(|x| x.as_str())
                                                .and_then(|s| s.parse().ok())
                                                .unwrap_or(0.0);
                                            let equity: f64 = acc
                                                .get("totalEquity")
                                                .and_then(|x| x.as_str())
                                                .and_then(|s| s.parse().ok())
                                                .unwrap_or(0.0);
                                            if first_wallet_after_connect {
                                                first_wallet_after_connect = false;
                                                let pend = shadow_ledger.pending_reserved_notional();
                                                shadow_ledger.reconcile_after_ws_reconnect(equity, available);
                                                tracing::info!(
                                                    "[WALLET_WS] first wallet after connect: shadow reconcile equity={:.4} available_ws={:.4} pending={:.4}",
                                                    equity,
                                                    available,
                                                    pend
                                                );
                                            } else {
                                                shadow_ledger.set_available(available);
                                            }
                                            state.equity_bits.store(equity.to_bits(), Ordering::Relaxed);
                                            if let Some(ref sm) = sequence_manager {
                                                sm.on_wallet_update_received();
                                            }
                                        }
                                    }
                                } else if topic == "order" || topic.starts_with("order.") {
                                    if let Some(arr) = v.get("data").and_then(|d| d.as_array()) {
                                        for item in arr {
                                            let obj = match item.as_object() {
                                                Some(o) => o,
                                                None => continue,
                                            };
                                            let symbol_bybit =
                                                obj.get("symbol").and_then(|s| s.as_str()).unwrap_or("");
                                            let order_id_str =
                                                obj.get("orderId").and_then(|o| o.as_str()).unwrap_or("");
                                            let status = obj
                                                .get("orderStatus")
                                                .and_then(|s| s.as_str())
                                                .unwrap_or("");
                                            let reduce = obj
                                                .get("reduceOnly")
                                                .and_then(|x| x.as_bool())
                                                .unwrap_or(false);
                                            let create_type = obj
                                                .get("createType")
                                                .and_then(|x| x.as_str())
                                                .unwrap_or("");
                                            if reduce
                                                && (status.eq_ignore_ascii_case("Filled")
                                                    || status.eq_ignore_ascii_case("PartiallyFilled"))
                                            {
                                                tracing::info!(
                                                    target: "strategy",
                                                    "[ORDER_WS_TP_MATCH] topic={} symbol={} orderId={} orderStatus={} createType={} reduceOnly=true local_rx_ms={} detection_source=ORDER_WS",
                                                    topic,
                                                    bybit_symbol_to_ours(symbol_bybit),
                                                    order_id_str,
                                                    status,
                                                    create_type,
                                                    now_ms()
                                                );
                                            }
                                        }
                                    }
                                } else if topic == "position" {
                                    if let Some(arr) = v.get("data").and_then(|d| d.as_array()) {
                                        let n: usize = arr
                                            .iter()
                                            .filter_map(|o| o.as_object())
                                            .filter(|o| {
                                                let size: f64 = o.get("size").and_then(|x| x.as_str()).and_then(|s| s.parse().ok()).unwrap_or(0.0);
                                                size != 0.0
                                            })
                                            .count();
                                        state.positions_count.store(n, Ordering::Relaxed);
                                    }
                                } else if topic == "execution"
                                    || topic.starts_with("execution.")
                                {
                                    if let Some(arr) = v.get("data").and_then(|d| d.as_array()) {
                                        let t0_fill = now_ms();
                                        let local_rx_ms = t0_fill;
                                        for item in arr {
                                            let obj = match item.as_object() {
                                                Some(o) => o,
                                                None => continue,
                                            };
                                            let category = obj.get("category").and_then(|c| c.as_str()).unwrap_or("");
                                            let exec_type = obj.get("execType").and_then(|e| e.as_str()).unwrap_or("");
                                            let order_type = obj.get("orderType").and_then(|e| e.as_str()).unwrap_or("");
                                            let symbol_bybit = obj.get("symbol").and_then(|s| s.as_str()).unwrap_or("");
                                            let symbol = bybit_symbol_to_ours(symbol_bybit);
                                            let order_id_str = obj.get("orderId").and_then(|o| o.as_str()).unwrap_or("");
                                            let exec_id_early = obj.get("execId").and_then(|x| x.as_str()).unwrap_or("");
                                            let exec_time_early = obj
                                                .get("execTime")
                                                .and_then(|x| {
                                                    x.as_str()
                                                        .and_then(|s| s.parse().ok())
                                                        .or_else(|| x.as_u64())
                                                })
                                                .unwrap_or(0);
                                            // Demo/mainnet: treat missing category as linear when topic is execution[.linear].
                                            let category_ok = category.eq_ignore_ascii_case("linear")
                                                || category.is_empty()
                                                    && (topic == "execution"
                                                        || topic.contains("linear"));
                                            tracing::info!(
                                                target: "strategy",
                                                "[PRIVATE_EXEC_WS_RX] topic={} symbol={} orderId={} execId={} execType={} orderType={} category={} execTime={} local_rx_ms={} category_ok={}",
                                                topic,
                                                symbol.as_str(),
                                                order_id_str,
                                                exec_id_early,
                                                exec_type,
                                                order_type,
                                                category,
                                                exec_time_early,
                                                local_rx_ms,
                                                category_ok
                                            );
                                            if category_ok && !order_id_str.is_empty() {
                                                if let Some(ref rtt) = order_rtt {
                                                    let order_status = obj
                                                        .get("orderStatus")
                                                        .and_then(|x| x.as_str())
                                                        .unwrap_or("");
                                                    let t2 = now_ms();
                                                    let rtt_event = if exec_type.eq_ignore_ascii_case("Trade") {
                                                        Some("Filled")
                                                    } else if order_status.eq_ignore_ascii_case("New") {
                                                        Some("New")
                                                    } else if order_status.eq_ignore_ascii_case("Cancelled")
                                                        || order_status.eq_ignore_ascii_case("Canceled")
                                                    {
                                                        Some("Cancelled")
                                                    } else if order_status.eq_ignore_ascii_case("Filled") {
                                                        Some("Filled")
                                                    } else {
                                                        None
                                                    };
                                                    if let Some(ev) = rtt_event {
                                                        if rtt
                                                            .on_ws_execution(
                                                                symbol.as_str(),
                                                                order_id_str,
                                                                t2,
                                                                ev,
                                                            )
                                                            .is_none()
                                                        {
                                                            tracing::debug!(
                                                                target: "strategy",
                                                                "[RTT_UNMATCHED] symbol={} order_id={} event={} — no pending record_sent",
                                                                symbol.as_str(),
                                                                order_id_str,
                                                                ev
                                                            );
                                                        }
                                                    }
                                                }
                                            }
                                            if tx_result.is_none() {
                                                continue;
                                            }
                                            if !category_ok || exec_type != "Trade" {
                                                continue;
                                            }
                                            let Some(ref tx) = tx_result else {
                                                continue;
                                            };
                                                let exec_price: f64 = obj
                                                    .get("execPrice")
                                                    .and_then(|x| x.as_str())
                                                    .and_then(|s| s.parse().ok())
                                                    .unwrap_or(0.0);
                                                let exec_qty_delta: f64 = obj
                                                    .get("execQty")
                                                    .and_then(|x| x.as_str())
                                                    .and_then(|s| s.parse().ok())
                                                    .unwrap_or(0.0);
                                                let exec_qty_cum: f64 = obj
                                                    .get("cumExecQty")
                                                    .and_then(|x| x.as_str())
                                                    .and_then(|s| s.parse().ok())
                                                    .unwrap_or(exec_qty_delta);
                                                let exec_id = obj.get("execId").and_then(|x| x.as_str()).unwrap_or("");
                                                let exec_value: f64 = obj
                                                    .get("execValue")
                                                    .and_then(|x| x.as_str())
                                                    .and_then(|s| s.parse().ok())
                                                    .unwrap_or(exec_price * exec_qty_delta);
                                                if let Some(ref sm) = sequence_manager {
                                                    if let Some(cross_seq) = parse_cross_seq(obj) {
                                                        sm.notify_exchange_seq(cross_seq);
                                                    }
                                                }
                                                let dedup_key =
                                                    crate::execution_dedup::fill_dedup_key(order_id_str, exec_qty_cum);
                                                if fill_event_dedup.is_seen(&dedup_key) {
                                                    tracing::warn!(
                                                        target: "alerts",
                                                        "[EXEC_DEDUP] duplicate fill ignored execId={} key={}",
                                                        exec_id,
                                                        dedup_key
                                                    );
                                                    continue;
                                                }
                                                if order_type.eq_ignore_ascii_case("Limit") {
                                                    if let Some(ref tx_m) = tx_maker_fill {
                                                        let ts_ms = obj
                                                            .get("execTime")
                                                            .and_then(|x| {
                                                                x.as_str()
                                                                    .and_then(|s| s.parse().ok())
                                                                    .or_else(|| x.as_u64())
                                                            })
                                                            .unwrap_or(0);
                                                        let order_link_id = obj
                                                            .get("orderLinkId")
                                                            .and_then(|x| x.as_str())
                                                            .filter(|s| !s.is_empty())
                                                            .map(|s| {
                                                                copy_str_stack::<MAX_ORDER_LINK_ID_LEN>(s)
                                                            });
                                                        let ev = MakerFillEvent {
                                                            symbol: symbol_buf(symbol.as_str()),
                                                            order_id: order_id_buf(order_id_str),
                                                            order_link_id,
                                                            fill_price: exec_price,
                                                            fill_qty: exec_qty_delta,
                                                            cum_qty: exec_qty_cum,
                                                            exec_id: copy_str_stack::<MAX_EXEC_ID_LEN>(exec_id),
                                                            ts_ms,
                                                        };
                                                        if let Err(e) = tx_m.try_send(ev) {
                                                            tracing::warn!(
                                                                "[WS_MAKER_FILL_DROP] {}: {:?}",
                                                                symbol.as_str(),
                                                                e
                                                            );
                                                        }
                                                    }
                                                }
                                                let is_maker = obj
                                                    .get("isMaker")
                                                    .and_then(|x| x.as_bool());
                                                let exec_fee = obj
                                                    .get("execFee")
                                                    .and_then(|x| {
                                                        x.as_str()
                                                            .and_then(|s| s.parse().ok())
                                                            .or_else(|| x.as_f64())
                                                    });
                                                let fee_rate = obj.get("feeRate").and_then(|x| {
                                                    x.as_str()
                                                        .and_then(|s| s.parse().ok())
                                                        .or_else(|| x.as_f64())
                                                });
                                                let exec_time_ms = obj
                                                    .get("execTime")
                                                    .and_then(|x| {
                                                        x.as_str()
                                                            .and_then(|s| s.parse().ok())
                                                            .or_else(|| x.as_u64())
                                                    })
                                                    .unwrap_or(0);
                                                let tif = obj
                                                    .get("timeInForce")
                                                    .and_then(|x| x.as_str())
                                                    .unwrap_or("")
                                                    .to_string();
                                                let side = obj
                                                    .get("side")
                                                    .and_then(|x| x.as_str())
                                                    .unwrap_or("")
                                                    .to_string();
                                                let liq = crate::fee_bps::liquidity_from_is_maker(is_maker);
                                                crate::v3_fee_aware_be::observe_fill_fee_rate_for_symbol(
                                                    symbol.as_str(),
                                                    is_maker,
                                                    fee_rate,
                                                    exec_fee,
                                                    exec_price,
                                                    exec_qty_delta,
                                                );
                                                let truth = crate::sentinel_types::ExecFillTruth {
                                                    exec_id: exec_id.to_string(),
                                                    exec_time_ms,
                                                    is_maker,
                                                    exec_fee,
                                                    fee_rate,
                                                    order_type: order_type.to_string(),
                                                    time_in_force: tif,
                                                    side: side.clone(),
                                                };
                                                // Persist exchange-truth ledger row (best-effort).
                                                {
                                                    use crate::execution_ledger::{
                                                        row_fee_bps, ExecutionLedger, ExecutionLedgerRow,
                                                    };
                                                    let row = ExecutionLedgerRow {
                                                        strategy: String::new(),
                                                        setup_id: String::new(),
                                                        symbol: symbol.clone(),
                                                        side: side.clone(),
                                                        order_id: order_id_str.to_string(),
                                                        exec_id: exec_id.to_string(),
                                                        exec_time_ms,
                                                        leg: "EXEC".into(),
                                                        price: exec_price,
                                                        qty: exec_qty_delta,
                                                        is_maker,
                                                        exec_fee,
                                                        order_type: order_type.to_string(),
                                                        time_in_force: truth.time_in_force.clone(),
                                                        fee_bps: row_fee_bps(
                                                            exec_price,
                                                            exec_qty_delta,
                                                            exec_fee,
                                                        ),
                                                        liquidity: liq.to_string(),
                                                    };
                                                    let _ = ExecutionLedger::new(
                                                        ExecutionLedger::default_path(),
                                                    )
                                                    .append(&row);
                                                    tracing::info!(
                                                        target: "strategy",
                                                        "[EXEC_TRUTH] symbol={} orderId={} execId={} isMaker={:?} execFee={:?} orderType={} tif={} liquidity={}",
                                                        symbol.as_str(),
                                                        order_id_str,
                                                        exec_id,
                                                        is_maker,
                                                        exec_fee,
                                                        order_type,
                                                        truth.time_in_force,
                                                        liq
                                                    );
                                                }
                                                shadow_ledger.remove_pending(order_id_str);
                                                shadow_ledger.confirm_fill(exec_value);
                                                // execType=Trade → Strategy `handle_gateway_result(Filled)`:
                                                // при открытой позиции и orderId ≠ open_order_id — reduce (TP/SL); subtract_exposure там.
                                                let ws_push_ok = push_gateway_result_ws_try(
                                                    tx,
                                                    GatewayResult::Filled {
                                                        symbol: symbol_buf(symbol.as_str()),
                                                        fill_price: exec_price,
                                                        fill_size_delta: exec_qty_delta,
                                                        fill_size_cum: exec_qty_cum,
                                                        order_id: order_id_buf(order_id_str),
                                                        v3_fill_meta: None,
                                                        exec_truth: Some(truth),
                                                    },
                                                    risk_emergency.as_ref(),
                                                    &mut ws_result_drop_streak,
                                                    ws_result_drop_panic_threshold,
                                                    exec_id,
                                                    symbol.as_str(),
                                                );
                                                if ws_push_ok {
                                                    fill_event_dedup.mark_seen(&dedup_key);
                                                }
                                                // IOC WS fast-fill: разбудить IOC handler в gateway (bypass REST polling).
                                                // Ключ = orderLinkId, который gateway регистрирует ДО отправки REST.
                                                if let Some(ref waiters) = ioc_fill_waiters {
                                                    let link_id = obj
                                                        .get("orderLinkId")
                                                        .and_then(|x| x.as_str())
                                                        .filter(|s| !s.is_empty())
                                                        .unwrap_or("");
                                                    if !link_id.is_empty() {
                                                        if let Some((_, ioc_tx)) =
                                                            waiters.remove(link_id)
                                                        {
                                                            let _ = ioc_tx.send((
                                                                exec_price,
                                                                exec_qty_delta,
                                                                exec_qty_cum,
                                                            ));
                                                            tracing::debug!(
                                                                target: "strategy",
                                                                "[IOC_WS_NOTIFY] {} link={} px={:.4} delta={:.4} cum={:.4}",
                                                                symbol.as_str(),
                                                                link_id,
                                                                exec_price,
                                                                exec_qty_delta,
                                                                exec_qty_cum
                                                            );
                                                        }
                                                    }
                                                }
                                        }
                                        if tx_result.is_some() {
                                            let fill_to_ledger_ms = now_ms().saturating_sub(t0_fill);
                                            if fill_to_ledger_ms > 15 {
                                                tracing::warn!("[FILL_LATENCY] WS fill to Shadow Ledger {} ms > 15 ms (DoD)", fill_to_ledger_ms);
                                            }
                                            if !arr.is_empty() {
                                                tracing::debug!("[FILL_LATENCY] fill_to_ledger_ms={} (DoD < 15 ms)", fill_to_ledger_ms);
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        Ok(Message::Ping(data)) => {
                            let _ = write.send(Message::Pong(data)).await;
                        }
                        Ok(Message::Pong(_)) => {}
                        Err(e) => {
                            tracing::warn!("[WALLET_WS] read error: {}", e);
                            if let Some(ref sm) = sequence_manager {
                                sm.set_connection_lost();
                            }
                            break 'ws_read;
                        }
                        Ok(Message::Close(_)) => {
                            if let Some(ref sm) = sequence_manager {
                                sm.set_connection_lost();
                            }
                            break 'ws_read;
                        }
                        Ok(Message::Frame(_)) | _ => {}
                            }
                        }
                        _ = ping_interval.tick() => {
                            let ping = serde_json::json!({"op": "ping"});
                            if write.send(Message::Text(ping.to_string())).await.is_err() {
                                tracing::warn!("[WALLET_WS] periodic ping send failed");
                                break 'ws_read;
                            }
                        }
                    }
                }
                if let Some(ref t) = tx_reconcile_wake {
                    let _ = t.try_send(());
                }
                if let Some(ref sm) = sequence_manager {
                    sm.set_connection_lost();
                }
                tokio::time::sleep(Duration::from_millis(RECONNECT_DELAY_MS)).await;
            }
            Err(e) => {
                tracing::warn!("[WALLET_WS] connect error: {}", e);
                tokio::time::sleep(Duration::from_millis(connect_fail_backoff_ms)).await;
                connect_fail_backoff_ms = connect_fail_backoff_ms
                    .saturating_mul(2)
                    .min(RECONNECT_BACKOFF_MAX_MS);
            }
        }
    }
}

/// Запускает фоновую задачу: приватный WS wallet+position+execution, обновление ShadowLedger и state.
/// TZ 5.1: при филле парсим crossSeq и уведомляем SequenceManager; при обрыве WS — set_connection_lost (**DEGRADED**); wallet → NOMINAL.
pub fn spawn_wallet_position_ws(
    api_key: String,
    api_secret: String,
    testnet: bool,
    demo: bool,
    shadow_ledger: Arc<ShadowLedger>,
    state: Arc<WalletPositionState>,
    tx_result: Option<flume::Sender<GatewayResult>>,
    sequence_manager: Option<Arc<SequenceManager>>,
    fill_event_dedup: Arc<FillEventDedup>,
    risk_emergency: Option<RiskEmergencyHandle>,
    ws_result_drop_panic_threshold: u32,
    tx_maker_fill: Option<flume::Sender<MakerFillEvent>>,
    tx_reconcile_wake: Option<flume::Sender<()>>,
    order_rtt: Option<Arc<OrderRttTracker>>,
    ioc_fill_waiters: Option<Arc<IocFillWaiters>>,
) {
    tokio::spawn(async move {
        run_private_ws_loop(
            api_key,
            api_secret,
            testnet,
            demo,
            shadow_ledger,
            state,
            tx_result,
            sequence_manager,
            fill_event_dedup,
            risk_emergency,
            ws_result_drop_panic_threshold,
            tx_maker_fill,
            tx_reconcile_wake,
            order_rtt,
            ioc_fill_waiters,
        )
        .await
    });
    tracing::info!(
        "[WALLET_WS] private wallet+position+execution stream started url={} (stale > {}s → EmergencyOnly)",
        ws_private_url(testnet, demo),
        WALLET_STALE_MS / 1000
    );
}

#[cfg(test)]
mod private_ws_endpoint_tests {
    use super::*;

    #[test]
    fn demo_uses_stream_demo_not_testnet_or_main() {
        assert_eq!(
            ws_private_url(false, true),
            "wss://stream-demo.bybit.com/v5/private"
        );
        assert_eq!(
            ws_private_url(true, true),
            "wss://stream-demo.bybit.com/v5/private",
            "demo must win over testnet flag"
        );
        assert_eq!(
            ws_private_url(true, false),
            "wss://stream-testnet.bybit.com/v5/private"
        );
        assert_eq!(
            ws_private_url(false, false),
            "wss://stream.bybit.com/v5/private"
        );
    }
}
