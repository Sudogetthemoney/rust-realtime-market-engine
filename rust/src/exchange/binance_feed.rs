//! Binance WebSocket: глобальные импульсы BTC/ETH + per-symbol aggTrade (окно 500 ms) для Lead–Lag.
//! Отдельный Tokio task; ядро стратегии только читает `Arc<BinanceLeadLagState>` (Mutex на окно — только в этом task).

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::{connect_async, tungstenite::Message};

use crate::strategy::momentum_v3_no_trade_diag::V3NoTradeDiagInner;

const BINANCE_WS_BASE: &str = "wss://stream.binance.com:9443/stream?streams=";
const TOXIC_WINDOW_MS: u64 = 500;
const MAX_STREAMS_PER_CONN: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BinanceLeadLagImpulse {
    PumpLong,
    DumpShort,
}

pub struct BinanceLeadLagState {
    kind: AtomicU8,
    ts_ms: AtomicU64,
    sell_vol_btc_500ms_bits: AtomicU64,
    sell_vol_eth_500ms_bits: AtomicU64,
    /// Индекс = позиция в `ccxt_symbols` / chunk streams.
    per_symbol: Vec<Mutex<CvdWindow>>,
    /// Символы в том же порядке (формат ccxt).
    pub ccxt_symbols: Vec<String>,
    /// Ключ потока без @aggTrade, lower (btcusdt).
    stream_keys: Vec<String>,
}

impl Default for BinanceLeadLagState {
    fn default() -> Self {
        Self {
            kind: AtomicU8::new(0),
            ts_ms: AtomicU64::new(0),
            sell_vol_btc_500ms_bits: AtomicU64::new(0),
            sell_vol_eth_500ms_bits: AtomicU64::new(0),
            per_symbol: Vec::new(),
            ccxt_symbols: Vec::new(),
            stream_keys: Vec::new(),
        }
    }
}

impl BinanceLeadLagState {
    pub fn new() -> Self {
        Self::default()
    }

    /// Полная вселенная для per-symbol aggTrade + глобальные BTC/ETH окна.
    pub fn from_trading_universe(ccxt_symbols: Vec<String>, momentum_window_ms: u64) -> Self {
        let w = momentum_window_ms.max(100);
        let mut stream_keys = Vec::with_capacity(ccxt_symbols.len());
        let mut filtered_ccxt = Vec::with_capacity(ccxt_symbols.len());
        for s in ccxt_symbols {
            if let Some(k) = ccxt_to_binance_lower(&s) {
                stream_keys.push(k);
                filtered_ccxt.push(s);
            }
        }
        let per_symbol: Vec<Mutex<CvdWindow>> = (0..filtered_ccxt.len())
            .map(|_| Mutex::new(CvdWindow::new(w)))
            .collect();
        Self {
            kind: AtomicU8::new(0),
            ts_ms: AtomicU64::new(0),
            sell_vol_btc_500ms_bits: AtomicU64::new(0),
            sell_vol_eth_500ms_bits: AtomicU64::new(0),
            per_symbol,
            ccxt_symbols: filtered_ccxt,
            stream_keys,
        }
    }

    #[inline]
    pub fn index_for_ccxt(&self, sym: &str) -> Option<usize> {
        self.ccxt_symbols.iter().position(|s| s == sym)
    }

    pub fn current_impulse(&self, now_ms: u64, ttl_ms: u64) -> Option<BinanceLeadLagImpulse> {
        let k = self.kind.load(Ordering::Relaxed);
        let ts = self.ts_ms.load(Ordering::Relaxed);
        if k == 0 || ts == 0 || now_ms.saturating_sub(ts) > ttl_ms {
            return None;
        }
        match k {
            1 => Some(BinanceLeadLagImpulse::PumpLong),
            2 => Some(BinanceLeadLagImpulse::DumpShort),
            _ => None,
        }
    }

    #[inline]
    pub fn sell_volume_btc_500ms(&self) -> f64 {
        f64::from_bits(self.sell_vol_btc_500ms_bits.load(Ordering::Relaxed))
    }

    #[inline]
    pub fn sell_volume_eth_500ms(&self) -> f64 {
        f64::from_bits(self.sell_vol_eth_500ms_bits.load(Ordering::Relaxed))
    }

    fn set_impulse(&self, impulse: BinanceLeadLagImpulse, ts_ms: u64) {
        let k = match impulse {
            BinanceLeadLagImpulse::PumpLong => 1u8,
            BinanceLeadLagImpulse::DumpShort => 2u8,
        };
        self.kind.store(k, Ordering::Relaxed);
        self.ts_ms.store(ts_ms, Ordering::Relaxed);
    }

    fn set_sell_vol_500ms(&self, btc: f64, eth: f64) {
        self.sell_vol_btc_500ms_bits
            .store(btc.to_bits(), Ordering::Relaxed);
        self.sell_vol_eth_500ms_bits
            .store(eth.to_bits(), Ordering::Relaxed);
    }

    /// Если моментум Binance за окно против направления входа на Bybit — вернуть (bybit_dir, binance_dir) для лога.
    pub fn entry_blocked_by_momentum(
        &self,
        ccxt_idx: Option<usize>,
        bybit_long: bool,
        now_ms: u64,
        dominance: f64,
    ) -> Option<(&'static str, &'static str)> {
        let idx = ccxt_idx?;
        let m = self.per_symbol.get(idx)?;
        let mut win = m.lock().ok()?;
        let (buy, sell) = win.net_volumes(now_ms);
        let total = buy + sell;
        if total < 1e-9 {
            return None;
        }
        let r = (buy - sell).abs() / total;
        if r < dominance {
            return None;
        }
        let bn_long = buy > sell;
        if bybit_long && !bn_long {
            return Some(("LONG", "SHORT"));
        }
        if !bybit_long && bn_long {
            return Some(("SHORT", "LONG"));
        }
        None
    }
}

/// Bybit/ccxt `BASE/USDT:USDT` → `baseusdt` для spot stream (нижний регистр).
pub fn ccxt_to_binance_lower(symbol_ccxt: &str) -> Option<String> {
    let base = symbol_ccxt.split('/').next()?.trim();
    let base = base.split(':').next()?.trim();
    if base.is_empty() {
        return None;
    }
    Some(format!("{}usdt", base.to_lowercase()))
}

struct TradePoint {
    ts_ms: u64,
    qty: f64,
    is_buy: bool,
}

struct CvdWindow {
    window_ms: u64,
    trades: VecDeque<TradePoint>,
    buy_vol: f64,
    sell_vol: f64,
}

impl CvdWindow {
    fn new(window_ms: u64) -> Self {
        Self {
            window_ms,
            trades: VecDeque::new(),
            buy_vol: 0.0,
            sell_vol: 0.0,
        }
    }

    fn push(&mut self, ts_ms: u64, qty: f64, is_buy: bool) {
        self.trades.push_back(TradePoint { ts_ms, qty, is_buy });
        if is_buy {
            self.buy_vol += qty;
        } else {
            self.sell_vol += qty;
        }
        self.prune(ts_ms);
    }

    fn prune(&mut self, now_ms: u64) {
        let cutoff = now_ms.saturating_sub(self.window_ms);
        while self.trades.front().is_some_and(|f| f.ts_ms < cutoff) {
            if let Some(t) = self.trades.pop_front() {
                if t.is_buy {
                    self.buy_vol -= t.qty;
                } else {
                    self.sell_vol -= t.qty;
                }
            } else {
                break;
            }
        }
    }

    fn net_volumes(&mut self, now_ms: u64) -> (f64, f64) {
        self.prune(now_ms);
        (self.buy_vol, self.sell_vol)
    }
}

fn stream_key_from_combined(stream: &str) -> Option<&str> {
    stream.split('@').next()
}

pub async fn run_binance_feed(
    config: Arc<crate::config::Config>,
    state: Arc<BinanceLeadLagState>,
    v3_no_trade_diag: Option<Arc<V3NoTradeDiagInner>>,
) {
    tracing::info!("[STARTUP] Initializing Binance Lead-Lag feed...");
    if !config.binance_lead_lag_enabled {
        tracing::info!("[BINANCE_LEAD_LAG] disabled");
        return;
    }

    let window_ms = config.binance_lead_lag_window_ms;
    let threshold_btc = config.binance_lead_lag_volume_btc_threshold;
    let threshold_eth = config.binance_lead_lag_volume_eth_threshold;

    let mut chunks: Vec<Vec<(usize, String)>> = Vec::new();
    let mut cur: Vec<(usize, String)> = Vec::new();
    for (i, key) in state.stream_keys.iter().enumerate() {
        let suf = format!("{}@aggTrade", key);
        if cur.len() >= MAX_STREAMS_PER_CONN {
            chunks.push(std::mem::take(&mut cur));
        }
        cur.push((i, suf));
    }
    if !cur.is_empty() {
        chunks.push(cur);
    }

    let global_chunk: Vec<(usize, String)> = vec![
        (usize::MAX, "btcusdt@aggTrade".to_string()),
        (usize::MAX, "ethusdt@aggTrade".to_string()),
    ];

    let state_g = state.clone();
    let v3_g = v3_no_trade_diag.clone();
    tokio::spawn(async move {
        loop {
            let _ = run_global_chunk(
                &state_g,
                window_ms,
                threshold_btc,
                threshold_eth,
                &global_chunk,
                v3_g.clone(),
            )
            .await;
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });

    for chunk in chunks {
        let st = state.clone();
        tokio::spawn(async move {
            loop {
                let _ = run_symbol_chunk(&st, &chunk).await;
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        });
    }
}

async fn run_global_chunk(
    state: &BinanceLeadLagState,
    window_ms: u64,
    threshold_btc: f64,
    threshold_eth: f64,
    chunk: &[(usize, String)],
    v3_diag: Option<Arc<V3NoTradeDiagInner>>,
) -> Result<(), String> {
    if let Some(d) = v3_diag.as_deref() {
        d.binance_ws_alive.store(false, Ordering::Relaxed);
    }
    let url = build_url(chunk);
    let (ws, _) = connect_async(&url).await.map_err(|e| e.to_string())?;
    let (mut write, mut read) = ws.split();
    tracing::info!("[BINANCE_LEAD_LAG] connected global chunk: {}", url);
    if let Some(d) = v3_diag.as_deref() {
        d.binance_ws_alive.store(true, Ordering::Relaxed);
    }

    let mut btc_window = CvdWindow::new(window_ms);
    let mut eth_window = CvdWindow::new(window_ms);
    let mut btc_window_500 = CvdWindow::new(TOXIC_WINDOW_MS);
    let mut eth_window_500 = CvdWindow::new(TOXIC_WINDOW_MS);

    while let Some(msg) = read.next().await {
        let msg = match msg {
            Ok(Message::Text(t)) => t,
            Ok(Message::Ping(data)) => {
                let _ = write.send(Message::Pong(data)).await;
                continue;
            }
            Ok(Message::Pong(_)) | Ok(Message::Close(_)) => continue,
            Ok(_) => continue,
            Err(e) => {
                if let Some(d) = v3_diag.as_deref() {
                    d.binance_ws_alive.store(false, Ordering::Relaxed);
                }
                return Err(e.to_string());
            }
        };

        let v: serde_json::Value = match serde_json::from_str(&msg) {
            Ok(x) => x,
            Err(_) => continue,
        };
        let data = match v.get("data") {
            Some(d) => d,
            None => continue,
        };
        let stream = v.get("stream").and_then(|s| s.as_str()).unwrap_or("");
        let symbol = data.get("s").and_then(|s| s.as_str()).unwrap_or("");
        let ts_ms = data
            .get("E")
            .or(data.get("T"))
            .and_then(|x| x.as_u64())
            .unwrap_or(0);
        let qty: f64 = data
            .get("q")
            .and_then(|q| q.as_str().and_then(|s| s.parse().ok()))
            .unwrap_or(0.0);
        let is_buyer_maker = data.get("m").and_then(|m| m.as_bool()).unwrap_or(false);
        let is_buy_taker = !is_buyer_maker;

        if qty <= 0.0 {
            continue;
        }

        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        if stream.contains("btcusdt") || symbol.eq_ignore_ascii_case("BTCUSDT") {
            btc_window.push(ts_ms, qty, is_buy_taker);
            btc_window_500.push(ts_ms, qty, is_buy_taker);
            let (buy, sell) = btc_window.net_volumes(now_ms);
            let (_, sell_500) = btc_window_500.net_volumes(now_ms);
            state.set_sell_vol_500ms(sell_500, state.sell_volume_eth_500ms());
            let cvd_buy = buy - sell;
            let cvd_sell = sell - buy;
            if cvd_buy >= threshold_btc {
                state.set_impulse(BinanceLeadLagImpulse::PumpLong, now_ms);
            } else if cvd_sell >= threshold_btc {
                state.set_impulse(BinanceLeadLagImpulse::DumpShort, now_ms);
            }
        } else if stream.contains("ethusdt") || symbol.eq_ignore_ascii_case("ETHUSDT") {
            eth_window.push(ts_ms, qty, is_buy_taker);
            eth_window_500.push(ts_ms, qty, is_buy_taker);
            let (buy, sell) = eth_window.net_volumes(now_ms);
            let (_, sell_500) = eth_window_500.net_volumes(now_ms);
            state.set_sell_vol_500ms(state.sell_volume_btc_500ms(), sell_500);
            let cvd_buy = buy - sell;
            let cvd_sell = sell - buy;
            if cvd_buy >= threshold_eth {
                state.set_impulse(BinanceLeadLagImpulse::PumpLong, now_ms);
            } else if cvd_sell >= threshold_eth {
                state.set_impulse(BinanceLeadLagImpulse::DumpShort, now_ms);
            }
        }
    }
    if let Some(d) = v3_diag.as_deref() {
        d.binance_ws_alive.store(false, Ordering::Relaxed);
    }
    Ok(())
}

async fn run_symbol_chunk(
    state: &BinanceLeadLagState,
    chunk: &[(usize, String)],
) -> Result<(), String> {
    let url = build_url(chunk);
    let (ws, _) = connect_async(&url).await.map_err(|e| e.to_string())?;
    let (mut write, mut read) = ws.split();
    tracing::info!(
        "[BINANCE_LEAD_LAG] connected per-symbol chunk ({} streams)",
        chunk.len()
    );

    while let Some(msg) = read.next().await {
        let msg = match msg {
            Ok(Message::Text(t)) => t,
            Ok(Message::Ping(data)) => {
                let _ = write.send(Message::Pong(data)).await;
                continue;
            }
            Ok(Message::Pong(_)) | Ok(Message::Close(_)) => continue,
            Ok(_) => continue,
            Err(e) => return Err(e.to_string()),
        };

        let v: serde_json::Value = match serde_json::from_str(&msg) {
            Ok(x) => x,
            Err(_) => continue,
        };
        let stream = v.get("stream").and_then(|s| s.as_str()).unwrap_or("");
        let data = match v.get("data") {
            Some(d) => d,
            None => continue,
        };
        let key = match stream_key_from_combined(stream) {
            Some(k) => k,
            None => continue,
        };
        let idx = state.stream_keys.iter().position(|k| k == key);
        let idx = match idx {
            Some(i) => i,
            None => continue,
        };
        let ts_ms = data
            .get("E")
            .or(data.get("T"))
            .and_then(|x| x.as_u64())
            .unwrap_or(0);
        let qty: f64 = data
            .get("q")
            .and_then(|q| q.as_str().and_then(|s| s.parse().ok()))
            .unwrap_or(0.0);
        let is_buyer_maker = data.get("m").and_then(|m| m.as_bool()).unwrap_or(false);
        let is_buy_taker = !is_buyer_maker;
        if qty <= 0.0 {
            continue;
        }
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        if let Some(m) = state.per_symbol.get(idx) {
            if let Ok(mut g) = m.lock() {
                g.push(ts_ms, qty, is_buy_taker);
                let _ = g.net_volumes(now_ms);
            }
        }
    }
    Ok(())
}

fn build_url(chunk: &[(usize, String)]) -> String {
    let joined = chunk
        .iter()
        .map(|(_, s)| s.as_str())
        .collect::<Vec<_>>()
        .join("/");
    format!("{}{}", BINANCE_WS_BASE, joined)
}
