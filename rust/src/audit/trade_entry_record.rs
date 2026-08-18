//! P5-1: структурированная запись момента входа (JSONL).

use serde::{Deserialize, Serialize};

/// Полный контекст в момент открытия позиции.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeEntryRecord {
    pub ts_ms: u64,
    pub ts_utc: String,
    pub symbol: String,
    pub strategy: String,
    pub direction: String,
    pub order_link_id: String,
    pub entry_price: f64,
    pub fill_price: f64,
    pub slippage_pct: f64,
    pub contracts: f64,
    pub notional_usdt: f64,
    pub leverage: f64,
    pub execution_mode: String,
    pub fill_latency_ms: u64,
    pub sl_price: f64,
    pub sl_pct: f64,
    pub tp0_price: f64,
    pub tp1_price: f64,
    pub tp2_price: f64,
    pub rr_ratio: f64,
    pub obi: f64,
    pub vpin: f64,
    pub ofi: f64,
    pub atr: f64,
    pub atr_pct: f64,
    pub spread_pct: f64,
    pub btc_atr_pct: f64,
    pub regime: String,
    pub cancel_rate: f64,
    pub volume_24h_usdt: f64,
    pub confidence_score: u8,
    pub sizing_method: String,
    pub equity_at_open: f64,
    pub open_positions_count: u8,
    pub rolling_win_rate: f64,
}
