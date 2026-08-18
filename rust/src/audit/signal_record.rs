//! P5-3: запись сигналов (включая заблокированные) для последующего анализа.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SignalOutcome {
    Entered,
    Blocked,
    Skipped,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignalRecord {
    pub signal_id: u64,
    pub ts_ms: u64,
    pub ts_utc: String,
    pub symbol: String,
    pub strategy: String,
    pub direction: String,
    pub outcome: SignalOutcome,
    pub block_reason: Option<String>,
    pub price: f64,
    pub obi: f64,
    pub vpin: f64,
    pub ofi: f64,
    pub atr: f64,
    pub spread_pct: f64,
    pub cancel_rate: f64,
    pub regime: String,
    pub btc_atr_pct: f64,
    pub volume_24h_usdt: f64,
    pub confidence_score: u8,
    pub price_1m: Option<f64>,
    pub price_5m: Option<f64>,
    pub price_15m: Option<f64>,
    pub hypothetical_pnl_1m_pct: Option<f64>,
    pub hypothetical_pnl_5m_pct: Option<f64>,
    pub hypothetical_pnl_15m_pct: Option<f64>,
}
