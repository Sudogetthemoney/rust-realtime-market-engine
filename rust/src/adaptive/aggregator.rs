//! Adaptive Layer Phase 1 — накопление закрытых сделок (ring buffer).
//!
//! Design doc v0.2 §A (scope hybrid):
//! - Один `VecDeque` global-scope (все MOMENTUM_V2), cap = 100.
//! - По одному `VecDeque` на символ, cap = 50.
//! - TTL = 72h, применяется на этапе выборки (не на push), чтобы старые записи могли уйти естественно.

use std::collections::{HashMap, VecDeque};

use crate::audit::trade_exit_record::TradeExitRecord;

pub const DEFAULT_GLOBAL_CAP: usize = 100;
pub const DEFAULT_SYMBOL_CAP: usize = 50;
pub const DEFAULT_TTL_MS: u64 = 72 * 60 * 60 * 1000; // 72h

/// Ring-buffer хранилище сделок для Adaptive Layer.
///
/// Не thread-safe само по себе — защищается `RwLock` на уровне `AdaptiveLayer`.
#[derive(Debug)]
pub struct TradeAggregator {
    global: VecDeque<TradeExitRecord>,
    per_symbol: HashMap<String, VecDeque<TradeExitRecord>>,
    global_cap: usize,
    symbol_cap: usize,
    /// Монотонный счётчик успешно принятых сделок (только для MOMENTUM_V2).
    accepted_count: u64,
}

impl Default for TradeAggregator {
    fn default() -> Self {
        Self::new(DEFAULT_GLOBAL_CAP, DEFAULT_SYMBOL_CAP)
    }
}

impl TradeAggregator {
    pub fn new(global_cap: usize, symbol_cap: usize) -> Self {
        Self {
            global: VecDeque::with_capacity(global_cap.max(1)),
            per_symbol: HashMap::new(),
            global_cap: global_cap.max(1),
            symbol_cap: symbol_cap.max(1),
            accepted_count: 0,
        }
    }

    /// Добавить одну запись. Phase 1: принимаем только `strategy == "MOMENTUM_V2"`.
    pub fn push(&mut self, rec: &TradeExitRecord) {
        if rec.strategy != "MOMENTUM_V2" {
            return;
        }
        if self.global.len() >= self.global_cap {
            self.global.pop_front();
        }
        self.global.push_back(rec.clone());
        let bucket = self
            .per_symbol
            .entry(rec.symbol.clone())
            .or_insert_with(|| VecDeque::with_capacity(self.symbol_cap));
        if bucket.len() >= self.symbol_cap {
            bucket.pop_front();
        }
        bucket.push_back(rec.clone());
        self.accepted_count = self.accepted_count.saturating_add(1);
    }

    #[inline]
    pub fn accepted_count(&self) -> u64 {
        self.accepted_count
    }

    #[inline]
    pub fn global_len(&self) -> usize {
        self.global.len()
    }

    #[inline]
    pub fn symbol_len(&self, symbol: &str) -> usize {
        self.per_symbol.get(symbol).map(|q| q.len()).unwrap_or(0)
    }

    /// Возвращает ссылки на глобальное окно (в хронологическом порядке).
    pub fn global_window(&self) -> Vec<&TradeExitRecord> {
        self.global.iter().collect()
    }

    /// Ссылки на per-symbol окно; если символ неизвестен — пустой вектор.
    pub fn symbol_window(&self, symbol: &str) -> Vec<&TradeExitRecord> {
        self.per_symbol
            .get(symbol)
            .map(|q| q.iter().collect())
            .unwrap_or_default()
    }

    /// Список всех символов, по которым есть хотя бы одна запись.
    pub fn symbols(&self) -> Vec<String> {
        self.per_symbol.keys().cloned().collect()
    }

    /// Доля свежих записей (TTL) в окне.
    pub fn fresh_frac(records: &[&TradeExitRecord], now_ms: u64, ttl_ms: u64) -> f64 {
        if records.is_empty() {
            return 0.0;
        }
        let fresh = records
            .iter()
            .filter(|r| now_ms.saturating_sub(r.ts_ms) <= ttl_ms)
            .count();
        fresh as f64 / records.len() as f64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk(symbol: &str, strategy: &str, ts_ms: u64) -> TradeExitRecord {
        TradeExitRecord {
            ts_ms,
            ts_utc: "".into(),
            symbol: symbol.into(),
            strategy: strategy.into(),
            direction: "LONG".into(),
            order_link_id: "o".into(),
            entry_price: 100.0,
            exit_price: 101.0,
            contracts: 1.0,
            contracts_opened_max: 1.0,
            notional_usdt: 100.0,
            hold_duration_ms: 1000,
            pnl_usdt: 0.0,
            pnl_pct: 0.0,
            is_win: true,
            exit_reason: "TP0".into(),
            close_reason_resolved: "TP0".into(),
            lifecycle_label: "OPEN->TP0".into(),
            realized_r: None,
            tp0_hit: false,
            tp1_hit: false,
            tp2_hit: false,
            max_unrealized_pct: 0.0,
            max_adverse_pct: 0.0,
            obi_at_exit: 0.0,
            vpin_at_exit: 0.0,
            atr_at_exit: 0.0,
            spread_pct_at_exit: 0.0,
            regime_at_exit: "".into(),
            sl_price_final: 0.0,
            sl_updates_count: 0,
            be_triggered: false,
            entry_obi: 0.0,
            entry_vpin: 0.0,
            entry_confidence_score: 0,
            entry_ts_ms: 0,
            tp0_fill_ts_ms: None,
            tp_ceilings_at_open_pct: None,
            highest_tp_hit: None,
            momentum_v2_param_source: None,
            momentum_v2_open_mode: None,
            momentum_v2_used_adaptive_toxic: None,
            momentum_v2_used_adaptive_tp: None,
            momentum_v2_open_toxic_threshold_pct: None,
            momentum_v2_open_tp0_pct: None,
            momentum_v2_open_tp1_pct: None,
            momentum_v2_open_tp2_pct: None,
            pnl_estimated: None,
            smart_trail_confirmed: false,
            smart_trail_update_count: 0,
            smart_trail_last_confirmed_sl: None,
            smart_trail_activation_r_observed: None,
            entry_order_type: None,
            entry_liquidity: None,
            entry_fee_mode: None,
            entry_fee_bps_est: None,
            entry_spread_savings_bps: None,
            limit_queue_wait_ms: None,
            limit_fill_ratio: None,
            signal_to_fill_ms: None,
            momentum_v3_requotes_used: None,
            momentum_v3_intended_limit_price: None,
            momentum_v3_signal_mid_price: None,
            entry_improvement_bps_vs_signal_mid: None,
            entry_improvement_bps_vs_ioc_ref: None,
        }
    }

    #[test]
    fn ignores_non_momentum_v2() {
        let mut a = TradeAggregator::default();
        a.push(&mk("BTC/USDT:USDT", "VACUUM", 1));
        assert_eq!(a.global_len(), 0);
    }

    #[test]
    fn global_cap_is_enforced() {
        let mut a = TradeAggregator::new(3, 10);
        for i in 0..5 {
            a.push(&mk("BTC/USDT:USDT", "MOMENTUM_V2", i));
        }
        assert_eq!(a.global_len(), 3);
        assert_eq!(a.accepted_count(), 5);
    }

    #[test]
    fn symbol_cap_is_enforced() {
        let mut a = TradeAggregator::new(100, 2);
        for i in 0..4 {
            a.push(&mk("BTC/USDT:USDT", "MOMENTUM_V2", i));
        }
        assert_eq!(a.symbol_len("BTC/USDT:USDT"), 2);
        assert_eq!(a.global_len(), 4);
    }

    #[test]
    fn fresh_frac_counts_within_ttl() {
        let mut a = TradeAggregator::default();
        a.push(&mk("BTC/USDT:USDT", "MOMENTUM_V2", 0));
        a.push(&mk("BTC/USDT:USDT", "MOMENTUM_V2", 50_000));
        a.push(&mk("BTC/USDT:USDT", "MOMENTUM_V2", 100_000));
        let w = a.global_window();
        let f = TradeAggregator::fresh_frac(&w, 100_000, 60_000);
        assert!((f - (2.0 / 3.0)).abs() < 1e-9);
    }
}
