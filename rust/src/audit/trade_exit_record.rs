//! P5-2: структурированная запись выхода (JSONL).

use serde::{Deserialize, Serialize};

use crate::lifecycle::strategy_uses_post_tp0_profit_lock;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeExitRecord {
    pub ts_ms: u64,
    pub ts_utc: String,
    pub symbol: String,
    pub strategy: String,
    pub direction: String,
    pub order_link_id: String,
    pub entry_price: f64,
    pub exit_price: f64,
    pub contracts: f64,
    /// Макс. открытый объём за сделку (как в позиции до закрытия).
    #[serde(default)]
    pub contracts_opened_max: f64,
    pub notional_usdt: f64,
    pub hold_duration_ms: u64,
    pub pnl_usdt: f64,
    pub pnl_pct: f64,
    pub is_win: bool,
    pub exit_reason: String,
    /// Итоговая причина после `resolve_audit_exit_reason` (дублирует `exit_reason` в новых записях).
    #[serde(default)]
    pub close_reason_resolved: String,
    #[serde(default)]
    pub lifecycle_label: String,
    #[serde(default)]
    pub realized_r: Option<f64>,
    pub tp0_hit: bool,
    pub tp1_hit: bool,
    pub tp2_hit: bool,
    pub max_unrealized_pct: f64,
    pub max_adverse_pct: f64,
    pub obi_at_exit: f64,
    pub vpin_at_exit: f64,
    pub atr_at_exit: f64,
    pub spread_pct_at_exit: f64,
    pub regime_at_exit: String,
    pub sl_price_final: f64,
    pub sl_updates_count: u8,
    pub be_triggered: bool,
    pub entry_obi: f64,
    pub entry_vpin: f64,
    pub entry_confidence_score: u8,
    pub entry_ts_ms: u64,
    /// Adaptive Layer Phase 1: unix-ms first TP0 reduce-fill (`None` если TP0 не сработал).
    #[serde(default)]
    pub tp0_fill_ts_ms: Option<u64>,
    /// Adaptive Layer Phase 1: snapshot `[tp0_pct, tp1_pct, tp2_pct]` на момент открытия
    /// (относительно `entry_price`, в %). Нужен для `effective_mfe_pct` при расчёте TP-квантилей.
    #[serde(default)]
    pub tp_ceilings_at_open_pct: Option<[f64; 3]>,
    /// Adaptive Layer Phase 1: индекс самого высокого сработавшего TP (`1`=TP0, `2`=TP1, `3`=TP2, `0`/`None`=ни один).
    #[serde(default)]
    pub highest_tp_hit: Option<u8>,
    /// Cohort tag (task TAG EVERY MOMENTUM_V2 TRADE WITH PARAM SOURCE):
    /// `Some(0)`=Static, `1`=AdaptiveToxicOnly, `2`=AdaptiveTpOnly, `3`=AdaptiveToxicAndTp.
    /// Заполняется только для MOMENTUM_V2 в момент открытия. Старые JSONL без этого поля
    /// читаются как `None` — `#[serde(default)]` гарантирует backward-compat.
    /// Канонический мэппинг: `crate::adaptive::MomentumV2ParamSource::from_u8 / as_u8`.
    #[serde(default)]
    pub momentum_v2_param_source: Option<u8>,
    /// Forensics (task PERSIST EXACT OPEN-TIME ADAPTIVE PARAMS): снапшот `AdaptiveMode`
    /// именно в момент открытия этой сделки. `0`=Off, `1`=Observe, `2`=Active. Канонический
    /// мэппинг: `crate::adaptive::adaptive_mode_code / adaptive_mode_from_code`.
    #[serde(default)]
    pub momentum_v2_open_mode: Option<u8>,
    /// Forensics: реально ли при открытии был применён adaptive TOXIC threshold.
    /// Эквивалентно `ToxicThresholdDecision::is_adaptive()` на момент send'а.
    #[serde(default)]
    pub momentum_v2_used_adaptive_toxic: Option<bool>,
    /// Forensics: реально ли при открытии был применён adaptive TP ladder.
    /// Эквивалентно `TpDecision::is_adaptive()` на момент send'а.
    #[serde(default)]
    pub momentum_v2_used_adaptive_tp: Option<bool>,
    /// Forensics: финальное значение TOXIC threshold (%) после всех clamp/gating/fallback,
    /// которое реально использовалось runtime-ом до закрытия. Не пересчитывается на close.
    #[serde(default)]
    pub momentum_v2_open_toxic_threshold_pct: Option<f64>,
    /// Forensics: финальное значение TP0 (%) после всех clamp/monotonic/fallback.
    #[serde(default)]
    pub momentum_v2_open_tp0_pct: Option<f64>,
    /// Forensics: финальное значение TP1 (%).
    #[serde(default)]
    pub momentum_v2_open_tp1_pct: Option<f64>,
    /// Forensics: финальное значение TP2 (%).
    #[serde(default)]
    pub momentum_v2_open_tp2_pct: Option<f64>,
    /// `true` если `pnl_usdt` / `pnl_pct` заполнены детерминированной оценкой (reconcile / dust), не биржевым NET.
    #[serde(default)]
    pub pnl_estimated: Option<bool>,
    #[serde(default)]
    pub smart_trail_confirmed: bool,
    #[serde(default)]
    pub smart_trail_update_count: u32,
    #[serde(default)]
    pub smart_trail_last_confirmed_sl: Option<f64>,
    #[serde(default)]
    pub smart_trail_activation_r_observed: Option<f64>,
    /// MOMENTUM_V3_LIMIT_PULLBACK entry audit (`None` / empty for other strategies or legacy rows).
    #[serde(default)]
    pub entry_order_type: Option<String>,
    #[serde(default)]
    pub entry_liquidity: Option<String>,
    #[serde(default)]
    pub entry_fee_mode: Option<String>,
    #[serde(default)]
    pub entry_fee_bps_est: Option<f64>,
    #[serde(default)]
    pub entry_spread_savings_bps: Option<f64>,
    #[serde(default)]
    pub limit_queue_wait_ms: Option<u64>,
    #[serde(default)]
    pub limit_fill_ratio: Option<f64>,
    #[serde(default)]
    pub signal_to_fill_ms: Option<u64>,
    #[serde(default)]
    pub momentum_v3_requotes_used: Option<u8>,
    #[serde(default)]
    pub momentum_v3_intended_limit_price: Option<f64>,
    #[serde(default)]
    pub momentum_v3_signal_mid_price: Option<f64>,
    #[serde(default)]
    pub entry_improvement_bps_vs_signal_mid: Option<f64>,
    #[serde(default)]
    pub entry_improvement_bps_vs_ioc_ref: Option<f64>,
}

/// TP0 + локальный флаг BE, но финальный SL с «не-BE» стороны entry и сильный минус (post-mortem / TG / JSONL).
#[inline]
pub fn momentum_v2_exchange_sl_contradicts_profit_lock_fields(
    strategy: &str,
    tp0_hit: bool,
    be_triggered: bool,
    direction: &str,
    entry_price: f64,
    sl_price_final: f64,
    pnl_usdt: f64,
) -> bool {
    if !strategy_uses_post_tp0_profit_lock(strategy) || !tp0_hit || !be_triggered {
        return false;
    }
    let rel = entry_price.abs() * 1e-7;
    let long_bad = direction == "LONG"
        && sl_price_final.is_finite()
        && sl_price_final < entry_price - rel
        && pnl_usdt.is_finite()
        && pnl_usdt < -1.0;
    let short_bad = direction == "SHORT"
        && sl_price_final.is_finite()
        && sl_price_final > entry_price + rel
        && pnl_usdt.is_finite()
        && pnl_usdt < -1.0;
    long_bad || short_bad
}

impl TradeExitRecord {
    #[inline]
    pub fn resolved_reason_for_report(&self) -> &str {
        if !self.close_reason_resolved.is_empty() {
            self.close_reason_resolved.as_str()
        } else {
            self.exit_reason.as_str()
        }
    }

    /// TP0 hit + локально считали BE подтверждённым, но финальный SL на стороне убытка (как при ATOM:
    /// gateway перезаписал BE через `SL_ENSURE`) и PnL заметно отрицательный.
    #[inline]
    pub fn momentum_v2_exchange_sl_contradicts_profit_lock_belief(&self) -> bool {
        momentum_v2_exchange_sl_contradicts_profit_lock_fields(
            self.strategy.as_str(),
            self.tp0_hit,
            self.be_triggered,
            self.direction.as_str(),
            self.entry_price,
            self.sl_price_final,
            self.pnl_usdt,
        )
    }
}

#[cfg(test)]
mod trade_exit_record_tests {
    use super::*;

    #[test]
    fn atom_usdt_tp0_be_mismatch_flags_protection_failure() {
        assert!(momentum_v2_exchange_sl_contradicts_profit_lock_fields(
            "MOMENTUM_V2",
            true,
            true,
            "LONG",
            1.9142,
            1.904629,
            -20.3366,
        ));
        let rec = TradeExitRecord {
            ts_ms: 0,
            ts_utc: String::new(),
            symbol: "ATOM/USDT:USDT".into(),
            strategy: "MOMENTUM_V2".into(),
            direction: "LONG".into(),
            order_link_id: String::new(),
            entry_price: 1.9142,
            exit_price: 1.9045,
            contracts: 1.0,
            contracts_opened_max: 1.0,
            notional_usdt: 1.0,
            hold_duration_ms: 0,
            pnl_usdt: -20.3366,
            pnl_pct: 0.0,
            is_win: false,
            exit_reason: "SL".into(),
            close_reason_resolved: "SL".into(),
            lifecycle_label: String::new(),
            realized_r: None,
            tp0_hit: true,
            tp1_hit: false,
            tp2_hit: false,
            max_unrealized_pct: 0.0,
            max_adverse_pct: 0.0,
            obi_at_exit: 0.0,
            vpin_at_exit: 0.0,
            atr_at_exit: 0.0,
            spread_pct_at_exit: 0.0,
            regime_at_exit: String::new(),
            sl_price_final: 1.904629,
            sl_updates_count: 0,
            be_triggered: true,
            entry_obi: 0.0,
            entry_vpin: 0.0,
            entry_confidence_score: 0,
            entry_ts_ms: 0,
            tp0_fill_ts_ms: None,
            tp_ceilings_at_open_pct: None,
            highest_tp_hit: Some(1),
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
        };
        assert!(
            rec.momentum_v2_exchange_sl_contradicts_profit_lock_belief(),
            "live ATOM case: TP0 + local BE true but exchange SL below entry and large loss"
        );
    }

    #[test]
    fn momentum_v2_audit_fields_roundtrip() {
        let rec = TradeExitRecord {
            ts_ms: 1_700_000_000_000,
            ts_utc: "2024-01-01T00:00:00Z".into(),
            symbol: "SOL/USDT:USDT".into(),
            strategy: "MOMENTUM_V2".into(),
            direction: "LONG".into(),
            order_link_id: "snSOLTL1a2b3c".into(),
            entry_price: 100.0,
            exit_price: 101.0,
            contracts: 1.0,
            contracts_opened_max: 1.0,
            notional_usdt: 100.0,
            hold_duration_ms: 60_000,
            pnl_usdt: 1.0,
            pnl_pct: 1.0,
            is_win: true,
            exit_reason: "TP2".into(),
            close_reason_resolved: "TP2".into(),
            lifecycle_label: "OPEN->TP0->TP1->TP2".into(),
            realized_r: Some(2.5),
            tp0_hit: true,
            tp1_hit: true,
            tp2_hit: true,
            max_unrealized_pct: 0.5,
            max_adverse_pct: -0.1,
            obi_at_exit: 0.1,
            vpin_at_exit: 0.2,
            atr_at_exit: 0.5,
            spread_pct_at_exit: 0.01,
            regime_at_exit: "Trend".into(),
            sl_price_final: 99.0,
            sl_updates_count: 1,
            be_triggered: true,
            entry_obi: 0.3,
            entry_vpin: 0.4,
            entry_confidence_score: 5,
            entry_ts_ms: 1_699_999_940_000,
            tp0_fill_ts_ms: Some(1_700_000_000_000),
            tp_ceilings_at_open_pct: Some([0.3, 0.6, 1.0]),
            highest_tp_hit: Some(3),
            momentum_v2_param_source: Some(3),
            momentum_v2_open_mode: Some(2),
            momentum_v2_used_adaptive_toxic: Some(true),
            momentum_v2_used_adaptive_tp: Some(true),
            momentum_v2_open_toxic_threshold_pct: Some(-0.42),
            momentum_v2_open_tp0_pct: Some(0.25),
            momentum_v2_open_tp1_pct: Some(0.55),
            momentum_v2_open_tp2_pct: Some(0.90),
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
        };
        let json = serde_json::to_string(&rec).unwrap();
        assert!(json.contains("order_link_id"));
        assert!(json.contains("lifecycle_label"));
        assert!(json.contains("tp0_fill_ts_ms"));
        let back: TradeExitRecord = serde_json::from_str(&json).unwrap();
        assert!(!back.order_link_id.is_empty());
        assert!(back.hold_duration_ms > 0);
        assert_eq!(back.close_reason_resolved, "TP2");
        assert!(back.tp0_hit && back.tp1_hit && back.tp2_hit);
        assert_eq!(back.highest_tp_hit, Some(3));
        assert_eq!(back.tp0_fill_ts_ms, Some(1_700_000_000_000));
        assert_eq!(back.momentum_v2_param_source, Some(3));
        assert!(json.contains("momentum_v2_param_source"));
        // Forensics layer (task PERSIST EXACT OPEN-TIME ADAPTIVE PARAMS).
        assert_eq!(back.momentum_v2_open_mode, Some(2));
        assert_eq!(back.momentum_v2_used_adaptive_toxic, Some(true));
        assert_eq!(back.momentum_v2_used_adaptive_tp, Some(true));
        assert!((back.momentum_v2_open_toxic_threshold_pct.unwrap() - (-0.42)).abs() < 1e-12);
        assert!((back.momentum_v2_open_tp0_pct.unwrap() - 0.25).abs() < 1e-12);
        assert!((back.momentum_v2_open_tp1_pct.unwrap() - 0.55).abs() < 1e-12);
        assert!((back.momentum_v2_open_tp2_pct.unwrap() - 0.90).abs() < 1e-12);
        assert!(json.contains("momentum_v2_open_mode"));
        assert!(json.contains("momentum_v2_used_adaptive_toxic"));
        assert!(json.contains("momentum_v2_used_adaptive_tp"));
        assert!(json.contains("momentum_v2_open_toxic_threshold_pct"));
        assert!(json.contains("momentum_v2_open_tp0_pct"));
        assert!(json.contains("momentum_v2_open_tp1_pct"));
        assert!(json.contains("momentum_v2_open_tp2_pct"));
    }

    #[test]
    fn momentum_v3_fee_metadata_serializes() {
        let rec = TradeExitRecord {
            ts_ms: 1,
            ts_utc: "x".into(),
            symbol: "BTC/USDT:USDT".into(),
            strategy: "MOMENTUM_V3_LIMIT_PULLBACK".into(),
            direction: "LONG".into(),
            order_link_id: "o".into(),
            entry_price: 100.0,
            exit_price: 101.0,
            contracts: 1.0,
            contracts_opened_max: 1.0,
            notional_usdt: 100.0,
            hold_duration_ms: 1,
            pnl_usdt: 0.0,
            pnl_pct: 0.0,
            is_win: false,
            exit_reason: "SL".into(),
            close_reason_resolved: "SL".into(),
            lifecycle_label: String::new(),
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
            regime_at_exit: String::new(),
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
            entry_order_type: Some("post_only_limit".into()),
            entry_liquidity: Some("maker".into()),
            entry_fee_mode: Some("maker_estimated".into()),
            entry_fee_bps_est: Some(2.0),
            entry_spread_savings_bps: Some(1.5),
            limit_queue_wait_ms: Some(500),
            limit_fill_ratio: Some(1.0),
            signal_to_fill_ms: Some(900),
            momentum_v3_requotes_used: None,
            momentum_v3_intended_limit_price: None,
            momentum_v3_signal_mid_price: None,
            entry_improvement_bps_vs_signal_mid: None,
            entry_improvement_bps_vs_ioc_ref: None,
        };
        let json = serde_json::to_string(&rec).unwrap();
        assert!(json.contains("entry_order_type"));
        assert!(json.contains("post_only_limit"));
        let back: TradeExitRecord = serde_json::from_str(&json).unwrap();
        assert_eq!(back.entry_fee_bps_est, Some(2.0));
        assert_eq!(back.signal_to_fill_ms, Some(900));
    }

    /// Adaptive Layer: старые JSONL без новых полей должны читаться без падения.
    #[test]
    fn adaptive_fields_backward_compat_deserialize() {
        let legacy = r#"{"ts_ms":1,"ts_utc":"x","symbol":"BTC/USDT:USDT","strategy":"MOMENTUM_V2","direction":"LONG","order_link_id":"o","entry_price":1.0,"exit_price":1.0,"contracts":1.0,"notional_usdt":1.0,"hold_duration_ms":1,"pnl_usdt":0.0,"pnl_pct":0.0,"is_win":false,"exit_reason":"x","tp0_hit":false,"tp1_hit":false,"tp2_hit":false,"max_unrealized_pct":0.0,"max_adverse_pct":0.0,"obi_at_exit":0.0,"vpin_at_exit":0.0,"atr_at_exit":0.0,"spread_pct_at_exit":0.0,"regime_at_exit":"","sl_price_final":0.0,"sl_updates_count":0,"be_triggered":false,"entry_obi":0.0,"entry_vpin":0.0,"entry_confidence_score":0,"entry_ts_ms":0}"#;
        let back: TradeExitRecord = serde_json::from_str(legacy).unwrap();
        assert_eq!(back.tp0_fill_ts_ms, None);
        assert_eq!(back.tp_ceilings_at_open_pct, None);
        assert_eq!(back.highest_tp_hit, None);
        assert_eq!(back.momentum_v2_param_source, None);
        // Forensics: legacy JSONL без новых полей читается, новые поля = None.
        assert_eq!(back.momentum_v2_open_mode, None);
        assert_eq!(back.momentum_v2_used_adaptive_toxic, None);
        assert_eq!(back.momentum_v2_used_adaptive_tp, None);
        assert_eq!(back.momentum_v2_open_toxic_threshold_pct, None);
        assert_eq!(back.momentum_v2_open_tp0_pct, None);
        assert_eq!(back.momentum_v2_open_tp1_pct, None);
        assert_eq!(back.momentum_v2_open_tp2_pct, None);
    }
}
