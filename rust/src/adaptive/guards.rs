//! Adaptive Layer Phase 1 — per-subsystem guards.
//!
//! Design doc v0.2 §D6, §5.
//! Три независимых guard: ни один не блокирует остальные.

use crate::adaptive::calibration::{
    effective_mfe_pct, include_for_toxic, include_for_tp, time_to_tp0_ms,
};
use crate::audit::trade_exit_record::TradeExitRecord;

/// Минимум записей в окне для TOXIC-калибровки.
pub const MIN_TOXIC_SAMPLE: usize = 20;
/// Минимум записей в окне для TP-калибровки.
pub const MIN_TP_SAMPLE: usize = 20;
/// Минимальное число TP0-хитов для hold-time калибровки.
pub const MIN_TP0_HITS_FOR_HOLD: usize = 10;
/// Минимум fresh_frac по каждой подсистеме.
pub const MIN_FRESH_FRAC: f64 = 0.5;
/// Минимальный spread MAE (p75-p25) в % — защита от дегенеративного распределения.
pub const MIN_MAE_SPREAD_PCT: f64 = 0.05;
/// Доля записей с MAE=0 выше которой TOXIC-гард блокируется (сломанный tracking).
pub const MAX_MAE_ZERO_FRAC: f64 = 0.70;
/// Максимальная доля censored observations для TP-калибровки.
pub const MAX_CENSORED_FRAC: f64 = 0.95;

#[derive(Debug, Clone, Default)]
pub struct GuardPolicy {
    pub can_update_toxic: bool,
    pub can_update_tp: bool,
    pub can_update_hold: bool,
    pub reasons: Vec<String>,
}

impl GuardPolicy {
    pub fn any_can_update(&self) -> bool {
        self.can_update_toxic || self.can_update_tp || self.can_update_hold
    }
}

/// Основная точка входа. Принимает окно (все `&TradeExitRecord`), возвращает `GuardPolicy`.
///
/// `now_ms` + `ttl_ms` используются для расчёта fresh_frac. Если `ttl_ms == 0` — freshness не проверяется.
pub fn evaluate(records: &[&TradeExitRecord], now_ms: u64, ttl_ms: u64) -> GuardPolicy {
    let mut out = GuardPolicy::default();

    let toxic_pool: Vec<&TradeExitRecord> = records
        .iter()
        .copied()
        .filter(|r| include_for_toxic(r))
        .collect();
    let tp_pool: Vec<&TradeExitRecord> = records
        .iter()
        .copied()
        .filter(|r| include_for_tp(r))
        .collect();

    // ---- TOXIC guard
    let n_toxic = toxic_pool.len();
    if n_toxic < MIN_TOXIC_SAMPLE {
        out.reasons
            .push(format!("toxic:insufficient_sample(n={})", n_toxic));
    } else {
        let fresh = fresh_frac(&toxic_pool, now_ms, ttl_ms);
        if ttl_ms > 0 && fresh < MIN_FRESH_FRAC {
            out.reasons
                .push(format!("toxic:low_fresh_frac({:.2})", fresh));
        } else {
            let mae_abs: Vec<f64> = toxic_pool
                .iter()
                .filter_map(|r| {
                    if r.max_adverse_pct.is_finite() {
                        Some(r.max_adverse_pct.abs())
                    } else {
                        None
                    }
                })
                .collect();
            let spread = mae_spread_pct(&mae_abs);
            let zero_frac = frac_zero(&mae_abs);
            if spread < MIN_MAE_SPREAD_PCT {
                out.reasons
                    .push(format!("toxic:mae_spread_too_small({:.4})", spread));
            } else if zero_frac >= MAX_MAE_ZERO_FRAC {
                out.reasons
                    .push(format!("toxic:mae_zero_frac_high({:.2})", zero_frac));
            } else {
                out.can_update_toxic = true;
            }
        }
    }

    // ---- TP guard
    let n_tp = tp_pool.len();
    if n_tp < MIN_TP_SAMPLE {
        out.reasons
            .push(format!("tp:insufficient_sample(n={})", n_tp));
    } else {
        let fresh = fresh_frac(&tp_pool, now_ms, ttl_ms);
        if ttl_ms > 0 && fresh < MIN_FRESH_FRAC {
            out.reasons.push(format!("tp:low_fresh_frac({:.2})", fresh));
        } else {
            let tp_hits = tp_pool
                .iter()
                .filter(|r| r.tp0_hit || r.tp1_hit || r.tp2_hit)
                .count();
            let non_tp_with_positive_mfe = tp_pool
                .iter()
                .filter(|r| !(r.tp0_hit || r.tp1_hit || r.tp2_hit))
                .filter_map(|r| effective_mfe_pct(r))
                .filter(|m| *m > 0.0)
                .count();
            let censored_frac = if n_tp > 0 {
                tp_hits as f64 / n_tp as f64
            } else {
                0.0
            };
            if tp_hits < 5 && non_tp_with_positive_mfe < 15 {
                out.reasons.push(format!(
                    "tp:insufficient_signals(tp_hits={}, non_tp_mfe={})",
                    tp_hits, non_tp_with_positive_mfe
                ));
            } else if censored_frac > MAX_CENSORED_FRAC {
                out.reasons
                    .push(format!("tp:censored_frac_too_high({:.2})", censored_frac));
            } else {
                out.can_update_tp = true;
            }
        }
    }

    // ---- Hold guard
    let hold_samples: Vec<u64> = records
        .iter()
        .copied()
        .filter(|r| include_for_toxic(r))
        .filter_map(|r| time_to_tp0_ms(r))
        .collect();
    if hold_samples.len() < MIN_TP0_HITS_FOR_HOLD {
        out.reasons.push(format!(
            "hold:insufficient_tp0_hits(n={})",
            hold_samples.len()
        ));
    } else {
        let fresh_hold = fresh_frac(
            &records
                .iter()
                .copied()
                .filter(|r| include_for_toxic(r) && time_to_tp0_ms(r).is_some())
                .collect::<Vec<_>>(),
            now_ms,
            ttl_ms,
        );
        if ttl_ms > 0 && fresh_hold < MIN_FRESH_FRAC {
            out.reasons
                .push(format!("hold:low_fresh_frac({:.2})", fresh_hold));
        } else {
            let mut sorted: Vec<u64> = hold_samples;
            sorted.sort_unstable();
            let median = sorted[sorted.len() / 2];
            if median <= 1000 {
                out.reasons
                    .push(format!("hold:median_too_small({}ms)", median));
            } else {
                out.can_update_hold = true;
            }
        }
    }

    out
}

#[inline]
fn fresh_frac(records: &[&TradeExitRecord], now_ms: u64, ttl_ms: u64) -> f64 {
    if records.is_empty() || ttl_ms == 0 {
        return 1.0;
    }
    let fresh = records
        .iter()
        .filter(|r| now_ms.saturating_sub(r.ts_ms) <= ttl_ms)
        .count();
    fresh as f64 / records.len() as f64
}

fn mae_spread_pct(mae_abs: &[f64]) -> f64 {
    if mae_abs.is_empty() {
        return 0.0;
    }
    let mut sorted: Vec<f64> = mae_abs.iter().copied().filter(|v| v.is_finite()).collect();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    if sorted.len() < 2 {
        return 0.0;
    }
    let q = |p: f64| {
        let h = p * (sorted.len() as f64 - 1.0);
        let lo = h.floor() as usize;
        let hi = (lo + 1).min(sorted.len() - 1);
        let f = h - lo as f64;
        sorted[lo] * (1.0 - f) + sorted[hi] * f
    };
    q(0.75) - q(0.25)
}

#[inline]
fn frac_zero(mae_abs: &[f64]) -> f64 {
    if mae_abs.is_empty() {
        return 0.0;
    }
    let z = mae_abs.iter().filter(|v| v.abs() < 1e-12).count();
    z as f64 / mae_abs.len() as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(
        strategy: &str,
        mae: f64,
        mfe: f64,
        tp0: bool,
        tp0_fill_ts: Option<u64>,
        ts_ms: u64,
    ) -> TradeExitRecord {
        TradeExitRecord {
            ts_ms,
            ts_utc: "".into(),
            symbol: "BTC/USDT:USDT".into(),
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
            is_win: false,
            exit_reason: "TIME_EXIT".into(),
            close_reason_resolved: "TIME_EXIT".into(),
            lifecycle_label: "OPEN->TIME".into(),
            realized_r: None,
            tp0_hit: tp0,
            tp1_hit: false,
            tp2_hit: false,
            max_unrealized_pct: mfe,
            max_adverse_pct: mae,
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
            entry_ts_ms: ts_ms.saturating_sub(2000),
            tp0_fill_ts_ms: tp0_fill_ts,
            tp_ceilings_at_open_pct: if tp0 { Some([0.3, 0.6, 1.0]) } else { None },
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
    fn below_min_sample_blocks_all() {
        let r1 = rec("MOMENTUM_V2", -0.2, 0.1, false, None, 100);
        let r2 = rec("MOMENTUM_V2", -0.3, 0.2, false, None, 200);
        let refs: Vec<&TradeExitRecord> = vec![&r1, &r2];
        let g = evaluate(&refs, 300, 60_000);
        assert!(!g.can_update_toxic);
        assert!(!g.can_update_tp);
        assert!(!g.can_update_hold);
    }

    #[test]
    fn toxic_passes_with_spread_and_sample() {
        let mut recs: Vec<TradeExitRecord> = Vec::new();
        for i in 0..25 {
            let mae = -0.1 - (i as f64) * 0.02;
            recs.push(rec("MOMENTUM_V2", mae, 0.05, false, None, 100 + i));
        }
        let refs: Vec<&TradeExitRecord> = recs.iter().collect();
        let g = evaluate(&refs, 500, 60_000);
        assert!(g.can_update_toxic, "reasons={:?}", g.reasons);
    }

    #[test]
    fn toxic_blocked_when_too_many_zero_mae() {
        let mut recs: Vec<TradeExitRecord> = Vec::new();
        for i in 0..25 {
            recs.push(rec("MOMENTUM_V2", 0.0, 0.05, false, None, 100 + i));
        }
        let refs: Vec<&TradeExitRecord> = recs.iter().collect();
        let g = evaluate(&refs, 500, 60_000);
        assert!(!g.can_update_toxic);
    }

    #[test]
    fn hold_passes_with_ten_tp0_hits() {
        let mut recs: Vec<TradeExitRecord> = Vec::new();
        for i in 0..25 {
            let mut r = rec(
                "MOMENTUM_V2",
                -0.2 - (i as f64) * 0.01,
                0.3,
                true,
                Some(i as u64 + 100 + 1500),
                100 + i as u64,
            );
            r.entry_ts_ms = 100 + i as u64;
            r.tp0_fill_ts_ms = Some(r.entry_ts_ms + 2000 + i as u64 * 50);
            recs.push(r);
        }
        let refs: Vec<&TradeExitRecord> = recs.iter().collect();
        let g = evaluate(&refs, 100_000, 3_600_000);
        assert!(g.can_update_hold, "reasons={:?}", g.reasons);
    }
}
