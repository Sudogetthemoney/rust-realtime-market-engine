//! Per-trade fee estimate from `trades_exit.jsonl` (taker bps per touched leg).
//! If JSON carries an aggregate exec fee field, use it instead of the model.

use serde_json::Value;

use super::trade_exit_record::TradeExitRecord;

#[derive(Clone, Debug, Default)]
pub struct EstimatedFees {
    pub entry: f64,
    pub tp0: f64,
    pub tp1: f64,
    pub tp2: f64,
    pub residual_close: f64,
    pub total: f64,
}

#[inline]
pub fn opened_notional_usdt(r: &TradeExitRecord) -> f64 {
    let from_px = r.contracts_opened_max.max(0.0) * r.entry_price.abs();
    let n = r.notional_usdt.abs();
    if from_px.is_finite() && from_px > 1e-9 {
        from_px.max(n)
    } else if n.is_finite() {
        n
    } else {
        0.0
    }
}

#[inline]
pub fn residual_close_notional(r: &TradeExitRecord) -> f64 {
    (r.contracts.abs() * r.exit_price.abs()).max(0.0)
}

/// Optional aggregate fee persisted on a row (future / external merge).
pub fn fee_from_json_value(v: &Value) -> Option<f64> {
    for k in [
        "exec_fees_usdt",
        "exec_fee_usdt",
        "fees_usdt_total",
        "cumulative_exec_fee_usdt",
        "total_exec_fee_usdt",
    ] {
        if let Some(x) = v.get(k).and_then(serde_json::Value::as_f64) {
            if x.is_finite() && x >= 0.0 {
                return Some(x);
            }
        }
    }
    None
}

#[inline]
fn fee_on_notional(n: f64, fee_bps_per_side: f64) -> f64 {
    if !n.is_finite() || !fee_bps_per_side.is_finite() || n <= 0.0 {
        return 0.0;
    }
    n * (fee_bps_per_side / 10_000.0)
}

/// `assume_partial_fills`: reserved — ladder uses fixed 34/33/33 notionals per hit;
/// partial entry is not represented in JSONL; same model if false.
pub fn estimate_fees_usdt(
    r: &TradeExitRecord,
    fee_bps_per_side: f64,
    tp0_frac: f64,
    tp1_frac: f64,
    tp2_frac: f64,
    _assume_partial_fills: bool,
) -> EstimatedFees {
    let n0 = opened_notional_usdt(r);
    let fe = fee_on_notional(n0, fee_bps_per_side);
    let mut out = EstimatedFees {
        entry: fe,
        tp0: 0.0,
        tp1: 0.0,
        tp2: 0.0,
        residual_close: 0.0,
        total: fe,
    };
    let highest = r.highest_tp_hit.unwrap_or(0);
    let hit0 = r.tp0_hit || highest >= 1;
    let hit1 = r.tp1_hit || highest >= 2;
    let hit2 = r.tp2_hit || highest >= 3;
    if hit0 {
        let f = fee_on_notional(n0 * tp0_frac, fee_bps_per_side);
        out.tp0 = f;
        out.total += f;
    }
    if hit1 {
        let f = fee_on_notional(n0 * tp1_frac, fee_bps_per_side);
        out.tp1 = f;
        out.total += f;
    }
    if hit2 {
        let f = fee_on_notional(n0 * tp2_frac, fee_bps_per_side);
        out.tp2 = f;
        out.total += f;
    }
    let fr = fee_on_notional(residual_close_notional(r), fee_bps_per_side);
    out.residual_close = fr;
    out.total += fr;
    out
}

/// Returns `(breakdown, used_ledger_aggregate)`.
pub fn row_fee_usdt(
    r: &TradeExitRecord,
    v: Option<&Value>,
    fee_bps_per_side: f64,
    tp0_frac: f64,
    tp1_frac: f64,
    tp2_frac: f64,
    assume_partial: bool,
) -> (EstimatedFees, bool) {
    if let Some(val) = v {
        if let Some(g) = fee_from_json_value(val) {
            let mut e = EstimatedFees::default();
            e.total = g;
            return (e, true);
        }
    }
    (
        estimate_fees_usdt(
            r,
            fee_bps_per_side,
            tp0_frac,
            tp1_frac,
            tp2_frac,
            assume_partial,
        ),
        false,
    )
}

#[inline]
pub fn profit_factor(pnls: &[f64]) -> f64 {
    let mut wins = 0.0_f64;
    let mut losses = 0.0_f64;
    for &x in pnls {
        if x > 0.0 {
            wins += x;
        } else if x < 0.0 {
            losses += -x;
        }
    }
    if losses > 1e-12 {
        wins / losses
    } else if wins > 1e-12 {
        f64::INFINITY
    } else {
        f64::NAN
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_rec() -> TradeExitRecord {
        TradeExitRecord {
            ts_ms: 1,
            ts_utc: "x".into(),
            symbol: "BTC/USDT:USDT".into(),
            strategy: "MOMENTUM_V2".into(),
            direction: "LONG".into(),
            order_link_id: "o".into(),
            entry_price: 100.0,
            exit_price: 101.0,
            contracts: 0.66,
            contracts_opened_max: 1.0,
            notional_usdt: 100.0,
            hold_duration_ms: 1,
            pnl_usdt: 1.0,
            pnl_pct: 1.0,
            is_win: true,
            exit_reason: "TP0".into(),
            close_reason_resolved: "TP0".into(),
            lifecycle_label: "".into(),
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
            regime_at_exit: "".into(),
            sl_price_final: 99.0,
            sl_updates_count: 0,
            be_triggered: false,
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
        }
    }

    #[test]
    fn estimate_tp0_hit_includes_entry_tp0_residual() {
        let r = sample_rec();
        let e = estimate_fees_usdt(&r, 10.0, 0.34, 0.33, 0.33, true);
        // entry 100 * 0.001 = 0.1; tp0 34 * 0.001 = 0.034; residual 0.66*101 * 0.001
        assert!((e.entry - 0.1).abs() < 1e-9);
        assert!((e.tp0 - 0.034).abs() < 1e-9);
        let exp_res = 0.66 * 101.0 * 0.001;
        assert!((e.residual_close - exp_res).abs() < 1e-6);
        assert!((e.total - (0.1 + 0.034 + exp_res)).abs() < 1e-6);
    }

    #[test]
    fn ledger_json_overrides_model() {
        let r = sample_rec();
        let v = serde_json::json!({"exec_fees_usdt": 0.42});
        let (e, led) = row_fee_usdt(&r, Some(&v), 10.0, 0.34, 0.33, 0.33, true);
        assert!(led);
        assert!((e.total - 0.42).abs() < 1e-12);
    }
}
