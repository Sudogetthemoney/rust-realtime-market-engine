//! Adaptive Layer Phase 1 — чистая статистика (без IO, без состояния).
//!
//! Design doc v0.2 §5, §7:
//! - Right-censored `effective_mfe_pct`: если TP hit — используем ceiling, иначе raw MFE.
//! - Winsorize на `p1 / p99`, затем квантили `p25 / p50 / p75`.
//! - Adaptive alpha EMA: большой `relative_delta` ⇒ маленькая alpha.
//! - Clamp применяется на чтении (`AdaptiveLayer::snapshot`), не здесь.

use crate::audit::trade_exit_record::TradeExitRecord;

/// Phase 1 — winsorize на `p1 / p99` по Design Doc v0.2 §D4.
pub const WINSOR_PCT: f64 = 0.01;

/// Порог `relative_delta` для "маленького" изменения (alpha = 0.30).
pub const DELTA_LOW: f64 = 0.20;
/// Порог `relative_delta` для "среднего" изменения (alpha = 0.15).
pub const DELTA_HIGH: f64 = 0.50;

/// Alpha для EMA-smoothing с тремя полосами (см. §D5).
#[inline]
pub fn alpha_for(relative_delta: f64) -> f64 {
    if !relative_delta.is_finite() || relative_delta <= DELTA_LOW {
        0.30
    } else if relative_delta <= DELTA_HIGH {
        0.15
    } else {
        0.05
    }
}

/// EMA-шаг: `(1 - alpha) * current + alpha * candidate`.
/// Если `current` не финитный / первый апдейт — возвращаем `candidate`.
#[inline]
pub fn ema_step(current: f64, candidate: f64, alpha: f64) -> f64 {
    if !current.is_finite() {
        return candidate;
    }
    if !candidate.is_finite() {
        return current;
    }
    (1.0 - alpha) * current + alpha * candidate
}

/// `relative_delta` с защитой от деления на ноль около нуля.
#[inline]
pub fn relative_delta(current: f64, candidate: f64, epsilon: f64) -> f64 {
    let denom = current.abs().max(epsilon.max(1e-12));
    ((candidate - current).abs()) / denom
}

/// Линейная интерполяция (type-7 quantile из R), по mутированному `sorted`-массиву финитных значений.
/// Возвращает `None` если пусто или `q` вне `[0, 1]`.
pub fn quantile(sorted: &[f64], q: f64) -> Option<f64> {
    if sorted.is_empty() || !q.is_finite() || !(0.0..=1.0).contains(&q) {
        return None;
    }
    let n = sorted.len();
    if n == 1 {
        return Some(sorted[0]);
    }
    let h = q * (n as f64 - 1.0);
    let lo = h.floor() as usize;
    let hi = (lo + 1).min(n - 1);
    let frac = h - lo as f64;
    Some(sorted[lo] * (1.0 - frac) + sorted[hi] * frac)
}

/// In-place clip на `[p1, p99]` (winsorize). Сортирует копию массива для расчёта квантилей, затем clip на исходном.
/// Возвращает winsorized-копию.
pub fn winsorize(values: &[f64], pct: f64) -> Vec<f64> {
    let mut finite: Vec<f64> = values.iter().copied().filter(|v| v.is_finite()).collect();
    if finite.is_empty() {
        return finite;
    }
    if !pct.is_finite() || pct <= 0.0 {
        return finite;
    }
    let mut sorted = finite.clone();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let low = quantile(&sorted, pct).unwrap_or(sorted[0]);
    let high = quantile(&sorted, 1.0 - pct).unwrap_or(*sorted.last().unwrap_or(&0.0));
    for v in finite.iter_mut() {
        if *v < low {
            *v = low;
        } else if *v > high {
            *v = high;
        }
    }
    finite
}

/// Тройка квантилей `(p25, p50, p75)`. Возвращает `None` если выборка пустая.
pub fn quartiles(values: &[f64]) -> Option<(f64, f64, f64)> {
    if values.is_empty() {
        return None;
    }
    let mut sorted: Vec<f64> = values.iter().copied().filter(|v| v.is_finite()).collect();
    if sorted.is_empty() {
        return None;
    }
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    Some((
        quantile(&sorted, 0.25)?,
        quantile(&sorted, 0.50)?,
        quantile(&sorted, 0.75)?,
    ))
}

/// Design Doc v0.2 §D3: right-censored observation.
///
/// Если наивысший сработавший TP = 1/2/3 → используем ceiling этого TP в % (snapshot на момент открытия).
/// Если ни один TP не сработал → используем `max_unrealized_pct` (raw MFE).
///
/// Возвращает `None`, если данных недостаточно (TP hit, но ceiling snapshot отсутствует).
pub fn effective_mfe_pct(r: &TradeExitRecord) -> Option<f64> {
    let highest = r.highest_tp_hit.or_else(|| {
        Some(match (r.tp2_hit, r.tp1_hit, r.tp0_hit) {
            (true, _, _) => 3,
            (_, true, _) => 2,
            (_, _, true) => 1,
            _ => 0,
        })
    });
    match highest {
        Some(3) => r
            .tp_ceilings_at_open_pct
            .and_then(|c| c.get(2).copied().filter(|v| v.is_finite() && *v > 0.0)),
        Some(2) => r
            .tp_ceilings_at_open_pct
            .and_then(|c| c.get(1).copied().filter(|v| v.is_finite() && *v > 0.0)),
        Some(1) => r
            .tp_ceilings_at_open_pct
            .and_then(|c| c.get(0).copied().filter(|v| v.is_finite() && *v > 0.0)),
        _ => {
            if r.max_unrealized_pct.is_finite() {
                Some(r.max_unrealized_pct.max(0.0))
            } else {
                None
            }
        }
    }
}

/// Design Doc v0.2 §D2: отсекает только технический мусор, максимально широкая выборка для MAE.
pub fn include_for_toxic(r: &TradeExitRecord) -> bool {
    if r.contracts_opened_max <= 0.0 {
        return false;
    }
    if !(r.entry_price.is_finite() && r.entry_price > 0.0) {
        return false;
    }
    if !(r.exit_price.is_finite() && r.exit_price > 0.0) {
        return false;
    }
    if !r.max_adverse_pct.is_finite() {
        return false;
    }
    let reason = r.resolved_reason_for_report();
    if reason.starts_with("reject_")
        || reason.starts_with("cancel_")
        || reason == "order_not_placed"
        || reason == "no_fill"
    {
        return false;
    }
    let label = r.lifecycle_label.as_str();
    if label == "REJECT" || label == "CANCEL" || label == "NO_FILL" {
        return false;
    }
    true
}

/// Design Doc v0.2 §D3: валидность для TP-калибровки.
/// Базовая санитария как у toxic + при TP hit требуется ceiling snapshot.
pub fn include_for_tp(r: &TradeExitRecord) -> bool {
    if !include_for_toxic(r) {
        return false;
    }
    if !r.max_unrealized_pct.is_finite() {
        return false;
    }
    let any_tp_hit = r.tp0_hit || r.tp1_hit || r.tp2_hit;
    if any_tp_hit && r.tp_ceilings_at_open_pct.is_none() {
        return false;
    }
    true
}

/// Design Doc v0.2 §D6 (`can_update_hold`): time_to_tp0 доступен только при TP0 hit и известном
/// `tp0_fill_ts_ms` и `entry_ts_ms > 0`.
pub fn time_to_tp0_ms(r: &TradeExitRecord) -> Option<u64> {
    if !r.tp0_hit {
        return None;
    }
    let fill = r.tp0_fill_ts_ms?;
    if r.entry_ts_ms == 0 || fill < r.entry_ts_ms {
        return None;
    }
    Some(fill - r.entry_ts_ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_rec(
        tp0: bool,
        tp1: bool,
        tp2: bool,
        ceilings: Option<[f64; 3]>,
        raw_mfe: f64,
        mae: f64,
    ) -> TradeExitRecord {
        TradeExitRecord {
            ts_ms: 100,
            ts_utc: "".into(),
            symbol: "BTC/USDT:USDT".into(),
            strategy: "MOMENTUM_V2".into(),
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
            tp0_hit: tp0,
            tp1_hit: tp1,
            tp2_hit: tp2,
            max_unrealized_pct: raw_mfe,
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
            entry_ts_ms: 0,
            tp0_fill_ts_ms: None,
            tp_ceilings_at_open_pct: ceilings,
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
    fn alpha_bands() {
        assert!((alpha_for(0.1) - 0.30).abs() < 1e-9);
        assert!((alpha_for(0.20) - 0.30).abs() < 1e-9);
        assert!((alpha_for(0.30) - 0.15).abs() < 1e-9);
        assert!((alpha_for(0.50) - 0.15).abs() < 1e-9);
        assert!((alpha_for(0.80) - 0.05).abs() < 1e-9);
        assert!((alpha_for(f64::NAN) - 0.30).abs() < 1e-9);
    }

    #[test]
    fn ema_on_first_value_returns_candidate() {
        assert!((ema_step(f64::NAN, 0.5, 0.3) - 0.5).abs() < 1e-12);
    }

    #[test]
    fn ema_blends() {
        let v = ema_step(1.0, 2.0, 0.3);
        assert!((v - 1.3).abs() < 1e-12);
    }

    #[test]
    fn quantile_interpolates() {
        let v = vec![0.0, 1.0, 2.0, 3.0, 4.0];
        assert!((quantile(&v, 0.0).unwrap() - 0.0).abs() < 1e-12);
        assert!((quantile(&v, 0.5).unwrap() - 2.0).abs() < 1e-12);
        assert!((quantile(&v, 1.0).unwrap() - 4.0).abs() < 1e-12);
        assert!((quantile(&v, 0.25).unwrap() - 1.0).abs() < 1e-12);
    }

    #[test]
    fn winsorize_clips_tails() {
        let v = vec![-100.0, 0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 500.0];
        let w = winsorize(&v, 0.10);
        assert!(w.iter().copied().fold(f64::NEG_INFINITY, f64::max) < 500.0);
        assert!(w.iter().copied().fold(f64::INFINITY, f64::min) > -100.0);
    }

    #[test]
    fn quartiles_basic() {
        let v: Vec<f64> = (1..=9).map(|x| x as f64).collect();
        let (p25, p50, p75) = quartiles(&v).unwrap();
        assert!((p25 - 3.0).abs() < 1e-12);
        assert!((p50 - 5.0).abs() < 1e-12);
        assert!((p75 - 7.0).abs() < 1e-12);
    }

    #[test]
    fn effective_mfe_no_tp_uses_raw() {
        let r = mk_rec(false, false, false, None, 0.42, 0.0);
        assert!((effective_mfe_pct(&r).unwrap() - 0.42).abs() < 1e-12);
    }

    #[test]
    fn effective_mfe_tp0_uses_ceiling_not_raw() {
        let r = mk_rec(true, false, false, Some([0.3, 0.6, 1.0]), 0.99, 0.0);
        assert!((effective_mfe_pct(&r).unwrap() - 0.3).abs() < 1e-12);
    }

    #[test]
    fn effective_mfe_tp1_uses_tp1_ceiling() {
        let r = mk_rec(true, true, false, Some([0.3, 0.6, 1.0]), 0.99, 0.0);
        assert!((effective_mfe_pct(&r).unwrap() - 0.6).abs() < 1e-12);
    }

    #[test]
    fn effective_mfe_tp2_uses_tp2_ceiling() {
        let r = mk_rec(true, true, true, Some([0.3, 0.6, 1.0]), 0.99, 0.0);
        assert!((effective_mfe_pct(&r).unwrap() - 1.0).abs() < 1e-12);
    }

    #[test]
    fn effective_mfe_none_if_tp_hit_but_ceiling_missing() {
        let r = mk_rec(true, false, false, None, 0.99, 0.0);
        assert!(effective_mfe_pct(&r).is_none());
    }

    #[test]
    fn include_for_toxic_rejects_tech_junk() {
        let mut r = mk_rec(false, false, false, None, 0.0, 0.0);
        r.exit_reason = "reject_rate_limit".into();
        r.close_reason_resolved = "reject_rate_limit".into();
        assert!(!include_for_toxic(&r));
    }

    #[test]
    fn include_for_toxic_accepts_toxic_flow() {
        let mut r = mk_rec(false, false, false, None, 0.0, -0.4);
        r.exit_reason = "TOXIC_FLOW".into();
        r.close_reason_resolved = "TOXIC_FLOW".into();
        assert!(include_for_toxic(&r));
    }

    #[test]
    fn include_for_toxic_accepts_short_holds() {
        let mut r = mk_rec(false, false, false, None, 0.0, 0.0);
        r.hold_duration_ms = 100;
        r.exit_reason = "TIME_EXIT".into();
        r.close_reason_resolved = "TIME_EXIT".into();
        assert!(include_for_toxic(&r));
    }

    #[test]
    fn time_to_tp0_requires_fill_ts() {
        let mut r = mk_rec(true, false, false, None, 0.0, 0.0);
        r.entry_ts_ms = 1000;
        assert!(time_to_tp0_ms(&r).is_none());
        r.tp0_fill_ts_ms = Some(2500);
        assert_eq!(time_to_tp0_ms(&r), Some(1500));
    }
}
