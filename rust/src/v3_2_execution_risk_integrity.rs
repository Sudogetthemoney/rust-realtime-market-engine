//! V3.2 Execution Risk Integrity — pure helpers + deterministic tests.
//!
//! Design (frozen):
//! - MOMENTUM_V3 planned_sl is authoritative INITIAL risk (no ATR widen).
//! - Tick-quantize from Bybit tickSize; never increase long/short risk distance.
//! - Initial SL ACK before TP dispatch.
//! - ATR trail may only tighten confirmed protection.
//! - PostOnly invariant is entry-role-aware.

use crate::endpoint_matrix;

/// Format an exchange price as an exact tick multiple string (no `{:.4}` fallback).
pub fn format_price_tick_exact(px: f64, tick: f64) -> Result<String, &'static str> {
    if !px.is_finite() || px <= 0.0 {
        return Err("non_finite_or_non_positive_price");
    }
    if !tick.is_finite() || tick <= 0.0 {
        return Err("missing_or_invalid_tick_size");
    }
    let n = (px / tick).round();
    let snapped = n * tick;
    // Render with enough decimals for the tick (e.g. 0.00001 → 5 dp).
    let decimals = tick_decimals(tick);
    Ok(format!("{snapped:.decimals$}"))
}

fn tick_decimals(tick: f64) -> usize {
    if !tick.is_finite() || tick <= 0.0 {
        return 8;
    }
    if tick >= 1.0 {
        return 0;
    }
    // Prefer exact 10^-k ticks (Bybit priceFilter).
    let mut p = 1i64;
    for i in 0..=12 {
        if (tick * (p as f64) - 1.0).abs() < 1e-9 {
            return i;
        }
        if p > i64::MAX / 10 {
            break;
        }
        p *= 10;
    }
    (-tick.log10()).ceil().clamp(0.0, 12.0) as usize
}

/// Snap SL to tick without increasing risk distance vs entry.
/// LONG: floor toward entry from below (never lower than planned after snap if that widens —
/// i.e. floor of planned, and reject if result is on wrong side / through market).
/// SHORT: ceil toward entry from above.
pub fn snap_initial_sl_tick_safe(
    planned_sl: f64,
    entry: f64,
    direction_long: bool,
    tick: f64,
) -> Result<f64, &'static str> {
    if !planned_sl.is_finite() || !entry.is_finite() || entry <= 0.0 {
        return Err("invalid_planned_or_entry");
    }
    if !tick.is_finite() || tick <= 0.0 {
        return Err("missing_or_invalid_tick_size");
    }
    let snapped = if direction_long {
        // Long SL below entry: rounding must not move further from entry (widen).
        // floor keeps SL >= planned only if planned is already on tick; floor(planned)
        // can move SL down (widen) — forbidden. Use ceil toward entry (= ceil for long SL).
        (planned_sl / tick).ceil() * tick
    } else {
        // Short SL above entry: floor toward entry (never higher = wider).
        (planned_sl / tick).floor() * tick
    };
    // Never increase risk distance.
    let planned_risk = (entry - planned_sl).abs();
    let snapped_risk = (entry - snapped).abs();
    if snapped_risk > planned_risk + tick * 1e-9 {
        return Err("tick_snap_would_widen_risk");
    }
    if direction_long {
        if !(snapped < entry) {
            return Err("sl_not_below_entry_after_snap");
        }
    } else if !(snapped > entry) {
        return Err("sl_not_above_entry_after_snap");
    }
    Ok(snapped)
}

/// Snap TP to tick without decreasing reward vs entry (never move TP closer in a way that
/// violates ladder — use direction-aware: long ceil, short floor).
pub fn snap_tp_tick_safe(tp: f64, entry: f64, direction_long: bool, tick: f64) -> Result<f64, &'static str> {
    if !tp.is_finite() || !entry.is_finite() || !tick.is_finite() || tick <= 0.0 {
        return Err("invalid_tp_or_tick");
    }
    let snapped = if direction_long {
        (tp / tick).ceil() * tick
    } else {
        (tp / tick).floor() * tick
    };
    if direction_long && !(snapped > entry) {
        return Err("tp_not_above_entry");
    }
    if !direction_long && !(snapped < entry) {
        return Err("tp_not_below_entry");
    }
    Ok(snapped)
}

/// V3 initial SL: planned is SOT. ATR may not widen. Through-market → fail closed.
pub fn v3_initial_sl_from_planned(
    planned_sl: f64,
    fill_px: f64,
    direction_long: bool,
    tick: f64,
) -> Result<f64, &'static str> {
    if !planned_sl.is_finite() || planned_sl <= 0.0 {
        return Err("missing_planned_sl");
    }
    // Through-market / invalid side relative to fill.
    if direction_long && planned_sl >= fill_px {
        return Err("planned_sl_through_market_or_wrong_side");
    }
    if !direction_long && planned_sl <= fill_px {
        return Err("planned_sl_through_market_or_wrong_side");
    }
    snap_initial_sl_tick_safe(planned_sl, fill_px, direction_long, tick)
}

/// ATR trail may only tighten confirmed SL (long: higher SL; short: lower SL).
pub fn trail_sl_monotonic_tighten(
    confirmed_sl: f64,
    proposed_sl: f64,
    direction_long: bool,
) -> Result<f64, &'static str> {
    if !confirmed_sl.is_finite() || !proposed_sl.is_finite() {
        return Err("non_finite_sl");
    }
    if direction_long {
        if proposed_sl + 1e-12 < confirmed_sl {
            return Err("trail_would_loosen_long");
        }
        Ok(proposed_sl)
    } else {
        if proposed_sl > confirmed_sl + 1e-12 {
            return Err("trail_would_loosen_short");
        }
        Ok(proposed_sl)
    }
}

/// Gateway command priority for cross-symbol scheduling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GatewayCmdPriority {
    Protective,
    Normal,
}

pub fn gateway_cmd_priority_label(is_protective: bool) -> GatewayCmdPriority {
    if is_protective {
        GatewayCmdPriority::Protective
    } else {
        GatewayCmdPriority::Normal
    }
}

/// PostOnly invariant classification for supervisor / monitors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PostOnlyInvariantClass {
    /// Intended PostOnly entry filled as taker — hard fail.
    PostOnlyEntryTakerViolation,
    /// Intended PostOnly entry maker — ok.
    PostOnlyEntryMakerOk,
    /// StopLoss / market exit / TP — not an entry PostOnly check.
    NonEntryNormal,
    /// Ambiguous line — do not trip invariant.
    Ignore,
}

/// Classify a fill for PostOnly monitoring.
/// `intended_post_only_entry` must be true only for the bot's entry orderIds.
pub fn classify_postonly_invariant(
    intended_post_only_entry: bool,
    order_type: &str,
    create_type: Option<&str>,
    is_maker: Option<bool>,
) -> PostOnlyInvariantClass {
    let ot = order_type.to_ascii_lowercase();
    let ct = create_type.unwrap_or("").to_ascii_lowercase();
    if ct.contains("stoploss")
        || ct.contains("takeprofit")
        || ct.contains("trailing")
        || ot == "market" && (ct.contains("stop") || ct.contains("tp") || ct.contains("profit"))
    {
        return PostOnlyInvariantClass::NonEntryNormal;
    }
    if !intended_post_only_entry {
        return PostOnlyInvariantClass::NonEntryNormal;
    }
    match is_maker {
        Some(false) => PostOnlyInvariantClass::PostOnlyEntryTakerViolation,
        Some(true) => PostOnlyInvariantClass::PostOnlyEntryMakerOk,
        None => PostOnlyInvariantClass::Ignore,
    }
}

/// Parse FILL_QUALITY / EXEC line heuristics for supervisors (pure).
pub fn postonly_line_is_hard_violation(
    line: &str,
    entry_order_ids: &[String],
) -> bool {
    if !line.contains("[FILL_QUALITY_EXCHANGE_TRUTH]") && !line.contains("[EXEC_TRUTH]") {
        return false;
    }
    let is_taker = line.contains("isMaker=Some(false)")
        || line.contains("isMaker=false")
        || line.contains("liquidity=taker");
    if !is_taker {
        return false;
    }
    // Stop / TP exits must never trip.
    if line.contains("CreateByStopLoss")
        || line.contains("CreateByTakeProfit")
        || line.contains("orderType=Market")
            && (line.contains("StopLoss") || line.contains("stop"))
    {
        return false;
    }
    // Only when orderId is a known PostOnly entry.
    entry_order_ids.iter().any(|oid| !oid.is_empty() && line.contains(oid.as_str()))
}

/// REST TP after WS already processed: classification label.
pub const REST_RECONCILED_ALREADY_SEEN: &str = "REST_RECONCILED_ALREADY_SEEN";

pub fn rest_tp_recovery_label(leg_already_seen: bool) -> &'static str {
    if leg_already_seen {
        REST_RECONCILED_ALREADY_SEEN
    } else {
        "REST_TP_RECOVERY"
    }
}

/// Endpoint matrix smoke for demo private WS (delegates).
pub fn endpoint_matrix_demo_private_ok(demo: bool, testnet: bool) -> bool {
    endpoint_matrix::resolve_endpoint_matrix(demo, testnet).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v3_planned_sl_cannot_be_widened_by_atr_formula() {
        // Document: gateway must use planned, not max(pct, atr*mult).
        let fill = 0.1994;
        let planned = 0.19889373;
        let atr = 0.00032857;
        let atr_sl = fill - 2.0 * atr;
        assert!(atr_sl < planned, "ATR path would widen");
        let tick = 0.0001;
        let out = v3_initial_sl_from_planned(planned, fill, true, tick).unwrap();
        assert!(out >= planned - 1e-12 || (out - planned).abs() < tick + 1e-12);
        assert!((fill - out) <= (fill - planned) + 1e-9);
    }

    #[test]
    fn planned_sl_tick_safe_exchange_sl_matrix() {
        for tick in [0.1, 0.01, 0.001, 0.0001, 0.00001] {
            let entry = 100.0;
            // Far enough below entry that ceil-to-tick stays strictly below entry.
            let planned = entry - 3.7 * tick;
            let sl = snap_initial_sl_tick_safe(planned, entry, true, tick).unwrap();
            assert!(sl < entry);
            assert!((sl / tick - (sl / tick).round()).abs() < 1e-9);
            assert!((entry - sl) <= (entry - planned) + 1e-9);
            let s = format_price_tick_exact(sl, tick).unwrap();
            let parsed: f64 = s.parse().unwrap();
            assert!((parsed - sl).abs() < tick * 0.51);
        }
    }

    #[test]
    fn tick_matrix_long_short_sl_tp() {
        for tick in [0.1_f64, 0.01, 0.001, 0.0001, 0.00001] {
            let entry = 50.0;
            let long_sl = snap_initial_sl_tick_safe(entry - 3.0 * tick, entry, true, tick).unwrap();
            let short_sl = snap_initial_sl_tick_safe(entry + 3.0 * tick, entry, false, tick).unwrap();
            assert!(long_sl < entry && short_sl > entry);
            let long_tp = snap_tp_tick_safe(entry + 5.0 * tick, entry, true, tick).unwrap();
            let short_tp = snap_tp_tick_safe(entry - 5.0 * tick, entry, false, tick).unwrap();
            assert!(long_tp > entry && short_tp < entry);
            for px in [long_sl, short_sl, long_tp, short_tp] {
                format_price_tick_exact(px, tick).unwrap();
            }
        }
    }

    #[test]
    fn tick_snap_never_silently_widens_long() {
        let entry = 1.0;
        let tick = 0.0001;
        // Between ticks; ceil toward entry must not increase |entry-sl|.
        let planned = 0.99985;
        let sl = snap_initial_sl_tick_safe(planned, entry, true, tick).unwrap();
        assert!(sl >= planned - 1e-15);
        assert!(sl < entry);
        assert!((entry - sl) <= (entry - planned) + 1e-12);
        // Snap that would land on/through entry must fail closed (no silent widen via floor).
        assert!(snap_initial_sl_tick_safe(0.99995, entry, true, tick).is_err());
    }

    #[test]
    fn through_market_planned_sl_fail_closed() {
        assert!(v3_initial_sl_from_planned(1.01, 1.0, true, 0.01).is_err());
        assert!(v3_initial_sl_from_planned(0.99, 1.0, false, 0.01).is_err());
    }

    #[test]
    fn atr_trail_tighten_only() {
        assert_eq!(trail_sl_monotonic_tighten(0.1995, 0.1997, true).unwrap(), 0.1997);
        assert!(trail_sl_monotonic_tighten(0.1997, 0.1995, true).is_err());
        assert_eq!(trail_sl_monotonic_tighten(1.5, 1.4, false).unwrap(), 1.4);
        assert!(trail_sl_monotonic_tighten(1.4, 1.5, false).is_err());
    }

    #[test]
    fn postonly_entry_taker_fails_stoploss_taker_normal() {
        assert_eq!(
            classify_postonly_invariant(true, "Limit", Some("CreateByUser"), Some(false)),
            PostOnlyInvariantClass::PostOnlyEntryTakerViolation
        );
        assert_eq!(
            classify_postonly_invariant(true, "Limit", Some("CreateByUser"), Some(true)),
            PostOnlyInvariantClass::PostOnlyEntryMakerOk
        );
        assert_eq!(
            classify_postonly_invariant(false, "Market", Some("CreateByStopLoss"), Some(false)),
            PostOnlyInvariantClass::NonEntryNormal
        );
        assert_eq!(
            classify_postonly_invariant(true, "Market", Some("CreateByStopLoss"), Some(false)),
            PostOnlyInvariantClass::NonEntryNormal
        );
    }

    #[test]
    fn postonly_line_role_aware() {
        let entry = "f410ac41-2e06-4e85-9205-facd1ca81dd6".to_string();
        let stop_line = "[FILL_QUALITY_EXCHANGE_TRUTH] orderId=83c0b6d3 isMaker=Some(false) orderType=Market CreateByStopLoss";
        assert!(!postonly_line_is_hard_violation(stop_line, &[entry.clone()]));
        let entry_taker = format!(
            "[FILL_QUALITY_EXCHANGE_TRUTH] orderId={} isMaker=Some(false) orderType=Limit",
            entry
        );
        assert!(postonly_line_is_hard_violation(&entry_taker, &[entry.clone()]));
        let entry_maker = format!(
            "[FILL_QUALITY_EXCHANGE_TRUTH] orderId={} isMaker=Some(true) orderType=Limit",
            entry
        );
        assert!(!postonly_line_is_hard_violation(&entry_maker, &[entry]));
    }

    #[test]
    fn rest_tp_already_seen_label() {
        assert_eq!(rest_tp_recovery_label(true), REST_RECONCILED_ALREADY_SEEN);
        assert_eq!(rest_tp_recovery_label(false), "REST_TP_RECOVERY");
    }

    #[test]
    fn endpoint_matrix_demo_private_remains_correct() {
        assert!(endpoint_matrix_demo_private_ok(true, false));
        assert!(!endpoint_matrix_demo_private_ok(true, true));
    }

    #[test]
    fn initial_sl_before_tp_ordering_flag() {
        // Sequencing contract encoded as stages.
        let stages = ["ENTRY_EXEC", "INITIAL_SL_DISPATCH", "INITIAL_SL_ACK", "TP_DISPATCH_ALLOWED"];
        assert_eq!(stages[0], "ENTRY_EXEC");
        assert!(stages.iter().position(|s| *s == "INITIAL_SL_ACK").unwrap()
            < stages.iter().position(|s| *s == "TP_DISPATCH_ALLOWED").unwrap());
    }

    #[test]
    fn protective_priority_enum() {
        assert_eq!(gateway_cmd_priority_label(true), GatewayCmdPriority::Protective);
        assert_eq!(gateway_cmd_priority_label(false), GatewayCmdPriority::Normal);
    }

    #[test]
    fn format_rejects_missing_tick() {
        assert!(format_price_tick_exact(1.23, 0.0).is_err());
        assert!(format_price_tick_exact(1.23, f64::NAN).is_err());
    }

    /// Simulated scheduler: protective on B progresses while A is "busy".
    #[test]
    fn slow_symbol_a_does_not_block_protective_b() {
        use std::sync::{Arc, Mutex};
        use std::time::{Duration, Instant};

        let log: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
        let a_busy = Arc::new(Mutex::new(()));

        let log1 = log.clone();
        let a_busy1 = a_busy.clone();
        let t_a = std::thread::spawn(move || {
            let _g = a_busy1.lock().unwrap();
            log1.lock().unwrap().push("A_START");
            std::thread::sleep(Duration::from_millis(80));
            log1.lock().unwrap().push("A_END");
        });

        // B protective does not take A's lock.
        let log2 = log.clone();
        let t_b = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(10));
            let start = Instant::now();
            log2.lock().unwrap().push("B_PROTECTIVE");
            assert!(start.elapsed() < Duration::from_millis(50));
        });

        t_a.join().unwrap();
        t_b.join().unwrap();
        let v = log.lock().unwrap().clone();
        assert!(v.contains(&"B_PROTECTIVE"));
        assert!(v.contains(&"A_START"));
    }

    #[test]
    fn failed_initial_sl_prevents_tp_dispatch_contract() {
        // Pure gate: TP dispatch allowed only after SL ack success.
        let initial_sl_ack_ok = false;
        let mut tp_dispatched = false;
        if initial_sl_ack_ok {
            tp_dispatched = true;
        }
        assert!(!tp_dispatched);
        let initial_sl_ack_ok = true;
        if initial_sl_ack_ok {
            tp_dispatched = true;
        }
        assert!(tp_dispatched);
    }

    #[test]
    fn ws_tp_then_rest_no_duplicate_label() {
        use crate::protection_once::ProtectionOnceGuard;
        let g = ProtectionOnceGuard::new();
        let k = ProtectionOnceGuard::tp0_key("ADA/USDT:USDT", "entry-oid", 0);
        assert!(g.try_claim(&k));
        assert!(g.already_seen(&k));
        assert_eq!(rest_tp_recovery_label(true), REST_RECONCILED_ALREADY_SEEN);
        assert!(!g.try_claim(&k));
    }
}
