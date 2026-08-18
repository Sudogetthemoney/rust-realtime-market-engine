//! V3 fee-aware post-TP0 protection (v1).
//!
//! Computes FEE_ONLY_NET_ZERO_TARGET from private WS execution truth and never
//! loosens below PRICE_BE / current SL. Not a guaranteed net-BE (no slippage buffer).

use crate::lifecycle::snap_be_sl_price_to_tick;
use crate::net_be_diag::{fee_adjusted_zero_net_sl_long, fee_adjusted_zero_net_sl_short};
use std::sync::atomic::{AtomicU64, Ordering};

/// Process-wide last observed **taker** fill fee rate in bps (diagnostic only).
/// Must NOT be used as expected Market StopLoss taker estimate (account SOT owns that).
static CACHED_TAKER_FILL_FEE_BPS_BITS: AtomicU64 = AtomicU64::new(0);

#[inline]
fn f64_to_bits(x: f64) -> u64 {
    x.to_bits()
}

#[inline]
fn bits_to_f64(b: u64) -> f64 {
    f64::from_bits(b)
}

/// Record a taker **fill** fee observation (bps). Diagnostic only — not stop-fee SOT.
pub fn observe_taker_fee_bps(bps: f64) {
    if bps.is_finite() && bps > 0.0 && bps < 10_000.0 {
        CACHED_TAKER_FILL_FEE_BPS_BITS.store(f64_to_bits(bps), Ordering::Relaxed);
    }
}

/// Last observed taker fill fee bps (diagnostic). Prefer `fee_rate_sot` for expected stops.
pub fn cached_taker_fee_bps() -> Option<f64> {
    let b = CACHED_TAKER_FILL_FEE_BPS_BITS.load(Ordering::Relaxed);
    if b == 0 {
        return None;
    }
    let v = bits_to_f64(b);
    if v.is_finite() && v > 0.0 {
        Some(v)
    } else {
        None
    }
}

#[cfg(test)]
pub fn reset_taker_fee_cache_for_test() {
    CACHED_TAKER_FILL_FEE_BPS_BITS.store(0, Ordering::Relaxed);
}

/// Resolve expected Market StopLoss taker fee rate (bps) via account/symbol SOT.
/// Priority: config `slippage_fee_taker_bps` > 0 → `fee_rate_sot` account TAKER.
/// Never invents hardcoded 5.5 bps. Maker WS `feeRate` is never used.
pub fn resolve_expected_stop_taker_fee_bps(
    symbol: &str,
    config_slippage_taker_bps: f64,
) -> Option<f64> {
    crate::fee_rate_sot::resolve_expected_stop_taker_fee_bps(symbol, config_slippage_taker_bps)
}

/// Observe from a fill: prefer explicit exchange `fee_rate` (fraction), else fee/notional.
/// Maker fills are ignored for the diagnostic taker cache (and never feed stop-fee SOT).
/// Taker fills are checked against fee-rate SOT for DEMO drift.
pub fn observe_fill_fee_rate(
    is_maker: Option<bool>,
    fee_rate_fraction: Option<f64>,
    exec_fee_usdt: Option<f64>,
    exec_px: f64,
    exec_qty: f64,
) {
    observe_fill_fee_rate_for_symbol("", is_maker, fee_rate_fraction, exec_fee_usdt, exec_px, exec_qty);
}

/// Symbol-aware observe (preferred): enables DEMO_FEE_RATE_DRIFT vs schedule/API.
pub fn observe_fill_fee_rate_for_symbol(
    symbol: &str,
    is_maker: Option<bool>,
    fee_rate_fraction: Option<f64>,
    exec_fee_usdt: Option<f64>,
    exec_px: f64,
    exec_qty: f64,
) {
    if let Some(fr) = fee_rate_fraction {
        if fr.is_finite() {
            let s = format!("{:.12}", fr);
            crate::fee_rate_sot::observe_taker_execution_rate(symbol, is_maker, Some(&s));
        }
    }
    if is_maker != Some(false) {
        return; // maker feeRate describes that fill only — never expected taker
    }
    if let Some(fr) = fee_rate_fraction {
        if fr.is_finite() && fr > 0.0 {
            observe_taker_fee_bps(fr * 10_000.0);
            return;
        }
    }
    if let (Some(fee), true) = (exec_fee_usdt, exec_px > 0.0 && exec_qty > 0.0) {
        let notional = exec_px * exec_qty;
        if let Some(bps) = crate::fee_bps::fee_usdt_to_bps(fee, notional) {
            observe_taker_fee_bps(bps);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeeAwareBeOutcome {
    RequestFeeAware,
    FallbackPriceBe,
    RetainActive,
    FeeAwareUnavailableUsePriceBe,
}

#[derive(Debug, Clone)]
pub struct FeeAwareBeCalc {
    pub price_be: f64,
    pub fee_zero_raw: Option<f64>,
    pub fee_zero_tick: Option<f64>,
    pub desired: f64,
    pub placeable: bool,
    pub price_be_placeable: bool,
    pub expected_remaining_exit_fee_rate_bps: Option<f64>,
    pub outcome: FeeAwareBeOutcome,
    pub reason: &'static str,
}

/// Snap toward MORE protection: LONG ceil, SHORT floor (via lifecycle helper).
#[inline]
pub fn snap_fee_zero_toward_protection(raw: f64, direction_long: bool, tick: f64) -> f64 {
    snap_be_sl_price_to_tick(raw, direction_long, tick)
}

/// Never loosen: LONG max, SHORT min of candidates.
#[inline]
pub fn tighten_sl_candidates(
    direction_long: bool,
    price_be_a: f64,
    fee_zero_b: Option<f64>,
    current_active_sl: f64,
) -> f64 {
    let mut d = price_be_a;
    if let Some(b) = fee_zero_b {
        d = if direction_long { d.max(b) } else { d.min(b) };
    }
    if current_active_sl.is_finite() && current_active_sl > 0.0 {
        d = if direction_long {
            d.max(current_active_sl)
        } else {
            d.min(current_active_sl)
        };
    }
    d
}

/// Same trigger reference semantics as exchange LastPrice StopLoss.
/// LONG placeable iff trigger strictly below ref; SHORT strictly above.
#[inline]
pub fn stop_trigger_placeable(
    desired: f64,
    trigger_ref: f64,
    direction_long: bool,
) -> bool {
    if !(desired.is_finite() && desired > 0.0 && trigger_ref.is_finite() && trigger_ref > 0.0) {
        return false;
    }
    if direction_long {
        desired < trigger_ref
    } else {
        desired > trigger_ref
    }
}

/// FEE_ONLY_NET_ZERO_TARGET (raw, before tick snap).
pub fn fee_only_net_zero_target_raw(
    direction_long: bool,
    entry_vwap: f64,
    remaining_qty: f64,
    realized_gross: f64,
    paid_entry_fee: f64,
    paid_exit_fee: f64,
    funding_known: f64,
    stop_taker_fee_bps: f64,
) -> Option<f64> {
    let entry_plus_funding = paid_entry_fee + funding_known;
    if direction_long {
        fee_adjusted_zero_net_sl_long(
            entry_vwap,
            remaining_qty,
            realized_gross,
            entry_plus_funding,
            paid_exit_fee,
            stop_taker_fee_bps,
        )
    } else {
        fee_adjusted_zero_net_sl_short(
            entry_vwap,
            remaining_qty,
            realized_gross,
            entry_plus_funding,
            paid_exit_fee,
            stop_taker_fee_bps,
        )
    }
}

/// Full post-TP0 decision (no I/O).
pub fn decide_fee_aware_post_tp0_sl(
    direction_long: bool,
    entry_vwap: f64,
    remaining_qty: f64,
    realized_gross: f64,
    paid_entry_fee: f64,
    paid_exit_fee: f64,
    funding_known: f64,
    price_be_a: f64,
    current_active_sl: f64,
    tick: f64,
    trigger_ref: f64,
    expected_taker_fee_bps: Option<f64>,
) -> FeeAwareBeCalc {
    let price_be_placeable = stop_trigger_placeable(price_be_a, trigger_ref, direction_long);

    let (fee_zero_raw, fee_zero_tick, rate, unavailable) = match expected_taker_fee_bps {
        Some(bps) if bps.is_finite() && bps > 0.0 => {
            let raw = fee_only_net_zero_target_raw(
                direction_long,
                entry_vwap,
                remaining_qty,
                realized_gross,
                paid_entry_fee,
                paid_exit_fee,
                funding_known,
                bps,
            );
            let tick_snapped = raw.map(|r| snap_fee_zero_toward_protection(r, direction_long, tick));
            (raw, tick_snapped, Some(bps), false)
        }
        _ => (None, None, None, true),
    };

    let desired = tighten_sl_candidates(direction_long, price_be_a, fee_zero_tick, current_active_sl);
    let placeable = stop_trigger_placeable(desired, trigger_ref, direction_long);

    let (outcome, reason, final_desired) = if unavailable {
        (
            FeeAwareBeOutcome::FeeAwareUnavailableUsePriceBe,
            "FEE_AWARE_TARGET_UNAVAILABLE",
            price_be_a,
        )
    } else if placeable {
        (
            FeeAwareBeOutcome::RequestFeeAware,
            "fee_aware_placeable",
            desired,
        )
    } else if price_be_placeable {
        (
            FeeAwareBeOutcome::FallbackPriceBe,
            "V3_FEE_AWARE_BE_NOT_PLACEABLE_FALLBACK_PRICE_BE",
            price_be_a,
        )
    } else {
        (
            FeeAwareBeOutcome::RetainActive,
            "fee_aware_and_price_be_not_placeable_retain_active",
            current_active_sl,
        )
    };

    // Final request must still never loosen vs current when we request an update.
    let final_desired = match outcome {
        FeeAwareBeOutcome::RetainActive => current_active_sl,
        _ => tighten_sl_candidates(direction_long, final_desired, None, current_active_sl),
    };

    FeeAwareBeCalc {
        price_be: price_be_a,
        fee_zero_raw,
        fee_zero_tick,
        desired: final_desired,
        placeable: stop_trigger_placeable(final_desired, trigger_ref, direction_long),
        price_be_placeable,
        expected_remaining_exit_fee_rate_bps: rate,
        outcome,
        reason,
    }
}

pub fn log_fee_aware_be_calc(
    lifecycle_id: &str,
    symbol: &str,
    direction_long: bool,
    entry: f64,
    remaining_qty: f64,
    realized_gross: f64,
    paid_entry_fee: f64,
    paid_exit_fee: f64,
    funding_known: f64,
    trigger_ref: f64,
    calc: &FeeAwareBeCalc,
) {
    let fee_src = crate::fee_rate_sot::cached_symbol_fee_rate(symbol)
        .map(|r| r.source)
        .unwrap_or("UNAVAILABLE");
    let expected_stop_fee_rate = calc
        .expected_remaining_exit_fee_rate_bps
        .map(|bps| bps / 10_000.0);
    tracing::info!(
        target: "strategy",
        "[V3_FEE_AWARE_BE_CALC] lifecycle_id={} symbol={} side={} entry={:.8} remaining_qty={:.6} realized_gross={:.6} paid_entry_fee={:.6} paid_exit_fee={:.6} fee_rate_source={} expected_stop_fee_rate={:?} expected_remaining_exit_fee_rate_bps={:?} funding_known={:.6} price_be={:.8} target_before_tick={:?} target_after_tick={:?} fee_zero_raw={:?} fee_zero_tick={:?} current_market={:.8} placeable={} outcome={:?} reason={}",
        lifecycle_id,
        symbol,
        if direction_long { "LONG" } else { "SHORT" },
        entry,
        remaining_qty,
        realized_gross,
        paid_entry_fee,
        paid_exit_fee,
        fee_src,
        expected_stop_fee_rate,
        calc.expected_remaining_exit_fee_rate_bps,
        funding_known,
        calc.price_be,
        calc.fee_zero_raw,
        calc.fee_zero_tick,
        calc.fee_zero_raw,
        calc.fee_zero_tick,
        trigger_ref,
        calc.placeable,
        calc.outcome,
        calc.reason,
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    const TAKER: f64 = 5.5;

    #[test]
    fn near_regression_fee_zero_snaps_above_price_be() {
        reset_taker_fee_cache_for_test();
        let entry = 1.6306;
        let rem = 2023.1;
        let tp_gross = (1.6323 - entry) * 1042.1;
        let entry_fee = 0.99962303;
        let tp_fee = 0.34020397;
        let price_be = 1.6307;
        let tick = 0.0001;
        let last = 1.6323;
        let calc = decide_fee_aware_post_tp0_sl(
            true,
            entry,
            rem,
            tp_gross,
            entry_fee,
            tp_fee,
            0.0,
            price_be,
            1.62761436, // old initial-ish SL after move still below BE
            tick,
            last,
            Some(TAKER),
        );
        let b = calc.fee_zero_tick.unwrap();
        assert!((b - 1.6313).abs() < 1e-9, "B snapped={b}");
        assert!(b > price_be);
        assert_eq!(calc.outcome, FeeAwareBeOutcome::RequestFeeAware);
        assert!((calc.desired - 1.6313).abs() < 1e-9);
        assert!(calc.placeable);
    }

    #[test]
    fn apt_regression_fee_zero_snaps_0_6105() {
        let entry = 0.6103;
        let rem = 5401.87;
        let tp_gross = (0.6111 - entry) * 2782.77;
        let calc = decide_fee_aware_post_tp0_sl(
            true,
            entry,
            rem,
            tp_gross,
            0.99901716,
            0.34011015,
            0.0,
            0.6104,
            0.60889797,
            0.0001,
            0.6111,
            Some(TAKER),
        );
        let b = calc.fee_zero_tick.unwrap();
        assert!((b - 0.6105).abs() < 1e-9, "B snapped={b}");
        assert_eq!(calc.outcome, FeeAwareBeOutcome::RequestFeeAware);
        assert!((calc.desired - 0.6105).abs() < 1e-9);
    }

    #[test]
    fn bch_not_placeable_falls_back_to_price_be_no_force_close() {
        let calc = decide_fee_aware_post_tp0_sl(
            true,
            216.0,
            15.24,
            2.352,
            2.741904,
            0.3391584,
            0.0,
            216.1,
            214.7,
            0.1,
            216.2, // market at TP0 tick
            Some(TAKER),
        );
        let b = calc.fee_zero_tick.unwrap();
        assert!((b - 216.2).abs() < 1e-9, "B snapped={b}");
        assert_eq!(calc.outcome, FeeAwareBeOutcome::FallbackPriceBe);
        assert!((calc.desired - 216.1).abs() < 1e-9);
        assert_eq!(calc.reason, "V3_FEE_AWARE_BE_NOT_PLACEABLE_FALLBACK_PRICE_BE");
    }

    #[test]
    fn short_fee_zero_floor_tick_and_tighten() {
        // SHORT: entry 100, TP0 below, fees imply stop below price-BE.
        let entry = 100.0;
        let rem = 10.0;
        let tp_qty = 5.0;
        let tp_px = 99.0;
        let tp_gross = (entry - tp_px) * tp_qty; // 5.0
        let entry_fee = 0.55;
        let tp_fee = 0.1;
        let price_be = 99.9; // entry - tick
        let tick = 0.1;
        let raw = fee_only_net_zero_target_raw(
            false, entry, rem, tp_gross, entry_fee, tp_fee, 0.0, TAKER,
        )
        .unwrap();
        let snapped = snap_fee_zero_toward_protection(raw, false, tick);
        assert!(snapped <= raw + 1e-12);
        let last = 99.5;
        let calc = decide_fee_aware_post_tp0_sl(
            false,
            entry,
            rem,
            tp_gross,
            entry_fee,
            tp_fee,
            0.0,
            price_be,
            100.5, // current SL above entry (initial)
            tick,
            last,
            Some(TAKER),
        );
        // desired = min(price_be, fee_zero, current_sl)
        assert!(calc.desired <= price_be + 1e-12);
        assert!(calc.desired <= 100.5 + 1e-12);
        if calc.fee_zero_tick.is_some() {
            assert!(calc.desired <= calc.fee_zero_tick.unwrap() + 1e-12);
        }
    }

    #[test]
    fn short_through_market_falls_back_price_be() {
        // Force fee_zero well below last so SHORT trigger would be through market.
        let entry = 100.0;
        let price_be = 99.9;
        let last = 99.5;
        let calc = decide_fee_aware_post_tp0_sl(
            false,
            entry,
            10.0,
            0.5,
            10.0, // huge entry fee → aggressive (low) fee-zero
            1.0,
            0.0,
            price_be,
            100.5,
            0.1,
            last,
            Some(TAKER),
        );
        let b = calc.fee_zero_tick.expect("fee zero");
        assert!(
            !stop_trigger_placeable(b, last, false),
            "precondition: B={b} not placeable vs last={last}"
        );
        assert!(stop_trigger_placeable(price_be, last, false));
        assert_eq!(calc.outcome, FeeAwareBeOutcome::FallbackPriceBe);
        assert!((calc.desired - price_be).abs() < 1e-9);
    }

    #[test]
    fn short_feasible_requests_fee_aware() {
        let entry = 100.0;
        let price_be = 99.9;
        let last = 99.0; // plenty of room below for short SL
        let calc = decide_fee_aware_post_tp0_sl(
            false,
            entry,
            10.0,
            5.0,
            0.55,
            0.1,
            0.0,
            price_be,
            100.5,
            0.1,
            last,
            Some(TAKER),
        );
        assert!(calc.fee_zero_tick.is_some());
        let desired = calc.desired;
        assert!(desired <= price_be + 1e-12);
        assert!(stop_trigger_placeable(desired, last, false));
        assert_eq!(calc.outcome, FeeAwareBeOutcome::RequestFeeAware);
    }

    #[test]
    fn unavailable_rate_uses_price_be() {
        reset_taker_fee_cache_for_test();
        let calc = decide_fee_aware_post_tp0_sl(
            true,
            1.6306,
            2023.1,
            1.77,
            1.0,
            0.34,
            0.0,
            1.6307,
            1.6276,
            0.0001,
            1.6323,
            None,
        );
        assert_eq!(calc.outcome, FeeAwareBeOutcome::FeeAwareUnavailableUsePriceBe);
        assert!((calc.desired - 1.6307).abs() < 1e-9);
        assert_eq!(calc.reason, "FEE_AWARE_TARGET_UNAVAILABLE");
    }

    #[test]
    fn never_loosen_below_current_sl_long() {
        let calc = decide_fee_aware_post_tp0_sl(
            true,
            1.6306,
            2023.1,
            1.77157,
            0.99962303,
            0.34020397,
            0.0,
            1.6307,
            1.6320, // already tighter than B
            0.0001,
            1.6330,
            Some(TAKER),
        );
        assert!(calc.desired >= 1.6320 - 1e-12);
    }

    #[test]
    fn resolve_uses_account_or_schedule_not_config_slippage() {
        reset_taker_fee_cache_for_test();
        use rust_decimal_macros::dec;
        assert_eq!(
            crate::fee_rate_sot::resolve_taker_bps_pure(Some(dec!(6.0))),
            Some(dec!(6.0))
        );
        assert_eq!(
            crate::fee_rate_sot::resolve_taker_bps_pure(Some(dec!(5.5))),
            Some(dec!(5.5))
        );
        assert_eq!(crate::fee_rate_sot::resolve_taker_bps_pure(None), None);
        // Config slippage arg ignored by resolve_expected_stop_taker_fee_bps
        crate::fee_rate_sot::reset_fee_rate_cache_for_test();
        crate::fee_rate_sot::insert_test_fee_rate(
            "ETH/USDT:USDT",
            dec!(0.0002),
            dec!(0.00055),
            "DEMO_EXECUTION_DERIVED",
        );
        assert_eq!(
            resolve_expected_stop_taker_fee_bps("ETH/USDT:USDT", 99.0),
            Some(5.5)
        );
    }

    #[test]
    fn observe_only_taker_fills_diagnostic() {
        reset_taker_fee_cache_for_test();
        observe_fill_fee_rate(Some(true), Some(0.0002), Some(1.0), 100.0, 10.0);
        assert!(cached_taker_fee_bps().is_none());
        // Maker must not become expected stop taker.
        assert_eq!(
            crate::fee_rate_sot::resolve_taker_bps_pure(None),
            None
        );
        observe_fill_fee_rate(Some(false), Some(0.00055), None, 100.0, 10.0);
        assert!((cached_taker_fee_bps().unwrap() - 5.5).abs() < 1e-9);
        // Diagnostic fill cache still must not feed expected stop without account/schedule SOT.
        assert_eq!(
            crate::fee_rate_sot::resolve_taker_bps_pure(None),
            None
        );
    }
}
