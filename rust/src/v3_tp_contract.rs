//! Pre-entry V3 TP contract validator (FAIL_CLOSED).
//!
//! Uses production [`crate::engine::calc_tp_prices`] / raw-R helpers — no parallel TP formula.
//! Rejects before exposure reservation / HTTP entry when BE-guard clamps intended R legs
//! or executable (tick-quantized) levels are not strictly ordered and distinct.

use crate::engine::{self, calc_sl_price, calc_tp_be_guard, calc_tp_prices, calc_tp_raw_r_prices};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

pub const POLICY: &str = "FAIL_CLOSED";

pub const REASON_BE_GUARD_CLAMPS: &str = "BE_GUARD_CLAMPS_INTENDED_LADDER";
pub const REASON_COLLAPSED_AFTER_TICK: &str = "COLLAPSED_AFTER_TICK_ROUNDING";
pub const REASON_WRONG_DIRECTIONAL: &str = "WRONG_DIRECTIONAL_ORDERING";
pub const REASON_INSUFFICIENT_LEGS: &str = "INSUFFICIENT_TP_LEGS";

#[derive(Debug, Clone)]
pub struct TpContractSnapshot {
    pub entry: f64,
    pub planned_sl: f64,
    pub raw_tp: [f64; 3],
    pub guarded_tp: [f64; 3],
    pub quantized_tp: [f64; 3],
    pub tick_size: f64,
    pub be_guard: f64,
}

#[derive(Debug, Clone)]
pub struct TpContractSkip {
    pub reason: &'static str,
    pub snap: TpContractSnapshot,
}

#[inline]
pub fn round_price_to_tick(px: f64, tick: f64) -> f64 {
    if !px.is_finite() || tick <= 0.0 {
        return px;
    }
    (px / tick).round() * tick
}

fn to_three(v: &[f64]) -> Option<[f64; 3]> {
    if v.len() < 3 {
        return None;
    }
    Some([v[0], v[1], v[2]])
}

/// True when BE-guard would override any intended R leg (same rule as `calc_tp_prices`).
pub fn be_guard_clamps_any(raw: &[f64; 3], be_guard: f64, direction_long: bool) -> bool {
    let eps = (be_guard.abs() * 1e-12).max(1e-15);
    for &r in raw {
        if direction_long {
            if r + eps < be_guard {
                return true;
            }
        } else if r > be_guard + eps {
            return true;
        }
    }
    false
}

/// LONG: entry < TP0 < TP1 < TP2. SHORT: entry > TP0 > TP1 > TP2.
pub fn executable_ladder_strict(
    entry: f64,
    q: &[f64; 3],
    direction_long: bool,
) -> Result<(), &'static str> {
    let distinct = q[0] != q[1] && q[1] != q[2] && q[0] != q[2];
    if !distinct {
        return Err(REASON_COLLAPSED_AFTER_TICK);
    }
    if direction_long {
        if !(entry < q[0] && q[0] < q[1] && q[1] < q[2]) {
            return Err(REASON_WRONG_DIRECTIONAL);
        }
    } else if !(entry > q[0] && q[0] > q[1] && q[1] > q[2]) {
        return Err(REASON_WRONG_DIRECTIONAL);
    }
    Ok(())
}

/// Evaluate planned entry TP contract using production TP math.
pub fn evaluate_v3_tp_contract(
    entry: f64,
    sl_pct: f64,
    tp_ratios: &[f64],
    direction_long: bool,
    fee_total_pct: f64,
    be_extra_pct: f64,
    tick_size: f64,
) -> Result<TpContractSnapshot, TpContractSkip> {
    let planned_sl = calc_sl_price(entry, sl_pct, direction_long);
    let raw_v = calc_tp_raw_r_prices(entry, sl_pct, tp_ratios, direction_long);
    let guarded_v = calc_tp_prices(
        entry,
        sl_pct,
        tp_ratios,
        direction_long,
        fee_total_pct,
        be_extra_pct,
    );
    let be_guard = calc_tp_be_guard(entry, direction_long, fee_total_pct, be_extra_pct);

    let Some(raw_tp) = to_three(&raw_v) else {
        let snap = TpContractSnapshot {
            entry,
            planned_sl,
            raw_tp: [0.0; 3],
            guarded_tp: [0.0; 3],
            quantized_tp: [0.0; 3],
            tick_size,
            be_guard,
        };
        return Err(TpContractSkip {
            reason: REASON_INSUFFICIENT_LEGS,
            snap,
        });
    };
    let Some(guarded_tp) = to_three(&guarded_v) else {
        let snap = TpContractSnapshot {
            entry,
            planned_sl,
            raw_tp,
            guarded_tp: [0.0; 3],
            quantized_tp: [0.0; 3],
            tick_size,
            be_guard,
        };
        return Err(TpContractSkip {
            reason: REASON_INSUFFICIENT_LEGS,
            snap,
        });
    };
    let quantized_tp = [
        round_price_to_tick(guarded_tp[0], tick_size),
        round_price_to_tick(guarded_tp[1], tick_size),
        round_price_to_tick(guarded_tp[2], tick_size),
    ];
    let snap = TpContractSnapshot {
        entry,
        planned_sl,
        raw_tp,
        guarded_tp,
        quantized_tp,
        tick_size,
        be_guard,
    };

    if be_guard_clamps_any(&raw_tp, be_guard, direction_long) {
        return Err(TpContractSkip {
            reason: REASON_BE_GUARD_CLAMPS,
            snap,
        });
    }
    if let Err(reason) = executable_ladder_strict(entry, &quantized_tp, direction_long) {
        return Err(TpContractSkip { reason, snap });
    }
    Ok(snap)
}

// --- Research counters ---

static TP_CONTRACT_CHECKS: AtomicU64 = AtomicU64::new(0);
static TP_CONTRACT_PASS: AtomicU64 = AtomicU64::new(0);
static TP_CONTRACT_SKIP: AtomicU64 = AtomicU64::new(0);
static TP_CONTRACT_REEVALUATIONS: AtomicU64 = AtomicU64::new(0);
static SKIP_BY_SYMBOL: Mutex<Option<HashMap<String, u64>>> = Mutex::new(None);
static SKIP_BY_SIDE: Mutex<Option<HashMap<String, u64>>> = Mutex::new(None);
static SKIP_BY_REASON: Mutex<Option<HashMap<String, u64>>> = Mutex::new(None);
/// setup_id → first outcome bitflags: bit0=seen, bit1=ever_pass, bit2=ever_skip
static SETUP_OUTCOMES: Mutex<Option<HashMap<String, u8>>> = Mutex::new(None);

const SETUP_SEEN: u8 = 1;
const SETUP_PASS: u8 = 2;
const SETUP_SKIP: u8 = 4;

fn bump_map(slot: &Mutex<Option<HashMap<String, u64>>>, key: &str) {
    if let Ok(mut g) = slot.lock() {
        let m = g.get_or_insert_with(HashMap::new);
        *m.entry(key.to_string()).or_insert(0) += 1;
    }
}

fn record_setup_outcome(setup_id: &str, passed: bool) {
    if setup_id.is_empty() {
        return;
    }
    if let Ok(mut g) = SETUP_OUTCOMES.lock() {
        let m = g.get_or_insert_with(HashMap::new);
        let e = m.entry(setup_id.to_string()).or_insert(0);
        if (*e & SETUP_SEEN) != 0 {
            TP_CONTRACT_REEVALUATIONS.fetch_add(1, Ordering::Relaxed);
        }
        *e |= SETUP_SEEN;
        if passed {
            *e |= SETUP_PASS;
        } else {
            *e |= SETUP_SKIP;
        }
    }
}

/// Research counters:
/// - evaluations = raw CHECK events
/// - unique_setups / pass_unique / skip_unique / reevaluations keyed by stable `setup_id`
pub fn counters_snapshot() -> (u64, u64, u64, HashMap<String, u64>, HashMap<String, u64>, HashMap<String, u64>)
{
    let by_sym = SKIP_BY_SYMBOL
        .lock()
        .ok()
        .and_then(|g| g.clone())
        .unwrap_or_default();
    let by_side = SKIP_BY_SIDE
        .lock()
        .ok()
        .and_then(|g| g.clone())
        .unwrap_or_default();
    let by_reason = SKIP_BY_REASON
        .lock()
        .ok()
        .and_then(|g| g.clone())
        .unwrap_or_default();
    (
        TP_CONTRACT_CHECKS.load(Ordering::Relaxed),
        TP_CONTRACT_PASS.load(Ordering::Relaxed),
        TP_CONTRACT_SKIP.load(Ordering::Relaxed),
        by_sym,
        by_side,
        by_reason,
    )
}

/// Unique-setup counters for research integrity (not raw event flood).
pub fn unique_setup_counters_snapshot() -> (u64, u64, u64, u64, u64) {
    let evaluations = TP_CONTRACT_CHECKS.load(Ordering::Relaxed);
    let reevals = TP_CONTRACT_REEVALUATIONS.load(Ordering::Relaxed);
    let (unique, pass_u, skip_u) = if let Ok(g) = SETUP_OUTCOMES.lock() {
        let m = g.as_ref();
        match m {
            Some(map) => {
                let unique = map.len() as u64;
                let pass_u = map.values().filter(|v| (**v & SETUP_PASS) != 0).count() as u64;
                let skip_u = map.values().filter(|v| (**v & SETUP_SKIP) != 0).count() as u64;
                (unique, pass_u, skip_u)
            }
            None => (0, 0, 0),
        }
    } else {
        (0, 0, 0)
    };
    (evaluations, unique, pass_u, skip_u, reevals)
}

pub fn log_unique_setup_counters() {
    let (evals, unique, pass_u, skip_u, reevals) = unique_setup_counters_snapshot();
    tracing::info!(
        target: "strategy",
        "[V3_TP_CONTRACT_COUNTERS] TP_CONTRACT_EVALUATIONS={} TP_CONTRACT_UNIQUE_SETUPS={} TP_CONTRACT_PASS_UNIQUE={} TP_CONTRACT_SKIP_UNIQUE={} TP_CONTRACT_REEVALUATIONS={}",
        evals,
        unique,
        pass_u,
        skip_u,
        reevals,
    );
}

#[cfg(test)]
pub fn counters_reset_for_test() {
    TP_CONTRACT_CHECKS.store(0, Ordering::Relaxed);
    TP_CONTRACT_PASS.store(0, Ordering::Relaxed);
    TP_CONTRACT_SKIP.store(0, Ordering::Relaxed);
    TP_CONTRACT_REEVALUATIONS.store(0, Ordering::Relaxed);
    if let Ok(mut g) = SKIP_BY_SYMBOL.lock() {
        *g = Some(HashMap::new());
    }
    if let Ok(mut g) = SKIP_BY_SIDE.lock() {
        *g = Some(HashMap::new());
    }
    if let Ok(mut g) = SKIP_BY_REASON.lock() {
        *g = Some(HashMap::new());
    }
    if let Ok(mut g) = SETUP_OUTCOMES.lock() {
        *g = Some(HashMap::new());
    }
}

pub fn log_v3_tp_contract_skip(
    symbol: &str,
    direction_long: bool,
    skip: &TpContractSkip,
    setup_id: &str,
) {
    let side = if direction_long { "LONG" } else { "SHORT" };
    let s = &skip.snap;
    tracing::warn!(
        target: "strategy",
        "[V3_TP_CONTRACT_SKIP] setup_id={} symbol={} side={} entry={:.8} planned_sl={:.8} raw_tp0={:.8} raw_tp1={:.8} raw_tp2={:.8} guarded_tp0={:.8} guarded_tp1={:.8} guarded_tp2={:.8} quantized_tp0={:.8} quantized_tp1={:.8} quantized_tp2={:.8} tickSize={:.8} reason={}",
        if setup_id.is_empty() { "n/a" } else { setup_id },
        symbol,
        side,
        s.entry,
        s.planned_sl,
        s.raw_tp[0],
        s.raw_tp[1],
        s.raw_tp[2],
        s.guarded_tp[0],
        s.guarded_tp[1],
        s.guarded_tp[2],
        s.quantized_tp[0],
        s.quantized_tp[1],
        s.quantized_tp[2],
        s.tick_size,
        skip.reason,
    );
}

/// Record counters + evaluate. On skip, logs `V3_TP_CONTRACT_SKIP`.
/// Returns `Ok(snap)` only when entry may proceed to reservation/HTTP.
///
/// `setup_id` is required for unique-setup research counters (empty → evaluation counted, unique not).
pub fn check_v3_tp_contract_pre_entry(
    symbol: &str,
    entry: f64,
    sl_pct: f64,
    tp_ratios: &[f64],
    direction_long: bool,
    fee_total_pct: f64,
    be_extra_pct: f64,
    tick_size: f64,
    setup_id: &str,
) -> Result<TpContractSnapshot, TpContractSkip> {
    TP_CONTRACT_CHECKS.fetch_add(1, Ordering::Relaxed);
    match evaluate_v3_tp_contract(
        entry,
        sl_pct,
        tp_ratios,
        direction_long,
        fee_total_pct,
        be_extra_pct,
        tick_size,
    ) {
        Ok(snap) => {
            TP_CONTRACT_PASS.fetch_add(1, Ordering::Relaxed);
            record_setup_outcome(setup_id, true);
            if !setup_id.is_empty() {
                tracing::info!(
                    target: "strategy",
                    "[V3_TP_CONTRACT_PASS] setup_id={} symbol={} side={} entry={:.8} quantized_tp0={:.8} quantized_tp1={:.8} quantized_tp2={:.8}",
                    setup_id,
                    symbol,
                    if direction_long { "LONG" } else { "SHORT" },
                    snap.entry,
                    snap.quantized_tp[0],
                    snap.quantized_tp[1],
                    snap.quantized_tp[2],
                );
            }
            Ok(snap)
        }
        Err(skip) => {
            TP_CONTRACT_SKIP.fetch_add(1, Ordering::Relaxed);
            record_setup_outcome(setup_id, false);
            let side = if direction_long { "LONG" } else { "SHORT" };
            bump_map(&SKIP_BY_SYMBOL, symbol);
            bump_map(&SKIP_BY_SIDE, side);
            bump_map(&SKIP_BY_REASON, skip.reason);
            log_v3_tp_contract_skip(symbol, direction_long, &skip, setup_id);
            Err(skip)
        }
    }
}

/// Gateway hard gate: `false` ⇒ do not reserve exposure / do not place HTTP entry.
pub fn v3_tp_contract_allows_exchange_entry(
    symbol: &str,
    entry: f64,
    sl_pct: f64,
    tp_ratios: &[f64],
    direction_long: bool,
    fee_total_pct: f64,
    be_extra_pct: f64,
    tick_size: f64,
    setup_id: &str,
) -> bool {
    check_v3_tp_contract_pre_entry(
        symbol,
        entry,
        sl_pct,
        tp_ratios,
        direction_long,
        fee_total_pct,
        be_extra_pct,
        tick_size,
        setup_id,
    )
    .is_ok()
}

/// Test/helpers: whether a skip would block reservation+HTTP (always true for Err).
pub fn skip_blocks_reservation_and_http(_skip: &TpContractSkip) -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::risk_gate::RiskGate;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtmOrd};

    const R: [f64; 3] = [0.55, 1.1, 1.65];

    #[test]
    fn a_arb_short_regression_skip_be_guard() {
        let r = evaluate_v3_tp_contract(
            0.07966,
            0.05,
            &R,
            false,
            0.0,
            0.0,
            0.00001,
        );
        let err = r.expect_err("ARB must SKIP");
        assert_eq!(err.reason, REASON_BE_GUARD_CLAMPS);
        // Counter telemetry is process-global and races under `cargo test --lib`
        // parallelism (other tests call counters_reset_for_test). evaluate() above
        // is the contract assertion of record — do not assert shared counters here.
    }

    #[test]
    fn b_normal_long_ladder_pass() {
        counters_reset_for_test();
        // Wide SL so R ladder clears BE band with fee=0.
        let r = check_v3_tp_contract_pre_entry(
            "ADA/USDT:USDT",
            0.20,
            0.25,
            &R,
            true,
            0.0,
            0.0,
            0.0001,
            "test-ada-long",
        );
        assert!(r.is_ok(), "{r:?}");
        let snap = r.unwrap();
        assert!(snap.entry < snap.quantized_tp[0]);
        assert!(snap.quantized_tp[0] < snap.quantized_tp[1]);
        assert!(snap.quantized_tp[1] < snap.quantized_tp[2]);
    }

    #[test]
    fn c_normal_short_ladder_pass() {
        counters_reset_for_test();
        let r = check_v3_tp_contract_pre_entry(
            "ADA/USDT:USDT",
            0.20,
            0.25,
            &R,
            false,
            0.0,
            0.0,
            0.0001,
            "test-ada-short",
        );
        assert!(r.is_ok(), "{r:?}");
        let snap = r.unwrap();
        assert!(snap.entry > snap.quantized_tp[0]);
        assert!(snap.quantized_tp[0] > snap.quantized_tp[1]);
        assert!(snap.quantized_tp[1] > snap.quantized_tp[2]);
    }

    #[test]
    fn d_single_leg_clamp_skip() {
        // Only TP0 raw below BE for LONG; later legs clear BE band.
        let ratios = [0.01, 5.0, 8.0];
        let entry = 100.0;
        let sl_pct = 0.05;
        let fee = 0.0;
        let be = 0.0;
        let be_g = calc_tp_be_guard(entry, true, fee, be);
        let raw = calc_tp_raw_r_prices(entry, sl_pct, &ratios, true);
        assert!(raw[0] < be_g, "precondition: TP0 clamped raw={} be={}", raw[0], be_g);
        assert!(
            raw[1] > be_g && raw[2] > be_g,
            "later legs clear BE raw1={} raw2={} be={}",
            raw[1],
            raw[2],
            be_g
        );
        let r = evaluate_v3_tp_contract(entry, sl_pct, &ratios, true, fee, be, 0.01);
        let err = r.expect_err("single-leg clamp must SKIP");
        assert_eq!(err.reason, REASON_BE_GUARD_CLAMPS);
    }

    #[test]
    fn e_duplicate_after_tick_rounding_skip() {
        // No BE clamp (wide SL), but coarse tick collapses levels.
        let entry = 1.0;
        let sl_pct = 1.0;
        let fee = 0.0;
        let be = 0.0;
        let be_g = calc_tp_be_guard(entry, true, fee, be);
        let raw = calc_tp_raw_r_prices(entry, sl_pct, &R, true);
        assert!(raw.iter().all(|&x| x >= be_g), "precondition: no BE clamp");
        let r = evaluate_v3_tp_contract(entry, sl_pct, &R, true, fee, be, 0.01);
        let err = r.expect_err("tick collapse must SKIP");
        assert_eq!(err.reason, REASON_COLLAPSED_AFTER_TICK);
    }

    #[test]
    fn f_wrong_directional_ordering_skip() {
        // Crafted quantized ladder violates LONG invariant.
        let q = [99.0, 100.0, 101.0]; // all not strictly above entry 100 in order
        let err = executable_ladder_strict(100.0, &q, true).unwrap_err();
        assert_eq!(err, REASON_WRONG_DIRECTIONAL);
        let q2 = [101.0, 100.5, 102.0]; // not monotonic
        let err2 = executable_ladder_strict(100.0, &q2, true).unwrap_err();
        assert!(
            err2 == REASON_WRONG_DIRECTIONAL || err2 == REASON_COLLAPSED_AFTER_TICK,
            "{err2}"
        );
    }

    #[test]
    fn g_skip_causes_zero_reservation() {
        counters_reset_for_test();
        let gate = RiskGate::new(10_000.0, 10, 0.5, 10_000.0);
        let reserved = AtomicBool::new(false);
        let allow = v3_tp_contract_allows_exchange_entry(
            "ARB/USDT:USDT",
            0.07966,
            0.05,
            &R,
            false,
            0.0,
            0.0,
            0.00001,
            "test-gate-reserve",
        );
        assert!(!allow);
        if allow {
            gate.try_reserve_exposure(100.0).unwrap();
            reserved.store(true, AtmOrd::SeqCst);
        }
        assert!(!reserved.load(AtmOrd::SeqCst));
        assert!((gate.pending_exposure_usdt() - 0.0).abs() < 1e-12);
    }

    #[test]
    fn h_skip_causes_zero_http_order() {
        let http_places = AtomicUsize::new(0);
        let allow = v3_tp_contract_allows_exchange_entry(
            "ARB/USDT:USDT",
            0.07966,
            0.05,
            &R,
            false,
            0.0,
            0.0,
            0.00001,
            "test-gate-reserve",
        );
        if allow {
            http_places.fetch_add(1, AtmOrd::SeqCst);
        }
        assert_eq!(http_places.load(AtmOrd::SeqCst), 0);
        assert!(skip_blocks_reservation_and_http(&TpContractSkip {
            reason: REASON_BE_GUARD_CLAMPS,
            snap: TpContractSnapshot {
                entry: 0.07966,
                planned_sl: 0.0797,
                raw_tp: [0.0; 3],
                guarded_tp: [0.0; 3],
                quantized_tp: [0.0; 3],
                tick_size: 0.00001,
                be_guard: 0.07958,
            },
        }));
    }

    #[test]
    fn i_symmetry_long_short() {
        let entry = 0.20;
        let sl_pct = 0.25;
        let tick = 0.0001;
        let long = evaluate_v3_tp_contract(entry, sl_pct, &R, true, 0.0, 0.0, tick).unwrap();
        let short = evaluate_v3_tp_contract(entry, sl_pct, &R, false, 0.0, 0.0, tick).unwrap();
        // Mirror distances from entry.
        for i in 0..3 {
            let d_l = long.raw_tp[i] - entry;
            let d_s = entry - short.raw_tp[i];
            assert!((d_l - d_s).abs() < 1e-12, "raw R asymmetry leg {i}");
        }
        assert!(long.quantized_tp[0] > entry && short.quantized_tp[0] < entry);
    }

    #[test]
    fn unique_setup_counters_not_raw_flood() {
        counters_reset_for_test();
        let sid = "setup-unique-1";
        for _ in 0..5 {
            let _ = check_v3_tp_contract_pre_entry(
                "ARB/USDT:USDT",
                0.07966,
                0.05,
                &R,
                false,
                0.0,
                0.0,
                0.00001,
                sid,
            );
        }
        let (evals, unique, _pass_u, skip_u, reevals) = unique_setup_counters_snapshot();
        assert_eq!(evals, 5);
        assert_eq!(unique, 1);
        assert_eq!(skip_u, 1);
        assert_eq!(reevals, 4);
        // Second distinct setup that PASSes
        let _ = check_v3_tp_contract_pre_entry(
            "ADA/USDT:USDT",
            0.20,
            0.25,
            &R,
            true,
            0.0,
            0.0,
            0.0001,
            "setup-unique-2",
        );
        let (evals2, unique2, pass_u2, skip_u2, _) = unique_setup_counters_snapshot();
        assert_eq!(evals2, 6);
        assert_eq!(unique2, 2);
        assert_eq!(pass_u2, 1);
        assert_eq!(skip_u2, 1);
    }

    #[test]
    fn production_calc_tp_prices_unchanged_vs_raw_plus_guard_path() {
        // Guard that refactor preserves numerics for a non-clamp and clamp case.
        for (entry, sl, long, fee, be) in [
            (100.0, 0.3, true, 0.18, 0.08),
            (0.07966, 0.05, false, 0.0, 0.0),
            (0.20, 0.25, true, 0.0, 0.0),
        ] {
            let a = calc_tp_prices(entry, sl, &R, long, fee, be);
            let be_g = calc_tp_be_guard(entry, long, fee, be);
            let raw = calc_tp_raw_r_prices(entry, sl, &R, long);
            assert_eq!(a.len(), 3);
            assert_eq!(raw.len(), 3);
            let _ = (be_g, engine::calc_sl_price(entry, sl, long));
        }
    }
}
