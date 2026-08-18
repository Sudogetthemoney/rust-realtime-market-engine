//! Deterministic PnL / lifecycle helpers for `RECONCILED_*` JSONL rows (accounting only).

/// Max remaining notional (USDT) treated as dust after partial TP ladder.
pub const RECON_DUST_NOTIONAL_USDT: f64 = 1.0;

/// Hard cap on |pnl_pct| written for estimated rows (avoids absurd % on tiny notionals).
const MAX_PNL_PCT_ABS: f64 = 500.0;

#[inline]
pub fn is_reconciliation_trade(close_reason_resolved: &str, exit_reason: &str) -> bool {
    close_reason_resolved == "RECONCILED_ZERO_POSITION"
        || close_reason_resolved == "RECONCILED_DUST_AFTER_TP"
        || exit_reason.contains("RECONCILED_")
}

/// `OPEN->TP0->…->RECONCILED_ZERO_POSITION` from local TP flags (audit / JSONL).
pub fn build_reconciled_lifecycle_label(tp0_hit: bool, tp1_hit: bool, tp2_hit: bool) -> String {
    let mut out = String::from("OPEN");
    if tp0_hit {
        out.push_str("->TP0");
    }
    if tp1_hit {
        out.push_str("->TP1");
    }
    if tp2_hit {
        out.push_str("->TP2");
    }
    out.push_str("->RECONCILED_ZERO_POSITION");
    out
}

#[inline]
fn leg_pnl_usdt(direction_long: bool, entry: f64, fill_px: f64, qty: f64, ct: f64) -> f64 {
    if !(qty.is_finite() && qty > 0.0 && ct.is_finite() && ct > 0.0) {
        return 0.0;
    }
    if direction_long {
        (fill_px - entry) * qty * ct
    } else {
        (entry - fill_px) * qty * ct
    }
}

/// Sum of estimated realized from TP legs (close_pct × **current** contracts before each leg)
/// + residual slice on `remaining_contracts` at `exit_px`.
///
/// Returns `(pnl_usdt, pnl_pct_vs_initial_notional, is_dust_residual, initial_notional_usdt)`.
pub fn estimate_reconciliation_pnl(
    direction_long: bool,
    entry_price: f64,
    exit_price: f64,
    remaining_contracts: f64,
    contracts_opened_max: f64,
    ct_val: f64,
    tp0_hit: bool,
    tp1_hit: bool,
    tp2_hit: bool,
    tp_prices: [f64; 3],
    tp_close_pct: [f64; 3],
) -> (f64, f64, bool, f64) {
    let ct = if ct_val.is_finite() && ct_val > 0.0 {
        ct_val
    } else {
        1.0
    };
    let entry = if entry_price.is_finite() && entry_price > 0.0 {
        entry_price
    } else {
        1e-12
    };
    let exit_px = if exit_price.is_finite() && exit_price > 0.0 {
        exit_price
    } else {
        entry
    };
    let comax = contracts_opened_max.max(remaining_contracts).max(0.0);
    let initial_notional = comax * entry * ct;

    let mut pnl = 0.0_f64;
    let mut cur = comax;

    let mut take_leg = |hit: bool, leg: usize| {
        if !hit || leg >= 3 {
            return;
        }
        let pct = tp_close_pct[leg].clamp(0.0, 1.0);
        if pct <= 1e-12 || !tp_prices[leg].is_finite() || tp_prices[leg] <= 0.0 {
            return;
        }
        let qty = cur * pct;
        if qty <= 1e-12 {
            return;
        }
        pnl += leg_pnl_usdt(direction_long, entry, tp_prices[leg], qty, ct);
        cur *= 1.0 - pct;
    };

    take_leg(tp0_hit, 0);
    take_leg(tp1_hit, 1);
    take_leg(tp2_hit, 2);

    // Final slice: use exchange-reported remainder, capped by modeled remainder `cur`
    // to avoid double-count if local `contracts` drifted above ladder math.
    let rem = remaining_contracts.max(0.0);
    let tail_qty = rem.min(cur).max(0.0);
    if tail_qty > 1e-12 {
        pnl += leg_pnl_usdt(direction_long, entry, exit_px, tail_qty, ct);
    }

    let residual_notional = rem * exit_px * ct;
    let is_dust = (tp0_hit || tp1_hit || tp2_hit)
        && residual_notional.is_finite()
        && residual_notional < RECON_DUST_NOTIONAL_USDT;

    let mut pnl_pct = if initial_notional > 1e-9 {
        (pnl / initial_notional) * 100.0
    } else {
        0.0
    };
    if !pnl_pct.is_finite() {
        pnl_pct = 0.0;
    }
    pnl_pct = pnl_pct.clamp(-MAX_PNL_PCT_ABS, MAX_PNL_PCT_ABS);

    (pnl, pnl_pct, is_dust, initial_notional)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lifecycle_no_tp() {
        assert_eq!(
            build_reconciled_lifecycle_label(false, false, false),
            "OPEN->RECONCILED_ZERO_POSITION"
        );
    }

    #[test]
    fn lifecycle_tp012() {
        assert_eq!(
            build_reconciled_lifecycle_label(true, true, true),
            "OPEN->TP0->TP1->TP2->RECONCILED_ZERO_POSITION"
        );
        assert_eq!(
            build_reconciled_lifecycle_label(true, false, false),
            "OPEN->TP0->RECONCILED_ZERO_POSITION"
        );
        assert_eq!(
            build_reconciled_lifecycle_label(true, true, false),
            "OPEN->TP0->TP1->RECONCILED_ZERO_POSITION"
        );
    }

    #[test]
    fn estimate_long_simple_residual() {
        let (pnl, pct, dust, n0) = estimate_reconciliation_pnl(
            true,
            100.0,
            101.0,
            1.0,
            1.0,
            1.0,
            false,
            false,
            false,
            [0.0; 3],
            [0.33, 0.33, 0.34],
        );
        assert!((pnl - 1.0).abs() < 1e-9);
        assert!((n0 - 100.0).abs() < 1e-9);
        assert!((pct - 1.0).abs() < 1e-6);
        assert!(!dust);
    }

    #[test]
    fn estimate_short_residual() {
        let (pnl, _, _, _) = estimate_reconciliation_pnl(
            false,
            100.0,
            99.0,
            2.0,
            2.0,
            1.0,
            false,
            false,
            false,
            [0.0; 3],
            [0.33, 0.33, 0.34],
        );
        assert!((pnl - 2.0).abs() < 1e-9);
    }

    #[test]
    fn pnl_pct_bounded() {
        let (pnl, pct, _, _) = estimate_reconciliation_pnl(
            true,
            0.01,
            0.02,
            0.001,
            0.001,
            1.0,
            false,
            false,
            false,
            [0.0; 3],
            [0.33, 0.33, 0.34],
        );
        assert!(pnl.is_finite());
        assert!(pct.abs() <= MAX_PNL_PCT_ABS);
    }

    #[test]
    fn dust_flag_after_tp() {
        let (_, _, dust, _) = estimate_reconciliation_pnl(
            true,
            100.0,
            100.0,
            0.0001,
            10.0,
            1.0,
            true,
            false,
            false,
            [101.0, 102.0, 103.0],
            [0.5, 0.5, 1.0],
        );
        assert!(dust);
    }

    #[test]
    fn is_reconciliation_trade_detects() {
        assert!(is_reconciliation_trade(
            "RECONCILED_ZERO_POSITION",
            "RECONCILED_ZERO_POSITION_GATEWAY"
        ));
        assert!(is_reconciliation_trade(
            "RECONCILED_DUST_AFTER_TP",
            "RECONCILED_DUST_AFTER_TP_X"
        ));
        assert!(!is_reconciliation_trade("TP2", "TP2"));
    }
}
