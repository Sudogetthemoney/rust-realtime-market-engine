//! Net-of-fee BE diagnostics (V3.1) — **logging / calculation only**.
//!
//! Does NOT change requested SL / BE formula / thresholds.

use serde::Serialize;

/// Assumed stop exit fee in bps when stop is Market/taker (default from demo observations).
pub const DEFAULT_STOP_TAKER_FEE_BPS: f64 = 5.5;

#[derive(Clone, Debug, Serialize)]
pub struct NetBeDiag {
    pub symbol: String,
    pub side_long: bool,
    pub entry_price: f64,
    pub entry_is_maker: Option<bool>,
    pub entry_fee_usdt: f64,
    pub realized_tp_gross_usdt: f64,
    pub paid_tp_fees_usdt: f64,
    pub remaining_qty: f64,
    pub requested_price_be: f64,
    pub assumed_stop_taker_fee_bps: f64,
    pub fee_adjusted_zero_net_price: f64,
    pub net_be_margin_bps: f64,
    pub net_be_feasible: bool,
    pub net_be_missed_before_install: bool,
    pub last_price_at_diag: Option<f64>,
}

/// For LONG: find SL price `s` such that
/// `realized_tp_gross + (s - entry)*rem - entry_fee - tp_fees - stop_fee(s) = 0`
/// with `stop_fee = s * rem * taker_bps / 10_000`.
///
/// `realized_tp_gross + rem*(s - entry) - fixed_fees - s*rem*taker_frac = 0`
/// `realized + rem*s - rem*entry - fixed - s*rem*taker_frac = 0`
/// `rem*s*(1 - taker_frac) = fixed + rem*entry - realized`
/// `s = (fixed + rem*entry - realized) / (rem * (1 - taker_frac))`
pub fn fee_adjusted_zero_net_sl_long(
    entry: f64,
    remaining_qty: f64,
    realized_tp_gross: f64,
    entry_fee: f64,
    tp_fees: f64,
    stop_taker_fee_bps: f64,
) -> Option<f64> {
    if remaining_qty <= 0.0 || entry <= 0.0 {
        return None;
    }
    let taker_frac = stop_taker_fee_bps / 10_000.0;
    let denom = remaining_qty * (1.0 - taker_frac);
    if denom <= 0.0 {
        return None;
    }
    let fixed = entry_fee + tp_fees;
    let numer = fixed + remaining_qty * entry - realized_tp_gross;
    let s = numer / denom;
    if s.is_finite() {
        Some(s)
    } else {
        None
    }
}

/// SHORT mirror of [`fee_adjusted_zero_net_sl_long`].
pub fn fee_adjusted_zero_net_sl_short(
    entry: f64,
    remaining_qty: f64,
    realized_tp_gross: f64,
    entry_fee: f64,
    tp_fees: f64,
    stop_taker_fee_bps: f64,
) -> Option<f64> {
    // Gross on remaining for short: (entry - s)*rem
    // realized + rem*(entry - s) - fixed - s*rem*taker = 0
    // realized + rem*entry - rem*s - fixed - s*rem*taker = 0
    // rem*s*(1 + taker) = realized + rem*entry - fixed
    if remaining_qty <= 0.0 || entry <= 0.0 {
        return None;
    }
    let taker_frac = stop_taker_fee_bps / 10_000.0;
    let denom = remaining_qty * (1.0 + taker_frac);
    if denom <= 0.0 {
        return None;
    }
    let fixed = entry_fee + tp_fees;
    let numer = realized_tp_gross + remaining_qty * entry - fixed;
    let s = numer / denom;
    if s.is_finite() {
        Some(s)
    } else {
        None
    }
}

pub fn build_net_be_diag(
    symbol: &str,
    side_long: bool,
    entry_price: f64,
    entry_is_maker: Option<bool>,
    entry_fee_usdt: f64,
    realized_tp_gross_usdt: f64,
    paid_tp_fees_usdt: f64,
    remaining_qty: f64,
    requested_price_be: f64,
    stop_taker_fee_bps: f64,
    last_price_at_diag: Option<f64>,
) -> Option<NetBeDiag> {
    let zero = if side_long {
        fee_adjusted_zero_net_sl_long(
            entry_price,
            remaining_qty,
            realized_tp_gross_usdt,
            entry_fee_usdt,
            paid_tp_fees_usdt,
            stop_taker_fee_bps,
        )?
    } else {
        fee_adjusted_zero_net_sl_short(
            entry_price,
            remaining_qty,
            realized_tp_gross_usdt,
            entry_fee_usdt,
            paid_tp_fees_usdt,
            stop_taker_fee_bps,
        )?
    };
    let margin_bps = crate::fee_bps::price_distance_bps(requested_price_be, zero)?;
    // For long, requested SL must be >= zero-net price to be feasible.
    let feasible = if side_long {
        requested_price_be + 1e-12 >= zero
    } else {
        requested_price_be <= zero + 1e-12
    };
    let missed = match last_price_at_diag {
        Some(px) if side_long => px + 1e-12 < zero,
        Some(px) => px > zero + 1e-12,
        None => false,
    };
    Some(NetBeDiag {
        symbol: symbol.to_string(),
        side_long,
        entry_price,
        entry_is_maker,
        entry_fee_usdt,
        realized_tp_gross_usdt,
        paid_tp_fees_usdt,
        remaining_qty,
        requested_price_be,
        assumed_stop_taker_fee_bps: stop_taker_fee_bps,
        fee_adjusted_zero_net_price: zero,
        net_be_margin_bps: if side_long {
            margin_bps
        } else {
            -margin_bps
        },
        net_be_feasible: feasible,
        net_be_missed_before_install: missed,
        last_price_at_diag,
    })
}

pub fn log_net_be_diag(d: &NetBeDiag) {
    tracing::info!(
        target: "strategy",
        "[NET_BE_DIAG] symbol={} side={} entry={:.8} entry_maker={:?} entry_fee={:.6} tp_gross={:.6} tp_fees={:.6} rem_qty={:.6} requested_be={:.8} zero_net_px={:.8} margin_bps={:.4} NET_BE_FEASIBLE={} NET_BE_MISSED_BEFORE_INSTALL={} stop_taker_bps={:.2} last_px={:?}",
        d.symbol,
        if d.side_long { "LONG" } else { "SHORT" },
        d.entry_price,
        d.entry_is_maker,
        d.entry_fee_usdt,
        d.realized_tp_gross_usdt,
        d.paid_tp_fees_usdt,
        d.remaining_qty,
        d.requested_price_be,
        d.fee_adjusted_zero_net_price,
        d.net_be_margin_bps,
        d.net_be_feasible,
        d.net_be_missed_before_install,
        d.assumed_stop_taker_fee_bps,
        d.last_price_at_diag
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn net_be_diag_does_not_mutate_requested_sl() {
        let req = 216.1;
        let d = build_net_be_diag(
            "BCH/USDT:USDT",
            true,
            216.0,
            Some(false),
            2.741904,
            2.352,
            0.3391584,
            15.24,
            req,
            5.5,
            Some(216.1),
        )
        .unwrap();
        assert_eq!(d.requested_price_be, req);
        // Diagnostic only — formula unchanged by this module.
        assert!(d.fee_adjusted_zero_net_price.is_finite());
    }
}
