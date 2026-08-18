//! Fee / percentage ↔ basis-point conversions.
//!
//! Contract (regression-locked after RUN_18 BCH audit errata):
//! - `0.055%` = **5.5 bps** (not 55)
//! - `0.02%`  = **2.0 bps** (not 20)
//!
//! `percent` here means "percent of notional" as humans write it (0.055 means 0.055%).

/// Convert a human percent (e.g. `0.055` for 0.055%) to basis points.
#[inline]
pub fn percent_to_bps(percent: f64) -> f64 {
    percent * 100.0
}

/// Convert basis points to human percent (e.g. 5.5 bps → 0.055%).
#[inline]
pub fn bps_to_percent(bps: f64) -> f64 {
    bps / 100.0
}

/// Fee as fraction of notional → bps. `fee / notional * 10_000`.
#[inline]
pub fn fee_usdt_to_bps(fee_usdt: f64, notional_usdt: f64) -> Option<f64> {
    if !fee_usdt.is_finite() || !notional_usdt.is_finite() || notional_usdt <= 0.0 {
        return None;
    }
    Some(fee_usdt / notional_usdt * 10_000.0)
}

/// Price distance in bps relative to reference: `(price - ref) / ref * 10_000`.
#[inline]
pub fn price_distance_bps(price: f64, reference: f64) -> Option<f64> {
    if !price.is_finite() || !reference.is_finite() || reference.abs() <= 0.0 {
        return None;
    }
    Some((price - reference) / reference * 10_000.0)
}

/// Exchange-truth liquidity label from `isMaker` (never infer from Limit intent).
#[inline]
pub fn liquidity_from_is_maker(is_maker: Option<bool>) -> &'static str {
    match is_maker {
        Some(true) => "maker",
        Some(false) => "taker",
        None => "unknown",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percent_055_is_5_5_bps_not_55() {
        assert!((percent_to_bps(0.055) - 5.5).abs() < 1e-12);
        assert!((percent_to_bps(0.02) - 2.0).abs() < 1e-12);
    }

    #[test]
    fn bch_entry_fee_is_5_5_bps() {
        let bps = fee_usdt_to_bps(2.741904, 4985.28).unwrap();
        assert!((bps - 5.5).abs() < 1e-9, "got {bps}");
    }

    #[test]
    fn bch_be_close_fee_is_5_5_bps() {
        let notional = 216.1_f64 * 15.24_f64;
        assert!((notional - 3293.364_f64).abs() < 1e-6);
        let bps = fee_usdt_to_bps(1.8113502, notional).unwrap();
        assert!((bps - 5.5).abs() < 1e-9, "got {bps}");
    }

    #[test]
    fn limit_is_maker_false_is_taker_label() {
        assert_eq!(liquidity_from_is_maker(Some(false)), "taker");
        assert_eq!(liquidity_from_is_maker(Some(true)), "maker");
        assert_eq!(liquidity_from_is_maker(None), "unknown");
    }
}
