//! Exact qtyStep unit arithmetic — no f64 floor traps.
//!
//! Exchange `qtyStep` (e.g. `0.1`) defines an integer grid. All TP leg sizes are
//! computed in step **units** (u64), then converted back. The last leg absorbs
//! the remainder so `sum(legs) == floor_to_step_exact(fill)`.
//!
//! NEAR regression: fill=3065.2, step=0.1 → 30652 units.
//! With pcts 0.34/0.33/0.33 → 10421 + 10115 + 10116 units = 1042.1 + 1011.5 + 1011.6.

/// Decimal places implied by a positive finite `qty_step` (max 12).
pub fn qty_step_decimals(step: f64) -> u32 {
    if !step.is_finite() || step <= 0.0 {
        return 0;
    }
    // Count decimals from a clean string form of the step.
    let s = format!("{:.12}", step);
    let s = s.trim_end_matches('0');
    if let Some(dot) = s.find('.') {
        ((s.len() - dot - 1) as u32).min(12)
    } else {
        0
    }
}

/// Scale = 10^decimals for the step's decimal grid.
#[inline]
fn grid_scale(decimals: u32) -> i128 {
    10i128.pow(decimals.min(12))
}

/// Snap a positive quantity onto the step's decimal grid via round-to-nearest
/// in scaled integer space (avoids binary float residue like 3065.2/0.1).
fn qty_to_scaled_int(qty: f64, decimals: u32) -> i128 {
    if !qty.is_finite() {
        return 0;
    }
    let scale = grid_scale(decimals) as f64;
    (qty * scale).round() as i128
}

fn step_to_scaled_int(step: f64, decimals: u32) -> i128 {
    let scale = grid_scale(decimals) as f64;
    let v = (step * scale).round() as i128;
    v.max(1)
}

/// Convert qty → integer step units (floor toward zero on the step grid).
///
/// `3065.2` / `0.1` → `30652` (not `30651` from f64 `.floor()`).
pub fn qty_to_step_units(qty: f64, step: f64) -> u64 {
    if !qty.is_finite() || qty <= 0.0 || !step.is_finite() || step <= 0.0 {
        return 0;
    }
    let dec = qty_step_decimals(step);
    let q = qty_to_scaled_int(qty, dec);
    let s = step_to_scaled_int(step, dec);
    if s <= 0 || q <= 0 {
        return 0;
    }
    (q / s) as u64
}

/// Convert step units → qty on the exchange grid.
pub fn step_units_to_qty(units: u64, step: f64) -> f64 {
    if units == 0 || !step.is_finite() || step <= 0.0 {
        return 0.0;
    }
    let dec = qty_step_decimals(step);
    let s = step_to_scaled_int(step, dec);
    let scale = grid_scale(dec);
    // (units * step_scaled) / 10^dec  — exact in i128 then to f64
    let scaled = (units as i128).saturating_mul(s);
    (scaled as f64) / (scale as f64)
}

/// Exact floor-to-step using integer units (replaces f64 `(qty/step).floor()*step`).
pub fn floor_to_step_exact(qty: f64, step: f64) -> f64 {
    if !step.is_finite() || step <= 0.0 {
        return qty;
    }
    step_units_to_qty(qty_to_step_units(qty, step), step)
}

/// Allocate TP leg quantities in step units.
///
/// Non-last legs: `floor(total_units * pct)`.
/// Last leg: absorbs remainder so sum == `qty_to_step_units(fill_sz, step)`.
///
/// Returns leg qtys (f64 on-grid) and the total fill units used.
pub fn allocate_tp_leg_qtys(fill_sz: f64, pcts: &[f64], step: f64) -> Vec<f64> {
    let n = pcts.len();
    if n == 0 || !fill_sz.is_finite() || fill_sz <= 0.0 || !step.is_finite() || step <= 0.0 {
        return vec![0.0; n];
    }
    let total = qty_to_step_units(fill_sz, step);
    if total == 0 {
        return vec![0.0; n];
    }
    let mut units: Vec<u64> = Vec::with_capacity(n);
    let mut allocated: u64 = 0;
    for (i, &pct) in pcts.iter().enumerate() {
        let u = if i + 1 < n {
            let p = if pct.is_finite() && pct > 0.0 {
                pct
            } else {
                0.0
            };
            // floor(total * pct) in integer space: (total * round(pct * 1e12)) / 1e12
            let pct_scaled = (p * 1_000_000_000_000f64).round() as i128;
            let raw = (total as i128).saturating_mul(pct_scaled) / 1_000_000_000_000i128;
            let u = raw.max(0) as u64;
            let rem = total.saturating_sub(allocated);
            u.min(rem)
        } else {
            total.saturating_sub(allocated)
        };
        allocated = allocated.saturating_add(u);
        units.push(u);
    }
    // Safety: if rounding left dust on non-last path, force last = remainder.
    if n >= 1 {
        let sum_non_last: u64 = units.iter().take(n - 1).sum();
        units[n - 1] = total.saturating_sub(sum_non_last);
    }
    units.into_iter().map(|u| step_units_to_qty(u, step)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn near_f64_trap_total_units_exact() {
        // Classic trap: (3065.2/0.1).floor()*0.1 == 3065.1
        let bad = (3065.2_f64 / 0.1).floor() * 0.1;
        assert!((bad - 3065.1).abs() < 1e-9, "sanity: f64 trap still exists");
        assert_eq!(qty_to_step_units(3065.2, 0.1), 30652);
        assert!((floor_to_step_exact(3065.2, 0.1) - 3065.2).abs() < 1e-12);
    }

    #[test]
    fn near_tp_ladder_exact_conservation() {
        let legs = allocate_tp_leg_qtys(3065.2, &[0.34, 0.33, 0.33], 0.1);
        assert_eq!(legs.len(), 3);
        assert!((legs[0] - 1042.1).abs() < 1e-12, "tp0={}", legs[0]);
        assert!((legs[1] - 1011.5).abs() < 1e-12, "tp1={}", legs[1]);
        assert!((legs[2] - 1011.6).abs() < 1e-12, "tp2={}", legs[2]);
        let sum: f64 = legs.iter().sum();
        assert!((sum - 3065.2).abs() < 1e-12, "sum={}", sum);
    }

    #[test]
    fn apt_conservation_qty_step_0_01() {
        // APT typically qtyStep=0.01
        let fill = 8184.64;
        let step = 0.01;
        let legs = allocate_tp_leg_qtys(fill, &[0.34, 0.33, 0.33], step);
        let sum: f64 = legs.iter().sum();
        let expected = floor_to_step_exact(fill, step);
        assert!(
            (sum - expected).abs() < 1e-9,
            "sum={} expected={}",
            sum,
            expected
        );
        assert_eq!(qty_to_step_units(sum, step), qty_to_step_units(fill, step));
    }

    #[test]
    fn ada_conservation_qty_step_1() {
        let fill = 24850.0;
        let step = 1.0;
        let legs = allocate_tp_leg_qtys(fill, &[0.34, 0.33, 0.33], step);
        let sum: f64 = legs.iter().sum();
        assert!((sum - fill).abs() < 1e-9);
    }

    #[test]
    fn short_same_as_long_qty_path() {
        // Qty allocation is side-agnostic.
        let a = allocate_tp_leg_qtys(3065.2, &[0.34, 0.33, 0.33], 0.1);
        let b = allocate_tp_leg_qtys(3065.2, &[0.34, 0.33, 0.33], 0.1);
        assert_eq!(a, b);
    }

    #[test]
    fn multiple_qty_steps_matrix() {
        for step in [0.1, 0.01, 0.001, 1.0, 0.0001] {
            for fill in [10.0, 100.5, 3065.2, 8184.64, 24850.0, 62754.4] {
                let fill_u = qty_to_step_units(fill, step);
                if fill_u == 0 {
                    continue;
                }
                let legs = allocate_tp_leg_qtys(fill, &[0.34, 0.33, 0.33], step);
                let sum_u: u64 = legs.iter().map(|q| qty_to_step_units(*q, step)).sum();
                assert_eq!(
                    sum_u, fill_u,
                    "step={} fill={} legs={:?}",
                    step, fill, legs
                );
            }
        }
    }

    #[test]
    fn arb_qty_step_0_1_conservation() {
        let fill = 62754.4;
        let step = 0.1;
        let legs = allocate_tp_leg_qtys(fill, &[0.34, 0.33, 0.33], step);
        let sum: f64 = legs.iter().sum();
        assert!((sum - floor_to_step_exact(fill, step)).abs() < 1e-9);
    }
}
