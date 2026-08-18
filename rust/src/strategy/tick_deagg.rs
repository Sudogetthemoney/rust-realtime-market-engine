//! P3.1 Tick de-aggregation for VPIN: split oversized prints into N smaller synthetic ticks (same exchange semantics).
//! Historical median of trade sizes (no look-ahead). Tape / delta_engine receive one raw print — only VPIN is fed chunks.

use std::collections::VecDeque;

const EPS: f64 = 1e-18;

/// Copy up to `min(window, trades.len(), scratch.len())` **sizes** from the tail of `recent_trades` into `scratch`.
/// Order is arbitrary (suitable for median). Returns count written.
pub fn copy_recent_sizes(
    trades: &VecDeque<(f64, f64, bool, u64)>,
    window: usize,
    scratch: &mut [f64],
) -> usize {
    let take = trades.len().min(window).min(scratch.len());
    for (i, (_, s, _, _)) in trades.iter().rev().take(take).enumerate() {
        scratch[i] = *s;
    }
    take
}

/// Median of `scratch[..n]`; sorts `scratch[..n]` in place.
pub fn median_sorted_prefix(scratch: &mut [f64], n: usize) -> Option<f64> {
    if n == 0 {
        return None;
    }
    scratch[..n].sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let mid = n / 2;
    if n % 2 == 1 {
        Some(scratch[mid])
    } else {
        Some((scratch[mid - 1] + scratch[mid]) * 0.5)
    }
}

/// Fill `out` with chunk sizes summing to `total`. Returns chunk count (always ≥ 1).
///
/// - If disabled, median missing, `total <= median * mult`, or `median <= EPS`: single chunk `total`.
/// - Else: `N = ceil(total / median)` clamped to `[2, max_chunks]` and `out.len()`, equal split with remainder on last chunk.
pub fn vpin_deagg_fill_chunks(
    total: f64,
    median_hist: Option<f64>,
    enabled: bool,
    mult: f64,
    max_chunks: usize,
    out: &mut [f64],
) -> usize {
    if out.is_empty() {
        return 0;
    }
    if total <= EPS {
        out[0] = total;
        return 1;
    }
    let median = match median_hist {
        Some(m) if m > EPS => m,
        _ => {
            out[0] = total;
            return 1;
        }
    };
    if !enabled || mult <= 0.0 || total <= median * mult {
        out[0] = total;
        return 1;
    }
    let cap = out.len().min(max_chunks.max(2));
    let mut n = (total / median).ceil() as usize;
    n = n.clamp(2, cap);
    let base = total / n as f64;
    for i in 0..n {
        out[i] = base;
    }
    let sum: f64 = out[..n].iter().sum();
    let err = total - sum;
    if let Some(last) = out.get_mut(n - 1) {
        *last += err;
    }
    n
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn median_sorted_odd_even() {
        let mut a = [3.0_f64, 1.0, 2.0];
        assert_eq!(median_sorted_prefix(&mut a, 3), Some(2.0));
        let mut b = [1.0_f64, 2.0, 3.0, 4.0];
        assert_eq!(median_sorted_prefix(&mut b, 4), Some(2.5));
    }

    #[test]
    fn deagg_disabled_or_small() {
        let mut out = [0.0_f64; 8];
        assert_eq!(
            vpin_deagg_fill_chunks(100.0, Some(2.0), false, 5.0, 50, &mut out),
            1
        );
        assert!((out[0] - 100.0).abs() < 1e-9);
        assert_eq!(
            vpin_deagg_fill_chunks(9.0, Some(2.0), true, 5.0, 50, &mut out),
            1
        );
    }

    #[test]
    fn deagg_splits_whale() {
        let mut out = [0.0_f64; 16];
        // median 2, mult 5 → threshold 10; total 100 → N = ceil(100/2)=50 → clamp to max_chunks 10
        let n = vpin_deagg_fill_chunks(100.0, Some(2.0), true, 5.0, 10, &mut out);
        assert_eq!(n, 10);
        let s: f64 = out[..n].iter().sum();
        assert!((s - 100.0).abs() < 1e-6);
        for &x in &out[..n] {
            assert!(x > 0.0);
        }
    }

    #[test]
    fn copy_recent_respects_window() {
        let mut dq = VecDeque::new();
        dq.push_back((1.0, 1.0, true, 1));
        dq.push_back((1.0, 3.0, true, 2));
        dq.push_back((1.0, 2.0, true, 3));
        let mut sc = [0.0_f64; 8];
        let k = copy_recent_sizes(&dq, 2, &mut sc);
        assert_eq!(k, 2);
        // Последние два по времени: 2 и 3
        let mut pair = [sc[0], sc[1]];
        pair.sort_by(|a, b| a.partial_cmp(b).unwrap());
        assert!((pair[0] - 2.0).abs() < 1e-9 && (pair[1] - 3.0).abs() < 1e-9);
    }
}
