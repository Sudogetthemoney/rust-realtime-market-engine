//! Shadow threshold grid + 1m impulse metric distribution (diagnostics only; no order impact).
//!
//! **Range / OBI** use the requested 0.75× (base) and 0.5× (loose) multipliers on thresholds.
//!
//! **Body %**: with `impulse_min_body_pct` often 1.0 while typical 1m bars are sub‑0.1%, applying
//! the same multiplier to body still yields no shadow signal; body uses an extra scale for
//! `base` (0.25×) and `loose` (0.025×) **on top of** the configured min so quantiles vs rejects are visible.
use std::sync::atomic::{AtomicU64, Ordering};

/// Last flushed strict-shadow pullback_candidate sum (one 5m window). Consumed by signal funnel gap.
static STRICT_SHADOW_PULLBACK_CAND_LAST: AtomicU64 = AtomicU64::new(0);
/// Last flushed strict-shadow breakout_candidate sum (same window).
static STRICT_SHADOW_BREAKOUT_CAND_LAST: AtomicU64 = AtomicU64::new(0);

/// Read-and-clear strict shadow pullback candidates for `shadow_runtime_gap_5m` in funnel.
pub fn take_strict_shadow_pullback_candidate_last_window() -> (u64, u64) {
    (
        STRICT_SHADOW_BREAKOUT_CAND_LAST.swap(0, Ordering::Relaxed),
        STRICT_SHADOW_PULLBACK_CAND_LAST.swap(0, Ordering::Relaxed),
    )
}

use std::sync::Mutex;

use once_cell::sync::OnceCell;

use super::momentum_v3_impulse as v3i;

#[derive(Clone, Copy, Debug, Default)]
struct Acc {
    impulse_eval: u64,
    body_pass: u64,
    range_pass: u64,
    volume_pass: u64,
    obi_pass: u64,
    breakout_candidate: u64,
    pullback_candidate: u64,
    limit_price_possible: u64,
    estimated_signal_count: u64,
}

#[derive(Default)]
struct DistSamples {
    body: Vec<f64>,
    range: Vec<f64>,
    vol_ratio: Vec<f64>,
    obi: Vec<f64>,
}

struct Inner {
    window_start_ms: u64,
    strict: Acc,
    base: Acc,
    loose: Acc,
    dist: DistSamples,
}

impl Default for Inner {
    fn default() -> Self {
        Self {
            window_start_ms: 0,
            strict: Acc::default(),
            base: Acc::default(),
            loose: Acc::default(),
            dist: DistSamples::default(),
        }
    }
}

static CAL: OnceCell<Mutex<Inner>> = OnceCell::new();

fn lock() -> &'static Mutex<Inner> {
    CAL.get_or_init(|| Mutex::new(Inner::default()))
}

#[cfg(test)]
pub(crate) fn reset_calibration_for_test() {
    let Ok(mut g) = lock().lock() else {
        return;
    };
    *g = Inner::default();
}

#[inline]
fn relax_thr(thr: f64, factor: f64) -> f64 {
    if !thr.is_finite() || thr <= 0.0 {
        return thr;
    }
    (thr * factor).max(0.0)
}

/// Numeric OBI gates only (for base/loose shadow); thresholds already relaxed.
fn impulse_shadow_is_candidate_numeric(
    inp: &v3i::MomentumV3ImpulseInput,
    p: &v3i::MomentumV3ImpulseParams,
    obi_ir: f64,
    thr_long: f64,
    thr_short: f64,
) -> bool {
    if inp.bars_len < 21 {
        return false;
    }
    let Some((body_pct, range_pct, close_pos, vol_ratio)) = v3i::impulse_bar_snapshot(inp) else {
        return false;
    };
    if range_pct + 1e-9 < p.min_range_pct {
        return false;
    }
    if body_pct + 1e-9 < p.min_body_pct {
        return false;
    }
    if body_pct > p.max_body_pct + 1e-9 {
        return false;
    }
    if inp.volume + 1e-9 < p.min_volume_mult * inp.avg20_volume {
        return false;
    }
    if vol_ratio + 1e-9 < p.min_volume_ratio {
        return false;
    }
    let bull = inp.close >= inp.open + 1e-12 && close_pos + 1e-9 >= p.min_close_pos_long;
    let bear = inp.close <= inp.open - 1e-12 && close_pos <= p.max_close_pos_short + 1e-9;
    if bull {
        if thr_long.is_finite() && thr_long > 0.0 && obi_ir + 1e-12 < thr_long {
            return false;
        }
        return true;
    }
    if bear {
        if thr_short.is_finite() && thr_short > 0.0 && obi_ir > -thr_short + 1e-12 {
            return false;
        }
        return true;
    }
    false
}

/// Per-profile gate snapshot for one 1m bar (shadow only; never places orders).
fn eval_profile(
    inp: &v3i::MomentumV3ImpulseInput,
    base: &v3i::MomentumV3ImpulseParams,
    obi_ir: f64,
    thr_long: f64,
    thr_short: f64,
    range_obi_factor: f64,
    obi_factor: f64,
    body_factor: f64,
) -> Acc {
    let mut a = Acc::default();
    a.impulse_eval = 1;
    let Some((body_pct, range_pct, close_pos, vol_ratio)) = v3i::impulse_bar_snapshot(inp) else {
        return a;
    };
    let p = v3i::MomentumV3ImpulseParams {
        min_body_pct: base.min_body_pct * body_factor,
        min_range_pct: base.min_range_pct * range_obi_factor,
        max_body_pct: base.max_body_pct,
        min_volume_mult: base.min_volume_mult,
        min_volume_ratio: base.min_volume_ratio,
        min_close_pos_long: base.min_close_pos_long,
        max_close_pos_short: base.max_close_pos_short,
    };
    let body_ok = body_pct + 1e-9 >= p.min_body_pct;
    let range_ok = range_pct + 1e-9 >= p.min_range_pct;
    let vol_ok = inp.volume + 1e-9 >= p.min_volume_mult * inp.avg20_volume.max(0.0)
        && vol_ratio + 1e-9 >= p.min_volume_ratio;
    if body_ok {
        a.body_pass = 1;
    }
    if range_ok {
        a.range_pass = 1;
    }
    if vol_ok {
        a.volume_pass = 1;
    }
    let thr_l = relax_thr(thr_long, obi_factor);
    let thr_s = relax_thr(thr_short, obi_factor);
    let relaxed_obi = (obi_factor - 1.0).abs() > 1e-9;
    let bull = inp.close >= inp.open + 1e-12 && close_pos + 1e-9 >= p.min_close_pos_long;
    let bear = inp.close <= inp.open - 1e-12 && close_pos <= p.max_close_pos_short + 1e-9;
    let obi_ok = if bull {
        if relaxed_obi {
            !(thr_l.is_finite() && thr_l > 0.0 && obi_ir + 1e-12 < thr_l)
        } else {
            inp.obi_ok_long != Some(false)
        }
    } else if bear {
        if relaxed_obi {
            !(thr_s.is_finite() && thr_s > 0.0 && obi_ir > -thr_s + 1e-12)
        } else {
            inp.obi_ok_short != Some(false)
        }
    } else {
        false
    };
    if obi_ok {
        a.obi_pass = 1;
    }
    let is_candidate = if relaxed_obi {
        impulse_shadow_is_candidate_numeric(inp, &p, obi_ir, thr_l, thr_s)
    } else {
        matches!(
            v3i::classify_momentum_v3_impulse(inp, base),
            v3i::MomentumV3ImpulseDecision::CandidateLong { .. }
                | v3i::MomentumV3ImpulseDecision::CandidateShort { .. }
        )
    };
    if is_candidate {
        a.breakout_candidate = 1;
        a.pullback_candidate = 1;
        a.limit_price_possible = 1;
        a.estimated_signal_count = 1;
    }
    a
}

fn add_acc(dst: &mut Acc, src: Acc) {
    dst.impulse_eval = dst.impulse_eval.saturating_add(src.impulse_eval);
    dst.body_pass = dst.body_pass.saturating_add(src.body_pass);
    dst.range_pass = dst.range_pass.saturating_add(src.range_pass);
    dst.volume_pass = dst.volume_pass.saturating_add(src.volume_pass);
    dst.obi_pass = dst.obi_pass.saturating_add(src.obi_pass);
    dst.breakout_candidate = dst
        .breakout_candidate
        .saturating_add(src.breakout_candidate);
    dst.pullback_candidate = dst
        .pullback_candidate
        .saturating_add(src.pullback_candidate);
    dst.limit_price_possible = dst
        .limit_price_possible
        .saturating_add(src.limit_price_possible);
    dst.estimated_signal_count = dst
        .estimated_signal_count
        .saturating_add(src.estimated_signal_count);
}

/// Called from hot path once per V3 impulse 1m evaluation (same bar as live classify).
pub fn record_v3_impulse_calibration_sample(
    now_ms: u64,
    inp: &v3i::MomentumV3ImpulseInput,
    params: &v3i::MomentumV3ImpulseParams,
    obi_ir: f64,
    thr_long: f64,
    thr_short: f64,
) {
    if inp.bars_len < 21 {
        return;
    }
    let Ok(mut g) = lock().lock() else {
        return;
    };
    if g.window_start_ms == 0 {
        g.window_start_ms = now_ms;
    }
    if let Some((b, r, _, vr)) = v3i::impulse_bar_snapshot(inp) {
        if b.is_finite() {
            g.dist.body.push(b);
        }
        if r.is_finite() {
            g.dist.range.push(r);
        }
        if vr.is_finite() {
            g.dist.vol_ratio.push(vr);
        }
        if obi_ir.is_finite() {
            g.dist.obi.push(obi_ir);
        }
    }
    let s_strict = eval_profile(inp, params, obi_ir, thr_long, thr_short, 1.0, 1.0, 1.0);
    let s_base = eval_profile(inp, params, obi_ir, thr_long, thr_short, 0.75, 0.75, 0.25);
    let s_loose = eval_profile(inp, params, obi_ir, thr_long, thr_short, 0.5, 0.5, 0.025);
    add_acc(&mut g.strict, s_strict);
    add_acc(&mut g.base, s_base);
    add_acc(&mut g.loose, s_loose);
}

fn percentile_sorted(sorted: &[f64], q: f64) -> f64 {
    if sorted.is_empty() {
        return f64::NAN;
    }
    let n = sorted.len();
    if n == 1 {
        return sorted[0];
    }
    let idx = ((n - 1) as f64 * q.clamp(0.0, 1.0)).round() as usize;
    sorted[idx.min(n - 1)]
}

fn percentile(mut v: Vec<f64>, q: f64) -> f64 {
    v.retain(|x| x.is_finite());
    if v.is_empty() {
        return f64::NAN;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    percentile_sorted(&v, q)
}

fn format_shadow_line(profile: &str, window_sec: u64, a: &Acc) -> String {
    format!(
        "[MOMENTUM_V3_THRESHOLD_SHADOW_5M] profile={} window_sec={} impulse_eval={} body_pass={} range_pass={} volume_pass={} obi_pass={} breakout_candidate={} pullback_candidate={} limit_price_possible={} estimated_signal_count={}",
        profile,
        window_sec,
        a.impulse_eval,
        a.body_pass,
        a.range_pass,
        a.volume_pass,
        a.obi_pass,
        a.breakout_candidate,
        a.pullback_candidate,
        a.limit_price_possible,
        a.estimated_signal_count
    )
}

fn format_dist_line(window_sec: u64, d: &DistSamples) -> String {
    let n = d
        .body
        .len()
        .max(d.range.len())
        .max(d.vol_ratio.len())
        .max(d.obi.len());
    format!(
        "[MOMENTUM_V3_IMPULSE_DISTRIBUTION_5M] window_sec={} n_samples_body={} body_pct_p50={:.6} body_pct_p75={:.6} body_pct_p90={:.6} body_pct_p95={:.6} range_pct_p50={:.6} range_pct_p75={:.6} range_pct_p90={:.6} range_pct_p95={:.6} volume_ratio_p50={:.6} volume_ratio_p75={:.6} volume_ratio_p90={:.6} volume_ratio_p95={:.6} obi_p50={:.6} obi_p75={:.6} obi_p90={:.6} obi_p95={:.6} n_approx={}",
        window_sec,
        d.body.len(),
        percentile(d.body.clone(), 0.50),
        percentile(d.body.clone(), 0.75),
        percentile(d.body.clone(), 0.90),
        percentile(d.body.clone(), 0.95),
        percentile(d.range.clone(), 0.50),
        percentile(d.range.clone(), 0.75),
        percentile(d.range.clone(), 0.90),
        percentile(d.range.clone(), 0.95),
        percentile(d.vol_ratio.clone(), 0.50),
        percentile(d.vol_ratio.clone(), 0.75),
        percentile(d.vol_ratio.clone(), 0.90),
        percentile(d.vol_ratio.clone(), 0.95),
        percentile(d.obi.clone(), 0.50),
        percentile(d.obi.clone(), 0.75),
        percentile(d.obi.clone(), 0.90),
        percentile(d.obi.clone(), 0.95),
        n
    )
}

/// Returns log lines when the 5m window completes.
pub fn try_flush_v3_impulse_calibration(now_ms: u64, win_ms: u64) -> Vec<String> {
    let Ok(mut g) = lock().lock() else {
        return Vec::new();
    };
    if g.window_start_ms == 0 || g.strict.impulse_eval == 0 {
        return Vec::new();
    }
    if now_ms.saturating_sub(g.window_start_ms) < win_ms {
        return Vec::new();
    }
    let window_sec = win_ms / 1000;
    let strict = g.strict;
    STRICT_SHADOW_BREAKOUT_CAND_LAST.store(strict.breakout_candidate, Ordering::Relaxed);
    STRICT_SHADOW_PULLBACK_CAND_LAST.store(strict.pullback_candidate, Ordering::Relaxed);
    let base = g.base;
    let loose = g.loose;
    let dist = std::mem::take(&mut g.dist);
    g.strict = Acc::default();
    g.base = Acc::default();
    g.loose = Acc::default();
    g.window_start_ms = now_ms;
    vec![
        format_shadow_line("strict", window_sec, &strict),
        format_shadow_line("base", window_sec, &base),
        format_shadow_line("loose", window_sec, &loose),
        format_dist_line(window_sec, &dist),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn looser_profile_has_at_least_as_many_breakouts_as_strict() {
        reset_calibration_for_test();
        let p = v3i::MomentumV3ImpulseParams {
            min_body_pct: 1.0,
            max_body_pct: 100.0,
            min_volume_mult: 0.0,
            min_volume_ratio: 0.0,
            min_range_pct: 0.05,
            min_close_pos_long: 0.65,
            max_close_pos_short: 0.35,
        };
        // Body ~0.85%: fails strict min_body 1.0, passes base (0.75) and loose (0.5).
        let inp = v3i::MomentumV3ImpulseInput {
            symbol: "X".to_string(),
            bars_len: 25,
            prev_close: 99.0,
            open: 100.0,
            high: 101.2,
            low: 99.4,
            close: 100.85,
            volume: 1000.0,
            avg20_volume: 100.0,
            atr_pct: Some(1.0),
            obi_ok_long: None,
            obi_ok_short: None,
        };
        let s = eval_profile(&inp, &p, 0.25, 0.05, 0.05, 1.0, 1.0, 1.0);
        let b = eval_profile(&inp, &p, 0.25, 0.05, 0.05, 0.75, 0.75, 0.25);
        let l = eval_profile(&inp, &p, 0.25, 0.05, 0.05, 0.5, 0.5, 0.025);
        assert!(l.breakout_candidate >= b.breakout_candidate);
        assert!(b.breakout_candidate >= s.breakout_candidate);
    }

    #[test]
    fn percentile_median_of_three() {
        let v = vec![1.0, 2.0, 3.0];
        assert!((percentile(v, 0.5) - 2.0).abs() < 1e-9);
    }
}
