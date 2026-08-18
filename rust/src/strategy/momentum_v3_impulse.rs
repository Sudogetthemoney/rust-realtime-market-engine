//! Momentum V3 impulse breakout (reconstructed API). Conservative defaults.

use std::sync::OnceLock;

use crate::config::Config;

/// When `V3_REJECT_DIAG=1` / `true`, emit `[MOMENTUM_V3_IMPULSE_REJECT_SAMPLE]` (rate-limited per symbol/reason/window).
#[inline]
pub fn v3_reject_diag_samples_enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| {
        std::env::var("V3_REJECT_DIAG")
            .map(|v| {
                let t = v.trim();
                t == "1" || t.eq_ignore_ascii_case("true") || t.eq_ignore_ascii_case("yes")
            })
            .unwrap_or(false)
    })
}

fn symbol_in_v3_universe(symbol: &str, v3: &Option<Vec<String>>) -> bool {
    crate::strategy::momentum_v3::momentum_v3_symbol_in_universe(symbol, v3)
}

/// When true, 1m breakout scan uses impulse candle classifier instead of VWAP/levels.
pub fn use_impulse_breakout_source(cfg: &Config, symbol: &str) -> bool {
    cfg.momentum_v3_enabled && symbol_in_v3_universe(symbol, &cfg.momentum_v3_symbols)
}

#[derive(Clone, Copy, Debug)]
pub struct MomentumV3ImpulseParams {
    pub min_body_pct: f64,
    pub max_body_pct: f64,
    pub min_volume_mult: f64,
    pub min_volume_ratio: f64,
    pub min_range_pct: f64,
    pub min_close_pos_long: f64,
    pub max_close_pos_short: f64,
}

impl From<&Config> for MomentumV3ImpulseParams {
    fn from(cfg: &Config) -> Self {
        let s = &cfg.app.sentinel;
        // Legacy defaults when JSON omits overrides; `min_volume_ratio` still from M2 knob.
        Self {
            min_body_pct: s.momentum_v3_impulse_min_body_pct.unwrap_or(1.0),
            max_body_pct: s
                .momentum_v3_impulse_max_body_pct
                .filter(|v| v.is_finite())
                .unwrap_or(f64::INFINITY),
            min_volume_mult: s.momentum_v3_impulse_min_volume_mult.unwrap_or(1.2),
            min_volume_ratio: cfg.momentum_v2_min_volume_ratio.max(0.0),
            min_range_pct: s.momentum_v3_impulse_min_range_pct.unwrap_or(0.05),
            min_close_pos_long: s.momentum_v3_impulse_min_close_pos_long.unwrap_or(0.65),
            max_close_pos_short: s.momentum_v3_impulse_max_close_pos_short.unwrap_or(0.35),
        }
    }
}

#[derive(Clone, Debug)]
pub struct MomentumV3ImpulseInput {
    pub symbol: String,
    pub bars_len: usize,
    pub prev_close: f64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    pub avg20_volume: f64,
    pub atr_pct: Option<f64>,
    pub obi_ok_long: Option<bool>,
    pub obi_ok_short: Option<bool>,
}

#[derive(Clone, Copy, Debug)]
pub enum ImpulseRejectReason {
    BarsTooShort,
    BadOhlc,
    RangeTooSmall,
    BodyTooSmall,
    BodyTooLarge,
    VolumeTooLow,
    VolumeRatioTooLow,
    ClosePositionNotImpulsive,
    ObiAgainst,
    NoDirection,
}

impl ImpulseRejectReason {
    pub fn as_diag_str(self) -> &'static str {
        match self {
            ImpulseRejectReason::BarsTooShort => "bars_too_short",
            ImpulseRejectReason::BadOhlc => "bad_ohlc",
            ImpulseRejectReason::RangeTooSmall => "range_too_small",
            ImpulseRejectReason::BodyTooSmall => "body_too_small",
            ImpulseRejectReason::BodyTooLarge => "body_too_large",
            ImpulseRejectReason::VolumeTooLow => "volume_too_low",
            ImpulseRejectReason::VolumeRatioTooLow => "volume_ratio_too_low",
            ImpulseRejectReason::ClosePositionNotImpulsive => "close_position_not_impulsive",
            ImpulseRejectReason::ObiAgainst => "obi_against",
            ImpulseRejectReason::NoDirection => "no_direction",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum MomentumV3ImpulseDecision {
    CandidateLong {
        body_pct: f64,
        range_pct: f64,
        volume_ratio: f64,
        close_pos: f64,
    },
    CandidateShort {
        body_pct: f64,
        range_pct: f64,
        volume_ratio: f64,
        close_pos: f64,
    },
    Reject {
        reason: ImpulseRejectReason,
    },
}

#[derive(Clone, Copy, Debug, Default)]
pub struct MomentumV3ImpulseCounterSnap {
    pub last_bars_len: usize,
    pub eval_total: u64,
    pub candidate_long: u64,
    pub candidate_short: u64,
    pub reject_total: u64,
    pub reject_bars_too_short: u64,
    pub reject_bad_ohlc: u64,
    pub reject_range_too_small: u64,
    pub reject_body_too_small: u64,
    pub reject_body_too_large: u64,
    pub reject_volume_too_low: u64,
    pub reject_volume_ratio_too_low: u64,
    pub reject_close_position_not_impulsive: u64,
    pub reject_obi_against: u64,
    pub reject_no_direction: u64,
}

impl From<&MomentumV3ImpulseBreakoutDiagAgg> for MomentumV3ImpulseCounterSnap {
    fn from(g: &MomentumV3ImpulseBreakoutDiagAgg) -> Self {
        Self {
            last_bars_len: g.last_bars_len,
            eval_total: g.eval_total,
            candidate_long: g.candidate_long,
            candidate_short: g.candidate_short,
            reject_total: g.reject_total,
            reject_bars_too_short: g.reject_bars_too_short,
            reject_bad_ohlc: g.reject_bad_ohlc,
            reject_range_too_small: g.reject_range_too_small,
            reject_body_too_small: g.reject_body_too_small,
            reject_body_too_large: g.reject_body_too_large,
            reject_volume_too_low: g.reject_volume_too_low,
            reject_volume_ratio_too_low: g.reject_volume_ratio_too_low,
            reject_close_position_not_impulsive: g.reject_close_position_not_impulsive,
            reject_obi_against: g.reject_obi_against,
            reject_no_direction: g.reject_no_direction,
        }
    }
}

#[derive(Default)]
pub struct MomentumV3ImpulseBreakoutDiagAgg {
    window_start_ms: u64,
    pub eval_total: u64,
    pub candidate_long: u64,
    pub candidate_short: u64,
    pub reject_total: u64,
    /// Bars `len < 21` at classify time.
    pub reject_bars_too_short: u64,
    pub reject_bad_ohlc: u64,
    pub reject_range_too_small: u64,
    pub reject_body_too_small: u64,
    pub reject_body_too_large: u64,
    pub reject_volume_too_low: u64,
    pub reject_volume_ratio_too_low: u64,
    pub reject_close_position_not_impulsive: u64,
    pub reject_obi_against: u64,
    /// BarsTooShort/BadOhlc no longer folded here; kept for legacy log compatibility (unused for new rejects).
    pub reject_no_direction: u64,
    pub n_metric_samples: u64,
    pub sum_body_pct: f64,
    pub sum_range_pct: f64,
    pub sum_volume_ratio: f64,
    pub sum_close_pos: f64,
    pub max_body_pct: f64,
    pub max_range_pct: f64,
    pub max_volume_ratio: f64,
    /// Last closed-bar impulse eval (for summary; not used for trading).
    pub last_bars_len: usize,
    pub last_reject_reason: Option<ImpulseRejectReason>,
    pub last_body_pct: f64,
    pub last_range_pct: f64,
    pub last_volume_ratio: f64,
    pub last_close_pos: f64,
    pub last_obi: f64,
    pub last_spread_bps: f64,
    pub last_bar_ts_ms: u64,
    pub last_thr_long: f64,
    pub last_thr_short: f64,
}

/// Running counters (not reset on flush) — for reachability lines paired with preentry flush.
#[derive(Clone, Copy, Debug, Default)]
pub struct MomentumV3ImpulseRunningTotals {
    pub eval_total: u64,
    pub candidate_long: u64,
    pub candidate_short: u64,
    pub reject_total: u64,
}

impl MomentumV3ImpulseBreakoutDiagAgg {
    #[inline]
    pub fn running_totals(&self) -> MomentumV3ImpulseRunningTotals {
        MomentumV3ImpulseRunningTotals {
            eval_total: self.eval_total,
            candidate_long: self.candidate_long,
            candidate_short: self.candidate_short,
            reject_total: self.reject_total,
        }
    }

    /// `trace`: last bar OHLCV context + book telemetry for diagnostics only.
    pub fn record_decision(
        &mut self,
        d: &MomentumV3ImpulseDecision,
        trace: Option<(&MomentumV3ImpulseInput, f64, f64, u64, f64, f64)>,
    ) {
        self.eval_total = self.eval_total.saturating_add(1);
        if let Some((inp, obi, spread_bps, bar_ts_ms, thr_long, thr_short)) = trace {
            self.last_bars_len = inp.bars_len;
            self.last_obi = obi;
            self.last_spread_bps = spread_bps;
            self.last_bar_ts_ms = bar_ts_ms;
            self.last_thr_long = thr_long;
            self.last_thr_short = thr_short;
            if let Some((body_pct, range_pct, close_pos, vol_ratio)) = bar_geometry(inp) {
                self.last_body_pct = body_pct;
                self.last_range_pct = range_pct;
                self.last_volume_ratio = vol_ratio;
                self.last_close_pos = close_pos;
            }
        }
        match d {
            MomentumV3ImpulseDecision::CandidateLong {
                body_pct,
                range_pct,
                volume_ratio,
                close_pos,
            } => {
                self.candidate_long = self.candidate_long.saturating_add(1);
                self.last_reject_reason = None;
                self.merge_metrics(*body_pct, *range_pct, *volume_ratio, *close_pos);
            }
            MomentumV3ImpulseDecision::CandidateShort {
                body_pct,
                range_pct,
                volume_ratio,
                close_pos,
            } => {
                self.candidate_short = self.candidate_short.saturating_add(1);
                self.last_reject_reason = None;
                self.merge_metrics(*body_pct, *range_pct, *volume_ratio, *close_pos);
            }
            MomentumV3ImpulseDecision::Reject { reason } => {
                self.reject_total = self.reject_total.saturating_add(1);
                self.last_reject_reason = Some(*reason);
                match reason {
                    ImpulseRejectReason::BarsTooShort => {
                        self.reject_bars_too_short = self.reject_bars_too_short.saturating_add(1);
                    }
                    ImpulseRejectReason::BadOhlc => {
                        self.reject_bad_ohlc = self.reject_bad_ohlc.saturating_add(1);
                    }
                    ImpulseRejectReason::RangeTooSmall => {
                        self.reject_range_too_small = self.reject_range_too_small.saturating_add(1);
                    }
                    ImpulseRejectReason::BodyTooSmall => {
                        self.reject_body_too_small = self.reject_body_too_small.saturating_add(1);
                    }
                    ImpulseRejectReason::BodyTooLarge => {
                        self.reject_body_too_large = self.reject_body_too_large.saturating_add(1);
                    }
                    ImpulseRejectReason::VolumeTooLow => {
                        self.reject_volume_too_low = self.reject_volume_too_low.saturating_add(1);
                    }
                    ImpulseRejectReason::VolumeRatioTooLow => {
                        self.reject_volume_ratio_too_low =
                            self.reject_volume_ratio_too_low.saturating_add(1);
                    }
                    ImpulseRejectReason::ClosePositionNotImpulsive => {
                        self.reject_close_position_not_impulsive =
                            self.reject_close_position_not_impulsive.saturating_add(1);
                    }
                    ImpulseRejectReason::ObiAgainst => {
                        self.reject_obi_against = self.reject_obi_against.saturating_add(1);
                    }
                    ImpulseRejectReason::NoDirection => {
                        self.reject_no_direction = self.reject_no_direction.saturating_add(1);
                    }
                }
            }
        }
    }

    fn merge_metrics(&mut self, body_pct: f64, range_pct: f64, volume_ratio: f64, close_pos: f64) {
        if !body_pct.is_finite() {
            return;
        }
        self.n_metric_samples = self.n_metric_samples.saturating_add(1);
        self.sum_body_pct += body_pct;
        self.sum_range_pct += range_pct;
        self.sum_volume_ratio += volume_ratio;
        self.sum_close_pos += close_pos;
        self.max_body_pct = self.max_body_pct.max(body_pct);
        self.max_range_pct = self.max_range_pct.max(range_pct);
        self.max_volume_ratio = self.max_volume_ratio.max(volume_ratio);
    }

    pub fn maybe_flush(
        &mut self,
        now_ms: u64,
        win_ms: u64,
    ) -> Option<MomentumV3ImpulseBreakoutDiagAgg> {
        if self.window_start_ms == 0 {
            self.window_start_ms = now_ms;
            return None;
        }
        if now_ms.saturating_sub(self.window_start_ms) < win_ms {
            return None;
        }
        self.window_start_ms = now_ms;
        let snap = MomentumV3ImpulseBreakoutDiagAgg {
            window_start_ms: 0,
            eval_total: self.eval_total,
            candidate_long: self.candidate_long,
            candidate_short: self.candidate_short,
            reject_total: self.reject_total,
            reject_bars_too_short: self.reject_bars_too_short,
            reject_bad_ohlc: self.reject_bad_ohlc,
            reject_range_too_small: self.reject_range_too_small,
            reject_body_too_small: self.reject_body_too_small,
            reject_body_too_large: self.reject_body_too_large,
            reject_volume_too_low: self.reject_volume_too_low,
            reject_volume_ratio_too_low: self.reject_volume_ratio_too_low,
            reject_close_position_not_impulsive: self.reject_close_position_not_impulsive,
            reject_obi_against: self.reject_obi_against,
            reject_no_direction: self.reject_no_direction,
            n_metric_samples: self.n_metric_samples,
            sum_body_pct: self.sum_body_pct,
            sum_range_pct: self.sum_range_pct,
            sum_volume_ratio: self.sum_volume_ratio,
            sum_close_pos: self.sum_close_pos,
            max_body_pct: self.max_body_pct,
            max_range_pct: self.max_range_pct,
            max_volume_ratio: self.max_volume_ratio,
            last_bars_len: self.last_bars_len,
            last_reject_reason: self.last_reject_reason,
            last_body_pct: self.last_body_pct,
            last_range_pct: self.last_range_pct,
            last_volume_ratio: self.last_volume_ratio,
            last_close_pos: self.last_close_pos,
            last_obi: self.last_obi,
            last_spread_bps: self.last_spread_bps,
            last_bar_ts_ms: self.last_bar_ts_ms,
            last_thr_long: self.last_thr_long,
            last_thr_short: self.last_thr_short,
        };
        *self = Self::default();
        self.window_start_ms = now_ms;
        Some(snap)
    }
}

/// One-line aggregated reject telemetry for a flush window (diagnostics only).
/// Spread/session/stale are not classified inside `classify_momentum_v3_impulse`; see preentry / path summary.
pub fn format_impulse_reject_summary(
    symbol: &str,
    window_sec: u64,
    im: &MomentumV3ImpulseBreakoutDiagAgg,
    p: &MomentumV3ImpulseParams,
) -> String {
    let lr = im
        .last_reject_reason
        .map(|r| r.as_diag_str())
        .unwrap_or("none");
    format!(
        "[MOMENTUM_V3_IMPULSE_REJECT_SUMMARY] symbol={} window_sec={} bars_seen={} eval_count={} candidate_long={} candidate_short={} reject_total={} reject_not_enough_bars={} reject_bad_ohlc={} reject_body_small={} reject_body_large={} reject_range_small={} reject_volume_low={} reject_volume_ratio_low={} reject_close_not_impulsive={} reject_obi={} reject_no_direction={} na_spread_session_stale_impulse=1 last_body_pct={:.6} last_range_pct={:.6} last_volume_ratio={:.6} last_close_pos={:.6} last_obi={:.6} last_spread_bps={:.4} last_thr_obi_long={:.6} last_thr_obi_short={:.6} last_bar_ts_ms={} threshold_min_body_pct={:.6} threshold_min_range_pct={:.6} threshold_volume_mult_x_avg20={:.6} threshold_min_volume_ratio={:.6} threshold_close_pos_long={:.6} threshold_close_pos_short={:.6} last_reject={}",
        symbol,
        window_sec,
        im.last_bars_len,
        im.eval_total,
        im.candidate_long,
        im.candidate_short,
        im.reject_total,
        im.reject_bars_too_short,
        im.reject_bad_ohlc,
        im.reject_body_too_small,
        im.reject_body_too_large,
        im.reject_range_too_small,
        im.reject_volume_too_low,
        im.reject_volume_ratio_too_low,
        im.reject_close_position_not_impulsive,
        im.reject_obi_against,
        im.reject_no_direction,
        im.last_body_pct,
        im.last_range_pct,
        im.last_volume_ratio,
        im.last_close_pos,
        im.last_obi,
        im.last_spread_bps,
        im.last_thr_long,
        im.last_thr_short,
        im.last_bar_ts_ms,
        p.min_body_pct,
        p.min_range_pct,
        p.min_volume_mult,
        p.min_volume_ratio,
        p.min_close_pos_long,
        p.max_close_pos_short,
        lr
    )
}

#[inline]
pub fn impulse_bar_snapshot(inp: &MomentumV3ImpulseInput) -> Option<(f64, f64, f64, f64)> {
    bar_geometry(inp)
}

fn bar_geometry(inp: &MomentumV3ImpulseInput) -> Option<(f64, f64, f64, f64)> {
    let o = inp.open;
    let h = inp.high;
    let l = inp.low;
    let c = inp.close;
    if !(o.is_finite() && h.is_finite() && l.is_finite() && c.is_finite()) {
        return None;
    }
    if h < l || h <= 0.0 || l <= 0.0 {
        return None;
    }
    let range_pct = (h - l) / l * 100.0;
    let body = (c - o).abs();
    let body_pct = if o.abs() < 1e-12 {
        0.0
    } else {
        body / o.abs() * 100.0
    };
    let span = (h - l).max(1e-12);
    let close_pos = (c - l) / span;
    let vol_ratio = if inp.avg20_volume > 1e-12 {
        inp.volume / inp.avg20_volume
    } else {
        0.0
    };
    Some((body_pct, range_pct, close_pos, vol_ratio))
}

pub fn classify_momentum_v3_impulse(
    inp: &MomentumV3ImpulseInput,
    p: &MomentumV3ImpulseParams,
) -> MomentumV3ImpulseDecision {
    if inp.bars_len < 21 {
        return MomentumV3ImpulseDecision::Reject {
            reason: ImpulseRejectReason::BarsTooShort,
        };
    }
    let Some((body_pct, range_pct, close_pos, vol_ratio)) = bar_geometry(inp) else {
        return MomentumV3ImpulseDecision::Reject {
            reason: ImpulseRejectReason::BadOhlc,
        };
    };
    if range_pct + 1e-9 < p.min_range_pct {
        return MomentumV3ImpulseDecision::Reject {
            reason: ImpulseRejectReason::RangeTooSmall,
        };
    }
    if body_pct + 1e-9 < p.min_body_pct {
        return MomentumV3ImpulseDecision::Reject {
            reason: ImpulseRejectReason::BodyTooSmall,
        };
    }
    if body_pct > p.max_body_pct + 1e-9 {
        return MomentumV3ImpulseDecision::Reject {
            reason: ImpulseRejectReason::BodyTooLarge,
        };
    }
    if inp.volume + 1e-9 < p.min_volume_mult * inp.avg20_volume {
        return MomentumV3ImpulseDecision::Reject {
            reason: ImpulseRejectReason::VolumeTooLow,
        };
    }
    if vol_ratio + 1e-9 < p.min_volume_ratio {
        return MomentumV3ImpulseDecision::Reject {
            reason: ImpulseRejectReason::VolumeRatioTooLow,
        };
    }
    let bull = inp.close >= inp.open && close_pos >= p.min_close_pos_long;
    let bear = inp.close <= inp.open && close_pos <= p.max_close_pos_short;
    if bull {
        if inp.obi_ok_long == Some(false) {
            return MomentumV3ImpulseDecision::Reject {
                reason: ImpulseRejectReason::ObiAgainst,
            };
        }
        return MomentumV3ImpulseDecision::CandidateLong {
            body_pct,
            range_pct,
            volume_ratio: vol_ratio,
            close_pos,
        };
    }
    if bear {
        if inp.obi_ok_short == Some(false) {
            return MomentumV3ImpulseDecision::Reject {
                reason: ImpulseRejectReason::ObiAgainst,
            };
        }
        return MomentumV3ImpulseDecision::CandidateShort {
            body_pct,
            range_pct,
            volume_ratio: vol_ratio,
            close_pos,
        };
    }
    MomentumV3ImpulseDecision::Reject {
        reason: ImpulseRejectReason::ClosePositionNotImpulsive,
    }
}

#[cfg(test)]
mod bars_len_gate_tests {
    use super::*;

    #[test]
    fn classify_with_bars_len_30_skips_bars_too_short_gate() {
        let p = MomentumV3ImpulseParams {
            min_body_pct: 0.0,
            max_body_pct: 100.0,
            min_volume_mult: 0.0,
            min_volume_ratio: 0.0,
            min_range_pct: 0.0,
            min_close_pos_long: 0.0,
            max_close_pos_short: 1.0,
        };
        let inp = MomentumV3ImpulseInput {
            symbol: "BTC/USDT:USDT".to_string(),
            bars_len: 30,
            prev_close: 99.0,
            open: 100.0,
            high: 110.0,
            low: 90.0,
            close: 108.0,
            volume: 1000.0,
            avg20_volume: 100.0,
            atr_pct: Some(1.0),
            obi_ok_long: None,
            obi_ok_short: None,
        };
        let d = classify_momentum_v3_impulse(&inp, &p);
        assert!(
            !matches!(
                d,
                MomentumV3ImpulseDecision::Reject {
                    reason: ImpulseRejectReason::BarsTooShort
                }
            ),
            "unexpected {:?}",
            d
        );
    }

    #[test]
    fn classify_with_bars_len_10_hits_bars_too_short() {
        let p = MomentumV3ImpulseParams {
            min_body_pct: 0.0,
            max_body_pct: 100.0,
            min_volume_mult: 0.0,
            min_volume_ratio: 0.0,
            min_range_pct: 0.0,
            min_close_pos_long: 0.0,
            max_close_pos_short: 1.0,
        };
        let inp = MomentumV3ImpulseInput {
            symbol: "BTC/USDT:USDT".to_string(),
            bars_len: 10,
            prev_close: 99.0,
            open: 100.0,
            high: 110.0,
            low: 90.0,
            close: 108.0,
            volume: 1000.0,
            avg20_volume: 100.0,
            atr_pct: Some(1.0),
            obi_ok_long: None,
            obi_ok_short: None,
        };
        let d = classify_momentum_v3_impulse(&inp, &p);
        assert!(matches!(
            d,
            MomentumV3ImpulseDecision::Reject {
                reason: ImpulseRejectReason::BarsTooShort
            }
        ));
    }
}
