//! Momentum V3 breakout reject diagnostics (reconstructed API).

use crate::strategy::momentum_v2::{self, KeyLevel};

#[derive(Clone, Debug, Default)]
pub struct MomentumV3BreakoutGateBuckets {
    pub long_hits: u32,
    pub short_hits: u32,
}

pub fn momentum_v3_breakout_gate_buckets(
    levels: &[KeyLevel],
    prev_field3: f64,
    curr_field3: f64,
    curr_vol: f64,
    avg_vol: f64,
    min_vol_ratio: f64,
) -> MomentumV3BreakoutGateBuckets {
    let mut out = MomentumV3BreakoutGateBuckets::default();
    for lvl in levels {
        if momentum_v2::check_breakout(
            lvl.price,
            true,
            prev_field3,
            curr_field3,
            curr_vol,
            avg_vol,
            min_vol_ratio,
        ) {
            out.long_hits = out.long_hits.saturating_add(1);
        }
        if momentum_v2::check_breakout(
            lvl.price,
            false,
            prev_field3,
            curr_field3,
            curr_vol,
            avg_vol,
            min_vol_ratio,
        ) {
            out.short_hits = out.short_hits.saturating_add(1);
        }
    }
    out
}

#[derive(Clone, Copy, Debug, Default)]
pub struct MomentumV3BreakoutRejectOrderbookCtx {
    pub atr_abs: f64,
    pub spread_pct: f64,
    pub obi_val: f64,
    pub risk_emergency_or_vpin: bool,
    pub symbol_cooldown_active: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct BreakoutReject1mMetrics {
    pub body_pct: f64,
    pub range_pct: f64,
    pub atr_pct: f64,
    pub volume_ratio: f64,
    pub close_position_in_bar: f64,
}

pub fn compute_breakout_reject_1m_metrics(
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    vol: f64,
    avg_vol: f64,
    atr_abs: f64,
) -> BreakoutReject1mMetrics {
    let mid = (high + low) / 2.0;
    let atr_pct = if mid > 0.0 && mid.is_finite() {
        atr_abs / mid * 100.0
    } else {
        0.0
    };
    let range_pct = if low > 0.0 && low.is_finite() {
        (high - low) / low * 100.0
    } else {
        0.0
    };
    let body_pct = if open.abs() > 1e-12 && open.is_finite() {
        (close - open).abs() / open.abs() * 100.0
    } else {
        0.0
    };
    let span = (high - low).max(1e-12);
    let close_position_in_bar = (close - low) / span;
    let volume_ratio = if avg_vol > 1e-12 { vol / avg_vol } else { 0.0 };
    BreakoutReject1mMetrics {
        body_pct,
        range_pct,
        atr_pct,
        volume_ratio,
        close_position_in_bar,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum V3BreakoutRejectReason {
    AtrMissing,
    RangeTooSmall,
    BodyTooSmall,
    VolumeTooLow,
    VolumeRatioTooLow,
    CloseNotNearHighLow,
    DirectionUnknown,
    SpreadTooWide,
    ObiAgainst,
    Regime,
    Cooldown,
    NoLevelBreakout,
    Other,
}

pub fn classify_v3_breakout_reject_reason(
    bars_len: usize,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    vol: f64,
    avg_vol: f64,
    min_vol_ratio: f64,
    n_levels: usize,
    buckets: &MomentumV3BreakoutGateBuckets,
    ctx: &MomentumV3BreakoutRejectOrderbookCtx,
) -> V3BreakoutRejectReason {
    let _ = (bars_len, open, high, low, close, n_levels);
    if ctx.symbol_cooldown_active {
        return V3BreakoutRejectReason::Cooldown;
    }
    if ctx.risk_emergency_or_vpin {
        return V3BreakoutRejectReason::Regime;
    }
    if !ctx.atr_abs.is_finite() || ctx.atr_abs <= 0.0 {
        return V3BreakoutRejectReason::AtrMissing;
    }
    if ctx.spread_pct > 0.8 || !ctx.spread_pct.is_finite() {
        return V3BreakoutRejectReason::SpreadTooWide;
    }
    let span = (high - low).max(1e-12);
    let close_pos = (close - low) / span;
    if close_pos > 0.42 && close_pos < 0.58 {
        return V3BreakoutRejectReason::CloseNotNearHighLow;
    }
    let vol_ratio = if avg_vol > 1e-12 { vol / avg_vol } else { 0.0 };
    if vol_ratio + 1e-9 < min_vol_ratio {
        return V3BreakoutRejectReason::VolumeRatioTooLow;
    }
    if vol + 1e-9 < 1e-9 {
        return V3BreakoutRejectReason::VolumeTooLow;
    }
    let body = (close - open).abs();
    let body_pct = if open.abs() > 1e-12 {
        body / open.abs() * 100.0
    } else {
        0.0
    };
    if body_pct < 0.02 {
        return V3BreakoutRejectReason::BodyTooSmall;
    }
    let range_pct = if low > 0.0 {
        (high - low) / low * 100.0
    } else {
        0.0
    };
    if range_pct < 0.03 {
        return V3BreakoutRejectReason::RangeTooSmall;
    }
    if buckets.long_hits == 0 && buckets.short_hits == 0 {
        return V3BreakoutRejectReason::NoLevelBreakout;
    }
    let longish = close_pos >= 0.58;
    let shortish = close_pos <= 0.42;
    if longish && ctx.obi_val < 0.0 {
        return V3BreakoutRejectReason::ObiAgainst;
    }
    if shortish && ctx.obi_val > 0.0 {
        return V3BreakoutRejectReason::ObiAgainst;
    }
    if !longish && !shortish {
        return V3BreakoutRejectReason::DirectionUnknown;
    }
    V3BreakoutRejectReason::Other
}

#[derive(Clone, Copy, Debug, Default)]
pub struct MomentumV3BreakoutRejectCounterSnap {
    pub eval_total: u64,
    pub candidate_total: u64,
    pub reject_total: u64,
    pub reject_not_enough_bars: u64,
    pub reject_atr_missing: u64,
    pub reject_range_too_small: u64,
    pub reject_body_too_small: u64,
    pub reject_volume_too_low: u64,
    pub reject_volume_ratio_too_low: u64,
    pub reject_close_not_near_high_low: u64,
    pub reject_direction_unknown: u64,
    pub reject_spread_too_wide: u64,
    pub reject_obi_against: u64,
    pub reject_regime: u64,
    pub reject_cooldown: u64,
    pub reject_other: u64,
}

impl From<&MomentumV3BreakoutRejectDiagAgg> for MomentumV3BreakoutRejectCounterSnap {
    fn from(g: &MomentumV3BreakoutRejectDiagAgg) -> Self {
        Self {
            eval_total: g.eval_total,
            candidate_total: g.candidate_total,
            reject_total: g.reject_total,
            reject_not_enough_bars: g.reject_not_enough_bars,
            reject_atr_missing: g.reject_atr_missing,
            reject_range_too_small: g.reject_range_too_small,
            reject_body_too_small: g.reject_body_too_small,
            reject_volume_too_low: g.reject_volume_too_low,
            reject_volume_ratio_too_low: g.reject_volume_ratio_too_low,
            reject_close_not_near_high_low: g.reject_close_not_near_high_low,
            reject_direction_unknown: g.reject_direction_unknown,
            reject_spread_too_wide: g.reject_spread_too_wide,
            reject_obi_against: g.reject_obi_against,
            reject_regime: g.reject_regime,
            reject_cooldown: g.reject_cooldown,
            reject_other: g.reject_other,
        }
    }
}

#[derive(Default)]
pub struct MomentumV3BreakoutRejectDiagAgg {
    window_start_ms: u64,
    pub eval_total: u64,
    pub candidate_total: u64,
    pub reject_total: u64,
    pub reject_not_enough_bars: u64,
    pub reject_atr_missing: u64,
    pub reject_range_too_small: u64,
    pub reject_body_too_small: u64,
    pub reject_volume_too_low: u64,
    pub reject_volume_ratio_too_low: u64,
    pub reject_close_not_near_high_low: u64,
    pub reject_direction_unknown: u64,
    pub reject_spread_too_wide: u64,
    pub reject_obi_against: u64,
    pub reject_regime: u64,
    pub reject_cooldown: u64,
    pub reject_other: u64,
    pub n_metric_samples: u64,
    pub sum_body_pct: f64,
    pub sum_range_pct: f64,
    pub sum_atr_pct: f64,
    pub sum_volume_ratio: f64,
    pub sum_close_position_in_bar: f64,
    pub max_body_pct: f64,
    pub max_range_pct: f64,
    pub max_volume_ratio: f64,
}

impl MomentumV3BreakoutRejectDiagAgg {
    pub fn record_not_enough_bars(&mut self) {
        self.eval_total = self.eval_total.saturating_add(1);
        self.reject_total = self.reject_total.saturating_add(1);
        self.reject_not_enough_bars = self.reject_not_enough_bars.saturating_add(1);
    }

    pub fn record_eval_1m(
        &mut self,
        became_candidate: bool,
        reason: Option<V3BreakoutRejectReason>,
        m: BreakoutReject1mMetrics,
    ) {
        self.eval_total = self.eval_total.saturating_add(1);
        if became_candidate {
            self.candidate_total = self.candidate_total.saturating_add(1);
        } else {
            self.reject_total = self.reject_total.saturating_add(1);
            if let Some(r) = reason {
                match r {
                    V3BreakoutRejectReason::AtrMissing => {
                        self.reject_atr_missing = self.reject_atr_missing.saturating_add(1);
                    }
                    V3BreakoutRejectReason::RangeTooSmall => {
                        self.reject_range_too_small = self.reject_range_too_small.saturating_add(1);
                    }
                    V3BreakoutRejectReason::BodyTooSmall => {
                        self.reject_body_too_small = self.reject_body_too_small.saturating_add(1);
                    }
                    V3BreakoutRejectReason::VolumeTooLow => {
                        self.reject_volume_too_low = self.reject_volume_too_low.saturating_add(1);
                    }
                    V3BreakoutRejectReason::VolumeRatioTooLow => {
                        self.reject_volume_ratio_too_low =
                            self.reject_volume_ratio_too_low.saturating_add(1);
                    }
                    V3BreakoutRejectReason::CloseNotNearHighLow => {
                        self.reject_close_not_near_high_low =
                            self.reject_close_not_near_high_low.saturating_add(1);
                    }
                    V3BreakoutRejectReason::DirectionUnknown => {
                        self.reject_direction_unknown =
                            self.reject_direction_unknown.saturating_add(1);
                    }
                    V3BreakoutRejectReason::SpreadTooWide => {
                        self.reject_spread_too_wide = self.reject_spread_too_wide.saturating_add(1);
                    }
                    V3BreakoutRejectReason::ObiAgainst => {
                        self.reject_obi_against = self.reject_obi_against.saturating_add(1);
                    }
                    V3BreakoutRejectReason::Regime => {
                        self.reject_regime = self.reject_regime.saturating_add(1);
                    }
                    V3BreakoutRejectReason::Cooldown => {
                        self.reject_cooldown = self.reject_cooldown.saturating_add(1);
                    }
                    V3BreakoutRejectReason::NoLevelBreakout | V3BreakoutRejectReason::Other => {
                        self.reject_other = self.reject_other.saturating_add(1);
                    }
                }
            } else {
                self.reject_other = self.reject_other.saturating_add(1);
            }
        }
        self.n_metric_samples = self.n_metric_samples.saturating_add(1);
        self.sum_body_pct += m.body_pct;
        self.sum_range_pct += m.range_pct;
        self.sum_atr_pct += m.atr_pct;
        self.sum_volume_ratio += m.volume_ratio;
        self.sum_close_position_in_bar += m.close_position_in_bar;
        self.max_body_pct = self.max_body_pct.max(m.body_pct);
        self.max_range_pct = self.max_range_pct.max(m.range_pct);
        self.max_volume_ratio = self.max_volume_ratio.max(m.volume_ratio);
    }

    pub fn maybe_flush(
        &mut self,
        now_ms: u64,
        win_ms: u64,
    ) -> Option<MomentumV3BreakoutRejectDiagAgg> {
        if self.window_start_ms == 0 {
            self.window_start_ms = now_ms;
            return None;
        }
        if now_ms.saturating_sub(self.window_start_ms) < win_ms {
            return None;
        }
        self.window_start_ms = now_ms;
        let snap = MomentumV3BreakoutRejectDiagAgg {
            window_start_ms: 0,
            eval_total: self.eval_total,
            candidate_total: self.candidate_total,
            reject_total: self.reject_total,
            reject_not_enough_bars: self.reject_not_enough_bars,
            reject_atr_missing: self.reject_atr_missing,
            reject_range_too_small: self.reject_range_too_small,
            reject_body_too_small: self.reject_body_too_small,
            reject_volume_too_low: self.reject_volume_too_low,
            reject_volume_ratio_too_low: self.reject_volume_ratio_too_low,
            reject_close_not_near_high_low: self.reject_close_not_near_high_low,
            reject_direction_unknown: self.reject_direction_unknown,
            reject_spread_too_wide: self.reject_spread_too_wide,
            reject_obi_against: self.reject_obi_against,
            reject_regime: self.reject_regime,
            reject_cooldown: self.reject_cooldown,
            reject_other: self.reject_other,
            n_metric_samples: self.n_metric_samples,
            sum_body_pct: self.sum_body_pct,
            sum_range_pct: self.sum_range_pct,
            sum_atr_pct: self.sum_atr_pct,
            sum_volume_ratio: self.sum_volume_ratio,
            sum_close_position_in_bar: self.sum_close_position_in_bar,
            max_body_pct: self.max_body_pct,
            max_range_pct: self.max_range_pct,
            max_volume_ratio: self.max_volume_ratio,
        };
        *self = Self::default();
        self.window_start_ms = now_ms;
        Some(snap)
    }
}
