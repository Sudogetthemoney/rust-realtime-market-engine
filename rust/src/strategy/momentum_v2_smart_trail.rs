//! MOMENTUM_V2 smart trail (reconstructed May 2026 API).
//! Conservative: SL updates only tighten protection; invalid inputs skip.

#[derive(Clone, Copy, Debug)]
pub enum SmartTrailSkip {
    InvalidInputs,
    ConservativeNoUpdate,
    MfeBelowActivation,
    NoImprovement,
    Other,
}

impl SmartTrailSkip {
    pub fn as_str(self) -> &'static str {
        match self {
            SmartTrailSkip::InvalidInputs => "invalid_inputs",
            SmartTrailSkip::ConservativeNoUpdate => "conservative_no_update",
            SmartTrailSkip::MfeBelowActivation => "mfe_below_activation",
            SmartTrailSkip::NoImprovement => "no_improvement",
            SmartTrailSkip::Other => "other",
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct SmartTrailFlushSummary {
    pub eligible_count: u64,
    pub requested_count: u64,
    pub accepted_count: u64,
    pub rejected_count: u64,
    pub skipped_no_tp1: u64,
    pub skipped_be_not_confirmed: u64,
    pub skipped_mfe_below_activation: u64,
    pub skipped_no_improvement: u64,
    pub skipped_other: u64,
    pub closed_with_trail_count: u64,
    pub n_with_trail: u64,
    pub sum_pnl_with_trail: f64,
    pub n_without_trail_after_tp1: u64,
    pub sum_pnl_without_trail_after_tp1: f64,
    pub tp1_to_negative_count: u64,
    pub tp1_to_negative_with_trail_count: u64,
}

#[derive(Debug)]
pub struct SmartTrailSummaryAgg {
    window_start_ms: u64,
    eligible_count: u64,
    requested_count: u64,
    accepted_count: u64,
    rejected_count: u64,
    skipped_no_tp1: u64,
    skipped_be_not_confirmed: u64,
    skipped_mfe_below_activation: u64,
    skipped_no_improvement: u64,
    skipped_other: u64,
    closed_with_trail_count: u64,
    n_with_trail: u64,
    sum_pnl_with_trail: f64,
    n_without_trail_after_tp1: u64,
    sum_pnl_without_trail_after_tp1: f64,
    tp1_to_negative_count: u64,
    pub tp1_to_negative_with_trail_count: u64,
}

impl Default for SmartTrailSummaryAgg {
    fn default() -> Self {
        Self {
            window_start_ms: 0,
            eligible_count: 0,
            requested_count: 0,
            accepted_count: 0,
            rejected_count: 0,
            skipped_no_tp1: 0,
            skipped_be_not_confirmed: 0,
            skipped_mfe_below_activation: 0,
            skipped_no_improvement: 0,
            skipped_other: 0,
            closed_with_trail_count: 0,
            n_with_trail: 0,
            sum_pnl_with_trail: 0.0,
            n_without_trail_after_tp1: 0,
            sum_pnl_without_trail_after_tp1: 0.0,
            tp1_to_negative_count: 0,
            tp1_to_negative_with_trail_count: 0,
        }
    }
}

impl SmartTrailSummaryAgg {
    pub fn note_eligible(&mut self) {
        self.eligible_count = self.eligible_count.saturating_add(1);
    }

    pub fn note_skip(&mut self, sk: SmartTrailSkip) {
        match sk {
            SmartTrailSkip::MfeBelowActivation => {
                self.skipped_mfe_below_activation =
                    self.skipped_mfe_below_activation.saturating_add(1);
            }
            SmartTrailSkip::NoImprovement | SmartTrailSkip::ConservativeNoUpdate => {
                self.skipped_no_improvement = self.skipped_no_improvement.saturating_add(1);
            }
            SmartTrailSkip::InvalidInputs | SmartTrailSkip::Other => {
                self.skipped_other = self.skipped_other.saturating_add(1);
            }
        }
    }

    pub fn note_requested(&mut self) {
        self.requested_count = self.requested_count.saturating_add(1);
    }

    pub fn note_accepted(&mut self) {
        self.accepted_count = self.accepted_count.saturating_add(1);
    }

    pub fn note_rejected(&mut self) {
        self.rejected_count = self.rejected_count.saturating_add(1);
    }

    pub fn note_close(&mut self, tp1_hit: bool, trail_updates: u32, pnl_usdt: f64) {
        let tu = trail_updates as u64;
        if tu > 0 {
            self.closed_with_trail_count = self.closed_with_trail_count.saturating_add(1);
            self.n_with_trail = self.n_with_trail.saturating_add(1);
            if pnl_usdt.is_finite() {
                self.sum_pnl_with_trail += pnl_usdt;
            }
        } else if tp1_hit {
            self.n_without_trail_after_tp1 = self.n_without_trail_after_tp1.saturating_add(1);
            if pnl_usdt.is_finite() {
                self.sum_pnl_without_trail_after_tp1 += pnl_usdt;
            }
        }
        if tp1_hit && pnl_usdt.is_finite() && pnl_usdt < 0.0 {
            self.tp1_to_negative_count = self.tp1_to_negative_count.saturating_add(1);
            if tu > 0 {
                self.tp1_to_negative_with_trail_count =
                    self.tp1_to_negative_with_trail_count.saturating_add(1);
            }
        }
    }

    pub fn maybe_flush(&mut self, now_ms: u64, win_ms: u64) -> Option<SmartTrailFlushSummary> {
        if self.window_start_ms == 0 {
            self.window_start_ms = now_ms;
            return None;
        }
        if now_ms.saturating_sub(self.window_start_ms) < win_ms {
            return None;
        }
        self.window_start_ms = now_ms;
        let snap = SmartTrailFlushSummary {
            eligible_count: self.eligible_count,
            requested_count: self.requested_count,
            accepted_count: self.accepted_count,
            rejected_count: self.rejected_count,
            skipped_no_tp1: self.skipped_no_tp1,
            skipped_be_not_confirmed: self.skipped_be_not_confirmed,
            skipped_mfe_below_activation: self.skipped_mfe_below_activation,
            skipped_no_improvement: self.skipped_no_improvement,
            skipped_other: self.skipped_other,
            closed_with_trail_count: self.closed_with_trail_count,
            n_with_trail: self.n_with_trail,
            sum_pnl_with_trail: self.sum_pnl_with_trail,
            n_without_trail_after_tp1: self.n_without_trail_after_tp1,
            sum_pnl_without_trail_after_tp1: self.sum_pnl_without_trail_after_tp1,
            tp1_to_negative_count: self.tp1_to_negative_count,
            tp1_to_negative_with_trail_count: self.tp1_to_negative_with_trail_count,
        };
        *self = Self::default();
        self.window_start_ms = now_ms;
        Some(snap)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct SmartTrailPrices {
    pub requested_sl: f64,
}

pub fn be_or_profit_lock_ok(
    be_exchange_confirmed: bool,
    direction_long: bool,
    entry_price: f64,
    sl_price: f64,
    be_tol: f64,
) -> bool {
    if be_exchange_confirmed {
        return true;
    }
    if !entry_price.is_finite()
        || !sl_price.is_finite()
        || entry_price.abs() < 1e-12
        || !be_tol.is_finite()
    {
        return false;
    }
    let tol = be_tol.max(1e-6);
    if direction_long {
        sl_price >= entry_price * (1.0 - tol)
    } else {
        sl_price <= entry_price * (1.0 + tol)
    }
}

pub fn effective_activation_r(activation_r: f64, _after_tp1_only: bool, _tp1_r: f64) -> f64 {
    if activation_r.is_finite() && activation_r > 0.0 {
        activation_r
    } else {
        1.0
    }
}

pub fn mfe_extreme_px(
    direction_long: bool,
    entry_price: f64,
    peak_price: f64,
    max_favorable_price: f64,
    mid: f64,
) -> f64 {
    if direction_long {
        peak_price
            .max(max_favorable_price)
            .max(mid)
            .max(entry_price)
    } else {
        let p = if peak_price > 0.0 {
            peak_price
        } else {
            f64::INFINITY
        };
        let m = if max_favorable_price > 0.0 {
            max_favorable_price
        } else {
            f64::INFINITY
        };
        p.min(m).min(mid).min(entry_price)
    }
}

pub fn mfe_r(direction_long: bool, entry_price: f64, init_r: f64, extreme: f64) -> f64 {
    if !init_r.is_finite() || init_r <= entry_price.abs() * 1e-12 {
        return 0.0;
    }
    let mfe = if direction_long {
        (extreme - entry_price).max(0.0)
    } else {
        (entry_price - extreme).max(0.0)
    };
    mfe / init_r
}

pub fn compute_smart_trail_update(
    direction_long: bool,
    entry_price: f64,
    _init_r: f64,
    sl_price: f64,
    extreme: f64,
    _offset_r: f64,
    _min_lock_r: f64,
    _fee_buffer_bps: f64,
    tick: f64,
    _min_step_r: f64,
) -> Result<SmartTrailPrices, SmartTrailSkip> {
    if !sl_price.is_finite()
        || !entry_price.is_finite()
        || !extreme.is_finite()
        || !tick.is_finite()
        || tick <= 0.0
    {
        return Err(SmartTrailSkip::InvalidInputs);
    }
    let step = tick.max(1e-12);
    let requested = if direction_long {
        let cap = extreme - step * 2.0;
        if cap.is_finite() && cap > sl_price {
            cap.min(sl_price + step * 5.0)
        } else {
            sl_price
        }
    } else {
        let cap = extreme + step * 2.0;
        if cap.is_finite() && sl_price > 0.0 && cap < sl_price {
            cap.max(sl_price - step * 5.0)
        } else {
            sl_price
        }
    };
    if !requested.is_finite() {
        return Err(SmartTrailSkip::InvalidInputs);
    }
    let safe = if direction_long {
        requested.max(sl_price)
    } else if sl_price > 0.0 {
        requested.min(sl_price)
    } else {
        requested
    };
    if (safe - sl_price).abs() < step * 0.25 {
        return Err(SmartTrailSkip::ConservativeNoUpdate);
    }
    Ok(SmartTrailPrices { requested_sl: safe })
}
