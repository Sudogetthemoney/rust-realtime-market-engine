//! PREDICTIVE_FLASH: вход по экстремальному stable OBI + микро-импульсу цены (без свечного pullback).

use std::collections::VecDeque;

pub type RecentTrade = (f64, f64, bool, u64);
pub type ObiHistorySample = (f64, u64);

/// OBI «выстрелил» до `ramp_level` за окно [now − far_ms, now − near_ms]: в окне ещё не было этого уровня, сейчас есть.
/// `ramp_level` = max(`PREDICTIVE_OBI_THRESHOLD`, `PREDICTIVE_VELOCITY_EXTREME`). Отсекает долго стоящие «плиты».
pub fn obi_ramp_to_extreme_signed(
    history: &VecDeque<ObiHistorySample>,
    now_ms: u64,
    ramp_level: f64,
    window_far_ms: u64,
    window_near_ms: u64,
    current_obi: f64,
    dir_long: bool,
) -> bool {
    if !ramp_level.is_finite() || ramp_level <= 0.0 || !current_obi.is_finite() {
        return false;
    }
    let t_lo = now_ms.saturating_sub(window_far_ms);
    let t_hi = now_ms.saturating_sub(window_near_ms);
    if t_lo >= t_hi {
        return false;
    }
    if dir_long {
        if current_obi < ramp_level {
            return false;
        }
        let mut max_in_win = f64::NEG_INFINITY;
        let mut any = false;
        for (o, t) in history.iter() {
            if *t >= t_lo && *t <= t_hi {
                any = true;
                max_in_win = max_in_win.max(*o);
            }
        }
        any && max_in_win < ramp_level - 1e-9
    } else {
        if current_obi > -ramp_level {
            return false;
        }
        let mut min_in_win = f64::INFINITY;
        let mut any = false;
        for (o, t) in history.iter() {
            if *t >= t_lo && *t <= t_hi {
                any = true;
                min_in_win = min_in_win.min(*o);
            }
        }
        any && min_in_win > -ramp_level + 1e-9
    }
}

/// Обновляет таймер «|OBI| ≥ threshold непрерывно» (биржевой `ts_ms`).
pub fn update_extreme_obi_timer(obi: f64, threshold: f64, ts_ms: u64, since: &mut Option<u64>) {
    if obi.abs() >= threshold {
        if since.is_none() {
            *since = Some(ts_ms);
        }
    } else {
        *since = None;
    }
}

#[inline]
pub fn sustained_extreme_obi(since: Option<u64>, ts_ms: u64, hold_ms: u64) -> bool {
    since
        .map(|t| ts_ms.saturating_sub(t) >= hold_ms)
        .unwrap_or(false)
}

/// Опорная цена: идём от предпоследнего тика к старым, пока не пройдено `max_ticks` или не вышли за `lookback_ms`.
pub fn ref_price_for_impulse(
    trades: &VecDeque<RecentTrade>,
    now_ts: u64,
    lookback_ms: u64,
    max_ticks: usize,
) -> Option<f64> {
    if trades.len() < 2 {
        return None;
    }
    let t_cut = now_ts.saturating_sub(lookback_ms);
    let mut count = 0usize;
    for (p, _, _, t) in trades.iter().rev().skip(1) {
        count += 1;
        if count >= max_ticks || *t < t_cut {
            return Some(*p);
        }
    }
    trades.front().map(|x| x.0)
}

pub fn min_max_price_in_window(
    trades: &VecDeque<RecentTrade>,
    now_ts: u64,
    window_ms: u64,
) -> Option<(f64, f64)> {
    let cut = now_ts.saturating_sub(window_ms);
    let mut min_p = f64::INFINITY;
    let mut max_p = f64::NEG_INFINITY;
    let mut any = false;
    for (p, _, _, t) in trades.iter() {
        if *t >= cut {
            any = true;
            min_p = min_p.min(*p);
            max_p = max_p.max(*p);
        }
    }
    if !any || !min_p.is_finite() {
        return None;
    }
    Some((min_p, max_p))
}

#[inline]
pub fn micro_impulse_ok(dir_long: bool, last_px: f64, ref_px: f64, min_pct: f64) -> bool {
    if ref_px <= 0.0 || last_px <= 0.0 || !min_pct.is_finite() {
        return false;
    }
    if dir_long {
        (last_px - ref_px) / ref_px >= min_pct
    } else {
        (ref_px - last_px) / ref_px >= min_pct
    }
}

/// Short: last касается минимума окна; long: максимума.
#[inline]
pub fn local_extreme_touch_ok(
    dir_long: bool,
    last_px: f64,
    min_p: f64,
    max_p: f64,
    tol: f64,
) -> bool {
    if dir_long {
        last_px + tol >= max_p
    } else {
        last_px <= min_p + tol
    }
}
