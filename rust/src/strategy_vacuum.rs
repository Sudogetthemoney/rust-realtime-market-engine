//! Sentinel 3.0: Liquidity Vacuum — вход при gap в стакане + импульсный объём в сторону gap.
//! P6-4: опционально persistence + sweep window + плотность противоположной стороны.

use crate::weighted_orderbook::WeightedOrderbook;

/// (price, size, is_buy, ts_ms)
pub type RecentTrade = (f64, f64, bool, u64);

pub struct VacuumSignal {
    pub direction_long: bool,
    pub gap_center: f64,
    /// Фактический размер gap в % (для скоринга): (gap_end - gap_start) / gap_center * 100.
    pub gap_pct_actual: f64,
}

/// Setup: gap в стакане (detect_gap). Trigger: импульсный объём последних 3 сделок в сторону gap > 2x среднего.
/// velocity: LONG требует microprice_velocity > 0, SHORT — < 0.
pub fn check_liquidity_vacuum(
    orderbook: &WeightedOrderbook,
    recent_trades: &[RecentTrade],
    avg_trade_size: f64,
    gap_pct: f64,
    microprice_velocity: f64,
) -> Option<VacuumSignal> {
    let (gap_start, gap_end, direction_long) = orderbook.detect_gap(gap_pct)?;
    if direction_long && microprice_velocity <= 0.0 {
        return None;
    }
    if !direction_long && microprice_velocity >= 0.0 {
        return None;
    }
    if recent_trades.len() < 3 || avg_trade_size < 1e-12 {
        return None;
    }
    let last3: Vec<_> = recent_trades.iter().rev().take(3).copied().collect();
    let vol_in_direction: f64 = last3
        .iter()
        .filter(|(_, _, is_buy, _)| *is_buy == direction_long)
        .map(|(_, sz, _, _)| sz)
        .sum();
    if vol_in_direction < 2.0 * avg_trade_size {
        return None;
    }
    let gap_center = (gap_start + gap_end) / 2.0;
    let gap_pct_actual = if gap_center > 0.0 {
        (gap_end - gap_start).abs() / gap_center * 100.0
    } else {
        0.0
    };
    Some(VacuumSignal {
        direction_long,
        gap_center,
        gap_pct_actual,
    })
}

/// P6-4: счётчики gap между тиками стакана.
#[derive(Debug, Clone, Default)]
pub struct VacuumGapState {
    pub gap_first_seen_ms: Option<u64>,
    pub gap_ticks: u8,
    pub last_sweep_volume: f64,
    /// Один раз лог/сигнал VACUUM_CONFIRMED на текущий эпизод gap; сброс при исчезновении gap или истечении max_age.
    pub signal_sent: bool,
}

/// P6-4: расширенная проверка (persistence + sweep + opposite depth).  
/// Legacy **`check_liquidity_vacuum`** только если **и** `min_gap_age_ms == 0`, **и** `max_gap_age_ms == 0`
/// (иначе при `min_age=0` по умолчанию `max_age` из env всё равно должен отрабатывать в v2).
/// Порядок: (1) нет gap → сброс; (2) есть gap и `age > max_age` → сброс; (3) `age < min_age` или мало тиков → false;
/// velocity; (4) sweep; (5) opposite; (6) сигнал.
/// `max_gap_age_ms` — **`VACUUM_GAP_MAX_AGE_MS`** (0 = выкл.), лог `[VACUUM_GAP_EXPIRED]`.
#[allow(clippy::too_many_arguments)]
pub fn check_liquidity_vacuum_v2(
    orderbook: &WeightedOrderbook,
    recent_trades: &[RecentTrade],
    avg_trade_size: f64,
    gap_pct: f64,
    microprice_velocity: f64,
    ts_ms: u64,
    symbol: &str,
    state: &mut VacuumGapState,
    min_gap_age_ms: u64,
    max_gap_age_ms: u64,
    min_gap_ticks: u8,
    sweep_window_ms: u64,
    min_sweep_volume: f64,
    min_opposite_depth: f64,
) -> Option<VacuumSignal> {
    // Полный legacy только без persistence и без лимита по возрасту gap.
    if min_gap_age_ms == 0 && max_gap_age_ms == 0 {
        state.gap_first_seen_ms = None;
        state.gap_ticks = 0;
        state.last_sweep_volume = 0.0;
        state.signal_sent = false;
        return check_liquidity_vacuum(
            orderbook,
            recent_trades,
            avg_trade_size,
            gap_pct,
            microprice_velocity,
        );
    }

    // (1) Нет gap — сброс состояния.
    let Some((gap_start, gap_end, direction_long)) = orderbook.detect_gap(gap_pct) else {
        state.gap_first_seen_ms = None;
        state.gap_ticks = 0;
        state.last_sweep_volume = 0.0;
        state.signal_sent = false;
        return None;
    };

    // Gap есть: зафиксировать first_seen и возраст (до sweep/opposite и до velocity).
    let was_new = state.gap_first_seen_ms.is_none();
    let first = *state.gap_first_seen_ms.get_or_insert(ts_ms);
    if was_new {
        state.gap_ticks = 1;
    } else {
        state.gap_ticks = state.gap_ticks.saturating_add(1);
    }
    let gap_age_ms = ts_ms.saturating_sub(first);

    // (2) Слишком долго держится один и тот же gap — не вакуум, сброс (строго до sweep/opposite).
    if max_gap_age_ms > 0 && gap_age_ms > max_gap_age_ms {
        state.gap_first_seen_ms = None;
        state.gap_ticks = 0;
        state.last_sweep_volume = 0.0;
        state.signal_sent = false;
        tracing::info!(
            target: "strategy",
            "[VACUUM_GAP_EXPIRED] {} gap too old ({} ms > {} ms) — reset",
            symbol,
            gap_age_ms,
            max_gap_age_ms
        );
        return None;
    }

    // (3) Слишком молодой gap или мало тиков стакана с gap.
    if gap_age_ms < min_gap_age_ms || state.gap_ticks < min_gap_ticks {
        return None;
    }

    // Уже подтвердили этот эпизод gap — не спамим VACUUM_CONFIRMED и не отдаём повторный сигнал до сброса состояния.
    if state.signal_sent {
        return None;
    }

    // Направление по microprice (как в legacy), перед объёмными проверками.
    if direction_long && microprice_velocity <= 0.0 {
        return None;
    }
    if !direction_long && microprice_velocity >= 0.0 {
        return None;
    }

    // (4) Sweep volume в окне.
    let sweep_vol: f64 = recent_trades
        .iter()
        .filter(|(_, _, is_buy, t)| {
            *t >= ts_ms.saturating_sub(sweep_window_ms) && *is_buy == direction_long
        })
        .map(|(_, sz, _, _)| sz)
        .sum();
    state.last_sweep_volume = sweep_vol;

    let sweep_min = if min_sweep_volume > 0.0 {
        min_sweep_volume
    } else {
        2.0 * avg_trade_size.max(1e-12)
    };
    if sweep_vol < sweep_min {
        tracing::debug!(
            target: "strategy",
            "[VACUUM_NO_SWEEP] {} sweep_vol={:.4} < min={:.4}",
            symbol,
            sweep_vol,
            sweep_min
        );
        return None;
    }

    // (5) Плотность на противоположной стороне.
    let (bid_vol, ask_vol) = orderbook.depth_top3_volume();
    let opposite = if direction_long { bid_vol } else { ask_vol };
    if min_opposite_depth > 0.0 && opposite < min_opposite_depth {
        tracing::debug!(
            target: "strategy",
            "[VACUUM_WEAK_SUPPORT] {} opposite_depth={:.4} < min={:.4}",
            symbol,
            opposite,
            min_opposite_depth
        );
        return None;
    }

    // (6) Подтверждённый сигнал.
    let gap_center = (gap_start + gap_end) / 2.0;
    let gap_pct_actual = if gap_center > 0.0 {
        (gap_end - gap_start).abs() / gap_center * 100.0
    } else {
        0.0
    };
    tracing::info!(
        target: "strategy",
        "[VACUUM_CONFIRMED] {} direction_long={} gap_age_ms={} sweep_vol={:.4} opposite={:.4}",
        symbol,
        direction_long,
        gap_age_ms,
        sweep_vol,
        opposite
    );
    {
        let side = if direction_long { "LONG" } else { "SHORT" };
        let setup = format!("vacuum-{}-{}", symbol, ts_ms);
        let _ = crate::shadow_obs_recorder::emit_simple(
            crate::shadow_obs_recorder::ShadowEventType::Vacuum,
            symbol,
            Some(side),
            Some(&setup),
            Some(gap_center),
            None,
            None,
            None,
            None,
            None,
            Some("VACUUM_CONFIRMED"),
            None,
            Some(gap_center),
            None,
            None,
            None,
            None,
            None,
            None,
        );
        crate::shadow_obs_recorder::arm_shadow_markouts(
            &setup,
            &setup,
            symbol,
            direction_long,
            gap_center,
            ts_ms,
        );
    }
    state.signal_sent = true;
    Some(VacuumSignal {
        direction_long,
        gap_center,
        gap_pct_actual,
    })
}

/// Сводка для `[VACUUM_EVAL]` когда сигнала нет (вызывать с throttle снаружи).
#[allow(clippy::too_many_arguments)]
pub fn vacuum_eval_summary(
    orderbook: &WeightedOrderbook,
    state: &VacuumGapState,
    gap_pct: f64,
    ts_ms: u64,
    microprice_velocity: f64,
    min_gap_age_ms: u64,
    max_gap_age_ms: u64,
    min_gap_ticks: u8,
    sweep_window_ms: u64,
    min_sweep_volume: f64,
    min_opposite_depth: f64,
    recent_trades: &[RecentTrade],
    avg_trade_size: f64,
    vpin: f64,
    symbol: &str,
) -> String {
    if min_gap_age_ms == 0 && max_gap_age_ms == 0 {
        let gap_found = orderbook.detect_gap(gap_pct).is_some();
        return format!(
            "symbol={symbol} gap_found={gap_found} gap_age_ms=n/a vpin={vpin:.3} mode=legacy → skip reason=legacy_path_or_no_gap_vel_vol"
        );
    }
    let Some((gap_start, gap_end, direction_long)) = orderbook.detect_gap(gap_pct) else {
        return format!(
            "symbol={symbol} gap_found=false gap_age_ms=- vpin={vpin:.3} → skip reason=no_gap_in_book"
        );
    };
    let gap_found = true;
    let first = state.gap_first_seen_ms.unwrap_or(ts_ms);
    let gap_age_ms = ts_ms.saturating_sub(first);
    if max_gap_age_ms > 0 && gap_age_ms > max_gap_age_ms {
        return format!(
            "symbol={symbol} gap_found={gap_found} gap_age_ms={gap_age_ms} vpin={vpin:.3} dir_long={direction_long} → skip reason=gap_expired_max_age"
        );
    }
    if gap_age_ms < min_gap_age_ms || state.gap_ticks < min_gap_ticks {
        return format!(
            "symbol={symbol} gap_found={gap_found} gap_age_ms={gap_age_ms} gap_ticks={} need_age>={} need_ticks>={} vpin={:.3} → skip reason=gap_too_young_or_few_ticks",
            state.gap_ticks,
            min_gap_age_ms,
            min_gap_ticks,
            vpin
        );
    }
    if state.signal_sent {
        return format!(
            "symbol={symbol} gap_found={gap_found} gap_age_ms={gap_age_ms} vpin={vpin:.3} → skip reason=signal_already_sent_this_episode"
        );
    }
    if direction_long && microprice_velocity <= 0.0 {
        return format!(
            "symbol={symbol} gap_found={gap_found} gap_age_ms={gap_age_ms} vel={microprice_velocity:.6} vpin={vpin:.3} → skip reason=velocity_not_aligned_long"
        );
    }
    if !direction_long && microprice_velocity >= 0.0 {
        return format!(
            "symbol={symbol} gap_found={gap_found} gap_age_ms={gap_age_ms} vel={microprice_velocity:.6} vpin={vpin:.3} → skip reason=velocity_not_aligned_short"
        );
    }
    let sweep_vol: f64 = recent_trades
        .iter()
        .filter(|(_, _, is_buy, t)| {
            *t >= ts_ms.saturating_sub(sweep_window_ms) && *is_buy == direction_long
        })
        .map(|(_, sz, _, _)| sz)
        .sum();
    let sweep_min = if min_sweep_volume > 0.0 {
        min_sweep_volume
    } else {
        2.0 * avg_trade_size.max(1e-12)
    };
    if sweep_vol < sweep_min {
        return format!(
            "symbol={symbol} gap_found={gap_found} gap_age_ms={gap_age_ms} sweep_vol={sweep_vol:.4} need_sweep_min={sweep_min:.4} vpin={vpin:.3} → skip reason=insufficient_sweep_volume"
        );
    }
    let (bid_vol, ask_vol) = orderbook.depth_top3_volume();
    let opposite = if direction_long { bid_vol } else { ask_vol };
    if min_opposite_depth > 0.0 && opposite < min_opposite_depth {
        return format!(
            "symbol={symbol} gap_found={gap_found} gap_age_ms={gap_age_ms} opposite_depth={opposite:.4} need={min_opposite_depth:.4} vpin={vpin:.3} → skip reason=weak_opposite_depth"
        );
    }
    let gc = (gap_start + gap_end) / 2.0;
    let gpa = if gc > 0.0 {
        (gap_end - gap_start).abs() / gc * 100.0
    } else {
        0.0
    };
    format!(
        "symbol={symbol} gap_found={gap_found} gap_age_ms={gap_age_ms} gap_pct≈{gpa:.4} sweep_vol={sweep_vol:.4} opposite={opposite:.4} vpin={vpin:.3} dir_long={direction_long} → skip reason=pre_confirm_unexpected"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::weighted_orderbook::WeightedOrderbook;

    #[test]
    fn stale_gap_resets_tracking() {
        let mut ob = WeightedOrderbook::new();
        ob.apply_snapshot(
            &[(99.0, 1.0), (98.0, 1.0)],
            &[(100.0, 1.0), (101.5, 1.0)],
            1,
        );
        let trades: Vec<RecentTrade> = vec![
            (100.0, 2.0, true, 1_999_000),
            (100.0, 2.0, true, 1_999_100),
            (100.0, 2.0, true, 1_999_200),
        ];
        let mut state = VacuumGapState {
            gap_first_seen_ms: Some(0),
            gap_ticks: 50,
            last_sweep_volume: 1.0,
            signal_sent: false,
        };
        let out = check_liquidity_vacuum_v2(
            &ob, &trades, 1.0, 0.08, 0.5, 2_000_000, "TEST", &mut state, 100, 1_000, 3, 500, 0.0,
            0.0,
        );
        assert!(out.is_none());
        assert!(state.gap_first_seen_ms.is_none());
        assert_eq!(state.gap_ticks, 0);
        assert_eq!(state.last_sweep_volume, 0.0);
    }
}
