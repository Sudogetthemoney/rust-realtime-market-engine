//! §5 Structural SL, TP1 (1.5R), ChoC.

/// Swing lows: индексы локальных минимумов (left=2, right=2).
fn swing_lows(lows: &[f64], left: usize, right: usize) -> Vec<usize> {
    let mut out = Vec::new();
    for i in left..lows.len().saturating_sub(right) {
        let mut ok = true;
        for k in 1..=left {
            if lows[i] > lows[i - k] {
                ok = false;
                break;
            }
        }
        if !ok {
            continue;
        }
        for k in 1..=right {
            if lows[i] > lows[i + k] {
                ok = false;
                break;
            }
        }
        if ok {
            out.push(i);
        }
    }
    out
}

fn swing_highs(highs: &[f64], left: usize, right: usize) -> Vec<usize> {
    let mut out = Vec::new();
    for i in left..highs.len().saturating_sub(right) {
        let mut ok = true;
        for k in 1..=left {
            if highs[i] < highs[i - k] {
                ok = false;
                break;
            }
        }
        if !ok {
            continue;
        }
        for k in 1..=right {
            if highs[i] < highs[i + k] {
                ok = false;
                break;
            }
        }
        if ok {
            out.push(i);
        }
    }
    out
}

/// SL для long: за ближайший swing low ниже цены.
pub fn structural_sl_long(lows: &[f64], current: f64, fallback_pct: f64) -> f64 {
    let idx = swing_lows(lows, 2, 2);
    if idx.is_empty() {
        return current * (1.0 - fallback_pct);
    }
    let below: Vec<f64> = idx
        .iter()
        .map(|&i| lows[i])
        .filter(|&l| l < current)
        .collect();
    if below.is_empty() {
        return current * (1.0 - fallback_pct);
    }
    below.into_iter().fold(f64::INFINITY, f64::min)
}

/// SL для short: за ближайший swing high выше цены.
pub fn structural_sl_short(highs: &[f64], current: f64, fallback_pct: f64) -> f64 {
    let idx = swing_highs(highs, 2, 2);
    if idx.is_empty() {
        return current * (1.0 + fallback_pct);
    }
    let above: Vec<f64> = idx
        .iter()
        .map(|&i| highs[i])
        .filter(|&h| h > current)
        .collect();
    if above.is_empty() {
        return current * (1.0 + fallback_pct);
    }
    above.into_iter().fold(f64::NEG_INFINITY, f64::max)
}

#[inline]
pub fn tp1_long(entry: f64, sl: f64, r_mult: f64) -> f64 {
    let r = entry - sl;
    entry + r_mult * r
}

#[inline]
pub fn tp1_short(entry: f64, sl: f64, r_mult: f64) -> f64 {
    let r = sl - entry;
    entry - r_mult * r
}

/// Класс волатильности по ATR% (ТЗ 3.3): Low &lt; 1.5%, Medium &lt; 3%, High ≥ 3%.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum VolatilityClass {
    Low,    // AVAX, NEAR
    Medium, // ETH, BTC
    High,   // PEPE, мемы
}

/// ATR% → класс волатильности.
#[inline]
pub fn volatility_class_from_atr_pct(atr_pct: f64) -> VolatilityClass {
    if atr_pct < 1.5 {
        VolatilityClass::Low
    } else if atr_pct < 3.0 {
        VolatilityClass::Medium
    } else {
        VolatilityClass::High
    }
}

/// R-multiples для TP0/TP1/TP2 по классу волатильности (ТЗ 3.3). Возвращает (tp0_r, tp1_r, tp2_r).
#[inline]
pub fn tp_r_multiples_from_atr_pct(atr_pct: f64) -> (f64, f64, f64) {
    match volatility_class_from_atr_pct(atr_pct) {
        VolatilityClass::Low => (0.4, 0.8, 1.5),
        VolatilityClass::Medium => (0.5, 1.0, 1.5),
        VolatilityClass::High => (0.6, 1.2, 2.0),
    }
}

/// Расчёт уровней TP для многоуровневой фиксации (Exit Strategy v2). Возвращает (price, r_multiple, close_pct) для каждого уровня.
pub fn tp_levels_spec(
    entry: f64,
    sl: f64,
    side_long: bool,
    tp0_r: f64,
    tp1_r: f64,
    tp2_r: f64,
    tp0_close_pct: f64,
    tp1_close_pct: f64,
    tp2_close_pct: f64,
) -> Vec<(f64, f64, f64)> {
    if side_long {
        vec![
            (tp1_long(entry, sl, tp0_r), tp0_r, tp0_close_pct),
            (tp1_long(entry, sl, tp1_r), tp1_r, tp1_close_pct),
            (tp1_long(entry, sl, tp2_r), tp2_r, tp2_close_pct),
        ]
    } else {
        vec![
            (tp1_short(entry, sl, tp0_r), tp0_r, tp0_close_pct),
            (tp1_short(entry, sl, tp1_r), tp1_r, tp1_close_pct),
            (tp1_short(entry, sl, tp2_r), tp2_r, tp2_close_pct),
        ]
    }
}

// --- Break-Even с учётом комиссий (вход + выход) и проскальзывания ---

/// Цена безубытка для Long: PnL − Fees = 0. ExitPrice = Entry × (1 + fee + extra).
#[inline]
pub fn be_price_long(entry: f64, fee_total_decimal: f64, extra_decimal: f64) -> f64 {
    entry * (1.0 + fee_total_decimal + extra_decimal)
}

/// Цена безубытка для Short: PnL − Fees = 0. ExitPrice = Entry × (1 − fee − extra).
#[inline]
pub fn be_price_short(entry: f64, fee_total_decimal: f64, extra_decimal: f64) -> f64 {
    entry * (1.0 - fee_total_decimal - extra_decimal)
}

/// MOMENTUM_V2 после TP0: при `offset_r > 0` SL = **long** `entry + offset_r * R`, **short** `entry - offset_r * R`,
/// где `R = |entry − sl|` (риск до исходного SL). Иначе — legacy `be_price_*` (комиссии + extra tick).
/// BE SL после TP0: long — `be_sl >= entry` (с допуском `offset_pct` в долях entry, напр. 1e-4);
/// short — `be_sl <= entry`.
#[inline]
pub fn is_valid_be_sl(
    direction_long: bool,
    entry_price: f64,
    be_sl_price: f64,
    offset_pct: f64,
) -> bool {
    if !(entry_price.is_finite()
        && entry_price > 0.0
        && be_sl_price.is_finite()
        && be_sl_price > 0.0)
    {
        return false;
    }
    let tol = (entry_price * offset_pct.max(0.0)).max(1e-10);
    if direction_long {
        be_sl_price + tol >= entry_price
    } else {
        be_sl_price - tol <= entry_price
    }
}

pub fn momentum_v2_be_sl_after_tp0(
    entry: f64,
    sl: f64,
    dir_long: bool,
    fee_total_decimal: f64,
    extra_decimal: f64,
    offset_r: f64,
) -> f64 {
    let legacy = if dir_long {
        be_price_long(entry, fee_total_decimal, extra_decimal)
    } else {
        be_price_short(entry, fee_total_decimal, extra_decimal)
    };
    if offset_r <= 0.0 || !entry.is_finite() || !sl.is_finite() || entry <= 0.0 {
        return legacy;
    }
    let r = if dir_long {
        (entry - sl).max(0.0)
    } else {
        (sl - entry).max(0.0)
    };
    if r <= 0.0 {
        return legacy;
    }
    if dir_long {
        let px = entry + offset_r * r;
        if px.is_finite() && px > entry {
            px
        } else {
            legacy
        }
    } else {
        let px = entry - offset_r * r;
        if px.is_finite() && px > 0.0 && px < entry {
            px
        } else {
            legacy
        }
    }
}

/// MOMENTUM_V2 / MOMENTUM_V3_LIMIT_PULLBACK: общая пост-TP0 profit-lock / BE семантика.
#[inline]
pub fn strategy_uses_post_tp0_profit_lock(strategy: &str) -> bool {
    strategy == "MOMENTUM_V2" || strategy == "MOMENTUM_V3_LIMIT_PULLBACK"
}

/// Кандидат цены profit-lock SL сразу после TP0: M2 (offset R или fee-BE), V3 — fee+тик как у `momentum_v3_tp0_be_sl_price`.
#[inline]
pub fn desired_profit_lock_sl_after_tp0(
    strategy: &str,
    entry_price: f64,
    sl_price: f64,
    direction_long: bool,
    fee_decimal: f64,
    extra_decimal: f64,
    be_offset_r: f64,
    tick_size: f64,
) -> f64 {
    if strategy == "MOMENTUM_V2" && be_offset_r > 0.0 {
        momentum_v2_be_sl_after_tp0(
            entry_price,
            sl_price,
            direction_long,
            fee_decimal,
            extra_decimal,
            be_offset_r,
        )
    } else if strategy == "MOMENTUM_V3_LIMIT_PULLBACK" {
        momentum_v3_tp0_be_sl_price(entry_price, direction_long, fee_decimal, tick_size)
    } else if direction_long {
        be_price_long(entry_price, fee_decimal, extra_decimal)
    } else {
        be_price_short(entry_price, fee_decimal, extra_decimal)
    }
}

/// Кандидат цены BE после TP0 (до `is_valid_be_sl` / `does_not_improve_exchange_sl`).
/// Повторяет ветвление из `strategy_thread` при reduce-fill TP0.
#[inline]
pub fn momentum_v2_desired_be_sl_after_tp0(
    strategy: &str,
    entry_price: f64,
    sl_price: f64,
    direction_long: bool,
    fee_decimal: f64,
    extra_decimal: f64,
    be_offset_r: f64,
) -> f64 {
    desired_profit_lock_sl_after_tp0(
        strategy,
        entry_price,
        sl_price,
        direction_long,
        fee_decimal,
        extra_decimal,
        be_offset_r,
        0.0,
    )
}

/// MOMENTUM_V3 после **фактического** fill TP0: SL в BE+ как смещение от entry.
///
/// `fee_total_decimal` — доля комиссии **вход+выход** (`Config.exchange_fee_total / 100`).
/// Цена: LONG `entry + entry*fee + tick`, SHORT `entry - entry*fee - tick`, затем привязка к шагу тика
/// (long — вверх, short — вниз).
#[inline]
pub fn momentum_v3_tp0_be_sl_price(
    entry: f64,
    direction_long: bool,
    fee_total_decimal: f64,
    tick_size: f64,
) -> f64 {
    if !(entry.is_finite() && entry > 0.0) {
        return f64::NAN;
    }
    let fee_buf = entry * fee_total_decimal.max(0.0);
    let tick = tick_size.max(0.0);
    let raw = if direction_long {
        entry + fee_buf + tick
    } else {
        entry - fee_buf - tick
    };
    snap_be_sl_price_to_tick(raw, direction_long, tick)
}

#[inline]
pub fn snap_be_sl_price_to_tick(px: f64, direction_long: bool, tick: f64) -> f64 {
    if !(px.is_finite() && px > 0.0) {
        return px;
    }
    if tick <= 0.0 || !tick.is_finite() {
        return px;
    }
    if direction_long {
        (px / tick).ceil() * tick
    } else {
        (px / tick).floor() * tick
    }
}

/// Pending `UpdateSl` по цепочке TP0/TP1 / M2 BE — для dispatch логов и retry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlProtectionPendingKind {
    M2Breakeven,
    /// Legacy: старые in-flight `UpdateSl`; обрабатывается как V3 TP0 profit-lock.
    V3Tp0SoftProtection,
    /// V3 после TP0: SL profit-lock (entry+fees+ticks), как у M2 BE path.
    V3Tp0ProfitLock,
    V3Tp1Breakeven,
}

impl SlProtectionPendingKind {
    #[inline]
    pub fn as_log_str(self) -> &'static str {
        match self {
            Self::M2Breakeven => "M2Breakeven",
            Self::V3Tp0SoftProtection => "V3Tp0SoftProtection",
            Self::V3Tp0ProfitLock => "V3Tp0ProfitLock",
            Self::V3Tp1Breakeven => "V3Tp1Breakeven",
        }
    }
}

/// TP0 «мягкая» защита V3: long `entry − min(soft_r·R, soft_atr·ATR)`, short симметрично.
/// При отсутствии валидного ATR используется только `soft_r_mult * R`.
/// Возвращает `(soft_sl_snapped, R, atr_1m_for_log)` где `atr_1m_for_log` = NaN если ATR не участвовал в min.
#[inline]
pub fn momentum_v3_tp0_soft_sl_price(
    entry: f64,
    direction_long: bool,
    initial_sl: f64,
    atr_1m: Option<f64>,
    soft_r_mult: f64,
    soft_atr_mult: f64,
    tick_size: f64,
) -> Result<(f64, f64, f64), &'static str> {
    if !(entry.is_finite() && entry > 0.0 && initial_sl.is_finite() && initial_sl > 0.0) {
        return Err("invalid_r");
    }
    let eps = entry.max(initial_sl).max(1.0) * 1e-10;
    let r = (entry - initial_sl).abs();
    if r <= eps {
        return Err("invalid_r");
    }
    if direction_long {
        if initial_sl >= entry - eps {
            return Err("invalid_r");
        }
    } else if initial_sl <= entry + eps {
        return Err("invalid_r");
    }

    let r_cap = soft_r_mult.max(0.0) * r;
    let (offset, atr_log) = if let Some(a) = atr_1m.filter(|a| a.is_finite() && *a > 0.0) {
        let o = r_cap.min(soft_atr_mult.max(0.0) * a);
        (o, a)
    } else {
        (r_cap, f64::NAN)
    };

    let raw = if direction_long {
        entry - offset
    } else {
        entry + offset
    };
    if !(raw.is_finite() && raw > 0.0) {
        return Err("invalid_r");
    }

    let soft = snap_soft_sl_to_tick(raw, direction_long, tick_size);
    Ok((soft, r, atr_log))
}

#[inline]
fn snap_soft_sl_to_tick(raw: f64, direction_long: bool, tick: f64) -> f64 {
    if !(raw.is_finite() && raw > 0.0) {
        return raw;
    }
    if tick <= 0.0 || !tick.is_finite() {
        return raw;
    }
    if direction_long {
        (raw / tick).floor() * tick
    } else {
        (raw / tick).ceil() * tick
    }
}

/// LONG: soft_sl > current_sl и soft_sl < entry. SHORT: soft_sl < current_sl и soft_sl > entry.
#[inline]
pub fn momentum_v3_soft_sl_improves(
    direction_long: bool,
    entry: f64,
    current_sl: f64,
    soft_sl: f64,
) -> bool {
    if !(entry.is_finite()
        && current_sl.is_finite()
        && soft_sl.is_finite()
        && entry > 0.0
        && current_sl > 0.0
        && soft_sl > 0.0)
    {
        return false;
    }
    if direction_long {
        soft_sl > current_sl && soft_sl < entry
    } else {
        soft_sl < current_sl && soft_sl > entry
    }
}

/// TP1 BE+V3: long `entry + n·tick` (вверх по сетке), short `entry − n·tick`.
#[inline]
pub fn momentum_v3_tp1_be_sl_price(
    entry: f64,
    direction_long: bool,
    tick_size: f64,
    fee_buffer_ticks: u32,
) -> f64 {
    if !(entry.is_finite() && entry > 0.0) {
        return f64::NAN;
    }
    let n = fee_buffer_ticks as f64;
    let tick = tick_size.max(0.0);
    let raw = if direction_long {
        entry + n * tick
    } else {
        entry - n * tick
    };
    snap_be_sl_price_to_tick(raw, direction_long, tick)
}

/// Не ухудшать SL относительно текущего при переносе в BE+ после TP1 (long — новый SL выше текущего).
#[inline]
pub fn momentum_v3_tp1_be_improves(direction_long: bool, current_sl: f64, be_sl: f64) -> bool {
    if !(current_sl.is_finite() && be_sl.is_finite() && current_sl > 0.0 && be_sl > 0.0) {
        return false;
    }
    if direction_long {
        be_sl > current_sl
    } else {
        be_sl < current_sl
    }
}

/// ChoC: long — цена пробила trailing_level вниз; short — вверх.
#[inline]
pub fn change_of_character(side: &str, trailing: f64, current: f64, threshold_pct: f64) -> bool {
    if side == "long" {
        current < trailing * (1.0 - threshold_pct)
    } else {
        current > trailing * (1.0 + threshold_pct)
    }
}

/// ATR (Average True Range) за последние `period` свечей. TR = max(high-low, |high-prev_close|, |low-prev_close|); ATR = SMA(TR).
/// Возвращает 0.0 если данных недостаточно.
pub fn atr(highs: &[f64], lows: &[f64], closes: &[f64], period: usize) -> f64 {
    let n = highs.len().min(lows.len()).min(closes.len());
    if n < 2 || period == 0 || n < period + 1 {
        return 0.0;
    }
    let start = n.saturating_sub(period);
    let mut sum = 0.0;
    let mut count = 0;
    for i in start..n {
        if i == 0 {
            continue;
        }
        let tr = (highs[i] - lows[i])
            .max((highs[i] - closes[i - 1]).abs())
            .max((lows[i] - closes[i - 1]).abs());
        sum += tr;
        count += 1;
    }
    if count == 0 {
        return 0.0;
    }
    sum / count as f64
}

#[cfg(test)]
mod tests {
    use super::{
        be_price_long, be_price_short, desired_profit_lock_sl_after_tp0, is_valid_be_sl,
        momentum_v2_be_sl_after_tp0, momentum_v3_soft_sl_improves, momentum_v3_tp0_be_sl_price,
        momentum_v3_tp0_soft_sl_price, momentum_v3_tp1_be_sl_price,
        strategy_uses_post_tp0_profit_lock, tp_levels_spec,
    };
    use crate::audit::trade_exit_record::momentum_v2_exchange_sl_contradicts_profit_lock_fields;

    #[test]
    fn tp_levels_spec_long() {
        let entry = 100.0;
        let sl = 98.0;
        let levels = tp_levels_spec(entry, sl, true, 0.5, 1.0, 1.5, 0.30, 0.30, 0.20);
        assert_eq!(levels.len(), 3);
        // R=0.5: 100 + 0.5*2 = 101
        assert!((levels[0].0 - 101.0).abs() < 1e-6);
        assert!((levels[1].0 - 102.0).abs() < 1e-6); // R=1.0
        assert!((levels[2].0 - 103.0).abs() < 1e-6); // R=1.5
        assert_eq!(levels[0].1, 0.5);
        assert_eq!(levels[1].2, 0.30);
    }

    #[test]
    fn tp_levels_spec_short() {
        let entry = 100.0;
        let sl = 102.0;
        let levels = tp_levels_spec(entry, sl, false, 0.5, 1.0, 1.5, 0.30, 0.30, 0.20);
        assert_eq!(levels.len(), 3);
        // R=0.5: 100 - 0.5*2 = 99
        assert!((levels[0].0 - 99.0).abs() < 1e-6);
        assert!((levels[1].0 - 98.0).abs() < 1e-6);
        assert!((levels[2].0 - 97.0).abs() < 1e-6);
    }

    #[test]
    fn be_long_above_entry() {
        let entry = 100.0;
        let fee = 0.0012; // 0.12%
        let extra = 0.0005; // 0.05%
        let be = be_price_long(entry, fee, extra);
        assert!(be > entry);
        assert!((be - 100.17).abs() < 0.01); // 100 * 1.0017 ≈ 100.17
    }

    #[test]
    fn be_short_below_entry() {
        let entry = 100.0;
        let fee = 0.0012;
        let extra = 0.0005;
        let be = be_price_short(entry, fee, extra);
        assert!(be < entry);
        assert!((be - 99.83).abs() < 0.01);
    }

    #[test]
    fn be_short_negative_fee_ignored() {
        let entry = 70_000.0;
        let be = be_price_short(entry, 0.0012, 0.0005);
        assert!(be < entry);
        assert!(be > 0.0);
    }

    #[test]
    fn momentum_v2_be_long_015r_matches_entry_plus_offset_times_r() {
        let entry = 100.0;
        let sl = 99.0;
        let fee = 0.0012;
        let extra = 0.0005;
        let m = momentum_v2_be_sl_after_tp0(entry, sl, true, fee, extra, 0.15);
        assert!((m - 100.15).abs() < 1e-9);
        assert!(m < be_price_long(entry, fee, extra));
    }

    #[test]
    fn momentum_v2_be_short_015r_matches_entry_minus_offset_times_r() {
        let entry = 100.0;
        let sl = 102.0;
        let fee = 0.0012;
        let extra = 0.0005;
        let m = momentum_v2_be_sl_after_tp0(entry, sl, false, fee, extra, 0.15);
        assert!((m - 99.7).abs() < 1e-9);
        assert!(m < entry);
    }

    /// SOL/ADA-подобно: после TP0 SL ниже, чем чистый fee-BE long — больше воздуха на откат от локального хая.
    #[test]
    fn momentum_v2_be_offset_gives_more_pullback_room_than_fee_be_long() {
        let entry = 100.0;
        let sl = 99.0;
        let fee = 0.0012;
        let extra = 0.0005;
        let legacy = be_price_long(entry, fee, extra);
        let soft = momentum_v2_be_sl_after_tp0(entry, sl, true, fee, extra, 0.15);
        assert!(
            soft < legacy,
            "lower SL level = deeper allowed retrace before stop"
        );
    }

    #[test]
    fn is_valid_be_sl_long_accepts_at_entry() {
        assert!(is_valid_be_sl(true, 100.0, 100.0, 1e-4));
        assert!(is_valid_be_sl(true, 100.0, 100.02, 1e-4));
    }

    #[test]
    fn is_valid_be_sl_long_rejects_below_entry() {
        assert!(!is_valid_be_sl(true, 100.0, 99.9, 1e-6));
    }

    #[test]
    fn is_valid_be_sl_short_accepts_at_entry() {
        assert!(is_valid_be_sl(false, 100.0, 100.0, 1e-4));
        assert!(is_valid_be_sl(false, 100.0, 99.98, 1e-4));
    }

    #[test]
    fn momentum_v3_tp0_be_long_entry_plus_fee_plus_tick_snap() {
        let entry = 100.0;
        let fee_dec = 0.0012_f64; // 0.12% total
        let tick = 0.01_f64;
        let px = momentum_v3_tp0_be_sl_price(entry, true, fee_dec, tick);
        // raw 100 + 0.12 + 0.01 = 100.13 → ceil to tick 100.13
        assert!((px - 100.13).abs() < 1e-9);
    }

    #[test]
    fn momentum_v3_tp0_be_short_entry_minus_fee_minus_tick_snap() {
        let entry = 100.0;
        let fee_dec = 0.0012_f64;
        let tick = 0.01_f64;
        let px = momentum_v3_tp0_be_sl_price(entry, false, fee_dec, tick);
        // FP: 100 − 0.12 − 0.01 даёт 99.869999… → floor по тику 0.01 → 99.86
        assert!((px - 99.86).abs() < 1e-9);
    }

    #[test]
    fn momentum_v3_tp0_soft_protection_long_example() {
        let entry = 1.0_f64;
        let initial_sl = 0.99_f64;
        let atr = Some(0.004_f64);
        let (sl, r, atr_log) =
            momentum_v3_tp0_soft_sl_price(entry, true, initial_sl, atr, 0.15, 0.25, 1e-12)
                .expect("ok");
        assert!((r - 0.01).abs() < 1e-9);
        assert!((atr_log - 0.004).abs() < 1e-9);
        assert!((sl - 0.999).abs() < 1e-9, "sl={}", sl);
    }

    #[test]
    fn momentum_v3_tp0_soft_protection_short_example() {
        let entry = 1.0_f64;
        let initial_sl = 1.01_f64;
        let atr = Some(0.004_f64);
        let (sl, r, _) =
            momentum_v3_tp0_soft_sl_price(entry, false, initial_sl, atr, 0.15, 0.25, 1e-12)
                .expect("ok");
        assert!((r - 0.01).abs() < 1e-9);
        assert!((sl - 1.001).abs() < 1e-9, "sl={}", sl);
    }

    #[test]
    fn momentum_v3_tp0_soft_protection_atr_missing_uses_r_only() {
        let entry = 1.0_f64;
        let initial_sl = 0.99_f64;
        let (sl, _, atr_log) =
            momentum_v3_tp0_soft_sl_price(entry, true, initial_sl, None, 0.15, 0.25, 1e-12)
                .expect("ok");
        assert!(atr_log.is_nan());
        assert!((sl - 0.9985).abs() < 1e-9, "sl={}", sl);
    }

    #[test]
    fn momentum_v3_tp0_soft_protection_invalid_r() {
        assert!(
            momentum_v3_tp0_soft_sl_price(1.0, true, 1.0, Some(0.01), 0.15, 0.25, 1e-12).is_err()
        );
        assert!(
            momentum_v3_tp0_soft_sl_price(1.0, true, 1.01, Some(0.01), 0.15, 0.25, 1e-12).is_err()
        );
    }

    #[test]
    fn momentum_v3_tp0_soft_protection_does_not_improve_long() {
        let entry = 1.0_f64;
        let initial_sl = 0.99_f64;
        let (soft, _, _) =
            momentum_v3_tp0_soft_sl_price(entry, true, initial_sl, Some(0.004), 0.15, 0.25, 1e-12)
                .unwrap();
        let current_sl = 0.9995_f64;
        assert!(!momentum_v3_soft_sl_improves(true, entry, current_sl, soft));
    }

    #[test]
    fn momentum_v3_tp0_soft_protection_does_not_improve_short() {
        let entry = 1.0_f64;
        let initial_sl = 1.01_f64;
        let (soft, _, _) =
            momentum_v3_tp0_soft_sl_price(entry, false, initial_sl, Some(0.004), 0.15, 0.25, 1e-12)
                .unwrap();
        let current_sl = 1.0004_f64;
        assert!(!momentum_v3_soft_sl_improves(
            false, entry, current_sl, soft
        ));
    }

    #[test]
    fn strategy_uses_post_tp0_profit_lock_only_m2_v3() {
        assert!(strategy_uses_post_tp0_profit_lock("MOMENTUM_V2"));
        assert!(strategy_uses_post_tp0_profit_lock(
            "MOMENTUM_V3_LIMIT_PULLBACK"
        ));
        assert!(!strategy_uses_post_tp0_profit_lock("ABSORPTION"));
    }

    #[test]
    fn v3_tp0_triggers_be_request_desired_sl_ge_entry_ada_shape() {
        let entry = 0.2548_f64;
        let tick = 0.0001_f64;
        let fee = 0.00055_f64;
        let px = desired_profit_lock_sl_after_tp0(
            "MOMENTUM_V3_LIMIT_PULLBACK",
            entry,
            0.2538,
            true,
            fee,
            0.0001,
            0.0,
            tick,
        );
        assert!(px >= entry, "profit-lock px={} entry={}", px, entry);
    }

    #[test]
    fn v3_ada_negative_close_classified_when_be_believed_contradicts_sl() {
        assert!(momentum_v2_exchange_sl_contradicts_profit_lock_fields(
            "MOMENTUM_V3_LIMIT_PULLBACK",
            true,
            true,
            "LONG",
            0.2548,
            0.2538,
            -8.18,
        ));
    }

    #[test]
    fn momentum_v3_tp1_be_sl_ticks_long_short() {
        let tick = 0.0001_f64;
        let long_sl = momentum_v3_tp1_be_sl_price(1.0, true, tick, 2);
        assert!((long_sl - 1.0002).abs() < 1e-12);
        let short_sl = momentum_v3_tp1_be_sl_price(1.0, false, tick, 2);
        assert!((short_sl - 0.9998).abs() < 1e-12);
    }
}
