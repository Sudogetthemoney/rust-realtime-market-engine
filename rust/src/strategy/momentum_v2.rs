//! P6-2: Momentum v2 — 1m breakout + pullback entry (ключевые уровни).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Mutex;

/// Fix 2 experiment: причина timing-fail на входе MOMENTUM_V2.
/// Совпадает по строке с тем, что пишут `[MOMENTUM_V2_ENTRY_TIMING_DEBUG]` и `[MOMENTUM_V2_SKIP]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryTimingFailReason {
    StaleSignalAge,
    LateChase,
}

impl EntryTimingFailReason {
    #[inline]
    pub fn as_str(self) -> &'static str {
        match self {
            EntryTimingFailReason::StaleSignalAge => "stale_signal_age",
            EntryTimingFailReason::LateChase => "late_chase",
        }
    }
}

/// Fix 2 experiment: действие после timing-fail. Чистая функция — нужна для детерминированных тестов.
/// - `Skip` = пропускаем отправку на этом тике, но сохраняем `pending_breakout`/состояние (ретрай на следующих тиках).
/// - `ClearSetup` = legacy-поведение (чистим `pending_breakout`, `pullback_agg_prev_res`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimingFailAction {
    Skip,
    ClearSetup,
}

/// Для MOMENTUM_V2 при `stale_signal_age` / `late_chase` не сбрасываем setup —
/// продолжаем ретраить на следующих тиках пока setup валиден. Для других стратегий
/// и/или других reasons сохраняется старое поведение (`ClearSetup`).
///
/// Используется **только** на timing-gate на входе. `PullbackResult::Failed` /
/// `PullbackResult::Expired` и прочие hard-invalidation пути не ходят через эту функцию.
#[inline]
pub fn momentum_v2_timing_fail_action(
    strategy: &str,
    reason: EntryTimingFailReason,
) -> TimingFailAction {
    match (strategy, reason) {
        ("MOMENTUM_V2", EntryTimingFailReason::StaleSignalAge)
        | ("MOMENTUM_V2", EntryTimingFailReason::LateChase) => TimingFailAction::Skip,
        _ => TimingFailAction::ClearSetup,
    }
}

/// Удобный предикат поверх `momentum_v2_timing_fail_action` — нужен ли сброс `pending_breakout`.
#[inline]
pub fn should_clear_pending_breakout_on_timing_fail(
    strategy: &str,
    reason: EntryTimingFailReason,
) -> bool {
    matches!(
        momentum_v2_timing_fail_action(strategy, reason),
        TimingFailAction::ClearSetup
    )
}

/// TASK "FIX MOMENTUM_V2 ENTRY TIMING GATE": чистая функция для проверки
/// stale-signal-age с учётом grace-зоны.
///
/// Контракт:
/// * Если `max_signal_age_ms == 0` — gate выключен, всегда `false` (не stale).
/// * Иначе: `stale ⇔ signal_age_ms > max_signal_age_ms + grace_ms` (saturating).
/// * Ровно на границе `max_signal_age_ms` и в пределах grace — **не** stale.
///
/// Применяется только к MOMENTUM_V2 на stale-signal-age; для `late_chase` и других
/// стратегий поведение не меняется (см. `momentum_v2_timing_fail_action`).
#[inline]
pub fn momentum_v2_is_stale_signal_age(
    signal_age_ms: u64,
    max_signal_age_ms: u64,
    grace_ms: u64,
) -> bool {
    if max_signal_age_ms == 0 {
        return false;
    }
    let effective_max = max_signal_age_ms.saturating_add(grace_ms);
    signal_age_ms > effective_max
}

/// Глобальная (между шардами) агрегация воронки pullback за интервал; снимок раз в 5m в main.
#[derive(Default)]
pub struct MomentumV2PullbackAgg {
    counts: Mutex<HashMap<String, u64>>,
}

impl MomentumV2PullbackAgg {
    #[inline]
    pub fn record(&self, key: &str) {
        let mut g = self.counts.lock().unwrap_or_else(|e| e.into_inner());
        *g.entry(key.to_string()).or_insert(0) += 1;
    }

    /// Снять накопленное и обнулить (после печати 5m-отчёта).
    pub fn take_snapshot(&self) -> HashMap<String, u64> {
        let mut g = self.counts.lock().unwrap_or_else(|e| e.into_inner());
        std::mem::take(&mut *g)
    }

    /// Строка для `INFO` target `strategy`; `None` если за интервал не было событий.
    pub fn format_5m_line(snap: &HashMap<String, u64>) -> Option<String> {
        if snap.is_empty() {
            return None;
        }
        let breakout = snap.get("breakout").copied().unwrap_or(0);
        let ready = snap.get("pullback_ready").copied().unwrap_or(0);
        let in_zone = snap.get("in_zone").copied().unwrap_or(0);
        let mut reasons: Vec<String> = snap
            .iter()
            .filter(|(k, _)| *k != "breakout" && *k != "pullback_ready" && *k != "in_zone")
            .map(|(k, v)| format!("{}={}", k, v))
            .collect();
        reasons.sort();
        let tail = if reasons.is_empty() {
            String::new()
        } else {
            format!(" | {}", reasons.join(" "))
        };
        Some(format!(
            "[MOMENTUM_V2_STATS] 5m pullback funnel: BREAKOUT={} PULLBACK_READY={} IN_ZONE_FIRST={}{}",
            breakout, ready, in_zone, tail
        ))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PullbackResult {
    Waiting,
    InZone,
    Ready,
    Failed,
    Expired,
}

/// Состояние MOMENTUM v2 на символ.
#[derive(Debug, Clone, Default)]
pub struct MomentumV2State {
    pub key_levels: Vec<KeyLevel>,
    pub pending_breakout: Option<PendingBreakout>,
    /// Последние закрытые 1m (o,h,l,c,vol), новые в конце — для диагностики V3 entry на тике (не для решений).
    pub closed_1m_ohlc_tail: VecDeque<(f64, f64, f64, f64, f64)>,
    pub levels_updated_at_ms: u64,
    /// Один раз на сетап: лог `[MOMENTUM_V2_PULLBACK_IN_ZONE]` при первом `InZone`.
    pub pullback_in_zone_diag_logged: bool,
    /// Предыдущий `PullbackResult` по активному pending (агрегатор: без повторов `Failed`/`Expired` на каждом тике).
    pub pullback_agg_prev_res: Option<PullbackResult>,
}

#[derive(Debug, Clone)]
pub struct KeyLevel {
    pub price: f64,
    pub level_type: LevelType,
    pub strength: f64,
    pub created_at_ms: u64,
    pub touches: u8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LevelType {
    Vwap,
    RoundNumber,
    SessionHigh,
    SessionLow,
    PrevClose,
    /// V3 impulse reference (close-as-level); не ключ уровня M2.
    V3Impulse,
}

#[derive(Debug, Clone)]
pub struct PendingBreakout {
    pub level: KeyLevel,
    pub direction_long: bool,
    pub breakout_price: f64,
    pub breakout_ts_ms: u64,
    pub breakout_volume: f64,
    pub avg_volume: f64,
    /// Long: минимум отката; Short: максимум отката.
    pub pullback_extreme: f64,
    pub pullback_started: bool,
    pub confirmed: bool,
    /// Первый тик `InZone` (биржевой `ts_ms`); `0` = ещё не было.
    pub first_in_zone_ts_ms: u64,
    /// Момент `confirmed=true` (pullback Ready или smoke); `0` = до READY.
    pub pullback_ready_ts_ms: u64,
    /// Один раз на жизненный цикл pending: `ready_total` в entry-tail diag (не на каждом тике стакана).
    pub entry_tail_ready_counted: bool,
    /// Свеча импульса V3 на момент постановки pending (только `LevelType::V3Impulse`).
    pub impulse_bar_ohlc: Option<(f64, f64, f64, f64)>,
    /// Stable OBI в момент закрытия 1m импульса (диагностика).
    pub obi_at_impulse: Option<f64>,
}

/// Свечи 1m: (open, high, low, close, volume).
pub fn calc_session_vwap(candles: &[(f64, f64, f64, f64, f64)]) -> f64 {
    let (sum_pv, sum_v) = candles.iter().fold((0.0_f64, 0.0_f64), |acc, c| {
        let typical = (c.1 + c.2 + c.3) / 3.0;
        (acc.0 + typical * c.4, acc.1 + c.4)
    });
    if sum_v <= 0.0 {
        return 0.0;
    }
    sum_pv / sum_v
}

pub fn find_round_number_levels(price: f64, range_pct: f64) -> Vec<f64> {
    let mut levels = Vec::new();
    let step = if price > 10_000.0 {
        1000.0
    } else if price > 1_000.0 {
        100.0
    } else if price > 100.0 {
        10.0
    } else if price > 10.0 {
        1.0
    } else {
        0.1
    };
    let low = price * (1.0 - range_pct);
    let high = price * (1.0 + range_pct);
    let start = (low / step).ceil() * step;
    let mut level = start;
    while level <= high {
        if (level - price).abs() / price > 0.001 {
            levels.push(level);
        }
        level += step;
    }
    levels
}

/// Разбор гейта пробоя 1m (геометрия close vs уровень + объём к avg20).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct BreakoutGate {
    pub geom_ok: bool,
    pub volume_ok: bool,
    /// `curr_volume / avg_volume`, если avg > 0, иначе 0.
    pub vol_ratio: f64,
}

#[inline]
pub fn eval_breakout_gate(
    level_price: f64,
    direction_long: bool,
    prev_close: f64,
    curr_close: f64,
    curr_volume: f64,
    avg_volume: f64,
    min_volume_ratio: f64,
) -> BreakoutGate {
    let vol_ratio = if avg_volume > 0.0 {
        curr_volume / avg_volume
    } else {
        0.0
    };
    let volume_ok = curr_volume > avg_volume * min_volume_ratio;
    let geom_ok = if direction_long {
        prev_close < level_price && curr_close > level_price * (1.0 + 0.001)
    } else {
        prev_close > level_price && curr_close < level_price * (1.0 - 0.001)
    };
    BreakoutGate {
        geom_ok,
        volume_ok,
        vol_ratio,
    }
}

/// Доля от уровня: «далеко» от зоны почти-пробоя (см. `geom_fail_subcategory`).
pub const BREAKOUT_DIAG_GEOM_FAR_FRAC: f64 = 0.005;

/// Порог «быстрого» отката: `age_ms` от пробоя до первого InZone / Ready (см. `DIAG_STATS`).
pub const BREAKOUT_DIAG_PULLBACK_FAST_MS: u64 = 60_000;

/// Подкласс `volume_ok && !geom_ok` для `[MOMENTUM_V2_DIAG_STATS]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GeomFailSub {
    /// Long: `prev >= level`; short: `prev <= level` — нет правильной стороны перед уровнем.
    PrevSide,
    /// Prev с правильной стороны, close в зоне уровня, но не пробил буфер 0.1%.
    CloseBuf,
    /// Prev с правильной стороны, close заметно дальше от уровня (> `BREAKOUT_DIAG_GEOM_FAR_FRAC`).
    Far,
}

#[inline]
pub fn geom_fail_subcategory(
    dir_long: bool,
    level_price: f64,
    prev_close: f64,
    curr_close: f64,
) -> GeomFailSub {
    let lp = level_price.max(1e-30);
    let far = BREAKOUT_DIAG_GEOM_FAR_FRAC;
    if dir_long {
        if prev_close >= lp {
            GeomFailSub::PrevSide
        } else if curr_close < lp * (1.0 - far) {
            GeomFailSub::Far
        } else {
            GeomFailSub::CloseBuf
        }
    } else if prev_close <= lp {
        GeomFailSub::PrevSide
    } else if curr_close > lp * (1.0 + far) {
        GeomFailSub::Far
    } else {
        GeomFailSub::CloseBuf
    }
}

/// Один проход по уровням×направлениям: счётчики для агрегата + лучшие кейсы для `[MOMENTUM_V2_NEAR]`.
#[derive(Debug, Clone, Default)]
pub struct BreakoutDiag1mScanResult {
    pub levels_checked: u64,
    pub near_volume_fail: u64,
    pub near_geom_prev_side: u64,
    pub near_geom_close_buf: u64,
    pub near_geom_far: u64,
    /// Сколько проверок прошли `volume_ok` (сумма по уровень×направление).
    pub vol_pass_checks: u64,
    pub vol_fail_checks: u64,
    pub best_vol_fail: Option<(f64, f64, usize, bool)>,
    pub best_geom_near: Option<(f64, usize, bool)>,
}

impl BreakoutDiag1mScanResult {
    #[inline]
    pub fn near_any_checks(&self) -> u64 {
        self.near_volume_fail
            .saturating_add(self.near_geom_prev_side)
            .saturating_add(self.near_geom_close_buf)
            .saturating_add(self.near_geom_far)
    }
}

pub fn breakout_diag_1m_scan(
    levels: &[KeyLevel],
    prev_close: f64,
    curr_close: f64,
    curr_volume: f64,
    avg_volume: f64,
    min_volume_ratio: f64,
) -> BreakoutDiag1mScanResult {
    let mut out = BreakoutDiag1mScanResult::default();
    for (level_ix, level) in levels.iter().enumerate() {
        for &dir_long in &[true, false] {
            out.levels_checked = out.levels_checked.saturating_add(1);
            let g = eval_breakout_gate(
                level.price,
                dir_long,
                prev_close,
                curr_close,
                curr_volume,
                avg_volume,
                min_volume_ratio,
            );
            if g.volume_ok {
                out.vol_pass_checks = out.vol_pass_checks.saturating_add(1);
            } else {
                out.vol_fail_checks = out.vol_fail_checks.saturating_add(1);
            }
            if g.geom_ok && !g.volume_ok {
                out.near_volume_fail = out.near_volume_fail.saturating_add(1);
                if out
                    .best_vol_fail
                    .as_ref()
                    .map(|b| g.vol_ratio > b.0)
                    .unwrap_or(true)
                {
                    out.best_vol_fail = Some((g.vol_ratio, min_volume_ratio, level_ix, dir_long));
                }
            }
            if g.volume_ok && !g.geom_ok {
                match geom_fail_subcategory(dir_long, level.price, prev_close, curr_close) {
                    GeomFailSub::PrevSide => {
                        out.near_geom_prev_side = out.near_geom_prev_side.saturating_add(1);
                    }
                    GeomFailSub::CloseBuf => {
                        out.near_geom_close_buf = out.near_geom_close_buf.saturating_add(1);
                    }
                    GeomFailSub::Far => {
                        out.near_geom_far = out.near_geom_far.saturating_add(1);
                    }
                }
                let gap_bps = if dir_long {
                    if prev_close < level.price && curr_close <= level.price * 1.001 {
                        (level.price * 1.001 - curr_close) / level.price * 10_000.0
                    } else {
                        f64::INFINITY
                    }
                } else if prev_close > level.price && curr_close >= level.price * 0.999 {
                    (curr_close - level.price * 0.999) / level.price * 10_000.0
                } else {
                    f64::INFINITY
                };
                if gap_bps.is_finite() && gap_bps >= 0.0 {
                    if out
                        .best_geom_near
                        .as_ref()
                        .map(|b| gap_bps < b.0)
                        .unwrap_or(true)
                    {
                        out.best_geom_near = Some((gap_bps, level_ix, dir_long));
                    }
                }
            }
        }
    }
    out
}

/// Счётчики диагностики пробоя (закрытие 1m + проверки уровень×направление); main снимает раз в 5m → `[MOMENTUM_V2_DIAG_STATS]`.
#[derive(Clone, Copy, Default, Debug)]
pub struct MomentumV2BreakoutDiagSnap {
    /// Сколько раз отработала ветка диагностики на закрытии 1m (по символам).
    pub levels_closed_1m: u64,
    /// Сумма `(уровень × 2 направления)` по всем таким свечам.
    pub levels_checked_total: u64,
    /// `geom_ok && !volume_ok` (счёт по проверкам, не по строкам лога).
    pub near_volume_fail: u64,
    pub near_geom_prev_side: u64,
    pub near_geom_close_buf: u64,
    pub near_geom_far: u64,
    /// Реальные пробои (pending), совпадает с `BREAKOUT` в `[MOMENTUM_V2_STATS]`.
    pub breakout_success: u64,
    /// По свечам с `avg20>0`: для среднего/мин/макс `vol/avg20` на закрытии 1m.
    pub vol_ratio_samples: u64,
    pub vol_ratio_sum: f64,
    pub vol_ratio_min: f64,
    pub vol_ratio_max: f64,
    /// Свеча дала хотя бы одну проверку из «near» (volume_fail или любая geom-корзина).
    pub candles_with_near: u64,
    /// Свечи с известным `vol_ratio`: `>= min_volume_ratio` порога стратегии.
    pub candles_vol_pass: u64,
    pub candles_vol_fail: u64,
    /// Сумма `vol_pass_checks` / `vol_fail_checks` по всем проверкам за окно.
    pub gate_vol_pass_checks: u64,
    pub gate_vol_fail_checks: u64,
    /// Задержка пробой → первый InZone (только при `momentum_v2_breakout_diag_log`).
    pub pb_in_zone_lat_n: u64,
    pub pb_in_zone_lat_sum_ms: u64,
    pub pb_in_zone_fast: u64,
    pub pb_in_zone_slow: u64,
    /// Задержка пробой → Ready (bounce ok).
    pub pb_ready_lat_n: u64,
    pub pb_ready_lat_sum_ms: u64,
    pub pb_ready_fast: u64,
    pub pb_ready_slow: u64,
}

impl MomentumV2BreakoutDiagSnap {
    #[inline]
    pub fn near_geom_total(&self) -> u64 {
        self.near_geom_prev_side
            .saturating_add(self.near_geom_close_buf)
            .saturating_add(self.near_geom_far)
    }

    #[inline]
    pub fn near_total_checks(&self) -> u64 {
        self.near_volume_fail.saturating_add(self.near_geom_total())
    }
}

#[derive(Default)]
pub struct MomentumV2BreakoutDiagAgg {
    inner: Mutex<MomentumV2BreakoutDiagSnap>,
}

impl MomentumV2BreakoutDiagAgg {
    /// Одна закрытая 1m свеча: счётчики скана + опционально `vol/avg` и pass/fail порога по свече.
    pub fn apply_1m_scan(
        &self,
        scan: &BreakoutDiag1mScanResult,
        candle_vol_ratio: Option<f64>,
        min_volume_ratio: f64,
    ) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.levels_closed_1m = g.levels_closed_1m.saturating_add(1);
        g.levels_checked_total = g.levels_checked_total.saturating_add(scan.levels_checked);
        g.near_volume_fail = g.near_volume_fail.saturating_add(scan.near_volume_fail);
        g.near_geom_prev_side = g
            .near_geom_prev_side
            .saturating_add(scan.near_geom_prev_side);
        g.near_geom_close_buf = g
            .near_geom_close_buf
            .saturating_add(scan.near_geom_close_buf);
        g.near_geom_far = g.near_geom_far.saturating_add(scan.near_geom_far);
        g.gate_vol_pass_checks = g.gate_vol_pass_checks.saturating_add(scan.vol_pass_checks);
        g.gate_vol_fail_checks = g.gate_vol_fail_checks.saturating_add(scan.vol_fail_checks);
        if scan.near_any_checks() > 0 {
            g.candles_with_near = g.candles_with_near.saturating_add(1);
        }
        if let Some(vr) = candle_vol_ratio {
            if vr.is_finite() && vr >= 0.0 {
                g.vol_ratio_samples = g.vol_ratio_samples.saturating_add(1);
                g.vol_ratio_sum += vr;
                if g.vol_ratio_samples == 1 {
                    g.vol_ratio_min = vr;
                    g.vol_ratio_max = vr;
                } else {
                    g.vol_ratio_min = g.vol_ratio_min.min(vr);
                    g.vol_ratio_max = g.vol_ratio_max.max(vr);
                }
                if vr >= min_volume_ratio {
                    g.candles_vol_pass = g.candles_vol_pass.saturating_add(1);
                } else {
                    g.candles_vol_fail = g.candles_vol_fail.saturating_add(1);
                }
            }
        }
    }

    pub fn record_pullback_in_zone_latency(&self, age_ms: u64) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.pb_in_zone_lat_n = g.pb_in_zone_lat_n.saturating_add(1);
        g.pb_in_zone_lat_sum_ms = g.pb_in_zone_lat_sum_ms.saturating_add(age_ms);
        if age_ms <= BREAKOUT_DIAG_PULLBACK_FAST_MS {
            g.pb_in_zone_fast = g.pb_in_zone_fast.saturating_add(1);
        } else {
            g.pb_in_zone_slow = g.pb_in_zone_slow.saturating_add(1);
        }
    }

    pub fn record_pullback_ready_latency(&self, age_ms: u64) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.pb_ready_lat_n = g.pb_ready_lat_n.saturating_add(1);
        g.pb_ready_lat_sum_ms = g.pb_ready_lat_sum_ms.saturating_add(age_ms);
        if age_ms <= BREAKOUT_DIAG_PULLBACK_FAST_MS {
            g.pb_ready_fast = g.pb_ready_fast.saturating_add(1);
        } else {
            g.pb_ready_slow = g.pb_ready_slow.saturating_add(1);
        }
    }

    #[inline]
    pub fn record_breakout_success(&self) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.breakout_success = g.breakout_success.saturating_add(1);
    }

    pub fn take_snapshot(&self) -> MomentumV2BreakoutDiagSnap {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let snap = *g;
        *g = MomentumV2BreakoutDiagSnap::default();
        snap
    }

    pub fn format_5m_line(
        snap: &MomentumV2BreakoutDiagSnap,
        pullback_agg: Option<&HashMap<String, u64>>,
    ) -> String {
        const WIN_MIN: f64 = 5.0;
        let near_total = snap.near_total_checks();
        let chk = snap.levels_checked_total;
        let near_rate = if chk > 0 {
            near_total as f64 / chk as f64
        } else {
            0.0
        };
        let levels_per_min = snap.levels_closed_1m as f64 / WIN_MIN;
        let near_per_min = near_total as f64 / WIN_MIN;
        let brk_rate_near = if near_total > 0 {
            snap.breakout_success as f64 / near_total as f64
        } else {
            0.0
        };
        let brk_rate_checked = if chk > 0 {
            snap.breakout_success as f64 / chk as f64
        } else {
            0.0
        };
        let (vr_avg, vr_lo, vr_hi) = if snap.vol_ratio_samples > 0 {
            (
                snap.vol_ratio_sum / snap.vol_ratio_samples as f64,
                snap.vol_ratio_min,
                snap.vol_ratio_max,
            )
        } else {
            (0.0, 0.0, 0.0)
        };
        let vol_pass_rate_candles = if snap.vol_ratio_samples > 0 {
            snap.candles_vol_pass as f64 / snap.vol_ratio_samples as f64
        } else {
            0.0
        };
        let gate_vr = chk > 0;
        let vol_pass_rate_gate = if gate_vr {
            snap.gate_vol_pass_checks as f64 / chk as f64
        } else {
            0.0
        };
        let candles_near_rate = if snap.levels_closed_1m > 0 {
            snap.candles_with_near as f64 / snap.levels_closed_1m as f64
        } else {
            0.0
        };
        let (pb_brk, pb_ready, pb_zone) = pullback_agg
            .map(|m| {
                (
                    m.get("breakout").copied().unwrap_or(0),
                    m.get("pullback_ready").copied().unwrap_or(0),
                    m.get("in_zone").copied().unwrap_or(0),
                )
            })
            .unwrap_or((0, 0, 0));
        let ready_vs_brk = if pb_brk > 0 {
            pb_ready as f64 / pb_brk as f64
        } else {
            0.0
        };
        let zone_vs_brk = if pb_brk > 0 {
            pb_zone as f64 / pb_brk as f64
        } else {
            0.0
        };
        let avg_in_zone_ms = if snap.pb_in_zone_lat_n > 0 {
            snap.pb_in_zone_lat_sum_ms as f64 / snap.pb_in_zone_lat_n as f64
        } else {
            0.0
        };
        let avg_ready_ms = if snap.pb_ready_lat_n > 0 {
            snap.pb_ready_lat_sum_ms as f64 / snap.pb_ready_lat_n as f64
        } else {
            0.0
        };
        format!(
            "[MOMENTUM_V2_DIAG_STATS] 5m: levels_closed_1m={} levels_checked_total={} \
candles_with_near={} candles_near_share={:.4} \
near_total={} near_rate={:.6} near_per_min={:.2} levels_per_min={:.2} \
volume_fail={} geom_prev_side={} geom_close_buf={} geom_far={} \
breakout_success={} funnel_breakout={} funnel_in_zone={} funnel_pullback_ready={} \
funnel_ready_per_breakout={:.4} funnel_in_zone_per_breakout={:.4} \
breakout_rate_vs_near={:.6} breakout_rate_vs_checked={:.6} \
vol_ratio_avg={:.4} vol_ratio_min={:.4} vol_ratio_max={:.4} vol_ratio_n={} \
candles_vol_pass={} candles_vol_fail={} vol_pass_rate_candles={:.4} \
gate_vol_pass={} gate_vol_fail={} vol_pass_rate_gate={:.4} \
pb_in_zone_avg_ms={:.0} pb_in_zone_n={} pb_in_zone_fast={} pb_in_zone_slow={} \
pb_ready_avg_ms={:.0} pb_ready_n={} pb_ready_fast={} pb_ready_slow={} \
pullback_fast_ms={} geom_far_frac={}",
            snap.levels_closed_1m,
            chk,
            snap.candles_with_near,
            candles_near_rate,
            near_total,
            near_rate,
            near_per_min,
            levels_per_min,
            snap.near_volume_fail,
            snap.near_geom_prev_side,
            snap.near_geom_close_buf,
            snap.near_geom_far,
            snap.breakout_success,
            pb_brk,
            pb_zone,
            pb_ready,
            ready_vs_brk,
            zone_vs_brk,
            brk_rate_near,
            brk_rate_checked,
            vr_avg,
            vr_lo,
            vr_hi,
            snap.vol_ratio_samples,
            snap.candles_vol_pass,
            snap.candles_vol_fail,
            vol_pass_rate_candles,
            snap.gate_vol_pass_checks,
            snap.gate_vol_fail_checks,
            vol_pass_rate_gate,
            avg_in_zone_ms,
            snap.pb_in_zone_lat_n,
            snap.pb_in_zone_fast,
            snap.pb_in_zone_slow,
            avg_ready_ms,
            snap.pb_ready_lat_n,
            snap.pb_ready_fast,
            snap.pb_ready_slow,
            BREAKOUT_DIAG_PULLBACK_FAST_MS,
            BREAKOUT_DIAG_GEOM_FAR_FRAC
        )
    }
}

/// Подвид `block_filter_d` в entry-tail: отдельные счётчики за 5m-окно (`[MOMENTUM_V2_ENTRY_TAIL_STATS]`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MomentumV2FilterDDiag {
    FlatRegime,
    Obi,
    Session,
    /// Adverse selection (в т.ч. VPIN / cancel / size ratio в `allows_entry`).
    AdverseSelection,
    Spread,
    Liquidation,
    Cooldown,
    LeadLag,
    Breadth,
    Ev,
    /// Прочее (напр. `momentum_filter` в ветке spread/liq/cd).
    Other,
}

impl MomentumV2FilterDDiag {
    /// Каноническое имя корзины для `[MOMENTUM_V2_FILTER_BREAKDOWN]` (ground-truth
    /// breakdown). Namings совпадают с task-списком: `session_block`, `obi_block`, ...
    pub fn bucket_label(self) -> &'static str {
        match self {
            MomentumV2FilterDDiag::Session => "session_block",
            MomentumV2FilterDDiag::AdverseSelection => "adverse_block",
            MomentumV2FilterDDiag::FlatRegime => "flat_regime_block",
            MomentumV2FilterDDiag::Obi => "obi_block",
            MomentumV2FilterDDiag::Spread => "spread_block",
            MomentumV2FilterDDiag::Liquidation => "liquidity_block",
            MomentumV2FilterDDiag::Cooldown => "cooldown_block",
            MomentumV2FilterDDiag::Ev => "ev_block",
            MomentumV2FilterDDiag::LeadLag => "lead_lag_block",
            MomentumV2FilterDDiag::Breadth => "breadth_block",
            MomentumV2FilterDDiag::Other => "other_filter_block",
        }
    }
}

/// Хвост воронки MOMENTUM_V2: `confirmed` → оценка входа → send → gateway → fill. Раз в 5m — `[MOMENTUM_V2_ENTRY_TAIL_STATS]`.
#[derive(Default)]
pub struct MomentumV2EntryTailAgg {
    ready_total: AtomicU64,
    entry_eval_pass: AtomicU64,
    block_outer_guard: AtomicU64,
    /// Entry funnel: timing gate fail — `stale_signal_age` (Fix 2 causal debug).
    timing_fail_stale: AtomicU64,
    /// Entry funnel: timing gate fail — `late_chase` (Fix 2 causal debug).
    timing_fail_chase: AtomicU64,
    /// Сумма всех блокировок filter-D за окно (= сумма полей `block_filter_d_*`).
    block_filter_d: AtomicU64,
    block_filter_d_flat: AtomicU64,
    block_filter_d_obi: AtomicU64,
    block_filter_d_session: AtomicU64,
    block_filter_d_adverse: AtomicU64,
    block_filter_d_spread: AtomicU64,
    block_filter_d_liq: AtomicU64,
    block_filter_d_cooldown: AtomicU64,
    block_filter_d_lead_lag: AtomicU64,
    block_filter_d_breadth: AtomicU64,
    block_filter_d_ev: AtomicU64,
    block_filter_d_other: AtomicU64,
    block_sizing: AtomicU64,
    block_depth: AtomicU64,
    block_distance: AtomicU64,
    send_attempt: AtomicU64,
    send_block_try_send: AtomicU64,
    gateway_accept: AtomicU64,
    ioc_fill: AtomicU64,
    /// IOC не исполнился (книга/лимит/отмена до филла) — см. `GatewayResult::Skipped` / часть `Cancelled`.
    ioc_no_fill_market: AtomicU64,
    /// Отказ до/у площадки: API, нет order_id, ошибки — см. `Error` и часть `Skipped`.
    ioc_no_fill_system: AtomicU64,
    /// Сумма (slippage_bps * 100) по филлам MOMENTUM_V2 IOC; среднее = sum / (100 * n).
    m2_fill_slippage_bps_x100_sum: AtomicU64,
    m2_fill_latency_ms_sum: AtomicU64,
    m2_fill_telemetry_n: AtomicU64,
}

#[derive(Clone, Copy, Default, Debug)]
pub struct MomentumV2EntryTailSnap {
    pub ready_total: u64,
    pub entry_eval_pass: u64,
    pub block_outer_guard: u64,
    pub timing_fail_stale: u64,
    pub timing_fail_chase: u64,
    pub block_filter_d: u64,
    pub block_filter_d_flat: u64,
    pub block_filter_d_obi: u64,
    pub block_filter_d_session: u64,
    pub block_filter_d_adverse: u64,
    pub block_filter_d_spread: u64,
    pub block_filter_d_liq: u64,
    pub block_filter_d_cooldown: u64,
    pub block_filter_d_lead_lag: u64,
    pub block_filter_d_breadth: u64,
    pub block_filter_d_ev: u64,
    pub block_filter_d_other: u64,
    pub block_sizing: u64,
    pub block_depth: u64,
    pub block_distance: u64,
    pub send_attempt: u64,
    pub send_block_try_send: u64,
    pub gateway_accept: u64,
    pub ioc_fill: u64,
    pub ioc_no_fill_market: u64,
    pub ioc_no_fill_system: u64,
    pub m2_fill_slippage_bps_x100_sum: u64,
    pub m2_fill_latency_ms_sum: u64,
    pub m2_fill_telemetry_n: u64,
}

impl MomentumV2EntryTailAgg {
    #[inline]
    fn add1(a: &AtomicU64) {
        a.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_ready_total(&self) {
        Self::add1(&self.ready_total);
    }
    pub fn record_block_outer_guard(&self) {
        Self::add1(&self.block_outer_guard);
    }

    /// Entry funnel: timing gate fail `stale_signal_age` (используется в Fix 2 gate).
    pub fn record_timing_fail_stale(&self) {
        Self::add1(&self.timing_fail_stale);
    }

    /// Entry funnel: timing gate fail `late_chase` (используется в Fix 2 gate).
    pub fn record_timing_fail_chase(&self) {
        Self::add1(&self.timing_fail_chase);
    }

    /// Блок filter-D после `ready`: инкремент общего `block_filter_d` и выбранной корзины.
    pub fn record_block_filter_d_bucket(&self, bucket: MomentumV2FilterDDiag) {
        Self::add1(&self.block_filter_d);
        match bucket {
            MomentumV2FilterDDiag::FlatRegime => Self::add1(&self.block_filter_d_flat),
            MomentumV2FilterDDiag::Obi => Self::add1(&self.block_filter_d_obi),
            MomentumV2FilterDDiag::Session => Self::add1(&self.block_filter_d_session),
            MomentumV2FilterDDiag::AdverseSelection => Self::add1(&self.block_filter_d_adverse),
            MomentumV2FilterDDiag::Spread => Self::add1(&self.block_filter_d_spread),
            MomentumV2FilterDDiag::Liquidation => Self::add1(&self.block_filter_d_liq),
            MomentumV2FilterDDiag::Cooldown => Self::add1(&self.block_filter_d_cooldown),
            MomentumV2FilterDDiag::LeadLag => Self::add1(&self.block_filter_d_lead_lag),
            MomentumV2FilterDDiag::Breadth => Self::add1(&self.block_filter_d_breadth),
            MomentumV2FilterDDiag::Ev => Self::add1(&self.block_filter_d_ev),
            MomentumV2FilterDDiag::Other => Self::add1(&self.block_filter_d_other),
        }
    }
    pub fn record_block_sizing(&self) {
        Self::add1(&self.block_sizing);
    }
    pub fn record_block_depth(&self) {
        Self::add1(&self.block_depth);
    }
    pub fn record_block_distance(&self) {
        Self::add1(&self.block_distance);
    }
    pub fn record_entry_eval_pass(&self) {
        Self::add1(&self.entry_eval_pass);
    }
    pub fn record_send_attempt(&self) {
        Self::add1(&self.send_attempt);
    }
    pub fn record_send_block_try_send(&self) {
        Self::add1(&self.send_block_try_send);
    }
    pub fn record_gateway_accept(&self) {
        Self::add1(&self.gateway_accept);
    }
    pub fn record_ioc_fill(&self) {
        Self::add1(&self.ioc_fill);
    }
    pub fn record_ioc_no_fill_market(&self) {
        Self::add1(&self.ioc_no_fill_market);
    }
    pub fn record_ioc_no_fill_system(&self) {
        Self::add1(&self.ioc_no_fill_system);
    }

    /// Slippage vs лимит IOC (bps); latency от `sent_at_ms` до филла.
    pub fn record_m2_fill_telemetry(&self, slippage_bps: f64, latency_ms: u64) {
        let x100 = (slippage_bps * 100.0).clamp(0.0, u64::MAX as f64) as u64;
        self.m2_fill_slippage_bps_x100_sum
            .fetch_add(x100, Ordering::Relaxed);
        self.m2_fill_latency_ms_sum
            .fetch_add(latency_ms, Ordering::Relaxed);
        Self::add1(&self.m2_fill_telemetry_n);
    }

    pub fn take_snapshot(&self) -> MomentumV2EntryTailSnap {
        MomentumV2EntryTailSnap {
            ready_total: self.ready_total.swap(0, Ordering::Relaxed),
            entry_eval_pass: self.entry_eval_pass.swap(0, Ordering::Relaxed),
            block_outer_guard: self.block_outer_guard.swap(0, Ordering::Relaxed),
            timing_fail_stale: self.timing_fail_stale.swap(0, Ordering::Relaxed),
            timing_fail_chase: self.timing_fail_chase.swap(0, Ordering::Relaxed),
            block_filter_d: self.block_filter_d.swap(0, Ordering::Relaxed),
            block_filter_d_flat: self.block_filter_d_flat.swap(0, Ordering::Relaxed),
            block_filter_d_obi: self.block_filter_d_obi.swap(0, Ordering::Relaxed),
            block_filter_d_session: self.block_filter_d_session.swap(0, Ordering::Relaxed),
            block_filter_d_adverse: self.block_filter_d_adverse.swap(0, Ordering::Relaxed),
            block_filter_d_spread: self.block_filter_d_spread.swap(0, Ordering::Relaxed),
            block_filter_d_liq: self.block_filter_d_liq.swap(0, Ordering::Relaxed),
            block_filter_d_cooldown: self.block_filter_d_cooldown.swap(0, Ordering::Relaxed),
            block_filter_d_lead_lag: self.block_filter_d_lead_lag.swap(0, Ordering::Relaxed),
            block_filter_d_breadth: self.block_filter_d_breadth.swap(0, Ordering::Relaxed),
            block_filter_d_ev: self.block_filter_d_ev.swap(0, Ordering::Relaxed),
            block_filter_d_other: self.block_filter_d_other.swap(0, Ordering::Relaxed),
            block_sizing: self.block_sizing.swap(0, Ordering::Relaxed),
            block_depth: self.block_depth.swap(0, Ordering::Relaxed),
            block_distance: self.block_distance.swap(0, Ordering::Relaxed),
            send_attempt: self.send_attempt.swap(0, Ordering::Relaxed),
            send_block_try_send: self.send_block_try_send.swap(0, Ordering::Relaxed),
            gateway_accept: self.gateway_accept.swap(0, Ordering::Relaxed),
            ioc_fill: self.ioc_fill.swap(0, Ordering::Relaxed),
            ioc_no_fill_market: self.ioc_no_fill_market.swap(0, Ordering::Relaxed),
            ioc_no_fill_system: self.ioc_no_fill_system.swap(0, Ordering::Relaxed),
            m2_fill_slippage_bps_x100_sum: self
                .m2_fill_slippage_bps_x100_sum
                .swap(0, Ordering::Relaxed),
            m2_fill_latency_ms_sum: self.m2_fill_latency_ms_sum.swap(0, Ordering::Relaxed),
            m2_fill_telemetry_n: self.m2_fill_telemetry_n.swap(0, Ordering::Relaxed),
        }
    }

    pub fn format_5m_line(s: &MomentumV2EntryTailSnap) -> String {
        let entry_pass_per_ready = if s.ready_total > 0 {
            s.entry_eval_pass as f64 / s.ready_total as f64
        } else {
            0.0
        };
        let send_per_ready = if s.ready_total > 0 {
            s.send_attempt as f64 / s.ready_total as f64
        } else {
            0.0
        };
        let fill_per_send = if s.send_attempt > 0 {
            s.ioc_fill as f64 / s.send_attempt as f64
        } else {
            0.0
        };
        let fill_per_ready = if s.ready_total > 0 {
            s.ioc_fill as f64 / s.ready_total as f64
        } else {
            0.0
        };
        let n = s.m2_fill_telemetry_n;
        let avg_slippage_bps = if n > 0 {
            s.m2_fill_slippage_bps_x100_sum as f64 / (100.0 * n as f64)
        } else {
            0.0
        };
        let avg_entry_to_fill_ms = if n > 0 {
            s.m2_fill_latency_ms_sum as f64 / n as f64
        } else {
            0.0
        };
        format!(
            "[MOMENTUM_V2_ENTRY_TAIL_STATS] 5m: ready_total={} entry_eval_pass={} \
block_outer_guard={} block_filter_d={} \
d_flat={} d_obi={} d_sess={} d_adv={} d_spr={} d_liq={} d_cd={} d_ll={} d_br={} d_ev={} d_oth={} \
block_sizing={} block_depth={} block_distance={} \
send_attempt={} send_block_try_send={} gateway_accept={} ioc_fill={} \
ioc_no_fill_market={} ioc_no_fill_system={} \
avg_slippage_bps={:.4} avg_entry_to_fill_ms={:.1} \
entry_pass_per_ready={:.6} send_per_ready={:.6} fill_per_send={:.6} fill_per_ready={:.6}",
            s.ready_total,
            s.entry_eval_pass,
            s.block_outer_guard,
            s.block_filter_d,
            s.block_filter_d_flat,
            s.block_filter_d_obi,
            s.block_filter_d_session,
            s.block_filter_d_adverse,
            s.block_filter_d_spread,
            s.block_filter_d_liq,
            s.block_filter_d_cooldown,
            s.block_filter_d_lead_lag,
            s.block_filter_d_breadth,
            s.block_filter_d_ev,
            s.block_filter_d_other,
            s.block_sizing,
            s.block_depth,
            s.block_distance,
            s.send_attempt,
            s.send_block_try_send,
            s.gateway_accept,
            s.ioc_fill,
            s.ioc_no_fill_market,
            s.ioc_no_fill_system,
            avg_slippage_bps,
            avg_entry_to_fill_ms,
            entry_pass_per_ready,
            send_per_ready,
            fill_per_send,
            fill_per_ready
        )
    }

    /// Ground-truth entry funnel для MOMENTUM_V2: `READY → TIMING_FAIL → FILTER_FAIL →
    /// POST_EVAL_FAIL → SEND_ATTEMPT → GATEWAY_ACCEPT → IOC_NO_FILL / FILL`.
    ///
    /// Все raw-счётчики за 5m-окно + производные отношения. Деления на 0 защищены
    /// `safe_ratio`. Тег: `[MOMENTUM_V2_ENTRY_FUNNEL]`.
    pub fn format_5m_entry_funnel_line(s: &MomentumV2EntryTailSnap) -> String {
        let timing_fail_total = s.timing_fail_stale.saturating_add(s.timing_fail_chase);
        let filter_fail = s.block_filter_d;
        let post_eval_fail_total = s
            .block_sizing
            .saturating_add(s.block_depth)
            .saturating_add(s.block_distance);
        let ioc_no_fill = s.ioc_no_fill_market.saturating_add(s.ioc_no_fill_system);
        let fill_success = s.ioc_fill;

        let send_rate = safe_ratio(s.send_attempt, s.ready_total);
        let fill_rate = safe_ratio(fill_success, s.send_attempt);
        let accept_rate = safe_ratio(s.gateway_accept, s.send_attempt);
        let timing_fail_rate = safe_ratio(timing_fail_total, s.ready_total);
        let filter_fail_rate = safe_ratio(filter_fail, s.ready_total);
        let post_eval_fail_rate = safe_ratio(post_eval_fail_total, s.ready_total);

        format!(
            "[MOMENTUM_V2_ENTRY_FUNNEL] 5m: \
ready_total={} \
timing_fail_stale={} timing_fail_chase={} \
filter_fail={} \
post_eval_fail_sizing={} post_eval_fail_depth={} post_eval_fail_distance={} \
send_attempt={} gateway_accept={} \
ioc_no_fill={} fill_success={} \
| send_rate={:.6} fill_rate={:.6} accept_rate={:.6} \
timing_fail_rate={:.6} filter_fail_rate={:.6} post_eval_fail_rate={:.6}",
            s.ready_total,
            s.timing_fail_stale,
            s.timing_fail_chase,
            filter_fail,
            s.block_sizing,
            s.block_depth,
            s.block_distance,
            s.send_attempt,
            s.gateway_accept,
            ioc_no_fill,
            fill_success,
            send_rate,
            fill_rate,
            accept_rate,
            timing_fail_rate,
            filter_fail_rate,
            post_eval_fail_rate
        )
    }

    /// Ground-truth пер-бакетный breakdown pre-eval / post-eval отказов. Raw counters
    /// уже поддерживаются существующими recorders (`record_block_filter_d_bucket`,
    /// `record_block_sizing` / `record_block_depth` / `record_block_distance`). Это
    /// дополнительный, чисто телеметрический выход на том же 5-минутном snapshot —
    /// отдельный лог `[MOMENTUM_V2_FILTER_BREAKDOWN]`.
    ///
    /// Naming:
    /// - `*_rate_ready` = `bucket / ready_total`
    /// - `*_share_filter_fail` = `pre_eval_bucket / filter_fail_total`
    /// - `*_share_post_eval_fail` = `post_eval_bucket / post_eval_fail_total`
    ///
    /// Все деления защищены `safe_ratio` (zero-denominator → 0.0).
    pub fn format_5m_filter_breakdown_line(s: &MomentumV2EntryTailSnap) -> String {
        let ready_total = s.ready_total;
        let filter_fail_total = s.block_filter_d;
        let post_eval_fail_total = s
            .block_sizing
            .saturating_add(s.block_depth)
            .saturating_add(s.block_distance);

        // --- Pre-eval rates / shares ---
        let session_rate_ready = safe_ratio(s.block_filter_d_session, ready_total);
        let adverse_rate_ready = safe_ratio(s.block_filter_d_adverse, ready_total);
        let flat_regime_rate_ready = safe_ratio(s.block_filter_d_flat, ready_total);
        let obi_rate_ready = safe_ratio(s.block_filter_d_obi, ready_total);
        let spread_rate_ready = safe_ratio(s.block_filter_d_spread, ready_total);
        let liquidity_rate_ready = safe_ratio(s.block_filter_d_liq, ready_total);
        let cooldown_rate_ready = safe_ratio(s.block_filter_d_cooldown, ready_total);
        let ev_rate_ready = safe_ratio(s.block_filter_d_ev, ready_total);
        let lead_lag_rate_ready = safe_ratio(s.block_filter_d_lead_lag, ready_total);
        let breadth_rate_ready = safe_ratio(s.block_filter_d_breadth, ready_total);
        let other_filter_rate_ready = safe_ratio(s.block_filter_d_other, ready_total);

        let session_share_filter_fail = safe_ratio(s.block_filter_d_session, filter_fail_total);
        let adverse_share_filter_fail = safe_ratio(s.block_filter_d_adverse, filter_fail_total);
        let flat_regime_share_filter_fail = safe_ratio(s.block_filter_d_flat, filter_fail_total);
        let obi_share_filter_fail = safe_ratio(s.block_filter_d_obi, filter_fail_total);
        let spread_share_filter_fail = safe_ratio(s.block_filter_d_spread, filter_fail_total);
        let liquidity_share_filter_fail = safe_ratio(s.block_filter_d_liq, filter_fail_total);
        let cooldown_share_filter_fail = safe_ratio(s.block_filter_d_cooldown, filter_fail_total);
        let ev_share_filter_fail = safe_ratio(s.block_filter_d_ev, filter_fail_total);
        let lead_lag_share_filter_fail = safe_ratio(s.block_filter_d_lead_lag, filter_fail_total);
        let breadth_share_filter_fail = safe_ratio(s.block_filter_d_breadth, filter_fail_total);
        let other_filter_share_filter_fail = safe_ratio(s.block_filter_d_other, filter_fail_total);

        // --- Post-eval rates / shares ---
        let sizing_rate_ready = safe_ratio(s.block_sizing, ready_total);
        let depth_rate_ready = safe_ratio(s.block_depth, ready_total);
        let distance_rate_ready = safe_ratio(s.block_distance, ready_total);

        let sizing_share_post_eval_fail = safe_ratio(s.block_sizing, post_eval_fail_total);
        let depth_share_post_eval_fail = safe_ratio(s.block_depth, post_eval_fail_total);
        let distance_share_post_eval_fail = safe_ratio(s.block_distance, post_eval_fail_total);

        format!(
            "[MOMENTUM_V2_FILTER_BREAKDOWN] 5m: \
ready_total={} filter_fail_total={} post_eval_fail_total={} \
session_block={} adverse_block={} flat_regime_block={} obi_block={} spread_block={} \
liquidity_block={} cooldown_block={} ev_block={} lead_lag_block={} breadth_block={} \
other_filter_block={} \
sizing_fail={} depth_fail={} distance_fail={} \
| session_rate_ready={:.6} adverse_rate_ready={:.6} flat_regime_rate_ready={:.6} \
obi_rate_ready={:.6} spread_rate_ready={:.6} liquidity_rate_ready={:.6} \
cooldown_rate_ready={:.6} ev_rate_ready={:.6} lead_lag_rate_ready={:.6} \
breadth_rate_ready={:.6} other_filter_rate_ready={:.6} \
sizing_rate_ready={:.6} depth_rate_ready={:.6} distance_rate_ready={:.6} \
| session_share_filter_fail={:.6} adverse_share_filter_fail={:.6} \
flat_regime_share_filter_fail={:.6} obi_share_filter_fail={:.6} \
spread_share_filter_fail={:.6} liquidity_share_filter_fail={:.6} \
cooldown_share_filter_fail={:.6} ev_share_filter_fail={:.6} \
lead_lag_share_filter_fail={:.6} breadth_share_filter_fail={:.6} \
other_filter_share_filter_fail={:.6} \
| sizing_share_post_eval_fail={:.6} depth_share_post_eval_fail={:.6} \
distance_share_post_eval_fail={:.6}",
            ready_total,
            filter_fail_total,
            post_eval_fail_total,
            s.block_filter_d_session,
            s.block_filter_d_adverse,
            s.block_filter_d_flat,
            s.block_filter_d_obi,
            s.block_filter_d_spread,
            s.block_filter_d_liq,
            s.block_filter_d_cooldown,
            s.block_filter_d_ev,
            s.block_filter_d_lead_lag,
            s.block_filter_d_breadth,
            s.block_filter_d_other,
            s.block_sizing,
            s.block_depth,
            s.block_distance,
            session_rate_ready,
            adverse_rate_ready,
            flat_regime_rate_ready,
            obi_rate_ready,
            spread_rate_ready,
            liquidity_rate_ready,
            cooldown_rate_ready,
            ev_rate_ready,
            lead_lag_rate_ready,
            breadth_rate_ready,
            other_filter_rate_ready,
            sizing_rate_ready,
            depth_rate_ready,
            distance_rate_ready,
            session_share_filter_fail,
            adverse_share_filter_fail,
            flat_regime_share_filter_fail,
            obi_share_filter_fail,
            spread_share_filter_fail,
            liquidity_share_filter_fail,
            cooldown_share_filter_fail,
            ev_share_filter_fail,
            lead_lag_share_filter_fail,
            breadth_share_filter_fail,
            other_filter_share_filter_fail,
            sizing_share_post_eval_fail,
            depth_share_post_eval_fail,
            distance_share_post_eval_fail,
        )
    }
}

/// Чистая функция: `num / den` с защитой от деления на 0 (возвращает 0.0 при `den == 0`).
/// Используется в entry-funnel ratios; вынесена отдельно для unit-тестов.
#[inline]
pub fn safe_ratio(num: u64, den: u64) -> f64 {
    if den == 0 {
        0.0
    } else {
        num as f64 / den as f64
    }
}

/// Классификация `Skipped` для entry-tail: системные сбои размещения vs «рынок не дал филл».
pub fn entry_tail_skip_reason_is_system(reason: &str) -> bool {
    let r = reason.trim();
    if r == "ioc_no_fill" || r.contains("maker timeout") {
        return false;
    }
    if r == "ioc_no_order_id" {
        return true;
    }
    r.contains("reject")
        || r.contains("Reject")
        || r.contains("rate")
        || r.contains("Rate")
        || r.contains("internal")
        || r.contains("Internal")
        || r.contains("network")
        || r.contains("Network")
        || (r.contains("timeout") && !r.contains("maker timeout"))
}

// --- MOMENTUM_V2 post-fill diag (fill → early window → exit), отдельно от entry-tail / breakout ---

/// Окно ранней оценки качества входа после fill (мс).
pub const M2_POST_FILL_EARLY_WINDOW_MS: u64 = 15_000;
/// Порог для `early_adverse_hit` / `early_favorable_hit` (bps).
pub const M2_POST_FILL_EARLY_BPS_THR: f64 = 5.0;
/// Порог «flat» по PnL (USDT) для win/loss/flat.
pub const M2_POST_FILL_PNL_FLAT_EPS: f64 = 1e-6;

#[derive(Debug, Clone)]
pub struct MomentumV2PostFillRuntime {
    pub early_deadline_ms: u64,
    pub early_mae_bps: f64,
    pub early_mfe_bps: f64,
    pub early_adverse_sent: bool,
    pub early_favorable_sent: bool,
    /// Ground-truth funnel (task ADD POST-FILL OUTCOME METRICS): `entry_ts_ms`,
    /// жёстко привязан к моменту входа; используется для проверок age-окон 10s/30s/60s.
    pub funnel_entry_ts_ms: u64,
    /// Deadline для funnel окон: `entry_ts_ms + 60_000` — после него `post_fill_update_funnel`
    /// становится no-op по MAE/MFE.
    pub funnel_deadline_60s_ms: u64,
    // MAE / MFE окна (one-shot flags; один раз на сделку на связку `(window, threshold)`).
    pub mae_10s_ge_0_20_done: bool,
    pub mae_10s_ge_0_40_done: bool,
    pub mae_30s_ge_0_20_done: bool,
    pub mae_30s_ge_0_40_done: bool,
    pub mae_60s_ge_0_20_done: bool,
    pub mae_60s_ge_0_40_done: bool,
    pub mfe_10s_ge_0_20_done: bool,
    pub mfe_10s_ge_0_40_done: bool,
    pub mfe_30s_ge_0_20_done: bool,
    pub mfe_30s_ge_0_40_done: bool,
    pub mfe_60s_ge_0_20_done: bool,
    pub mfe_60s_ge_0_40_done: bool,
    // Still-open thresholds (один раз на сделку).
    pub still_open_30s_counted: bool,
    pub still_open_60s_counted: bool,
    pub still_open_120s_counted: bool,
}

impl MomentumV2PostFillRuntime {
    pub fn new(entry_ts_ms: u64) -> Self {
        Self {
            early_deadline_ms: entry_ts_ms.saturating_add(M2_POST_FILL_EARLY_WINDOW_MS),
            early_mae_bps: 0.0,
            early_mfe_bps: 0.0,
            early_adverse_sent: false,
            early_favorable_sent: false,
            funnel_entry_ts_ms: entry_ts_ms,
            funnel_deadline_60s_ms: entry_ts_ms.saturating_add(60_000),
            mae_10s_ge_0_20_done: false,
            mae_10s_ge_0_40_done: false,
            mae_30s_ge_0_20_done: false,
            mae_30s_ge_0_40_done: false,
            mae_60s_ge_0_20_done: false,
            mae_60s_ge_0_40_done: false,
            mfe_10s_ge_0_20_done: false,
            mfe_10s_ge_0_40_done: false,
            mfe_30s_ge_0_20_done: false,
            mfe_30s_ge_0_40_done: false,
            mfe_60s_ge_0_20_done: false,
            mfe_60s_ge_0_40_done: false,
            still_open_30s_counted: false,
            still_open_60s_counted: false,
            still_open_120s_counted: false,
        }
    }
}

/// Обновить MAE/MFE в раннем окне и один раз послать hit в агрегатор.
pub fn post_fill_update_early(
    rt: &mut MomentumV2PostFillRuntime,
    now_ms: u64,
    mid: f64,
    entry_price: f64,
    dir_long: bool,
    agg: &MomentumV2PostFillAgg,
) {
    if now_ms > rt.early_deadline_ms || mid <= 0.0 || !mid.is_finite() || entry_price <= 0.0 {
        return;
    }
    let ep = entry_price;
    let favorable_bps = if dir_long {
        (mid - ep) / ep * 10000.0
    } else {
        (ep - mid) / ep * 10000.0
    }
    .max(0.0);
    let adverse_bps = if dir_long {
        (ep - mid) / ep * 10000.0
    } else {
        (mid - ep) / ep * 10000.0
    }
    .max(0.0);
    if favorable_bps > rt.early_mfe_bps {
        rt.early_mfe_bps = favorable_bps;
    }
    if adverse_bps > rt.early_mae_bps {
        rt.early_mae_bps = adverse_bps;
    }
    if !rt.early_adverse_sent && adverse_bps >= M2_POST_FILL_EARLY_BPS_THR {
        rt.early_adverse_sent = true;
        agg.record_early_adverse_hit();
    }
    if !rt.early_favorable_sent && favorable_bps >= M2_POST_FILL_EARLY_BPS_THR {
        rt.early_favorable_sent = true;
        agg.record_early_favorable_hit();
    }
}

/// Ground-truth post-fill funnel: окна 10s / 30s / 60s и still-open 30s / 60s / 120s.
/// Вызывать на каждом тике управления позицией — идемпотентна, инкременты в `agg` ровно раз
/// на сделку на каждую пару `(window, threshold)`. Для open-duration — раз на сделку на `threshold`.
///
/// Пороги MAE/MFE: 0.20% (= 20 bps) и 0.40% (= 40 bps) как доли от `entry_price`.
pub fn post_fill_update_funnel(
    rt: &mut MomentumV2PostFillRuntime,
    now_ms: u64,
    mid: f64,
    entry_price: f64,
    dir_long: bool,
    agg: &MomentumV2PostFillAgg,
) {
    let age_ms = now_ms.saturating_sub(rt.funnel_entry_ts_ms);

    if !rt.still_open_30s_counted && age_ms >= 30_000 {
        rt.still_open_30s_counted = true;
        agg.record_still_open_over_30s();
    }
    if !rt.still_open_60s_counted && age_ms >= 60_000 {
        rt.still_open_60s_counted = true;
        agg.record_still_open_over_60s();
    }
    if !rt.still_open_120s_counted && age_ms >= 120_000 {
        rt.still_open_120s_counted = true;
        agg.record_still_open_over_120s();
    }

    if now_ms > rt.funnel_deadline_60s_ms || mid <= 0.0 || !mid.is_finite() || entry_price <= 0.0 {
        return;
    }
    let ep = entry_price;
    let favorable_pct = if dir_long {
        (mid - ep) / ep * 100.0
    } else {
        (ep - mid) / ep * 100.0
    }
    .max(0.0);
    let adverse_pct = if dir_long {
        (ep - mid) / ep * 100.0
    } else {
        (mid - ep) / ep * 100.0
    }
    .max(0.0);

    let in_10s = age_ms <= 10_000;
    let in_30s = age_ms <= 30_000;
    let in_60s = age_ms <= 60_000;

    if in_10s {
        if !rt.mae_10s_ge_0_20_done && adverse_pct >= 0.20 {
            rt.mae_10s_ge_0_20_done = true;
            agg.record_mae_10s_ge_0_20();
        }
        if !rt.mae_10s_ge_0_40_done && adverse_pct >= 0.40 {
            rt.mae_10s_ge_0_40_done = true;
            agg.record_mae_10s_ge_0_40();
        }
        if !rt.mfe_10s_ge_0_20_done && favorable_pct >= 0.20 {
            rt.mfe_10s_ge_0_20_done = true;
            agg.record_mfe_10s_ge_0_20();
        }
        if !rt.mfe_10s_ge_0_40_done && favorable_pct >= 0.40 {
            rt.mfe_10s_ge_0_40_done = true;
            agg.record_mfe_10s_ge_0_40();
        }
    }
    if in_30s {
        if !rt.mae_30s_ge_0_20_done && adverse_pct >= 0.20 {
            rt.mae_30s_ge_0_20_done = true;
            agg.record_mae_30s_ge_0_20();
        }
        if !rt.mae_30s_ge_0_40_done && adverse_pct >= 0.40 {
            rt.mae_30s_ge_0_40_done = true;
            agg.record_mae_30s_ge_0_40();
        }
        if !rt.mfe_30s_ge_0_20_done && favorable_pct >= 0.20 {
            rt.mfe_30s_ge_0_20_done = true;
            agg.record_mfe_30s_ge_0_20();
        }
        if !rt.mfe_30s_ge_0_40_done && favorable_pct >= 0.40 {
            rt.mfe_30s_ge_0_40_done = true;
            agg.record_mfe_30s_ge_0_40();
        }
    }
    if in_60s {
        if !rt.mae_60s_ge_0_20_done && adverse_pct >= 0.20 {
            rt.mae_60s_ge_0_20_done = true;
            agg.record_mae_60s_ge_0_20();
        }
        if !rt.mae_60s_ge_0_40_done && adverse_pct >= 0.40 {
            rt.mae_60s_ge_0_40_done = true;
            agg.record_mae_60s_ge_0_40();
        }
        if !rt.mfe_60s_ge_0_20_done && favorable_pct >= 0.20 {
            rt.mfe_60s_ge_0_20_done = true;
            agg.record_mfe_60s_ge_0_20();
        }
        if !rt.mfe_60s_ge_0_40_done && favorable_pct >= 0.40 {
            rt.mfe_60s_ge_0_40_done = true;
            agg.record_mfe_60s_ge_0_40();
        }
    }
}

/// Ground-truth funnel классификация exit-reason (task ADD POST-FILL OUTCOME METRICS).
/// Маппинг строки причины в одну из 7 корзин. Чистая функция, unit-тестируется.
///
/// Приоритет: `TOXIC_FLOW` > operator/manual > `SL_BE` / breakeven > `STOP_LOSS` / `TIME_EXIT` > `TP*` > `Other`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MomentumV2PostFillFunnelExit {
    Tp,
    Toxic,
    StopLoss,
    SlBe,
    Time,
    Operator,
    Other,
}

pub fn classify_funnel_exit_from_audit(reason: &str) -> MomentumV2PostFillFunnelExit {
    let ul = reason.trim().to_ascii_uppercase();
    if ul.contains("TOXIC") {
        return MomentumV2PostFillFunnelExit::Toxic;
    }
    if ul.contains("MANUAL")
        || ul.contains("OPERATOR")
        || ul.contains("MISSION")
        || ul.contains("EMERGENCY")
        || ul.contains("CANCEL_ALL")
        || ul.contains("BRAKE_GLASS")
        || ul.contains("PANIC")
    {
        return MomentumV2PostFillFunnelExit::Operator;
    }
    if ul.contains("SL_BE") || ul.contains("BREAKEVEN") || ul.contains("BREAK_EVEN") {
        return MomentumV2PostFillFunnelExit::SlBe;
    }
    if ul.contains("BE_VIOLATION") {
        return MomentumV2PostFillFunnelExit::StopLoss;
    }
    if ul.contains("TIME_EXIT") || ul.contains("MOMENTUM_TIME_STOP") {
        return MomentumV2PostFillFunnelExit::Time;
    }
    if ul.contains("STOP_LOSS") || ul.contains("LIQUIDATION") || ul.contains("MAX_LOSS") {
        return MomentumV2PostFillFunnelExit::StopLoss;
    }
    if ul.contains("TP") {
        return MomentumV2PostFillFunnelExit::Tp;
    }
    MomentumV2PostFillFunnelExit::Other
}

/// Mid хуже подтверждённого BE SL: long — цена ниже BE; short — выше BE (`tol_abs` — абсолютный допуск).
#[inline]
pub fn mid_worse_than_confirmed_be_sl(
    direction_long: bool,
    mid: f64,
    be_sl: f64,
    tol_abs: f64,
) -> bool {
    if !(mid.is_finite() && be_sl.is_finite()) {
        return false;
    }
    let t = tol_abs.max(0.0);
    if direction_long {
        mid < be_sl - t
    } else {
        mid > be_sl + t
    }
}

/// Transient отказ `set_trading_stop` / BE UpdateSl — имеет смысл отложенный retry.
pub fn be_tpsl_reject_detail_transient(detail: &str) -> bool {
    let d = detail.to_ascii_lowercase();
    if d.contains("zero_position")
        || d.contains("position is zero")
        || d.contains("not modified")
        || d.contains("same sl")
    {
        return false;
    }
    d.contains("rate")
        || d.contains("frequency")
        || d.contains("too many")
        || d.contains("10006")
        || d.contains("timeout")
        || d.contains("tempor")
        || d.contains("try again")
        || d.contains("busy")
        || d.contains("503")
        || d.contains("502")
        || d.contains("500")
        || d.contains("internal")
        || d.contains("recv_window")
        || d.contains("not found")
        || (d.contains("order") && (d.contains("not exist") || d.contains("does not exist")))
}

/// Safe ratio (u64 / u64 → f64, 0.0 при den == 0). Используется в post-fill funnel log.
#[inline]
pub fn post_fill_safe_ratio(num: u64, den: u64) -> f64 {
    if den == 0 {
        0.0
    } else {
        num as f64 / den as f64
    }
}

// ---------- Param-source cohort metrics (task TAG EVERY MOMENTUM_V2 TRADE) ----------

/// 5-минутный агрегатор когортной статистики MOMENTUM_V2 в разрезе
/// `MomentumV2ParamSource` (static / adaptive_toxic_only / adaptive_tp_only /
/// adaptive_toxic_and_tp). Счётчики атомарны; snapshot/reset — один `swap` на поле.
/// Этот агрегатор НИЧЕГО не знает о логике стратегии — он просто склад тегов.
#[derive(Debug, Default)]
pub struct MomentumV2ParamSourceAgg {
    opened_static: AtomicU64,
    opened_toxic_only: AtomicU64,
    opened_tp_only: AtomicU64,
    opened_both: AtomicU64,

    closed_static: AtomicU64,
    closed_toxic_only: AtomicU64,
    closed_tp_only: AtomicU64,
    closed_both: AtomicU64,

    tp0_hit_static: AtomicU64,
    tp0_hit_toxic_only: AtomicU64,
    tp0_hit_tp_only: AtomicU64,
    tp0_hit_both: AtomicU64,

    toxic_exit_static: AtomicU64,
    toxic_exit_toxic_only: AtomicU64,
    toxic_exit_tp_only: AtomicU64,
    toxic_exit_both: AtomicU64,

    // --- Edge/PnL by cohort (task ADD PNL / EDGE BY COHORT).
    // Сумма `pnl_pct` за 5m (в %), хранится как микро-% в i64 (pnl_pct * 1e6),
    // по тому же паттерну, что и `realized_pnl_micro_sum` в `MomentumV2PostFillAgg`.
    // Непригодные значения (NaN/Inf) отбрасываются на уровне `record_pnl_by_cohort`,
    // чтобы один мусорный close не отравлял `avg_pnl`.
    sum_pnl_micro_static: AtomicI64,
    sum_pnl_micro_toxic_only: AtomicI64,
    sum_pnl_micro_tp_only: AtomicI64,
    sum_pnl_micro_both: AtomicI64,
    count_pnl_static: AtomicU64,
    count_pnl_toxic_only: AtomicU64,
    count_pnl_tp_only: AtomicU64,
    count_pnl_both: AtomicU64,

    // --- Forensics: open-time param snapshot (task PERSIST EXACT OPEN-TIME ADAPTIVE PARAMS).
    // Отдельные static/adaptive buckets для TOXIC threshold и TP ladder —
    // когорта `ParamSource` (toxic_only / tp_only / both / static) уже покрыта
    // выше; эти поля отвечают на другой вопрос: «какое значение TP0 реально
    // ставилось на static-решениях vs adaptive-решениях?». Хранится как
    // `i64` в микро-% (x * 1_000_000) по тому же паттерну, что и `sum_pnl_micro_*`.
    sum_open_toxic_threshold_micro_static: AtomicI64,
    sum_open_toxic_threshold_micro_adaptive: AtomicI64,
    count_open_toxic_threshold_static: AtomicU64,
    count_open_toxic_threshold_adaptive: AtomicU64,

    sum_open_tp0_micro_static: AtomicI64,
    sum_open_tp0_micro_adaptive: AtomicI64,
    sum_open_tp1_micro_static: AtomicI64,
    sum_open_tp1_micro_adaptive: AtomicI64,
    sum_open_tp2_micro_static: AtomicI64,
    sum_open_tp2_micro_adaptive: AtomicI64,
    count_open_tp_static: AtomicU64,
    count_open_tp_adaptive: AtomicU64,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct MomentumV2ParamSourceSnap {
    pub opened_static: u64,
    pub opened_toxic_only: u64,
    pub opened_tp_only: u64,
    pub opened_both: u64,

    pub closed_static: u64,
    pub closed_toxic_only: u64,
    pub closed_tp_only: u64,
    pub closed_both: u64,

    pub tp0_hit_static: u64,
    pub tp0_hit_toxic_only: u64,
    pub tp0_hit_tp_only: u64,
    pub tp0_hit_both: u64,

    pub toxic_exit_static: u64,
    pub toxic_exit_toxic_only: u64,
    pub toxic_exit_tp_only: u64,
    pub toxic_exit_both: u64,

    /// `sum_pnl_*` хранится в %×1e6 (как в `realized_pnl_micro_sum`), чтобы без
    /// потерь точности делать `take_snapshot` через `swap`. Рендер `avg_pnl_*`
    /// возвращает в `%` (i64 / 1e6 / count).
    pub sum_pnl_micro_static: i64,
    pub sum_pnl_micro_toxic_only: i64,
    pub sum_pnl_micro_tp_only: i64,
    pub sum_pnl_micro_both: i64,
    pub count_pnl_static: u64,
    pub count_pnl_toxic_only: u64,
    pub count_pnl_tp_only: u64,
    pub count_pnl_both: u64,

    // Forensics open-time snapshot (task PERSIST EXACT OPEN-TIME ADAPTIVE PARAMS).
    // Единицы: `%*1e6` (i64), как для `sum_pnl_micro_*`. `count_*` — число opens,
    // где взят соответствующий путь (`used_adaptive_* == false/true`).
    pub sum_open_toxic_threshold_micro_static: i64,
    pub sum_open_toxic_threshold_micro_adaptive: i64,
    pub count_open_toxic_threshold_static: u64,
    pub count_open_toxic_threshold_adaptive: u64,

    pub sum_open_tp0_micro_static: i64,
    pub sum_open_tp0_micro_adaptive: i64,
    pub sum_open_tp1_micro_static: i64,
    pub sum_open_tp1_micro_adaptive: i64,
    pub sum_open_tp2_micro_static: i64,
    pub sum_open_tp2_micro_adaptive: i64,
    pub count_open_tp_static: u64,
    pub count_open_tp_adaptive: u64,
}

impl MomentumV2ParamSourceSnap {
    #[inline]
    pub fn opened_total(&self) -> u64 {
        self.opened_static
            .saturating_add(self.opened_toxic_only)
            .saturating_add(self.opened_tp_only)
            .saturating_add(self.opened_both)
    }
    #[inline]
    pub fn closed_total(&self) -> u64 {
        self.closed_static
            .saturating_add(self.closed_toxic_only)
            .saturating_add(self.closed_tp_only)
            .saturating_add(self.closed_both)
    }
}

impl MomentumV2ParamSourceAgg {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    fn inc(a: &AtomicU64) {
        a.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_open(&self, src: crate::adaptive::MomentumV2ParamSource) {
        match src {
            crate::adaptive::MomentumV2ParamSource::Static => Self::inc(&self.opened_static),
            crate::adaptive::MomentumV2ParamSource::AdaptiveToxicOnly => {
                Self::inc(&self.opened_toxic_only)
            }
            crate::adaptive::MomentumV2ParamSource::AdaptiveTpOnly => {
                Self::inc(&self.opened_tp_only)
            }
            crate::adaptive::MomentumV2ParamSource::AdaptiveToxicAndTp => {
                Self::inc(&self.opened_both)
            }
        }
    }

    pub fn record_close(&self, src: crate::adaptive::MomentumV2ParamSource) {
        match src {
            crate::adaptive::MomentumV2ParamSource::Static => Self::inc(&self.closed_static),
            crate::adaptive::MomentumV2ParamSource::AdaptiveToxicOnly => {
                Self::inc(&self.closed_toxic_only)
            }
            crate::adaptive::MomentumV2ParamSource::AdaptiveTpOnly => {
                Self::inc(&self.closed_tp_only)
            }
            crate::adaptive::MomentumV2ParamSource::AdaptiveToxicAndTp => {
                Self::inc(&self.closed_both)
            }
        }
    }

    pub fn record_tp0_hit(&self, src: crate::adaptive::MomentumV2ParamSource) {
        match src {
            crate::adaptive::MomentumV2ParamSource::Static => Self::inc(&self.tp0_hit_static),
            crate::adaptive::MomentumV2ParamSource::AdaptiveToxicOnly => {
                Self::inc(&self.tp0_hit_toxic_only)
            }
            crate::adaptive::MomentumV2ParamSource::AdaptiveTpOnly => {
                Self::inc(&self.tp0_hit_tp_only)
            }
            crate::adaptive::MomentumV2ParamSource::AdaptiveToxicAndTp => {
                Self::inc(&self.tp0_hit_both)
            }
        }
    }

    pub fn record_toxic_exit(&self, src: crate::adaptive::MomentumV2ParamSource) {
        match src {
            crate::adaptive::MomentumV2ParamSource::Static => Self::inc(&self.toxic_exit_static),
            crate::adaptive::MomentumV2ParamSource::AdaptiveToxicOnly => {
                Self::inc(&self.toxic_exit_toxic_only)
            }
            crate::adaptive::MomentumV2ParamSource::AdaptiveTpOnly => {
                Self::inc(&self.toxic_exit_tp_only)
            }
            crate::adaptive::MomentumV2ParamSource::AdaptiveToxicAndTp => {
                Self::inc(&self.toxic_exit_both)
            }
        }
    }

    /// Инкремент cohort-PnL sum/count (task ADD PNL / EDGE BY COHORT).
    ///
    /// Контракт: `pnl_pct` — реализованный PnL в **процентах** (из
    /// `TradeExitRecord.pnl_pct`). NaN/Inf silently отбрасываются —
    /// один мусорный close не должен отравлять `avg_pnl`. Хранится как
    /// микро-% в `AtomicI64` (`pnl_pct * 1e6`) с насыщением в
    /// `i64::MIN..=i64::MAX`. При нормальных значениях (< ±1000%) границы
    /// не достижимы.
    pub fn record_pnl_by_cohort(&self, src: crate::adaptive::MomentumV2ParamSource, pnl_pct: f64) {
        if !pnl_pct.is_finite() {
            return;
        }
        let micro = (pnl_pct * 1_000_000.0).clamp(i64::MIN as f64, i64::MAX as f64) as i64;
        let (sum, cnt): (&AtomicI64, &AtomicU64) = match src {
            crate::adaptive::MomentumV2ParamSource::Static => {
                (&self.sum_pnl_micro_static, &self.count_pnl_static)
            }
            crate::adaptive::MomentumV2ParamSource::AdaptiveToxicOnly => {
                (&self.sum_pnl_micro_toxic_only, &self.count_pnl_toxic_only)
            }
            crate::adaptive::MomentumV2ParamSource::AdaptiveTpOnly => {
                (&self.sum_pnl_micro_tp_only, &self.count_pnl_tp_only)
            }
            crate::adaptive::MomentumV2ParamSource::AdaptiveToxicAndTp => {
                (&self.sum_pnl_micro_both, &self.count_pnl_both)
            }
        };
        sum.fetch_add(micro, Ordering::Relaxed);
        cnt.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    fn swap(a: &AtomicU64) -> u64 {
        a.swap(0, Ordering::Relaxed)
    }

    #[inline]
    fn swap_i64(a: &AtomicI64) -> i64 {
        a.swap(0, Ordering::Relaxed)
    }

    pub fn take_snapshot(&self) -> MomentumV2ParamSourceSnap {
        MomentumV2ParamSourceSnap {
            opened_static: Self::swap(&self.opened_static),
            opened_toxic_only: Self::swap(&self.opened_toxic_only),
            opened_tp_only: Self::swap(&self.opened_tp_only),
            opened_both: Self::swap(&self.opened_both),

            closed_static: Self::swap(&self.closed_static),
            closed_toxic_only: Self::swap(&self.closed_toxic_only),
            closed_tp_only: Self::swap(&self.closed_tp_only),
            closed_both: Self::swap(&self.closed_both),

            tp0_hit_static: Self::swap(&self.tp0_hit_static),
            tp0_hit_toxic_only: Self::swap(&self.tp0_hit_toxic_only),
            tp0_hit_tp_only: Self::swap(&self.tp0_hit_tp_only),
            tp0_hit_both: Self::swap(&self.tp0_hit_both),

            toxic_exit_static: Self::swap(&self.toxic_exit_static),
            toxic_exit_toxic_only: Self::swap(&self.toxic_exit_toxic_only),
            toxic_exit_tp_only: Self::swap(&self.toxic_exit_tp_only),
            toxic_exit_both: Self::swap(&self.toxic_exit_both),

            sum_pnl_micro_static: Self::swap_i64(&self.sum_pnl_micro_static),
            sum_pnl_micro_toxic_only: Self::swap_i64(&self.sum_pnl_micro_toxic_only),
            sum_pnl_micro_tp_only: Self::swap_i64(&self.sum_pnl_micro_tp_only),
            sum_pnl_micro_both: Self::swap_i64(&self.sum_pnl_micro_both),
            count_pnl_static: Self::swap(&self.count_pnl_static),
            count_pnl_toxic_only: Self::swap(&self.count_pnl_toxic_only),
            count_pnl_tp_only: Self::swap(&self.count_pnl_tp_only),
            count_pnl_both: Self::swap(&self.count_pnl_both),

            sum_open_toxic_threshold_micro_static: Self::swap_i64(
                &self.sum_open_toxic_threshold_micro_static,
            ),
            sum_open_toxic_threshold_micro_adaptive: Self::swap_i64(
                &self.sum_open_toxic_threshold_micro_adaptive,
            ),
            count_open_toxic_threshold_static: Self::swap(&self.count_open_toxic_threshold_static),
            count_open_toxic_threshold_adaptive: Self::swap(
                &self.count_open_toxic_threshold_adaptive,
            ),

            sum_open_tp0_micro_static: Self::swap_i64(&self.sum_open_tp0_micro_static),
            sum_open_tp0_micro_adaptive: Self::swap_i64(&self.sum_open_tp0_micro_adaptive),
            sum_open_tp1_micro_static: Self::swap_i64(&self.sum_open_tp1_micro_static),
            sum_open_tp1_micro_adaptive: Self::swap_i64(&self.sum_open_tp1_micro_adaptive),
            sum_open_tp2_micro_static: Self::swap_i64(&self.sum_open_tp2_micro_static),
            sum_open_tp2_micro_adaptive: Self::swap_i64(&self.sum_open_tp2_micro_adaptive),
            count_open_tp_static: Self::swap(&self.count_open_tp_static),
            count_open_tp_adaptive: Self::swap(&self.count_open_tp_adaptive),
        }
    }

    /// Forensics (task PERSIST EXACT OPEN-TIME ADAPTIVE PARAMS): инкремент суммы и
    /// счётчика для TOXIC threshold в bucket'е static vs adaptive. NaN/Inf silently
    /// отбрасываются — один мусорный open не должен отравлять `avg_*`.
    pub fn record_open_toxic_threshold(&self, used_adaptive: bool, value_pct: f64) {
        if !value_pct.is_finite() {
            return;
        }
        let micro = (value_pct * 1_000_000.0).clamp(i64::MIN as f64, i64::MAX as f64) as i64;
        let (sum, cnt) = if used_adaptive {
            (
                &self.sum_open_toxic_threshold_micro_adaptive,
                &self.count_open_toxic_threshold_adaptive,
            )
        } else {
            (
                &self.sum_open_toxic_threshold_micro_static,
                &self.count_open_toxic_threshold_static,
            )
        };
        sum.fetch_add(micro, Ordering::Relaxed);
        cnt.fetch_add(1, Ordering::Relaxed);
    }

    /// Forensics: инкремент TP0/TP1/TP2 суммы и одного общего счётчика TP opens
    /// в bucket'е static vs adaptive (все три TP приходят атомарно от одного
    /// decision'а, поэтому один `count_open_tp_*`). NaN/Inf silently отбрасываются
    /// поэлементно — без заворачивания целого open'а.
    pub fn record_open_tp_ladder(
        &self,
        used_adaptive: bool,
        tp0_pct: f64,
        tp1_pct: f64,
        tp2_pct: f64,
    ) {
        // Добавляем только finite значения. Count инкрементим один раз на open
        // даже если часть TP non-finite (redundant fallback не должен ронять учёт).
        let (s0, s1, s2, cnt) = if used_adaptive {
            (
                &self.sum_open_tp0_micro_adaptive,
                &self.sum_open_tp1_micro_adaptive,
                &self.sum_open_tp2_micro_adaptive,
                &self.count_open_tp_adaptive,
            )
        } else {
            (
                &self.sum_open_tp0_micro_static,
                &self.sum_open_tp1_micro_static,
                &self.sum_open_tp2_micro_static,
                &self.count_open_tp_static,
            )
        };
        let mut any_added = false;
        for (sum, v) in [(s0, tp0_pct), (s1, tp1_pct), (s2, tp2_pct)] {
            if v.is_finite() {
                let micro = (v * 1_000_000.0).clamp(i64::MIN as f64, i64::MAX as f64) as i64;
                sum.fetch_add(micro, Ordering::Relaxed);
                any_added = true;
            }
        }
        if any_added {
            cnt.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Forensics: среднее значение (в %) по bucket'у `sum/count/1e6`. `count == 0`
    /// → 0.0 (safe division, zero-denominator не должен ронять логгер).
    #[inline]
    pub fn avg_open_param_pct(sum_micro: i64, count: u64) -> f64 {
        if count == 0 {
            0.0
        } else {
            (sum_micro as f64) / 1_000_000.0 / (count as f64)
        }
    }

    /// `[MOMENTUM_V2_OPEN_PARAM_FORENSICS]` — forensic summary 5m. Unconditional;
    /// дополняет `[MOMENTUM_V2_PARAM_SOURCE_OPEN]` конкретными значениями, которые
    /// реально ставились на open'е (по decision'у), в разрезе static vs adaptive.
    pub fn format_5m_open_param_forensics_line(s: &MomentumV2ParamSourceSnap) -> String {
        let avg_tox_static = Self::avg_open_param_pct(
            s.sum_open_toxic_threshold_micro_static,
            s.count_open_toxic_threshold_static,
        );
        let avg_tox_adapt = Self::avg_open_param_pct(
            s.sum_open_toxic_threshold_micro_adaptive,
            s.count_open_toxic_threshold_adaptive,
        );
        let avg_tp0_static =
            Self::avg_open_param_pct(s.sum_open_tp0_micro_static, s.count_open_tp_static);
        let avg_tp0_adapt =
            Self::avg_open_param_pct(s.sum_open_tp0_micro_adaptive, s.count_open_tp_adaptive);
        let avg_tp1_static =
            Self::avg_open_param_pct(s.sum_open_tp1_micro_static, s.count_open_tp_static);
        let avg_tp1_adapt =
            Self::avg_open_param_pct(s.sum_open_tp1_micro_adaptive, s.count_open_tp_adaptive);
        let avg_tp2_static =
            Self::avg_open_param_pct(s.sum_open_tp2_micro_static, s.count_open_tp_static);
        let avg_tp2_adapt =
            Self::avg_open_param_pct(s.sum_open_tp2_micro_adaptive, s.count_open_tp_adaptive);
        format!(
            "[MOMENTUM_V2_OPEN_PARAM_FORENSICS] 5m: \
            opened_total={} opened_static={} opened_adaptive_toxic_only={} opened_adaptive_tp_only={} opened_adaptive_both={} \
            count_toxic_static={} count_toxic_adaptive={} count_tp_static={} count_tp_adaptive={} \
            | avg_open_toxic_threshold_pct_static={:.6} avg_open_toxic_threshold_pct_adaptive={:.6} \
            avg_open_tp0_pct_static={:.6} avg_open_tp0_pct_adaptive={:.6} \
            avg_open_tp1_pct_static={:.6} avg_open_tp1_pct_adaptive={:.6} \
            avg_open_tp2_pct_static={:.6} avg_open_tp2_pct_adaptive={:.6}",
            s.opened_total(),
            s.opened_static,
            s.opened_toxic_only,
            s.opened_tp_only,
            s.opened_both,
            s.count_open_toxic_threshold_static,
            s.count_open_toxic_threshold_adaptive,
            s.count_open_tp_static,
            s.count_open_tp_adaptive,
            avg_tox_static,
            avg_tox_adapt,
            avg_tp0_static,
            avg_tp0_adapt,
            avg_tp1_static,
            avg_tp1_adapt,
            avg_tp2_static,
            avg_tp2_adapt,
        )
    }

    /// Средний PnL в % по когорте (safe division): `sum / count / 1e6`.
    /// `count == 0` → 0.0 (по тому же контракту, что `post_fill_safe_ratio`).
    #[inline]
    pub fn avg_pnl_pct(sum_micro: i64, count: u64) -> f64 {
        if count == 0 {
            0.0
        } else {
            (sum_micro as f64) / 1_000_000.0 / (count as f64)
        }
    }

    /// `[MOMENTUM_V2_EDGE_BY_COHORT]` — средний реализованный PnL% по когортам
    /// за последние 5m + `edge_delta_adaptive_both_vs_static` = avg_both - avg_static.
    /// Это главная «ground-truth» метрика задачи: не TP0, не winrate, а реальный edge.
    pub fn format_5m_edge_by_cohort_line(s: &MomentumV2ParamSourceSnap) -> String {
        let avg_static = Self::avg_pnl_pct(s.sum_pnl_micro_static, s.count_pnl_static);
        let avg_toxic_only = Self::avg_pnl_pct(s.sum_pnl_micro_toxic_only, s.count_pnl_toxic_only);
        let avg_tp_only = Self::avg_pnl_pct(s.sum_pnl_micro_tp_only, s.count_pnl_tp_only);
        let avg_both = Self::avg_pnl_pct(s.sum_pnl_micro_both, s.count_pnl_both);
        let edge_delta_both_vs_static = avg_both - avg_static;
        let edge_delta_toxic_only_vs_static = avg_toxic_only - avg_static;
        let edge_delta_tp_only_vs_static = avg_tp_only - avg_static;
        format!(
            "[MOMENTUM_V2_EDGE_BY_COHORT] 5m: \
            count_pnl_static={} count_pnl_adaptive_toxic_only={} count_pnl_adaptive_tp_only={} count_pnl_adaptive_both={} \
            sum_pnl_static_pct={:.6} sum_pnl_adaptive_toxic_only_pct={:.6} sum_pnl_adaptive_tp_only_pct={:.6} sum_pnl_adaptive_both_pct={:.6} \
            | avg_pnl_static={:.6} avg_pnl_adaptive_toxic_only={:.6} avg_pnl_adaptive_tp_only={:.6} avg_pnl_adaptive_both={:.6} \
            edge_delta_adaptive_both_vs_static={:.6} edge_delta_adaptive_toxic_only_vs_static={:.6} edge_delta_adaptive_tp_only_vs_static={:.6}",
            s.count_pnl_static, s.count_pnl_toxic_only, s.count_pnl_tp_only, s.count_pnl_both,
            (s.sum_pnl_micro_static as f64) / 1_000_000.0,
            (s.sum_pnl_micro_toxic_only as f64) / 1_000_000.0,
            (s.sum_pnl_micro_tp_only as f64) / 1_000_000.0,
            (s.sum_pnl_micro_both as f64) / 1_000_000.0,
            avg_static, avg_toxic_only, avg_tp_only, avg_both,
            edge_delta_both_vs_static,
            edge_delta_toxic_only_vs_static,
            edge_delta_tp_only_vs_static,
        )
    }

    /// `[MOMENTUM_V2_PARAM_SOURCE_OPEN]` — cohort-распределение открытых за 5m.
    pub fn format_5m_param_source_open_line(s: &MomentumV2ParamSourceSnap) -> String {
        let total = s.opened_total();
        let r_static = post_fill_safe_ratio(s.opened_static, total);
        let r_toxic_only = post_fill_safe_ratio(s.opened_toxic_only, total);
        let r_tp_only = post_fill_safe_ratio(s.opened_tp_only, total);
        let r_both = post_fill_safe_ratio(s.opened_both, total);
        format!(
            "[MOMENTUM_V2_PARAM_SOURCE_OPEN] 5m: \
            opened_total={} \
            static_opened={} adaptive_toxic_only_opened={} adaptive_tp_only_opened={} adaptive_both_opened={} \
            | static_rate={:.6} adaptive_toxic_only_rate={:.6} adaptive_tp_only_rate={:.6} adaptive_both_rate={:.6}",
            total,
            s.opened_static, s.opened_toxic_only, s.opened_tp_only, s.opened_both,
            r_static, r_toxic_only, r_tp_only, r_both,
        )
    }

    /// `[MOMENTUM_V2_PARAM_SOURCE_CLOSE]` — cohort-распределение закрытых за 5m +
    /// TP0-by-cohort и TOXIC-exit-by-cohort rates.
    pub fn format_5m_param_source_close_line(s: &MomentumV2ParamSourceSnap) -> String {
        let total = s.closed_total();
        // Cohort distribution ratios.
        let r_static = post_fill_safe_ratio(s.closed_static, total);
        let r_toxic_only = post_fill_safe_ratio(s.closed_toxic_only, total);
        let r_tp_only = post_fill_safe_ratio(s.closed_tp_only, total);
        let r_both = post_fill_safe_ratio(s.closed_both, total);
        // TP0 hit rate per cohort: tp0_hit_x / x_closed.
        let tp0_r_static = post_fill_safe_ratio(s.tp0_hit_static, s.closed_static);
        let tp0_r_toxic_only = post_fill_safe_ratio(s.tp0_hit_toxic_only, s.closed_toxic_only);
        let tp0_r_tp_only = post_fill_safe_ratio(s.tp0_hit_tp_only, s.closed_tp_only);
        let tp0_r_both = post_fill_safe_ratio(s.tp0_hit_both, s.closed_both);
        // TOXIC exit rate per cohort.
        let tox_r_static = post_fill_safe_ratio(s.toxic_exit_static, s.closed_static);
        let tox_r_toxic_only = post_fill_safe_ratio(s.toxic_exit_toxic_only, s.closed_toxic_only);
        let tox_r_tp_only = post_fill_safe_ratio(s.toxic_exit_tp_only, s.closed_tp_only);
        let tox_r_both = post_fill_safe_ratio(s.toxic_exit_both, s.closed_both);
        format!(
            "[MOMENTUM_V2_PARAM_SOURCE_CLOSE] 5m: \
            closed_total={} \
            static_closed={} adaptive_toxic_only_closed={} adaptive_tp_only_closed={} adaptive_both_closed={} \
            tp0_hit_static={} tp0_hit_adaptive_toxic_only={} tp0_hit_adaptive_tp_only={} tp0_hit_adaptive_both={} \
            toxic_exit_static={} toxic_exit_adaptive_toxic_only={} toxic_exit_adaptive_tp_only={} toxic_exit_adaptive_both={} \
            | static_closed_rate={:.6} adaptive_toxic_only_closed_rate={:.6} adaptive_tp_only_closed_rate={:.6} adaptive_both_closed_rate={:.6} \
            tp0_rate_static={:.6} tp0_rate_adaptive_toxic_only={:.6} tp0_rate_adaptive_tp_only={:.6} tp0_rate_adaptive_both={:.6} \
            toxic_exit_rate_static={:.6} toxic_exit_rate_adaptive_toxic_only={:.6} toxic_exit_rate_adaptive_tp_only={:.6} toxic_exit_rate_adaptive_both={:.6}",
            total,
            s.closed_static, s.closed_toxic_only, s.closed_tp_only, s.closed_both,
            s.tp0_hit_static, s.tp0_hit_toxic_only, s.tp0_hit_tp_only, s.tp0_hit_both,
            s.toxic_exit_static, s.toxic_exit_toxic_only, s.toxic_exit_tp_only, s.toxic_exit_both,
            r_static, r_toxic_only, r_tp_only, r_both,
            tp0_r_static, tp0_r_toxic_only, tp0_r_tp_only, tp0_r_both,
            tox_r_static, tox_r_toxic_only, tox_r_tp_only, tox_r_both,
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MomentumV2PostFillExitKind {
    Tp,
    Sl,
    Timeout,
    Manual,
    Other,
}

pub fn classify_momentum_v2_exit_v1(
    audit_reason: &str,
    tp0_hit: bool,
    tp1_hit: bool,
    tp2_hit: bool,
) -> MomentumV2PostFillExitKind {
    let u = audit_reason.trim();
    let ul = u.to_ascii_uppercase();
    if ul.contains("TIME_EXIT") || ul.contains("MOMENTUM_TIME_STOP") {
        return MomentumV2PostFillExitKind::Timeout;
    }
    if ul.contains("MANUAL")
        || ul.contains("OPERATOR")
        || ul.contains("MISSION")
        || ul.contains("EMERGENCY")
        || ul.contains("CANCEL_ALL")
        || ul.contains("BRAKE_GLASS")
        || ul.contains("PANIC")
    {
        return MomentumV2PostFillExitKind::Manual;
    }
    if ul.contains("LIQUIDATION")
        || ul.contains("MAX_LOSS")
        || ul.contains("SL_BE")
        || ul.contains("STOP_LOSS")
        || (ul.contains("STOP") && !ul.contains("TIME"))
        || (ul.contains("SL") && !ul.contains("MOMENTUM_TIME_STOP"))
    {
        return MomentumV2PostFillExitKind::Sl;
    }
    if ul.contains("TP") || tp0_hit || tp1_hit || tp2_hit {
        return MomentumV2PostFillExitKind::Tp;
    }
    if ul.contains("REGIME") {
        return MomentumV2PostFillExitKind::Other;
    }
    MomentumV2PostFillExitKind::Other
}

#[derive(Default)]
pub struct MomentumV2PostFillAgg {
    fill_opened_total: AtomicU64,
    early_adverse_hit: AtomicU64,
    early_favorable_hit: AtomicU64,
    exit_tp: AtomicU64,
    exit_sl: AtomicU64,
    exit_timeout: AtomicU64,
    exit_manual: AtomicU64,
    exit_other: AtomicU64,
    closed_trades_total: AtomicU64,
    win_trades: AtomicU64,
    loss_trades: AtomicU64,
    flat_trades: AtomicU64,
    early_mae_bps_x100_sum: AtomicU64,
    early_mfe_bps_x100_sum: AtomicU64,
    early_window_n: AtomicU64,
    /// Сумма PnL в микро-USDT (1e-6 USDT).
    realized_pnl_micro_sum: AtomicI64,
    /// Сумма R × 1e6 (фикс. точность).
    realized_r_x1e6_sum: AtomicI64,
    realized_r_n: AtomicU64,
    hold_time_ms_sum: AtomicU64,

    // --- POST_FILL_FUNNEL (ground-truth метрики): 7-bucket exit, TP hits, open-duration,
    // MAE/MFE в окнах 10s/30s/60s. Параллельно существующим `exit_tp/sl/...` и
    // `early_adverse/favorable_hit` — те оставлены для `[MOMENTUM_V2_POST_FILL_STATS]`.
    funnel_tp0_hit: AtomicU64,
    funnel_tp1_hit: AtomicU64,
    funnel_tp2_hit: AtomicU64,
    funnel_exit_toxic: AtomicU64,
    funnel_exit_stop_loss: AtomicU64,
    funnel_exit_sl_be: AtomicU64,
    funnel_exit_time: AtomicU64,
    funnel_exit_operator: AtomicU64,
    funnel_exit_other: AtomicU64,
    funnel_exit_tp: AtomicU64,
    funnel_still_open_over_30s: AtomicU64,
    funnel_still_open_over_60s: AtomicU64,
    funnel_still_open_over_120s: AtomicU64,
    funnel_mae_10s_ge_0_20: AtomicU64,
    funnel_mae_10s_ge_0_40: AtomicU64,
    funnel_mae_30s_ge_0_20: AtomicU64,
    funnel_mae_30s_ge_0_40: AtomicU64,
    funnel_mae_60s_ge_0_20: AtomicU64,
    funnel_mae_60s_ge_0_40: AtomicU64,
    funnel_mfe_10s_ge_0_20: AtomicU64,
    funnel_mfe_10s_ge_0_40: AtomicU64,
    funnel_mfe_30s_ge_0_20: AtomicU64,
    funnel_mfe_30s_ge_0_40: AtomicU64,
    funnel_mfe_60s_ge_0_20: AtomicU64,
    funnel_mfe_60s_ge_0_40: AtomicU64,
}

#[derive(Clone, Copy, Default, Debug)]
pub struct MomentumV2PostFillSnap {
    pub fill_opened_total: u64,
    pub early_adverse_hit: u64,
    pub early_favorable_hit: u64,
    pub exit_tp: u64,
    pub exit_sl: u64,
    pub exit_timeout: u64,
    pub exit_manual: u64,
    pub exit_other: u64,
    pub closed_trades_total: u64,
    pub win_trades: u64,
    pub loss_trades: u64,
    pub flat_trades: u64,
    pub early_mae_bps_x100_sum: u64,
    pub early_mfe_bps_x100_sum: u64,
    pub early_window_n: u64,
    pub realized_pnl_micro_sum: i64,
    pub realized_r_x1e6_sum: i64,
    pub realized_r_n: u64,
    pub hold_time_ms_sum: u64,
    // POST_FILL_FUNNEL raw counters (task: ground-truth после fill).
    pub funnel_tp0_hit: u64,
    pub funnel_tp1_hit: u64,
    pub funnel_tp2_hit: u64,
    pub funnel_exit_toxic: u64,
    pub funnel_exit_stop_loss: u64,
    pub funnel_exit_sl_be: u64,
    pub funnel_exit_time: u64,
    pub funnel_exit_operator: u64,
    pub funnel_exit_other: u64,
    pub funnel_exit_tp: u64,
    pub funnel_still_open_over_30s: u64,
    pub funnel_still_open_over_60s: u64,
    pub funnel_still_open_over_120s: u64,
    pub funnel_mae_10s_ge_0_20: u64,
    pub funnel_mae_10s_ge_0_40: u64,
    pub funnel_mae_30s_ge_0_20: u64,
    pub funnel_mae_30s_ge_0_40: u64,
    pub funnel_mae_60s_ge_0_20: u64,
    pub funnel_mae_60s_ge_0_40: u64,
    pub funnel_mfe_10s_ge_0_20: u64,
    pub funnel_mfe_10s_ge_0_40: u64,
    pub funnel_mfe_30s_ge_0_20: u64,
    pub funnel_mfe_30s_ge_0_40: u64,
    pub funnel_mfe_60s_ge_0_20: u64,
    pub funnel_mfe_60s_ge_0_40: u64,
}

impl MomentumV2PostFillAgg {
    #[inline]
    fn u64_add1(a: &AtomicU64) {
        a.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_fill_opened(&self) {
        Self::u64_add1(&self.fill_opened_total);
    }

    pub fn record_early_adverse_hit(&self) {
        Self::u64_add1(&self.early_adverse_hit);
    }

    pub fn record_early_favorable_hit(&self) {
        Self::u64_add1(&self.early_favorable_hit);
    }

    // --- POST_FILL_FUNNEL recorders (ground-truth).
    /// Канонический TP hit (по reduce-fill, `mark_tp_leg_done_on_reduce_fill` → `leg`).
    pub fn record_tp_leg_hit(&self, leg: u8) {
        match leg {
            0 => Self::u64_add1(&self.funnel_tp0_hit),
            1 => Self::u64_add1(&self.funnel_tp1_hit),
            2 => Self::u64_add1(&self.funnel_tp2_hit),
            _ => {}
        }
    }
    /// Funnel 7-bucket exit (вызывается один раз на terminal close).
    pub fn record_funnel_exit(&self, kind: MomentumV2PostFillFunnelExit) {
        match kind {
            MomentumV2PostFillFunnelExit::Tp => Self::u64_add1(&self.funnel_exit_tp),
            MomentumV2PostFillFunnelExit::Toxic => Self::u64_add1(&self.funnel_exit_toxic),
            MomentumV2PostFillFunnelExit::StopLoss => Self::u64_add1(&self.funnel_exit_stop_loss),
            MomentumV2PostFillFunnelExit::SlBe => Self::u64_add1(&self.funnel_exit_sl_be),
            MomentumV2PostFillFunnelExit::Time => Self::u64_add1(&self.funnel_exit_time),
            MomentumV2PostFillFunnelExit::Operator => Self::u64_add1(&self.funnel_exit_operator),
            MomentumV2PostFillFunnelExit::Other => Self::u64_add1(&self.funnel_exit_other),
        }
    }
    pub fn record_still_open_over_30s(&self) {
        Self::u64_add1(&self.funnel_still_open_over_30s);
    }
    pub fn record_still_open_over_60s(&self) {
        Self::u64_add1(&self.funnel_still_open_over_60s);
    }
    pub fn record_still_open_over_120s(&self) {
        Self::u64_add1(&self.funnel_still_open_over_120s);
    }
    pub fn record_mae_10s_ge_0_20(&self) {
        Self::u64_add1(&self.funnel_mae_10s_ge_0_20);
    }
    pub fn record_mae_10s_ge_0_40(&self) {
        Self::u64_add1(&self.funnel_mae_10s_ge_0_40);
    }
    pub fn record_mae_30s_ge_0_20(&self) {
        Self::u64_add1(&self.funnel_mae_30s_ge_0_20);
    }
    pub fn record_mae_30s_ge_0_40(&self) {
        Self::u64_add1(&self.funnel_mae_30s_ge_0_40);
    }
    pub fn record_mae_60s_ge_0_20(&self) {
        Self::u64_add1(&self.funnel_mae_60s_ge_0_20);
    }
    pub fn record_mae_60s_ge_0_40(&self) {
        Self::u64_add1(&self.funnel_mae_60s_ge_0_40);
    }
    pub fn record_mfe_10s_ge_0_20(&self) {
        Self::u64_add1(&self.funnel_mfe_10s_ge_0_20);
    }
    pub fn record_mfe_10s_ge_0_40(&self) {
        Self::u64_add1(&self.funnel_mfe_10s_ge_0_40);
    }
    pub fn record_mfe_30s_ge_0_20(&self) {
        Self::u64_add1(&self.funnel_mfe_30s_ge_0_20);
    }
    pub fn record_mfe_30s_ge_0_40(&self) {
        Self::u64_add1(&self.funnel_mfe_30s_ge_0_40);
    }
    pub fn record_mfe_60s_ge_0_20(&self) {
        Self::u64_add1(&self.funnel_mfe_60s_ge_0_20);
    }
    pub fn record_mfe_60s_ge_0_40(&self) {
        Self::u64_add1(&self.funnel_mfe_60s_ge_0_40);
    }

    /// Один terminal close по отслеженной MOMENTUM_V2 сделке.
    pub fn record_terminal_close(
        &self,
        early_mae_bps: f64,
        early_mfe_bps: f64,
        exit_kind: MomentumV2PostFillExitKind,
        pnl_usd: Option<f64>,
        realized_r: Option<f64>,
        hold_ms: u64,
    ) {
        Self::u64_add1(&self.closed_trades_total);
        match exit_kind {
            MomentumV2PostFillExitKind::Tp => Self::u64_add1(&self.exit_tp),
            MomentumV2PostFillExitKind::Sl => Self::u64_add1(&self.exit_sl),
            MomentumV2PostFillExitKind::Timeout => Self::u64_add1(&self.exit_timeout),
            MomentumV2PostFillExitKind::Manual => Self::u64_add1(&self.exit_manual),
            MomentumV2PostFillExitKind::Other => Self::u64_add1(&self.exit_other),
        }
        if let Some(p) = pnl_usd {
            if p.is_finite() {
                let micro = (p * 1_000_000.0).round() as i64;
                self.realized_pnl_micro_sum
                    .fetch_add(micro, Ordering::Relaxed);
                let ap = p.abs();
                if ap < M2_POST_FILL_PNL_FLAT_EPS {
                    Self::u64_add1(&self.flat_trades);
                } else if p > 0.0 {
                    Self::u64_add1(&self.win_trades);
                } else {
                    Self::u64_add1(&self.loss_trades);
                }
            }
        }
        if let Some(r) = realized_r {
            if r.is_finite() {
                let x = (r * 1_000_000.0).round() as i64;
                self.realized_r_x1e6_sum.fetch_add(x, Ordering::Relaxed);
                Self::u64_add1(&self.realized_r_n);
            }
        }
        self.hold_time_ms_sum.fetch_add(hold_ms, Ordering::Relaxed);
        let mae_x = (early_mae_bps * 100.0).max(0.0).min(u64::MAX as f64) as u64;
        let mfe_x = (early_mfe_bps * 100.0).max(0.0).min(u64::MAX as f64) as u64;
        self.early_mae_bps_x100_sum
            .fetch_add(mae_x, Ordering::Relaxed);
        self.early_mfe_bps_x100_sum
            .fetch_add(mfe_x, Ordering::Relaxed);
        Self::u64_add1(&self.early_window_n);
    }

    pub fn take_snapshot(&self) -> MomentumV2PostFillSnap {
        MomentumV2PostFillSnap {
            fill_opened_total: self.fill_opened_total.swap(0, Ordering::Relaxed),
            early_adverse_hit: self.early_adverse_hit.swap(0, Ordering::Relaxed),
            early_favorable_hit: self.early_favorable_hit.swap(0, Ordering::Relaxed),
            exit_tp: self.exit_tp.swap(0, Ordering::Relaxed),
            exit_sl: self.exit_sl.swap(0, Ordering::Relaxed),
            exit_timeout: self.exit_timeout.swap(0, Ordering::Relaxed),
            exit_manual: self.exit_manual.swap(0, Ordering::Relaxed),
            exit_other: self.exit_other.swap(0, Ordering::Relaxed),
            closed_trades_total: self.closed_trades_total.swap(0, Ordering::Relaxed),
            win_trades: self.win_trades.swap(0, Ordering::Relaxed),
            loss_trades: self.loss_trades.swap(0, Ordering::Relaxed),
            flat_trades: self.flat_trades.swap(0, Ordering::Relaxed),
            early_mae_bps_x100_sum: self.early_mae_bps_x100_sum.swap(0, Ordering::Relaxed),
            early_mfe_bps_x100_sum: self.early_mfe_bps_x100_sum.swap(0, Ordering::Relaxed),
            early_window_n: self.early_window_n.swap(0, Ordering::Relaxed),
            realized_pnl_micro_sum: self.realized_pnl_micro_sum.swap(0, Ordering::Relaxed),
            realized_r_x1e6_sum: self.realized_r_x1e6_sum.swap(0, Ordering::Relaxed),
            realized_r_n: self.realized_r_n.swap(0, Ordering::Relaxed),
            hold_time_ms_sum: self.hold_time_ms_sum.swap(0, Ordering::Relaxed),
            funnel_tp0_hit: self.funnel_tp0_hit.swap(0, Ordering::Relaxed),
            funnel_tp1_hit: self.funnel_tp1_hit.swap(0, Ordering::Relaxed),
            funnel_tp2_hit: self.funnel_tp2_hit.swap(0, Ordering::Relaxed),
            funnel_exit_toxic: self.funnel_exit_toxic.swap(0, Ordering::Relaxed),
            funnel_exit_stop_loss: self.funnel_exit_stop_loss.swap(0, Ordering::Relaxed),
            funnel_exit_sl_be: self.funnel_exit_sl_be.swap(0, Ordering::Relaxed),
            funnel_exit_time: self.funnel_exit_time.swap(0, Ordering::Relaxed),
            funnel_exit_operator: self.funnel_exit_operator.swap(0, Ordering::Relaxed),
            funnel_exit_other: self.funnel_exit_other.swap(0, Ordering::Relaxed),
            funnel_exit_tp: self.funnel_exit_tp.swap(0, Ordering::Relaxed),
            funnel_still_open_over_30s: self.funnel_still_open_over_30s.swap(0, Ordering::Relaxed),
            funnel_still_open_over_60s: self.funnel_still_open_over_60s.swap(0, Ordering::Relaxed),
            funnel_still_open_over_120s: self
                .funnel_still_open_over_120s
                .swap(0, Ordering::Relaxed),
            funnel_mae_10s_ge_0_20: self.funnel_mae_10s_ge_0_20.swap(0, Ordering::Relaxed),
            funnel_mae_10s_ge_0_40: self.funnel_mae_10s_ge_0_40.swap(0, Ordering::Relaxed),
            funnel_mae_30s_ge_0_20: self.funnel_mae_30s_ge_0_20.swap(0, Ordering::Relaxed),
            funnel_mae_30s_ge_0_40: self.funnel_mae_30s_ge_0_40.swap(0, Ordering::Relaxed),
            funnel_mae_60s_ge_0_20: self.funnel_mae_60s_ge_0_20.swap(0, Ordering::Relaxed),
            funnel_mae_60s_ge_0_40: self.funnel_mae_60s_ge_0_40.swap(0, Ordering::Relaxed),
            funnel_mfe_10s_ge_0_20: self.funnel_mfe_10s_ge_0_20.swap(0, Ordering::Relaxed),
            funnel_mfe_10s_ge_0_40: self.funnel_mfe_10s_ge_0_40.swap(0, Ordering::Relaxed),
            funnel_mfe_30s_ge_0_20: self.funnel_mfe_30s_ge_0_20.swap(0, Ordering::Relaxed),
            funnel_mfe_30s_ge_0_40: self.funnel_mfe_30s_ge_0_40.swap(0, Ordering::Relaxed),
            funnel_mfe_60s_ge_0_20: self.funnel_mfe_60s_ge_0_20.swap(0, Ordering::Relaxed),
            funnel_mfe_60s_ge_0_40: self.funnel_mfe_60s_ge_0_40.swap(0, Ordering::Relaxed),
        }
    }

    pub fn format_5m_line(s: &MomentumV2PostFillSnap) -> String {
        let fills = s.fill_opened_total;
        let closed = s.closed_trades_total;
        let close_rate = if fills > 0 {
            closed as f64 / fills as f64
        } else {
            0.0
        };
        let tp_rate = if closed > 0 {
            s.exit_tp as f64 / closed as f64
        } else {
            0.0
        };
        let sl_rate = if closed > 0 {
            s.exit_sl as f64 / closed as f64
        } else {
            0.0
        };
        let timeout_rate = if closed > 0 {
            s.exit_timeout as f64 / closed as f64
        } else {
            0.0
        };
        let manual_rate = if closed > 0 {
            s.exit_manual as f64 / closed as f64
        } else {
            0.0
        };
        let win_rate = if closed > 0 {
            s.win_trades as f64 / closed as f64
        } else {
            0.0
        };
        let early_adv_rate = if fills > 0 {
            s.early_adverse_hit as f64 / fills as f64
        } else {
            0.0
        };
        let early_fav_rate = if fills > 0 {
            s.early_favorable_hit as f64 / fills as f64
        } else {
            0.0
        };
        let n_ew = s.early_window_n;
        let avg_early_mae_bps = if n_ew > 0 {
            s.early_mae_bps_x100_sum as f64 / (100.0 * n_ew as f64)
        } else {
            0.0
        };
        let avg_early_mfe_bps = if n_ew > 0 {
            s.early_mfe_bps_x100_sum as f64 / (100.0 * n_ew as f64)
        } else {
            0.0
        };
        let avg_realized_pnl_usdt = if closed > 0 {
            s.realized_pnl_micro_sum as f64 / (1_000_000.0 * closed as f64)
        } else {
            0.0
        };
        let n_r = s.realized_r_n;
        let avg_realized_r = if n_r > 0 {
            s.realized_r_x1e6_sum as f64 / (1_000_000.0 * n_r as f64)
        } else {
            0.0
        };
        let avg_hold_ms = if closed > 0 {
            s.hold_time_ms_sum as f64 / closed as f64
        } else {
            0.0
        };
        format!(
            "[MOMENTUM_V2_POST_FILL_STATS] 5m: fills={} closed={} close_rate={:.3} \
tp={} sl={} timeout={} manual={} other={} \
tp_rate={:.3} sl_rate={:.3} timeout_rate={:.3} manual_rate={:.3} win_rate={:.3} \
early_adv_rate={:.3} early_fav_rate={:.3} \
avg_early_mae_bps={:.2} avg_early_mfe_bps={:.2} \
avg_realized_pnl_usdt={:.4} avg_realized_r={:.4} avg_hold_ms={:.0}",
            fills,
            closed,
            close_rate,
            s.exit_tp,
            s.exit_sl,
            s.exit_timeout,
            s.exit_manual,
            s.exit_other,
            tp_rate,
            sl_rate,
            timeout_rate,
            manual_rate,
            win_rate,
            early_adv_rate,
            early_fav_rate,
            avg_early_mae_bps,
            avg_early_mfe_bps,
            avg_realized_pnl_usdt,
            avg_realized_r,
            avg_hold_ms
        )
    }

    /// Ground-truth post-fill funnel за 5-минутное окно: `FILL → TP0/TP1/TP2 → exit bucket →
    /// still-open thresholds → MAE/MFE 10s/30s/60s`. Тег: `[MOMENTUM_V2_POST_FILL_FUNNEL]`.
    /// Все rate'ы делятся на `fill_total` и защищены `post_fill_safe_ratio`.
    pub fn format_5m_post_fill_funnel_line(s: &MomentumV2PostFillSnap) -> String {
        let fill_total = s.fill_opened_total;
        let tp0_rate = post_fill_safe_ratio(s.funnel_tp0_hit, fill_total);
        let tp1_rate = post_fill_safe_ratio(s.funnel_tp1_hit, fill_total);
        let tp2_rate = post_fill_safe_ratio(s.funnel_tp2_hit, fill_total);
        let toxic_exit_rate = post_fill_safe_ratio(s.funnel_exit_toxic, fill_total);
        let stop_loss_rate = post_fill_safe_ratio(s.funnel_exit_stop_loss, fill_total);
        let be_exit_rate = post_fill_safe_ratio(s.funnel_exit_sl_be, fill_total);
        let time_exit_rate = post_fill_safe_ratio(s.funnel_exit_time, fill_total);
        let survive_30s_rate = post_fill_safe_ratio(s.funnel_still_open_over_30s, fill_total);
        let survive_60s_rate = post_fill_safe_ratio(s.funnel_still_open_over_60s, fill_total);
        let survive_120s_rate = post_fill_safe_ratio(s.funnel_still_open_over_120s, fill_total);
        let mae_10s_0_40_rate = post_fill_safe_ratio(s.funnel_mae_10s_ge_0_40, fill_total);
        let mfe_10s_0_20_rate = post_fill_safe_ratio(s.funnel_mfe_10s_ge_0_20, fill_total);
        let mae_30s_0_40_rate = post_fill_safe_ratio(s.funnel_mae_30s_ge_0_40, fill_total);
        let mfe_30s_0_20_rate = post_fill_safe_ratio(s.funnel_mfe_30s_ge_0_20, fill_total);
        let mae_60s_0_40_rate = post_fill_safe_ratio(s.funnel_mae_60s_ge_0_40, fill_total);
        let mfe_60s_0_20_rate = post_fill_safe_ratio(s.funnel_mfe_60s_ge_0_20, fill_total);

        format!(
            "[MOMENTUM_V2_POST_FILL_FUNNEL] 5m: \
fill_total={} \
tp0_hit={} tp1_hit={} tp2_hit={} \
exit_toxic={} exit_stop_loss={} exit_sl_be={} exit_time={} exit_operator={} exit_other={} \
still_open_over_30s={} still_open_over_60s={} still_open_over_120s={} \
mae_10s_ge_0_20={} mae_10s_ge_0_40={} mae_30s_ge_0_20={} mae_30s_ge_0_40={} \
mae_60s_ge_0_20={} mae_60s_ge_0_40={} \
mfe_10s_ge_0_20={} mfe_10s_ge_0_40={} mfe_30s_ge_0_20={} mfe_30s_ge_0_40={} \
mfe_60s_ge_0_20={} mfe_60s_ge_0_40={} \
| tp0_rate={:.6} tp1_rate={:.6} tp2_rate={:.6} \
toxic_exit_rate={:.6} stop_loss_rate={:.6} be_exit_rate={:.6} time_exit_rate={:.6} \
survive_30s_rate={:.6} survive_60s_rate={:.6} survive_120s_rate={:.6} \
mae_10s_0_40_rate={:.6} mfe_10s_0_20_rate={:.6} \
mae_30s_0_40_rate={:.6} mfe_30s_0_20_rate={:.6} \
mae_60s_0_40_rate={:.6} mfe_60s_0_20_rate={:.6}",
            fill_total,
            s.funnel_tp0_hit,
            s.funnel_tp1_hit,
            s.funnel_tp2_hit,
            s.funnel_exit_toxic,
            s.funnel_exit_stop_loss,
            s.funnel_exit_sl_be,
            s.funnel_exit_time,
            s.funnel_exit_operator,
            s.funnel_exit_other,
            s.funnel_still_open_over_30s,
            s.funnel_still_open_over_60s,
            s.funnel_still_open_over_120s,
            s.funnel_mae_10s_ge_0_20,
            s.funnel_mae_10s_ge_0_40,
            s.funnel_mae_30s_ge_0_20,
            s.funnel_mae_30s_ge_0_40,
            s.funnel_mae_60s_ge_0_20,
            s.funnel_mae_60s_ge_0_40,
            s.funnel_mfe_10s_ge_0_20,
            s.funnel_mfe_10s_ge_0_40,
            s.funnel_mfe_30s_ge_0_20,
            s.funnel_mfe_30s_ge_0_40,
            s.funnel_mfe_60s_ge_0_20,
            s.funnel_mfe_60s_ge_0_40,
            tp0_rate,
            tp1_rate,
            tp2_rate,
            toxic_exit_rate,
            stop_loss_rate,
            be_exit_rate,
            time_exit_rate,
            survive_30s_rate,
            survive_60s_rate,
            survive_120s_rate,
            mae_10s_0_40_rate,
            mfe_10s_0_20_rate,
            mae_30s_0_40_rate,
            mfe_30s_0_20_rate,
            mae_60s_0_40_rate,
            mfe_60s_0_20_rate,
        )
    }
}

pub fn m2_initial_risk_usdt(
    entry: f64,
    sl: f64,
    qty: f64,
    ct_val: f64,
    dir_long: bool,
) -> Option<f64> {
    if entry <= 0.0 || qty <= 0.0 || ct_val <= 0.0 || !sl.is_finite() || sl <= 0.0 {
        return None;
    }
    let one = if dir_long {
        (entry - sl).max(0.0)
    } else {
        (sl - entry).max(0.0)
    };
    if one < 1e-12 {
        return None;
    }
    Some(one * qty * ct_val)
}

pub fn check_breakout(
    level_price: f64,
    direction_long: bool,
    prev_close: f64,
    curr_close: f64,
    curr_volume: f64,
    avg_volume: f64,
    min_volume_ratio: f64,
) -> bool {
    let g = eval_breakout_gate(
        level_price,
        direction_long,
        prev_close,
        curr_close,
        curr_volume,
        avg_volume,
        min_volume_ratio,
    );
    g.geom_ok && g.volume_ok
}

/// Эффективные `pullback_zone_pct` и `min_bounce_pct`: max(базовый pct, mult×ATR/level).
/// При `*_atr_mult == 0` или неположительном ATR — только базовые pct (обратная совместимость).
/// `zone_max_pct`: жёсткий потолок на итоговую зону (доля цены); `≤0` или не-finite — без cap
/// (иначе на волатильных альтах ATR/level может дать 2–3%+ и размыть фильтр).
#[inline]
pub fn effective_pullback_params(
    base_zone_pct: f64,
    zone_atr_mult: f64,
    base_bounce_pct: f64,
    bounce_atr_mult: f64,
    atr_abs: f64,
    level_price: f64,
    zone_max_pct: f64,
) -> (f64, f64) {
    let l = level_price.max(1e-30);
    let atr_frac_zone = if zone_atr_mult > 0.0 && atr_abs > 0.0 {
        (zone_atr_mult * atr_abs / l).clamp(0.0, 0.25)
    } else {
        0.0
    };
    let atr_frac_bounce = if bounce_atr_mult > 0.0 && atr_abs > 0.0 {
        (bounce_atr_mult * atr_abs / l).clamp(0.0, 0.05)
    } else {
        0.0
    };
    let mut zone_eff = if atr_frac_zone > 0.0 {
        base_zone_pct.max(atr_frac_zone)
    } else {
        base_zone_pct
    };
    if zone_max_pct > 0.0 && zone_max_pct.is_finite() {
        zone_eff = zone_eff.min(zone_max_pct);
    }
    let bounce_eff = if atr_frac_bounce > 0.0 {
        base_bounce_pct.max(atr_frac_bounce)
    } else {
        base_bounce_pct
    };
    (zone_eff, bounce_eff)
}

/// Источник эффективного порога OBI для MOMENTUM_V2 (лог / диагностика).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MomentumV2ObiThrSource {
    /// `momentum_v2_obi_adaptive_enabled == false` — `momentum_v2_obi_min_*`.
    Fixed,
    /// `mean(|OBI|)` по кольцу × sensitivity, затем clamp(floor, ceiling).
    Adaptive,
    /// Кольцо пустое / mean слишком мал — `momentum_v2_obi_min_*` как запасной путь.
    AdaptiveFallbackFixed,
}

impl MomentumV2ObiThrSource {
    pub fn as_log_str(self) -> &'static str {
        match self {
            Self::Fixed => "fixed",
            Self::Adaptive => "adaptive",
            Self::AdaptiveFallbackFixed => "fixed_fallback",
        }
    }
}

/// Эффективные пороги OBI для гейта MOMENTUM_V2 после floor/ceiling или fixed/fallback.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct MomentumV2ObiThresholdsOutcome {
    pub thr_long: f64,
    pub thr_short: f64,
    /// Среднее |OBI| по использованному суффиксу кольца (0 если fixed-only без кольца).
    pub mean_abs: f64,
    pub source: MomentumV2ObiThrSource,
    /// `mean_abs × sensitivity` до clamp; `None` в fixed / fallback без расчёта raw.
    pub raw_adaptive: Option<f64>,
}

#[inline]
fn clamp_obi_thr_to_floor_ceiling(raw: f64, floor: f64, ceiling: f64) -> f64 {
    let (lo, hi) = if floor <= ceiling {
        (floor, ceiling)
    } else {
        (ceiling, floor)
    };
    raw.clamp(lo, hi)
}

/// Пороги OBI для MOMENTUM_V2: adaptive с clamp(floor, ceiling) или fixed; при отсутствии данных adaptive — fallback на fixed.
pub fn momentum_v2_resolve_obi_thresholds(
    m2_adaptive_enabled: bool,
    mean_abs_opt: Option<f64>,
    sensitivity: f64,
    fixed_long: f64,
    fixed_short: f64,
    floor_long: f64,
    floor_short: f64,
    ceiling_long: f64,
    ceiling_short: f64,
) -> Option<MomentumV2ObiThresholdsOutcome> {
    let sens = sensitivity.max(1e-9);
    let mean_diag = mean_abs_opt.unwrap_or(0.0);

    if !m2_adaptive_enabled {
        if fixed_long <= 0.0 || fixed_short <= 0.0 {
            return None;
        }
        return Some(MomentumV2ObiThresholdsOutcome {
            thr_long: fixed_long,
            thr_short: fixed_short,
            mean_abs: mean_diag,
            source: MomentumV2ObiThrSource::Fixed,
            raw_adaptive: None,
        });
    }

    if let Some(mean_abs) = mean_abs_opt.filter(|m| *m >= 1e-4) {
        let raw = mean_abs * sens;
        let thr_long = clamp_obi_thr_to_floor_ceiling(raw, floor_long, ceiling_long);
        let thr_short = clamp_obi_thr_to_floor_ceiling(raw, floor_short, ceiling_short);
        return Some(MomentumV2ObiThresholdsOutcome {
            thr_long,
            thr_short,
            mean_abs,
            source: MomentumV2ObiThrSource::Adaptive,
            raw_adaptive: Some(raw),
        });
    }

    if fixed_long <= 0.0 || fixed_short <= 0.0 {
        return None;
    }
    Some(MomentumV2ObiThresholdsOutcome {
        thr_long: fixed_long,
        thr_short: fixed_short,
        mean_abs: mean_diag,
        source: MomentumV2ObiThrSource::AdaptiveFallbackFixed,
        raw_adaptive: None,
    })
}

/// Деталь для `[MOMENTUM_V2_PULLBACK_DIAG]` / `IN_ZONE` (стабильные теги для grep).
/// Геометрия long: зона ретеста — полоса `[zone_low, zone_high]` вокруг уровня.
/// Отскок считается от `pullback_extreme` (минимум после пробоя) и может дать **Ready** как
/// при цене `≤ L` (классика), так и при **reclaim** `L < price ≤ zone_high` после
/// `pullback_started` — иначе естественный отскок выше уровня попадал бы в `Waiting` и READY
/// никогда не наступал.
#[inline]
fn long_pullback_bounce_result(
    breakout: &PendingBreakout,
    current_price: f64,
    min_bounce_pct: f64,
    note_ready_under: &'static str,
    note_ready_reclaim: &'static str,
    note_in_zone_under: &'static str,
    note_in_zone_reclaim: &'static str,
) -> (PullbackResult, &'static str) {
    if breakout.pullback_extreme <= 0.0 {
        let note = if current_price <= breakout.level.price {
            note_in_zone_under
        } else {
            note_in_zone_reclaim
        };
        return (PullbackResult::InZone, note);
    }
    let bounce = (current_price - breakout.pullback_extreme) / breakout.pullback_extreme.max(1e-12);
    if bounce > min_bounce_pct {
        let note = if current_price <= breakout.level.price {
            note_ready_under
        } else {
            note_ready_reclaim
        };
        return (PullbackResult::Ready, note);
    }
    let note = if current_price <= breakout.level.price {
        note_in_zone_under
    } else {
        note_in_zone_reclaim
    };
    (PullbackResult::InZone, note)
}

/// Short: симметрично long — отскок в `[zone_low, L)` после `pullback_started` (reclaim снизу).
#[inline]
fn short_pullback_bounce_result(
    breakout: &PendingBreakout,
    current_price: f64,
    min_bounce_pct: f64,
    note_ready_under: &'static str,
    note_ready_reclaim: &'static str,
    note_in_zone_under: &'static str,
    note_in_zone_reclaim: &'static str,
) -> (PullbackResult, &'static str) {
    if breakout.pullback_extreme <= 0.0 {
        let note = if current_price >= breakout.level.price {
            note_in_zone_under
        } else {
            note_in_zone_reclaim
        };
        return (PullbackResult::InZone, note);
    }
    let bounce = (breakout.pullback_extreme - current_price) / breakout.pullback_extreme.max(1e-12);
    if bounce > min_bounce_pct {
        let note = if current_price >= breakout.level.price {
            note_ready_under
        } else {
            note_ready_reclaim
        };
        return (PullbackResult::Ready, note);
    }
    let note = if current_price >= breakout.level.price {
        note_in_zone_under
    } else {
        note_in_zone_reclaim
    };
    (PullbackResult::InZone, note)
}

pub fn check_pullback_entry_with_detail(
    breakout: &PendingBreakout,
    current_price: f64,
    current_ts_ms: u64,
    pullback_zone_pct: f64,
    max_pullback_time_ms: u64,
    min_bounce_pct: f64,
) -> (PullbackResult, &'static str) {
    let age_ms = current_ts_ms.saturating_sub(breakout.breakout_ts_ms);
    if age_ms > max_pullback_time_ms {
        return (PullbackResult::Expired, "expired_max_pullback_time_ms");
    }
    let l = breakout.level.price;
    let zone_low = l * (1.0 - pullback_zone_pct);
    let zone_high = l * (1.0 + pullback_zone_pct);
    if breakout.direction_long {
        if current_price < zone_low {
            return (PullbackResult::Failed, "failed_long_price_below_zone_low");
        }
        if current_price >= zone_low && current_price <= l {
            return long_pullback_bounce_result(
                breakout,
                current_price,
                min_bounce_pct,
                "ready_long_bounce_ok",
                "ready_long_bounce_ok_reclaim",
                "in_zone_long",
                "in_zone_long_reclaim",
            );
        }
        if current_price > l && current_price <= zone_high {
            if breakout.pullback_started {
                return long_pullback_bounce_result(
                    breakout,
                    current_price,
                    min_bounce_pct,
                    "ready_long_bounce_ok",
                    "ready_long_bounce_ok_reclaim",
                    "in_zone_long",
                    "in_zone_long_reclaim",
                );
            }
            return (
                PullbackResult::Waiting,
                "waiting_long_reclaim_pullback_not_started",
            );
        }
        return (
            PullbackResult::Waiting,
            "waiting_long_price_above_zone_high",
        );
    }
    if current_price > zone_high {
        return (PullbackResult::Failed, "failed_short_price_above_zone_high");
    }
    if current_price >= l && current_price <= zone_high {
        return short_pullback_bounce_result(
            breakout,
            current_price,
            min_bounce_pct,
            "ready_short_bounce_ok",
            "ready_short_bounce_ok_reclaim",
            "in_zone_short",
            "in_zone_short_reclaim",
        );
    }
    if current_price >= zone_low && current_price < l {
        if breakout.pullback_started {
            return short_pullback_bounce_result(
                breakout,
                current_price,
                min_bounce_pct,
                "ready_short_bounce_ok",
                "ready_short_bounce_ok_reclaim",
                "in_zone_short",
                "in_zone_short_reclaim",
            );
        }
        return (
            PullbackResult::Waiting,
            "waiting_short_reclaim_pullback_not_started",
        );
    }
    (
        PullbackResult::Waiting,
        "waiting_short_price_below_zone_low",
    )
}

pub fn check_pullback_entry(
    breakout: &PendingBreakout,
    current_price: f64,
    current_ts_ms: u64,
    pullback_zone_pct: f64,
    max_pullback_time_ms: u64,
    min_bounce_pct: f64,
) -> PullbackResult {
    check_pullback_entry_with_detail(
        breakout,
        current_price,
        current_ts_ms,
        pullback_zone_pct,
        max_pullback_time_ms,
        min_bounce_pct,
    )
    .0
}

/// Тот же гейт OBI, что в `strategy_thread` для MOMENTUM_V2: long — `obi > min_long`; short — `obi < -min_short`.
#[inline]
pub fn obi_passes_momentum_v2_entry_gate(
    obi: f64,
    direction_long: bool,
    min_long: f64,
    min_short: f64,
) -> bool {
    if direction_long {
        obi > min_long
    } else {
        obi < -min_short
    }
}

/// Метка времени (ms) начала UTC-сессии 00:00 / 08:00 / 16:00.
pub fn session_boundary_ms(ts_ms: u64) -> u64 {
    let secs = ts_ms / 1000;
    let day_start = (secs / 86_400) * 86_400;
    let hour_in_day = ((secs - day_start) / 3600) % 24;
    let h0 = match hour_in_day {
        0..=7 => 0u64,
        8..=15 => 8,
        _ => 16,
    };
    (day_start + h0 * 3600) * 1000
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn obi_08_passes_long_gate_at_06() {
        assert!(obi_passes_momentum_v2_entry_gate(0.8, true, 0.6, 0.6));
    }

    #[test]
    fn obi_neg_08_passes_short_gate_at_06() {
        assert!(obi_passes_momentum_v2_entry_gate(-0.8, false, 0.6, 0.6));
    }

    #[test]
    fn obi_05_fails_long_gate_at_06() {
        assert!(!obi_passes_momentum_v2_entry_gate(0.5, true, 0.6, 0.6));
    }

    #[test]
    fn m2_obi_adaptive_below_floor_clamps() {
        let o = momentum_v2_resolve_obi_thresholds(
            true,
            Some(0.02),
            1.0,
            0.05,
            0.05,
            0.035,
            0.035,
            0.08,
            0.08,
        )
        .expect("some");
        assert_eq!(o.thr_long, 0.035);
        assert_eq!(o.thr_short, 0.035);
        assert_eq!(o.source, MomentumV2ObiThrSource::Adaptive);
        assert_eq!(o.raw_adaptive, Some(0.02));
    }

    #[test]
    fn m2_obi_adaptive_inside_range_unchanged() {
        let o = momentum_v2_resolve_obi_thresholds(
            true,
            Some(0.1),
            0.47,
            0.05,
            0.05,
            0.035,
            0.035,
            0.08,
            0.08,
        )
        .expect("some");
        assert!((o.thr_long - 0.047).abs() < 1e-9);
        assert!((o.thr_short - 0.047).abs() < 1e-9);
        assert_eq!(o.source, MomentumV2ObiThrSource::Adaptive);
    }

    #[test]
    fn m2_obi_adaptive_above_ceiling_clamps() {
        let o = momentum_v2_resolve_obi_thresholds(
            true,
            Some(0.2),
            0.55,
            0.05,
            0.05,
            0.035,
            0.035,
            0.08,
            0.08,
        )
        .expect("some");
        assert_eq!(o.thr_long, 0.08);
        assert_eq!(o.thr_short, 0.08);
        assert_eq!(o.source, MomentumV2ObiThrSource::Adaptive);
    }

    #[test]
    fn m2_obi_adaptive_unavailable_uses_fixed_fallback() {
        let o = momentum_v2_resolve_obi_thresholds(
            true, None, 0.44, 0.05, 0.06, 0.035, 0.035, 0.08, 0.08,
        )
        .expect("some");
        assert_eq!(o.thr_long, 0.05);
        assert_eq!(o.thr_short, 0.06);
        assert_eq!(o.source, MomentumV2ObiThrSource::AdaptiveFallbackFixed);
        assert!(o.raw_adaptive.is_none());
    }

    #[test]
    fn m2_obi_adaptive_mean_below_warmup_uses_fixed_fallback() {
        let o = momentum_v2_resolve_obi_thresholds(
            true,
            Some(5e-5),
            0.44,
            0.05,
            0.05,
            0.035,
            0.035,
            0.08,
            0.08,
        )
        .expect("some");
        assert_eq!(o.thr_long, 0.05);
        assert_eq!(o.source, MomentumV2ObiThrSource::AdaptiveFallbackFixed);
    }

    #[test]
    fn m2_obi_adaptive_long_short_symmetric_equal_bounds() {
        let o = momentum_v2_resolve_obi_thresholds(
            true,
            Some(0.1),
            0.5,
            0.05,
            0.05,
            0.04,
            0.04,
            0.09,
            0.09,
        )
        .expect("some");
        assert_eq!(o.thr_long, o.thr_short);
        assert!((o.thr_long - 0.05).abs() < 1e-9);
    }

    #[test]
    fn m2_obi_fixed_mode_ignores_adaptive_mean() {
        let o = momentum_v2_resolve_obi_thresholds(
            false,
            Some(0.99),
            0.5,
            0.07,
            0.07,
            0.035,
            0.035,
            0.08,
            0.08,
        )
        .expect("some");
        assert_eq!(o.thr_long, 0.07);
        assert_eq!(o.thr_short, 0.07);
        assert_eq!(o.source, MomentumV2ObiThrSource::Fixed);
    }

    #[test]
    fn round_number_levels_btc() {
        let levels = find_round_number_levels(45_000.0, 0.05);
        assert!(levels.contains(&44_000.0));
        assert!(!levels.contains(&45_000.0));
        assert!(levels.contains(&46_000.0));
    }

    #[test]
    fn breakout_long_with_volume() {
        assert!(check_breakout(100.0, true, 99.5, 100.5, 200.0, 100.0, 1.5));
    }

    #[test]
    fn eval_breakout_gate_matches_check_breakout() {
        let tuples = [
            (100.0, true, 99.5, 100.5, 200.0, 100.0, 1.5_f64),
            (100.0, true, 99.5, 100.5, 130.0, 100.0, 1.5),
            (100.0, false, 100.6, 99.4, 200.0, 100.0, 1.5),
            (100.0, true, 100.0, 100.0, 200.0, 100.0, 0.0),
        ];
        for (lp, dl, pc, cc, cv, av, mvr) in tuples {
            let g = eval_breakout_gate(lp, dl, pc, cc, cv, av, mvr);
            assert_eq!(
                g.geom_ok && g.volume_ok,
                check_breakout(lp, dl, pc, cc, cv, av, mvr),
                "gate vs check lp={} dl={}",
                lp,
                dl
            );
        }
    }

    #[test]
    fn breakout_fails_low_volume() {
        assert!(!check_breakout(100.0, true, 99.5, 100.5, 130.0, 100.0, 1.5));
    }

    #[test]
    fn breakout_diag_agg_take_and_format_5m_line() {
        let agg = MomentumV2BreakoutDiagAgg::default();
        let s1 = BreakoutDiag1mScanResult {
            levels_checked: 10,
            near_volume_fail: 3,
            near_geom_prev_side: 1,
            near_geom_close_buf: 2,
            near_geom_far: 1,
            vol_pass_checks: 4,
            vol_fail_checks: 6,
            best_vol_fail: None,
            best_geom_near: None,
        };
        agg.apply_1m_scan(&s1, Some(1.25), 1.5);
        let s2 = BreakoutDiag1mScanResult {
            levels_checked: 10,
            near_volume_fail: 1,
            near_geom_prev_side: 0,
            near_geom_close_buf: 1,
            near_geom_far: 0,
            vol_pass_checks: 5,
            vol_fail_checks: 5,
            best_vol_fail: None,
            best_geom_near: None,
        };
        agg.apply_1m_scan(&s2, Some(0.8), 1.5);
        agg.record_breakout_success();
        agg.record_pullback_in_zone_latency(12_000);
        agg.record_pullback_ready_latency(45_000);
        let snap = agg.take_snapshot();
        assert_eq!(snap.levels_closed_1m, 2);
        assert_eq!(snap.levels_checked_total, 20);
        assert_eq!(snap.near_volume_fail, 4);
        assert_eq!(snap.near_geom_prev_side, 1);
        assert_eq!(snap.near_geom_close_buf, 3);
        assert_eq!(snap.near_geom_far, 1);
        assert_eq!(snap.near_total_checks(), 9);
        assert_eq!(snap.breakout_success, 1);
        assert_eq!(snap.vol_ratio_samples, 2);
        assert_eq!(snap.candles_with_near, 2);
        assert_eq!(snap.candles_vol_pass, 0);
        assert_eq!(snap.candles_vol_fail, 2);
        assert_eq!(snap.gate_vol_pass_checks, 9);
        assert_eq!(snap.gate_vol_fail_checks, 11);
        assert_eq!(snap.pb_in_zone_lat_n, 1);
        assert_eq!(snap.pb_ready_lat_n, 1);
        let mut pb = HashMap::new();
        pb.insert("breakout".to_string(), 2u64);
        pb.insert("in_zone".to_string(), 1u64);
        pb.insert("pullback_ready".to_string(), 1u64);
        let line = MomentumV2BreakoutDiagAgg::format_5m_line(&snap, Some(&pb));
        assert!(line.starts_with("[MOMENTUM_V2_DIAG_STATS]"));
        assert!(line.contains("levels_closed_1m=2"));
        assert!(line.contains("levels_checked_total=20"));
        assert!(line.contains("near_total=9"));
        assert!(line.contains("breakout_success=1"));
        assert!(line.contains("funnel_breakout=2"));
        assert!(line.contains("candles_with_near=2"));
        let snap2 = agg.take_snapshot();
        assert_eq!(snap2.levels_closed_1m, 0);
    }

    #[test]
    fn entry_tail_agg_take_and_format_5m_line() {
        let agg = MomentumV2EntryTailAgg::default();
        agg.record_ready_total();
        agg.record_ready_total();
        agg.record_entry_eval_pass();
        agg.record_block_filter_d_bucket(MomentumV2FilterDDiag::Obi);
        agg.record_block_filter_d_bucket(MomentumV2FilterDDiag::Spread);
        agg.record_block_filter_d_bucket(MomentumV2FilterDDiag::Spread);
        agg.record_block_filter_d_bucket(MomentumV2FilterDDiag::AdverseSelection);
        agg.record_send_attempt();
        agg.record_ioc_fill();
        agg.record_m2_fill_telemetry(12.5, 80);
        let snap = agg.take_snapshot();
        let line = MomentumV2EntryTailAgg::format_5m_line(&snap);
        assert!(line.starts_with("[MOMENTUM_V2_ENTRY_TAIL_STATS]"));
        assert!(line.contains("ready_total=2"));
        assert!(line.contains("entry_eval_pass=1"));
        assert!(line.contains("block_filter_d=4"));
        assert!(line.contains("d_flat=0"));
        assert!(line.contains("d_obi=1"));
        assert!(line.contains("d_sess=0"));
        assert!(line.contains("d_adv=1"));
        assert!(line.contains("d_spr=2"));
        assert!(line.contains("d_liq=0"));
        assert!(line.contains("d_cd=0"));
        assert!(line.contains("d_ll=0"));
        assert!(line.contains("d_br=0"));
        assert!(line.contains("d_ev=0"));
        assert!(line.contains("d_oth=0"));
        assert!(line.contains("send_attempt=1"));
        assert!(line.contains("ioc_fill=1"));
        assert!(line.contains("ioc_no_fill_market=0"));
        assert!(line.contains("avg_slippage_bps=12.5000"));
        assert!(line.contains("avg_entry_to_fill_ms=80.0"));
        assert!(line.contains("entry_pass_per_ready=0.500000"));
        assert!(line.contains("fill_per_send=1.000000"));
    }

    #[test]
    fn entry_funnel_counters_increment_and_snapshot_resets() {
        let agg = MomentumV2EntryTailAgg::default();
        for _ in 0..10 {
            agg.record_ready_total();
        }
        agg.record_timing_fail_stale();
        agg.record_timing_fail_stale();
        agg.record_timing_fail_chase();
        agg.record_block_filter_d_bucket(MomentumV2FilterDDiag::Obi);
        agg.record_block_filter_d_bucket(MomentumV2FilterDDiag::Spread);
        agg.record_block_sizing();
        agg.record_block_depth();
        agg.record_block_depth();
        agg.record_block_distance();
        agg.record_send_attempt();
        agg.record_send_attempt();
        agg.record_send_attempt();
        agg.record_gateway_accept();
        agg.record_gateway_accept();
        agg.record_ioc_no_fill_market();
        agg.record_ioc_no_fill_system();
        agg.record_ioc_fill();

        let snap = agg.take_snapshot();
        assert_eq!(snap.ready_total, 10);
        assert_eq!(snap.timing_fail_stale, 2);
        assert_eq!(snap.timing_fail_chase, 1);
        assert_eq!(snap.block_filter_d, 2);
        assert_eq!(snap.block_sizing, 1);
        assert_eq!(snap.block_depth, 2);
        assert_eq!(snap.block_distance, 1);
        assert_eq!(snap.send_attempt, 3);
        assert_eq!(snap.gateway_accept, 2);
        assert_eq!(snap.ioc_no_fill_market, 1);
        assert_eq!(snap.ioc_no_fill_system, 1);
        assert_eq!(snap.ioc_fill, 1);

        // Reset window: второй snapshot должен быть нулевым.
        let snap2 = agg.take_snapshot();
        assert_eq!(snap2.ready_total, 0);
        assert_eq!(snap2.timing_fail_stale, 0);
        assert_eq!(snap2.timing_fail_chase, 0);
        assert_eq!(snap2.block_filter_d, 0);
        assert_eq!(snap2.send_attempt, 0);
        assert_eq!(snap2.ioc_fill, 0);
    }

    #[test]
    fn entry_funnel_format_emits_tag_and_raw_counters_and_ratios() {
        let snap = MomentumV2EntryTailSnap {
            ready_total: 20,
            timing_fail_stale: 3,
            timing_fail_chase: 2,
            block_filter_d: 4,
            block_sizing: 1,
            block_depth: 2,
            block_distance: 1,
            send_attempt: 10,
            gateway_accept: 8,
            ioc_no_fill_market: 3,
            ioc_no_fill_system: 1,
            ioc_fill: 6,
            ..Default::default()
        };
        let line = MomentumV2EntryTailAgg::format_5m_entry_funnel_line(&snap);
        assert!(line.starts_with("[MOMENTUM_V2_ENTRY_FUNNEL]"));
        assert!(line.contains("ready_total=20"));
        assert!(line.contains("timing_fail_stale=3"));
        assert!(line.contains("timing_fail_chase=2"));
        assert!(line.contains("filter_fail=4"));
        assert!(line.contains("post_eval_fail_sizing=1"));
        assert!(line.contains("post_eval_fail_depth=2"));
        assert!(line.contains("post_eval_fail_distance=1"));
        assert!(line.contains("send_attempt=10"));
        assert!(line.contains("gateway_accept=8"));
        assert!(line.contains("ioc_no_fill=4"), "line={}", line);
        assert!(line.contains("fill_success=6"));
        // ratios: send_rate=10/20=0.5, fill_rate=6/10=0.6, accept_rate=8/10=0.8,
        // timing_fail_rate=(3+2)/20=0.25, filter_fail_rate=4/20=0.2,
        // post_eval_fail_rate=(1+2+1)/20=0.2.
        assert!(line.contains("send_rate=0.500000"));
        assert!(line.contains("fill_rate=0.600000"));
        assert!(line.contains("accept_rate=0.800000"));
        assert!(line.contains("timing_fail_rate=0.250000"));
        assert!(line.contains("filter_fail_rate=0.200000"));
        assert!(line.contains("post_eval_fail_rate=0.200000"));
    }

    #[test]
    fn entry_funnel_zero_counters_do_not_panic_and_ratios_are_zero() {
        let snap = MomentumV2EntryTailSnap::default();
        let line = MomentumV2EntryTailAgg::format_5m_entry_funnel_line(&snap);
        assert!(line.starts_with("[MOMENTUM_V2_ENTRY_FUNNEL]"));
        assert!(line.contains("ready_total=0"));
        assert!(line.contains("send_attempt=0"));
        assert!(line.contains("send_rate=0.000000"));
        assert!(line.contains("fill_rate=0.000000"));
        assert!(line.contains("accept_rate=0.000000"));
        assert!(line.contains("timing_fail_rate=0.000000"));
        assert!(line.contains("filter_fail_rate=0.000000"));
        assert!(line.contains("post_eval_fail_rate=0.000000"));
    }

    #[test]
    fn entry_funnel_safe_ratio_zero_denominator_returns_zero() {
        assert_eq!(safe_ratio(0, 0), 0.0);
        assert_eq!(safe_ratio(5, 0), 0.0);
        assert!((safe_ratio(1, 4) - 0.25).abs() < 1e-12);
        assert!((safe_ratio(3, 6) - 0.5).abs() < 1e-12);
    }

    #[test]
    fn entry_tail_skip_reason_classifies_market_vs_system() {
        assert!(!entry_tail_skip_reason_is_system("ioc_no_fill"));
        assert!(entry_tail_skip_reason_is_system("ioc_no_order_id"));
        assert!(!entry_tail_skip_reason_is_system(
            "maker timeout or cancelled"
        ));
        assert!(entry_tail_skip_reason_is_system("exchange reject: 110001"));
    }

    #[test]
    fn post_fill_agg_take_and_format_5m_line() {
        let agg = MomentumV2PostFillAgg::default();
        agg.record_fill_opened();
        agg.record_fill_opened();
        agg.record_early_adverse_hit();
        agg.record_terminal_close(
            6.0,
            8.0,
            MomentumV2PostFillExitKind::Tp,
            Some(12.5),
            Some(0.5),
            84_200,
        );
        let snap = agg.take_snapshot();
        let line = MomentumV2PostFillAgg::format_5m_line(&snap);
        assert!(line.starts_with("[MOMENTUM_V2_POST_FILL_STATS]"));
        assert!(line.contains("fills=2"));
        assert!(line.contains("closed=1"));
        assert!(line.contains("tp=1"));
    }

    #[test]
    fn post_fill_exit_classification_counts() {
        assert_eq!(
            classify_momentum_v2_exit_v1("TIME_EXIT", false, false, false),
            MomentumV2PostFillExitKind::Timeout
        );
        assert_eq!(
            classify_momentum_v2_exit_v1("MOMENTUM_TIME_STOP", false, false, false),
            MomentumV2PostFillExitKind::Timeout
        );
        assert_eq!(
            classify_momentum_v2_exit_v1("SL", false, false, false),
            MomentumV2PostFillExitKind::Sl
        );
        assert_eq!(
            classify_momentum_v2_exit_v1("EMERGENCY_CLOSE", false, false, false),
            MomentumV2PostFillExitKind::Manual
        );
        assert_eq!(
            classify_momentum_v2_exit_v1("UNKNOWN", true, false, false),
            MomentumV2PostFillExitKind::Tp
        );
    }

    #[test]
    fn post_fill_early_adverse_and_favorable_count_once() {
        let agg = MomentumV2PostFillAgg::default();
        let mut rt = MomentumV2PostFillRuntime::new(0);
        post_fill_update_early(&mut rt, 100, 99.0, 100.0, true, &agg);
        post_fill_update_early(&mut rt, 200, 98.0, 100.0, true, &agg);
        post_fill_update_early(&mut rt, 300, 98.0, 100.0, true, &agg);
        let s = agg.take_snapshot();
        assert_eq!(s.early_adverse_hit, 1);
        let mut rt2 = MomentumV2PostFillRuntime::new(0);
        let agg2 = MomentumV2PostFillAgg::default();
        post_fill_update_early(&mut rt2, 100, 100.6, 100.0, true, &agg2);
        post_fill_update_early(&mut rt2, 200, 101.0, 100.0, true, &agg2);
        let s2 = agg2.take_snapshot();
        assert_eq!(s2.early_favorable_hit, 1);
    }

    #[test]
    fn post_fill_avg_realized_r_pnl_and_hold() {
        let agg = MomentumV2PostFillAgg::default();
        agg.record_terminal_close(
            0.0,
            0.0,
            MomentumV2PostFillExitKind::Sl,
            Some(20.0),
            Some(1.0),
            10_000,
        );
        agg.record_terminal_close(
            0.0,
            0.0,
            MomentumV2PostFillExitKind::Tp,
            Some(-10.0),
            Some(-0.5),
            20_000,
        );
        let snap = agg.take_snapshot();
        let line = MomentumV2PostFillAgg::format_5m_line(&snap);
        assert!(line.contains("closed=2"));
        assert!(line.contains("avg_realized_pnl_usdt=5.0000"));
        assert!(line.contains("avg_hold_ms=15000"));
        assert!(snap.realized_r_n == 2);
    }

    /// Сквозной сценарий как в `strategy_thread`: fill → early window → `classify_momentum_v2_exit_v1` → terminal close.
    fn post_fill_simulate_trade(
        agg: &MomentumV2PostFillAgg,
        entry_ts_ms: u64,
        entry_price: f64,
        dir_long: bool,
        mids_and_times: &[(u64, f64)],
        audit_exit: &str,
        tp0: bool,
        tp1: bool,
        tp2: bool,
        pnl: Option<f64>,
        realized_r: Option<f64>,
        hold_ms: u64,
    ) {
        agg.record_fill_opened();
        let mut rt = MomentumV2PostFillRuntime::new(entry_ts_ms);
        for &(t, mid) in mids_and_times {
            post_fill_update_early(&mut rt, t, mid, entry_price, dir_long, agg);
        }
        let ek = classify_momentum_v2_exit_v1(audit_exit, tp0, tp1, tp2);
        agg.record_terminal_close(
            rt.early_mae_bps,
            rt.early_mfe_bps,
            ek,
            pnl,
            realized_r,
            hold_ms,
        );
    }

    fn assert_post_fill_snap_exit_buckets_eq_closed(s: &MomentumV2PostFillSnap) {
        let sum = s.exit_tp + s.exit_sl + s.exit_timeout + s.exit_manual + s.exit_other;
        assert_eq!(
            sum, s.closed_trades_total,
            "exit_tp+sl+timeout+manual+other must equal closed_trades_total"
        );
    }

    fn assert_post_fill_snap_early_window_n_eq_closed(s: &MomentumV2PostFillSnap) {
        assert_eq!(
            s.early_window_n, s.closed_trades_total,
            "each terminal close records one early-window MAE/MFE sample"
        );
    }

    /// Все закрытия с `Some(finite)` PnL — иначе win/loss/flat не полные.
    fn assert_post_fill_snap_wlf_eq_closed(s: &MomentumV2PostFillSnap) {
        assert_eq!(
            s.win_trades + s.loss_trades + s.flat_trades,
            s.closed_trades_total,
            "win+loss+flat must sum to closed when every close recorded PnL"
        );
    }

    /// Окно, где каждый fill получил ровно один terminal close и у всех есть PnL.
    fn assert_post_fill_snap_hermetic_full_window(s: &MomentumV2PostFillSnap) {
        assert_post_fill_snap_exit_buckets_eq_closed(s);
        assert_post_fill_snap_early_window_n_eq_closed(s);
        assert_post_fill_snap_wlf_eq_closed(s);
        if s.fill_opened_total > 0 {
            assert_eq!(
                s.closed_trades_total, s.fill_opened_total,
                "close_rate 1.0: closed_trades_total must match fill_opened_total"
            );
            assert_eq!(
                s.early_window_n, s.fill_opened_total,
                "when fills==closed, early_window_n matches fill_opened_total"
            );
        }
    }

    #[test]
    fn early_window_boundary_inclusive() {
        let entry_ts = 1_000_000_u64;
        let deadline = entry_ts.saturating_add(M2_POST_FILL_EARLY_WINDOW_MS);
        let agg_in = MomentumV2PostFillAgg::default();
        let mut rt_in = MomentumV2PostFillRuntime::new(entry_ts);
        post_fill_update_early(&mut rt_in, deadline, 99.0, 100.0, true, &agg_in);
        let sin = agg_in.take_snapshot();
        assert_eq!(
            sin.early_adverse_hit, 1,
            "t == entry+EARLY_WINDOW_MS still inside (guard is now_ms > deadline)"
        );

        let agg_out = MomentumV2PostFillAgg::default();
        let mut rt_out = MomentumV2PostFillRuntime::new(entry_ts);
        post_fill_update_early(
            &mut rt_out,
            deadline.saturating_add(1),
            99.0,
            100.0,
            true,
            &agg_out,
        );
        let sout = agg_out.take_snapshot();
        assert_eq!(
            sout.early_adverse_hit, 0,
            "first tick after deadline must not update early window"
        );
    }

    #[test]
    fn early_threshold_boundary_inclusive() {
        let ep = 100.0_f64;
        let thr = M2_POST_FILL_EARLY_BPS_THR;
        // Явные mid, чтобы не упираться в f64 у `ep*(1±thr/10000)`: семантика кода — `>= thr`.
        let mid_adverse_just_above = ep * (1.0 - (thr + 0.01) / 10000.0);
        let agg_a = MomentumV2PostFillAgg::default();
        let mut rt_a = MomentumV2PostFillRuntime::new(0);
        post_fill_update_early(&mut rt_a, 1, mid_adverse_just_above, ep, true, &agg_a);
        let sa = agg_a.take_snapshot();
        assert_eq!(
            sa.early_adverse_hit, 1,
            "adverse_bps > thr (5.01 bps) must hit"
        );

        let mid_adverse_just_below = ep * (1.0 - (thr - 0.01) / 10000.0);
        let agg_b = MomentumV2PostFillAgg::default();
        let mut rt_b = MomentumV2PostFillRuntime::new(0);
        post_fill_update_early(&mut rt_b, 1, mid_adverse_just_below, ep, true, &agg_b);
        let sb = agg_b.take_snapshot();
        assert_eq!(
            sb.early_adverse_hit, 0,
            "adverse_bps < thr (4.99 bps) must not hit"
        );

        let mid_fav_just_above = ep * (1.0 + (thr + 0.01) / 10000.0);
        let agg_c = MomentumV2PostFillAgg::default();
        let mut rt_c = MomentumV2PostFillRuntime::new(0);
        post_fill_update_early(&mut rt_c, 1, mid_fav_just_above, ep, true, &agg_c);
        let sc = agg_c.take_snapshot();
        assert_eq!(sc.early_favorable_hit, 1, "favorable_bps > thr must hit");

        let mid_fav_just_below = ep * (1.0 + (thr - 0.01) / 10000.0);
        let agg_d = MomentumV2PostFillAgg::default();
        let mut rt_d = MomentumV2PostFillRuntime::new(0);
        post_fill_update_early(&mut rt_d, 1, mid_fav_just_below, ep, true, &agg_d);
        let sd = agg_d.take_snapshot();
        assert_eq!(
            sd.early_favorable_hit, 0,
            "favorable_bps < thr must not hit"
        );

        // `ep*(1-thr/10000)` в f64 часто даёт чуть меньше thr bps — без хита (семантика остаётся `>=` в коде).
        let mid_on_thr = ep * (1.0 - thr / 10000.0);
        let adverse_on_formula = (ep - mid_on_thr) / ep * 10000.0;
        assert!(
            adverse_on_formula < thr,
            "sanity: fp mid lands slightly inside no-hit side; got {} bps",
            adverse_on_formula
        );
        let agg_e = MomentumV2PostFillAgg::default();
        let mut rt_e = MomentumV2PostFillRuntime::new(0);
        post_fill_update_early(&mut rt_e, 1, mid_on_thr, ep, true, &agg_e);
        let se = agg_e.take_snapshot();
        assert_eq!(se.early_adverse_hit, 0);
    }

    /// Много тиков стакана после одного логического fill — один `fill_opened_total`.
    #[test]
    fn post_fill_partial_fills_single_opened() {
        let agg = MomentumV2PostFillAgg::default();
        agg.record_fill_opened();
        let mut rt = MomentumV2PostFillRuntime::new(0);
        for t in 0u64..50 {
            post_fill_update_early(&mut rt, t, 99.7, 100.0, true, &agg);
        }
        let ek = classify_momentum_v2_exit_v1("STOP_LOSS", false, false, false);
        agg.record_terminal_close(
            rt.early_mae_bps,
            rt.early_mfe_bps,
            ek,
            Some(-2.0),
            Some(-0.2),
            3_000,
        );
        let s = agg.take_snapshot();
        assert_eq!(s.fill_opened_total, 1);
        assert_post_fill_snap_hermetic_full_window(&s);
    }

    /// Два `record_fill_opened` при одном закрытии — ломает паритет fills/closed (антимодель для IOC partials).
    #[test]
    fn post_fill_double_fill_opened_breaks_fill_close_parity() {
        let agg = MomentumV2PostFillAgg::default();
        agg.record_fill_opened();
        agg.record_fill_opened();
        let mut rt = MomentumV2PostFillRuntime::new(0);
        post_fill_update_early(&mut rt, 1, 99.0, 100.0, true, &agg);
        let ek = classify_momentum_v2_exit_v1("STOP_LOSS", false, false, false);
        agg.record_terminal_close(
            rt.early_mae_bps,
            rt.early_mfe_bps,
            ek,
            Some(-1.0),
            None,
            1_000,
        );
        let s = agg.take_snapshot();
        assert_eq!(s.fill_opened_total, 2);
        assert_eq!(s.closed_trades_total, 1);
        assert_post_fill_snap_exit_buckets_eq_closed(&s);
        assert_post_fill_snap_early_window_n_eq_closed(&s);
        assert_ne!(
            s.fill_opened_total, s.closed_trades_total,
            "strategy must call record_fill_opened once per logical position open"
        );
    }

    #[test]
    fn post_fill_state_reset_between_trades() {
        let agg = MomentumV2PostFillAgg::default();
        post_fill_simulate_trade(
            &agg,
            0,
            100.0,
            true,
            &[(500, 99.4)],
            "STOP_LOSS",
            false,
            false,
            false,
            Some(-1.0),
            None,
            5_000,
        );
        post_fill_simulate_trade(
            &agg,
            50_000,
            100.0,
            true,
            &[(50_500, 99.3)],
            "STOP_LOSS",
            false,
            false,
            false,
            Some(-2.0),
            None,
            8_000,
        );
        let s = agg.take_snapshot();
        assert_eq!(
            s.early_adverse_hit, 2,
            "fresh runtime per trade → two early hits"
        );
        assert_post_fill_snap_hermetic_full_window(&s);
    }

    /// Без нового `MomentumV2PostFillRuntime` вторая сделка не шлёт второй early hit — документирует необходимость сброса в проде.
    #[test]
    fn post_fill_stale_runtime_suppresses_second_early_adverse() {
        let agg = MomentumV2PostFillAgg::default();
        agg.record_fill_opened();
        let mut rt = MomentumV2PostFillRuntime::new(0);
        post_fill_update_early(&mut rt, 100, 99.0, 100.0, true, &agg);
        let ek = classify_momentum_v2_exit_v1("STOP_LOSS", false, false, false);
        agg.record_terminal_close(
            rt.early_mae_bps,
            rt.early_mfe_bps,
            ek,
            Some(-1.0),
            None,
            1_000,
        );
        agg.record_fill_opened();
        post_fill_update_early(&mut rt, 200, 97.0, 100.0, true, &agg);
        let ek2 = classify_momentum_v2_exit_v1("STOP_LOSS", false, false, false);
        agg.record_terminal_close(
            rt.early_mae_bps,
            rt.early_mfe_bps,
            ek2,
            Some(-3.0),
            None,
            2_000,
        );
        let s = agg.take_snapshot();
        assert_eq!(s.fill_opened_total, 2);
        assert_eq!(s.closed_trades_total, 2);
        assert_eq!(
            s.early_adverse_hit, 1,
            "reused rt keeps early_adverse_sent; second trade undercounts early adverse"
        );
        assert_post_fill_snap_exit_buckets_eq_closed(&s);
        assert_post_fill_snap_early_window_n_eq_closed(&s);
    }

    #[test]
    fn post_fill_lifecycle_fill_early_adverse_then_sl() {
        let agg = MomentumV2PostFillAgg::default();
        post_fill_simulate_trade(
            &agg,
            0,
            100.0,
            true,
            &[(500, 99.4)],
            "STOP_LOSS",
            false,
            false,
            false,
            Some(-8.0),
            Some(-1.0),
            12_000,
        );
        let s = agg.take_snapshot();
        assert_eq!(s.fill_opened_total, 1, "one fill_opened");
        assert_eq!(s.closed_trades_total, 1);
        assert_eq!(s.exit_sl, 1);
        assert_eq!(s.exit_tp, 0);
        assert_eq!(s.early_adverse_hit, 1);
        assert_eq!(s.early_favorable_hit, 0);
        assert_eq!(s.loss_trades, 1);
        assert_post_fill_snap_hermetic_full_window(&s);
        let line = MomentumV2PostFillAgg::format_5m_line(&s);
        assert!(line.contains("close_rate=1.000"));
        assert!(line.contains("sl_rate=1.000"));
    }

    #[test]
    fn post_fill_lifecycle_fill_early_favorable_then_tp() {
        let agg = MomentumV2PostFillAgg::default();
        post_fill_simulate_trade(
            &agg,
            0,
            100.0,
            true,
            &[(200, 100.6)],
            "",
            false,
            true,
            false,
            Some(15.0),
            Some(0.75),
            90_000,
        );
        let s = agg.take_snapshot();
        assert_eq!(s.fill_opened_total, 1);
        assert_eq!(s.closed_trades_total, 1);
        assert_eq!(s.exit_tp, 1);
        assert_eq!(s.exit_sl, 0);
        assert_eq!(s.early_favorable_hit, 1);
        assert_eq!(s.early_adverse_hit, 0);
        assert_eq!(s.win_trades, 1);
        assert_post_fill_snap_hermetic_full_window(&s);
    }

    #[test]
    fn post_fill_lifecycle_fill_timeout_flat_early() {
        let agg = MomentumV2PostFillAgg::default();
        post_fill_simulate_trade(
            &agg,
            0,
            100.0,
            true,
            &[(1_000, 100.0), (2_000, 100.02)],
            "MOMENTUM_TIME_STOP",
            false,
            false,
            false,
            Some(-0.02),
            None,
            600_000,
        );
        let s = agg.take_snapshot();
        assert_eq!(s.fill_opened_total, 1);
        assert_eq!(s.exit_timeout, 1);
        assert_eq!(s.early_adverse_hit, 0);
        assert_eq!(s.early_favorable_hit, 0);
        assert_eq!(s.realized_r_n, 0);
        assert_post_fill_snap_hermetic_full_window(&s);
    }

    #[test]
    fn post_fill_lifecycle_fill_manual_and_other() {
        let agg = MomentumV2PostFillAgg::default();
        post_fill_simulate_trade(
            &agg,
            0,
            50.0,
            false,
            &[(100, 50.0)],
            "OPERATOR_FLAT",
            false,
            false,
            false,
            Some(0.0),
            None,
            5_000,
        );
        post_fill_simulate_trade(
            &agg,
            10_000,
            200.0,
            true,
            &[(10_100, 200.0)],
            "REGIME_FLIP",
            false,
            false,
            false,
            Some(1.5),
            Some(0.1),
            8_000,
        );
        let s = agg.take_snapshot();
        assert_eq!(s.fill_opened_total, 2);
        assert_eq!(s.closed_trades_total, 2);
        assert_eq!(s.exit_manual, 1);
        assert_eq!(s.exit_other, 1);
        assert_eq!(s.flat_trades, 1);
        assert_eq!(s.win_trades, 1);
        assert_post_fill_snap_hermetic_full_window(&s);
    }

    /// Четыре разных исхода в одном 5m-окне: счётчики и доли в строке согласованы.
    #[test]
    fn post_fill_lifecycle_four_exits_one_window() {
        let agg = MomentumV2PostFillAgg::default();
        post_fill_simulate_trade(
            &agg,
            0,
            100.0,
            true,
            &[(100, 99.0)],
            "STOP_LOSS",
            false,
            false,
            false,
            Some(-1.0),
            None,
            10_000,
        );
        post_fill_simulate_trade(
            &agg,
            20_000,
            100.0,
            true,
            &[(20_100, 101.0)],
            "TP_LADDER",
            true,
            false,
            false,
            Some(2.0),
            Some(0.2),
            20_000,
        );
        post_fill_simulate_trade(
            &agg,
            40_000,
            100.0,
            true,
            &[(40_050, 100.0)],
            "TIME_EXIT",
            false,
            false,
            false,
            Some(0.0),
            None,
            300_000,
        );
        post_fill_simulate_trade(
            &agg,
            60_000,
            100.0,
            true,
            &[(60_010, 100.0)],
            "EMERGENCY",
            false,
            false,
            false,
            Some(-0.5),
            None,
            1_000,
        );
        let s = agg.take_snapshot();
        assert_eq!(s.fill_opened_total, 4);
        assert_eq!(s.closed_trades_total, 4);
        assert_eq!(s.exit_sl, 1);
        assert_eq!(s.exit_tp, 1);
        assert_eq!(s.exit_timeout, 1);
        assert_eq!(s.exit_manual, 1);
        assert_eq!(s.exit_other, 0);
        assert_post_fill_snap_hermetic_full_window(&s);
        let line = MomentumV2PostFillAgg::format_5m_line(&s);
        assert!(line.contains("fills=4"));
        assert!(line.contains("closed=4"));
        assert!(line.contains("close_rate=1.000"));
        assert!(line.contains("tp_rate=0.250"));
        assert!(line.contains("sl_rate=0.250"));
        assert!(line.contains("timeout_rate=0.250"));
        assert!(line.contains("manual_rate=0.250"));
    }

    #[test]
    fn m2_initial_risk_usdt_long_short() {
        let r = m2_initial_risk_usdt(100.0, 99.0, 2.0, 1.0, true).unwrap();
        assert!((r - 2.0).abs() < 1e-9);
        let r2 = m2_initial_risk_usdt(100.0, 101.0, 2.0, 1.0, false).unwrap();
        assert!((r2 - 2.0).abs() < 1e-9);
    }

    #[test]
    fn geom_fail_subcategory_long_prev_side() {
        assert_eq!(
            geom_fail_subcategory(true, 100.0, 100.0, 99.0),
            GeomFailSub::PrevSide
        );
    }

    #[test]
    fn geom_fail_subcategory_long_far_vs_close() {
        assert_eq!(
            geom_fail_subcategory(true, 100.0, 99.0, 94.0),
            GeomFailSub::Far
        );
        // Порог «далеко»: close < 100×(1-0.005)=99.5 → Far; 99.7 в полосе у уровня.
        assert_eq!(
            geom_fail_subcategory(true, 100.0, 99.0, 99.7),
            GeomFailSub::CloseBuf
        );
    }

    #[test]
    fn pullback_ready_long() {
        let breakout = PendingBreakout {
            level: KeyLevel {
                price: 100.0,
                level_type: LevelType::RoundNumber,
                strength: 0.8,
                created_at_ms: 0,
                touches: 2,
            },
            direction_long: true,
            breakout_price: 100.5,
            breakout_ts_ms: 0,
            breakout_volume: 200.0,
            avg_volume: 100.0,
            pullback_extreme: 99.82,
            pullback_started: true,
            confirmed: false,
            first_in_zone_ts_ms: 0,
            pullback_ready_ts_ms: 0,
            entry_tail_ready_counted: false,
            impulse_bar_ohlc: None,
            obi_at_impulse: None,
        };
        let result = check_pullback_entry(&breakout, 99.95, 600_000, 0.003, 900_000, 0.001);
        assert_eq!(result, PullbackResult::Ready);
    }

    /// Синтетика: long — старт выше зоны (Waiting), затем вход в зону с зафиксированным экстремумом отката и отскок → Ready.
    #[test]
    fn synthetic_long_breakout_pullback_bounce_ready() {
        let breakout = PendingBreakout {
            level: KeyLevel {
                price: 100.0,
                level_type: LevelType::RoundNumber,
                strength: 0.8,
                created_at_ms: 0,
                touches: 0,
            },
            direction_long: true,
            breakout_price: 100.6,
            breakout_ts_ms: 1_000,
            breakout_volume: 200.0,
            avg_volume: 100.0,
            pullback_extreme: 99.72,
            pullback_started: true,
            confirmed: false,
            first_in_zone_ts_ms: 0,
            pullback_ready_ts_ms: 0,
            entry_tail_ready_counted: false,
            impulse_bar_ohlc: None,
            obi_at_impulse: None,
        };
        let zone = 0.003_f64;
        let ts = 5_000;
        assert_eq!(
            check_pullback_entry(&breakout, 101.0, ts, zone, 900_000, 0.001),
            PullbackResult::Waiting
        );
        let in_zone_px = 99.88;
        assert!(
            in_zone_px >= 100.0 * (1.0 - zone) && in_zone_px <= 100.0,
            "price must lie in long pullback band [L(1-z), L]"
        );
        let r = check_pullback_entry(&breakout, in_zone_px, ts, zone, 900_000, 0.001);
        assert_eq!(r, PullbackResult::Ready);
    }

    /// После Ready тот же breakout с ценой ниже zone_low → Failed (симулирует сброс pending до ENTRY).
    #[test]
    fn long_ready_then_price_drops_failed_before_entry() {
        let breakout = PendingBreakout {
            level: KeyLevel {
                price: 100.0,
                level_type: LevelType::RoundNumber,
                strength: 0.8,
                created_at_ms: 0,
                touches: 0,
            },
            direction_long: true,
            breakout_price: 100.55,
            breakout_ts_ms: 1_000,
            breakout_volume: 200.0,
            avg_volume: 100.0,
            pullback_extreme: 99.75,
            pullback_started: true,
            confirmed: true,
            first_in_zone_ts_ms: 0,
            pullback_ready_ts_ms: 0,
            entry_tail_ready_counted: false,
            impulse_bar_ohlc: None,
            obi_at_impulse: None,
        };
        let zone = 0.003_f64;
        let ts = 10_000;
        assert_eq!(
            check_pullback_entry(&breakout, 99.88, ts, zone, 900_000, 0.001),
            PullbackResult::Ready
        );
        let below = 100.0 * (1.0 - zone) - 0.01;
        assert_eq!(
            check_pullback_entry(&breakout, below, ts, zone, 900_000, 0.001),
            PullbackResult::Failed
        );
    }

    /// Long: цена выше уровня L, но в [L, zone_high] — после `pullback_started` отскок от минимума даёт Ready (reclaim).
    #[test]
    fn long_ready_when_price_reclaims_above_level_within_zone_high() {
        let level = 100.0_f64;
        let z = 0.003;
        let breakout = PendingBreakout {
            level: KeyLevel {
                price: level,
                level_type: LevelType::RoundNumber,
                strength: 0.8,
                created_at_ms: 0,
                touches: 0,
            },
            direction_long: true,
            breakout_price: 100.6,
            breakout_ts_ms: 1_000,
            breakout_volume: 200.0,
            avg_volume: 100.0,
            pullback_extreme: 99.85,
            pullback_started: true,
            confirmed: false,
            first_in_zone_ts_ms: 0,
            pullback_ready_ts_ms: 0,
            entry_tail_ready_counted: false,
            impulse_bar_ohlc: None,
            obi_at_impulse: None,
        };
        let reclaim_px = 100.02;
        assert!(
            reclaim_px > level && reclaim_px <= level * (1.0 + z),
            "reclaim band (L, zone_high]"
        );
        let (r, note) =
            check_pullback_entry_with_detail(&breakout, reclaim_px, 50_000, z, 900_000, 0.00025);
        assert_eq!(r, PullbackResult::Ready);
        assert_eq!(note, "ready_long_bounce_ok_reclaim");
    }

    /// Long: в reclaim-полосе без `pullback_started` — только Waiting (не InZone/Ready).
    #[test]
    fn long_reclaim_without_pullback_started_is_waiting() {
        let breakout = PendingBreakout {
            level: KeyLevel {
                price: 100.0,
                level_type: LevelType::RoundNumber,
                strength: 0.8,
                created_at_ms: 0,
                touches: 0,
            },
            direction_long: true,
            breakout_price: 100.6,
            breakout_ts_ms: 1_000,
            breakout_volume: 200.0,
            avg_volume: 100.0,
            pullback_extreme: 99.85,
            pullback_started: false,
            confirmed: false,
            first_in_zone_ts_ms: 0,
            pullback_ready_ts_ms: 0,
            entry_tail_ready_counted: false,
            impulse_bar_ohlc: None,
            obi_at_impulse: None,
        };
        let (r, note) =
            check_pullback_entry_with_detail(&breakout, 100.02, 50_000, 0.003, 900_000, 0.00025);
        assert_eq!(r, PullbackResult::Waiting);
        assert_eq!(note, "waiting_long_reclaim_pullback_not_started");
    }

    /// Short: цена ниже L, но ≥ zone_low — после `pullback_started` отскок вверх даёт Ready (reclaim).
    #[test]
    fn short_ready_when_price_reclaims_below_level_within_zone_low() {
        let level = 200.0_f64;
        let z = 0.003;
        let breakout = PendingBreakout {
            level: KeyLevel {
                price: level,
                level_type: LevelType::RoundNumber,
                strength: 0.8,
                created_at_ms: 0,
                touches: 0,
            },
            direction_long: false,
            breakout_price: 199.4,
            breakout_ts_ms: 1_000,
            breakout_volume: 200.0,
            avg_volume: 100.0,
            pullback_extreme: 200.45,
            pullback_started: true,
            confirmed: false,
            first_in_zone_ts_ms: 0,
            pullback_ready_ts_ms: 0,
            entry_tail_ready_counted: false,
            impulse_bar_ohlc: None,
            obi_at_impulse: None,
        };
        let reclaim_px = 199.92;
        assert!(
            reclaim_px < level && reclaim_px >= level * (1.0 - z),
            "short reclaim [zone_low, L)"
        );
        let (r, note) =
            check_pullback_entry_with_detail(&breakout, reclaim_px, 50_000, z, 900_000, 0.00025);
        assert_eq!(r, PullbackResult::Ready);
        assert_eq!(note, "ready_short_bounce_ok_reclaim");
    }

    /// Long: в зоне под уровнем почти достаточный bounce, затем уход ниже zone_low → fail (fail раньше ready на другом тике).
    #[test]
    fn long_in_zone_near_bounce_then_fail_below_zone_low() {
        let z = 0.003_f64;
        let l = 100.0;
        let breakout = PendingBreakout {
            level: KeyLevel {
                price: l,
                level_type: LevelType::RoundNumber,
                strength: 0.8,
                created_at_ms: 0,
                touches: 0,
            },
            direction_long: true,
            breakout_price: 100.55,
            breakout_ts_ms: 1_000,
            breakout_volume: 200.0,
            avg_volume: 100.0,
            pullback_extreme: 99.75,
            pullback_started: true,
            confirmed: false,
            first_in_zone_ts_ms: 0,
            pullback_ready_ts_ms: 0,
            entry_tail_ready_counted: false,
            impulse_bar_ohlc: None,
            obi_at_impulse: None,
        };
        let min_b = 0.001_f64;
        let almost = 99.849;
        let bounce = (almost - breakout.pullback_extreme) / breakout.pullback_extreme;
        assert!(
            bounce < min_b,
            "not yet ready: bounce={} < min_b={}",
            bounce,
            min_b
        );
        assert_eq!(
            check_pullback_entry(&breakout, almost, 10_000, z, 900_000, min_b),
            PullbackResult::InZone
        );
        let below = l * (1.0 - z) - 0.001;
        assert_eq!(
            check_pullback_entry(&breakout, below, 11_000, z, 900_000, min_b),
            PullbackResult::Failed
        );
    }

    /// Short: выше зоны — Waiting; в зоне с экстремумом сверху и откат вниз — Ready.
    #[test]
    fn synthetic_short_pullback_bounce_ready() {
        let breakout = PendingBreakout {
            level: KeyLevel {
                price: 200.0,
                level_type: LevelType::RoundNumber,
                strength: 0.8,
                created_at_ms: 0,
                touches: 0,
            },
            direction_long: false,
            breakout_price: 199.4,
            breakout_ts_ms: 1_000,
            breakout_volume: 200.0,
            avg_volume: 100.0,
            pullback_extreme: 200.5,
            pullback_started: true,
            confirmed: false,
            first_in_zone_ts_ms: 0,
            pullback_ready_ts_ms: 0,
            entry_tail_ready_counted: false,
            impulse_bar_ohlc: None,
            obi_at_impulse: None,
        };
        let zone = 0.003_f64;
        let ts = 5_000;
        assert_eq!(
            check_pullback_entry(&breakout, 198.5, ts, zone, 900_000, 0.001),
            PullbackResult::Waiting
        );
        let mid_zone = 200.2;
        assert!(
            mid_zone >= 200.0 && mid_zone <= 200.0 * (1.0 + zone),
            "price in short pullback band [L, L(1+z)]"
        );
        assert_eq!(
            check_pullback_entry(&breakout, mid_zone, ts, zone, 900_000, 0.001),
            PullbackResult::Ready
        );
    }

    #[test]
    fn effective_pullback_params_atr_zero_uses_base_only() {
        let (z, b) = effective_pullback_params(0.003, 0.0, 0.001, 0.0, 50.0, 100_000.0, 0.008);
        assert!((z - 0.003).abs() < 1e-12);
        assert!((b - 0.001).abs() < 1e-12);
    }

    #[test]
    fn effective_pullback_params_atr_widens_when_mult_positive() {
        let (z, b) = effective_pullback_params(0.003, 2.0, 0.001, 1.0, 500.0, 100_000.0, 0.008);
        assert!(z > 0.003);
        assert!(b > 0.001);
    }

    #[test]
    fn pullback_agg_5m_snapshot_and_format() {
        let agg = MomentumV2PullbackAgg::default();
        agg.record("breakout");
        agg.record("breakout");
        agg.record("pullback_ready");
        agg.record("in_zone");
        agg.record("expired_max_pullback_time_ms");
        let snap = agg.take_snapshot();
        let line = MomentumV2PullbackAgg::format_5m_line(&snap).expect("line");
        assert!(line.contains("BREAKOUT=2"));
        assert!(line.contains("PULLBACK_READY=1"));
        assert!(line.contains("IN_ZONE_FIRST=1"));
        assert!(line.contains("expired_max_pullback_time_ms=1"));
        assert!(agg.take_snapshot().is_empty());
    }

    #[test]
    fn fix2_m2_stale_signal_age_keeps_pending_breakout() {
        let action =
            momentum_v2_timing_fail_action("MOMENTUM_V2", EntryTimingFailReason::StaleSignalAge);
        assert_eq!(action, TimingFailAction::Skip);
        assert!(!should_clear_pending_breakout_on_timing_fail(
            "MOMENTUM_V2",
            EntryTimingFailReason::StaleSignalAge
        ));
    }

    #[test]
    fn fix2_m2_late_chase_keeps_pending_breakout() {
        let action =
            momentum_v2_timing_fail_action("MOMENTUM_V2", EntryTimingFailReason::LateChase);
        assert_eq!(action, TimingFailAction::Skip);
        assert!(!should_clear_pending_breakout_on_timing_fail(
            "MOMENTUM_V2",
            EntryTimingFailReason::LateChase
        ));
    }

    #[test]
    fn fix2_non_momentum_v2_timing_fail_preserves_legacy() {
        for strat in ["VACUUM", "ABSORPTION", "PREDICTIVE_FLASH", ""] {
            for r in [
                EntryTimingFailReason::StaleSignalAge,
                EntryTimingFailReason::LateChase,
            ] {
                let action = momentum_v2_timing_fail_action(strat, r);
                assert_eq!(
                    action,
                    TimingFailAction::ClearSetup,
                    "strategy={} reason={:?} must keep legacy clear-setup behavior",
                    strat,
                    r
                );
                assert!(
                    should_clear_pending_breakout_on_timing_fail(strat, r),
                    "strategy={} reason={:?} must clear pending_breakout",
                    strat,
                    r
                );
            }
        }
    }

    #[test]
    fn fix2_reason_as_str_matches_existing_log_tags() {
        assert_eq!(
            EntryTimingFailReason::StaleSignalAge.as_str(),
            "stale_signal_age"
        );
        assert_eq!(EntryTimingFailReason::LateChase.as_str(), "late_chase");
    }

    // ----- TASK "FIX MOMENTUM_V2 ENTRY TIMING GATE" ---------------------------------
    // Pure-helper tests для `momentum_v2_is_stale_signal_age`: крайние точки, grace-зона,
    // переполнение и отключённый gate.

    #[test]
    fn task_timing_gate_below_max_is_not_stale() {
        // signal_age_ms < max → не stale (grace не важен).
        assert!(!momentum_v2_is_stale_signal_age(0, 30_000, 250));
        assert!(!momentum_v2_is_stale_signal_age(15_000, 30_000, 250));
        assert!(!momentum_v2_is_stale_signal_age(29_999, 30_000, 250));
    }

    #[test]
    fn task_timing_gate_exactly_at_max_is_not_stale() {
        // signal_age_ms == max → не stale (строгое неравенство в gate).
        assert!(!momentum_v2_is_stale_signal_age(30_000, 30_000, 250));
    }

    #[test]
    fn task_timing_gate_within_grace_is_not_stale() {
        // Production evidence: signal_age_ms ≈ 20020-20100 при max=20000.
        // С grace=250 такие сигналы должны проходить.
        assert!(!momentum_v2_is_stale_signal_age(20_020, 20_000, 250));
        assert!(!momentum_v2_is_stale_signal_age(20_100, 20_000, 250));
        assert!(!momentum_v2_is_stale_signal_age(20_250, 20_000, 250));
        // И при новом дефолте max=30000.
        assert!(!momentum_v2_is_stale_signal_age(30_001, 30_000, 250));
        assert!(!momentum_v2_is_stale_signal_age(30_100, 30_000, 250));
        assert!(!momentum_v2_is_stale_signal_age(30_250, 30_000, 250));
    }

    #[test]
    fn task_timing_gate_above_grace_is_stale() {
        assert!(momentum_v2_is_stale_signal_age(20_251, 20_000, 250));
        assert!(momentum_v2_is_stale_signal_age(30_251, 30_000, 250));
        assert!(momentum_v2_is_stale_signal_age(1_000_000, 30_000, 250));
    }

    #[test]
    fn task_timing_gate_disabled_when_max_is_zero() {
        // `max_signal_age_ms == 0` → gate выключен, grace неважна.
        assert!(!momentum_v2_is_stale_signal_age(0, 0, 0));
        assert!(!momentum_v2_is_stale_signal_age(10_000_000, 0, 250));
        assert!(!momentum_v2_is_stale_signal_age(u64::MAX, 0, 250));
    }

    #[test]
    fn task_timing_gate_zero_grace_matches_legacy_strict_gate() {
        // grace=0 → legacy-поведение: `> max` = stale.
        assert!(!momentum_v2_is_stale_signal_age(30_000, 30_000, 0));
        assert!(momentum_v2_is_stale_signal_age(30_001, 30_000, 0));
    }

    #[test]
    fn task_timing_gate_saturates_on_overflow() {
        // Защита от переполнения: max_signal_age_ms + grace_ms не должно паниковать.
        // `u64::MAX` не stale только если signal_age_ms == u64::MAX? Нет — gate `>` строгий,
        // effective_max = u64::MAX после saturating_add. Значит ничего не > u64::MAX.
        assert!(!momentum_v2_is_stale_signal_age(u64::MAX, u64::MAX, 250));
        assert!(!momentum_v2_is_stale_signal_age(
            u64::MAX - 1,
            u64::MAX - 10,
            100
        ));
    }

    #[test]
    fn task_timing_gate_retry_semantics_preserved_for_m2_stale() {
        // Fix 2 semantics: даже если timing-fail всё-таки случился (за пределами grace),
        // для MOMENTUM_V2 action = Skip и pending_breakout не чистится.
        let action =
            momentum_v2_timing_fail_action("MOMENTUM_V2", EntryTimingFailReason::StaleSignalAge);
        assert_eq!(action, TimingFailAction::Skip);
        assert!(!should_clear_pending_breakout_on_timing_fail(
            "MOMENTUM_V2",
            EntryTimingFailReason::StaleSignalAge
        ));
    }

    #[test]
    fn task_timing_gate_retry_semantics_preserved_for_m2_late_chase() {
        // Fix 2 semantics: late_chase тоже не чистит pending_breakout для MOMENTUM_V2.
        // Подтверждаем отдельно, что grace-зона stale-signal-age не задевает chase-путь.
        let action =
            momentum_v2_timing_fail_action("MOMENTUM_V2", EntryTimingFailReason::LateChase);
        assert_eq!(action, TimingFailAction::Skip);
        assert!(!should_clear_pending_breakout_on_timing_fail(
            "MOMENTUM_V2",
            EntryTimingFailReason::LateChase
        ));
    }

    #[test]
    fn effective_pullback_params_zone_max_caps_atr_wide_zone() {
        // ATR/level после внутреннего clamp даёт 0.25 → без внешнего cap зона «размыта»
        let (z_uncapped, _) =
            effective_pullback_params(0.003, 10.0, 0.001, 0.0, 2500.0, 50_000.0, 0.0);
        assert!((z_uncapped - 0.25).abs() < 1e-9);
        let (z_capped, _) =
            effective_pullback_params(0.003, 10.0, 0.001, 0.0, 2500.0, 50_000.0, 0.008);
        assert!((z_capped - 0.008).abs() < 1e-9);
    }

    // --- POST_FILL_FUNNEL tests (task: ADD POST-FILL OUTCOME METRICS) ---

    #[test]
    fn post_fill_funnel_safe_ratio_zero_denominator_returns_zero() {
        assert_eq!(post_fill_safe_ratio(0, 0), 0.0);
        assert_eq!(post_fill_safe_ratio(7, 0), 0.0);
        assert!((post_fill_safe_ratio(1, 2) - 0.5).abs() < 1e-12);
        assert!((post_fill_safe_ratio(3, 12) - 0.25).abs() < 1e-12);
    }

    #[test]
    fn be_tpsl_reject_transient_heuristic() {
        assert!(super::be_tpsl_reject_detail_transient(
            "rate limit exceeded"
        ));
        assert!(!super::be_tpsl_reject_detail_transient("position is zero"));
        assert!(super::be_tpsl_reject_detail_transient(
            "order does not exist"
        ));
    }

    #[test]
    fn mid_worse_than_be_sl_short_respects_tolerance() {
        assert!(!super::mid_worse_than_confirmed_be_sl(
            false, 1.19, 1.1947, 1e-6
        ));
        assert!(super::mid_worse_than_confirmed_be_sl(
            false, 1.1994, 1.1947, 1e-6
        ));
    }

    #[test]
    fn post_fill_funnel_fill_counter_reuses_fill_opened_total() {
        let agg = MomentumV2PostFillAgg::default();
        agg.record_fill_opened();
        agg.record_fill_opened();
        agg.record_fill_opened();
        let snap = agg.take_snapshot();
        assert_eq!(snap.fill_opened_total, 3);
        let line = MomentumV2PostFillAgg::format_5m_post_fill_funnel_line(&snap);
        assert!(line.contains("[MOMENTUM_V2_POST_FILL_FUNNEL]"));
        assert!(line.contains("fill_total=3"));
    }

    #[test]
    fn post_fill_funnel_tp_hits_increment_only_on_canonical_leg() {
        let agg = MomentumV2PostFillAgg::default();
        agg.record_tp_leg_hit(0);
        agg.record_tp_leg_hit(0);
        agg.record_tp_leg_hit(1);
        agg.record_tp_leg_hit(2);
        agg.record_tp_leg_hit(3); // out-of-range — no-op
        agg.record_tp_leg_hit(99);
        let snap = agg.take_snapshot();
        assert_eq!(snap.funnel_tp0_hit, 2);
        assert_eq!(snap.funnel_tp1_hit, 1);
        assert_eq!(snap.funnel_tp2_hit, 1);
    }

    #[test]
    fn post_fill_funnel_exit_classification_increments_exactly_one_bucket() {
        let cases: Vec<(&str, MomentumV2PostFillFunnelExit)> = vec![
            ("TOXIC_FLOW", MomentumV2PostFillFunnelExit::Toxic),
            ("toxic_flow_post_tp0", MomentumV2PostFillFunnelExit::Toxic),
            ("STOP_LOSS", MomentumV2PostFillFunnelExit::StopLoss),
            ("LIQUIDATION", MomentumV2PostFillFunnelExit::StopLoss),
            ("SL_BE", MomentumV2PostFillFunnelExit::SlBe),
            ("BREAKEVEN_STOP", MomentumV2PostFillFunnelExit::SlBe),
            ("break_even", MomentumV2PostFillFunnelExit::SlBe),
            ("TIME_EXIT", MomentumV2PostFillFunnelExit::Time),
            ("MOMENTUM_TIME_STOP", MomentumV2PostFillFunnelExit::Time),
            ("OPERATOR_CANCEL", MomentumV2PostFillFunnelExit::Operator),
            ("MANUAL_FLAT", MomentumV2PostFillFunnelExit::Operator),
            ("BRAKE_GLASS", MomentumV2PostFillFunnelExit::Operator),
            ("MISSION_ABORT", MomentumV2PostFillFunnelExit::Operator),
            ("TP1_HIT", MomentumV2PostFillFunnelExit::Tp),
            ("TP2_HIT", MomentumV2PostFillFunnelExit::Tp),
            ("REGIME_EXIT", MomentumV2PostFillFunnelExit::Other),
            ("", MomentumV2PostFillFunnelExit::Other),
        ];
        for (reason, want) in cases {
            let got = classify_funnel_exit_from_audit(reason);
            assert_eq!(got, want, "reason={reason}");
        }

        let agg = MomentumV2PostFillAgg::default();
        agg.record_funnel_exit(classify_funnel_exit_from_audit("TOXIC_FLOW"));
        agg.record_funnel_exit(classify_funnel_exit_from_audit("STOP_LOSS"));
        agg.record_funnel_exit(classify_funnel_exit_from_audit("SL_BE"));
        agg.record_funnel_exit(classify_funnel_exit_from_audit("TIME_EXIT"));
        agg.record_funnel_exit(classify_funnel_exit_from_audit("MANUAL"));
        agg.record_funnel_exit(classify_funnel_exit_from_audit("TP1_HIT"));
        agg.record_funnel_exit(classify_funnel_exit_from_audit("REGIME_EXIT"));
        let snap = agg.take_snapshot();
        assert_eq!(snap.funnel_exit_toxic, 1);
        assert_eq!(snap.funnel_exit_stop_loss, 1);
        assert_eq!(snap.funnel_exit_sl_be, 1);
        assert_eq!(snap.funnel_exit_time, 1);
        assert_eq!(snap.funnel_exit_operator, 1);
        assert_eq!(snap.funnel_exit_tp, 1);
        assert_eq!(snap.funnel_exit_other, 1);
    }

    #[test]
    fn post_fill_funnel_still_open_thresholds_count_once_per_trade() {
        let agg = MomentumV2PostFillAgg::default();
        let entry_ts = 1_000u64;
        let mut rt = MomentumV2PostFillRuntime::new(entry_ts);
        let mid = 100.0;
        let ep = 100.0;
        // ≤30s — никакие still_open counters не стреляют.
        post_fill_update_funnel(&mut rt, entry_ts + 10_000, mid, ep, true, &agg);
        post_fill_update_funnel(&mut rt, entry_ts + 29_999, mid, ep, true, &agg);
        // Пересёк 30s — один инкремент still_open_over_30s.
        post_fill_update_funnel(&mut rt, entry_ts + 30_000, mid, ep, true, &agg);
        post_fill_update_funnel(&mut rt, entry_ts + 45_000, mid, ep, true, &agg); // не двоим.
                                                                                  // Пересёк 60s.
        post_fill_update_funnel(&mut rt, entry_ts + 60_500, mid, ep, true, &agg);
        post_fill_update_funnel(&mut rt, entry_ts + 80_000, mid, ep, true, &agg);
        // Пересёк 120s.
        post_fill_update_funnel(&mut rt, entry_ts + 120_001, mid, ep, true, &agg);
        post_fill_update_funnel(&mut rt, entry_ts + 200_000, mid, ep, true, &agg);
        let snap = agg.take_snapshot();
        assert_eq!(snap.funnel_still_open_over_30s, 1);
        assert_eq!(snap.funnel_still_open_over_60s, 1);
        assert_eq!(snap.funnel_still_open_over_120s, 1);
    }

    #[test]
    fn post_fill_funnel_mae_mfe_window_thresholds_increment_once() {
        let agg = MomentumV2PostFillAgg::default();
        let entry_ts = 0u64;
        let ep = 100.0;

        // --- LONG: mid выше ep → favorable (MFE). ---
        let mut rt = MomentumV2PostFillRuntime::new(entry_ts);
        // t=5s, mid=100.25 → +0.25% favorable → MFE 0.20 (не 0.40), для 10s/30s/60s окон.
        post_fill_update_funnel(&mut rt, entry_ts + 5_000, 100.25, ep, true, &agg);
        // t=8s, mid=100.45 → +0.45% favorable → MFE 0.40, окна 10s/30s/60s.
        post_fill_update_funnel(&mut rt, entry_ts + 8_000, 100.45, ep, true, &agg);
        // t=12s, mid=99.75 → adverse 0.25% → MAE 0.20 — 10s окно ЗАКРЫТО (age=12s>10s),
        // должно попасть только в 30s/60s.
        post_fill_update_funnel(&mut rt, entry_ts + 12_000, 99.75, ep, true, &agg);
        // t=20s, mid=99.55 → adverse 0.45% → MAE 0.40 в 30s/60s, 10s уже закрыт.
        post_fill_update_funnel(&mut rt, entry_ts + 20_000, 99.55, ep, true, &agg);
        // t=50s, mid=99.5 → всё уже one-shot (для 30s/60s).
        post_fill_update_funnel(&mut rt, entry_ts + 50_000, 99.5, ep, true, &agg);

        let snap = agg.take_snapshot();
        // MFE — все окна 0.20 и 0.40 увидели движение до 15s.
        assert_eq!(snap.funnel_mfe_10s_ge_0_20, 1);
        assert_eq!(snap.funnel_mfe_10s_ge_0_40, 1);
        assert_eq!(snap.funnel_mfe_30s_ge_0_20, 1);
        assert_eq!(snap.funnel_mfe_30s_ge_0_40, 1);
        assert_eq!(snap.funnel_mfe_60s_ge_0_20, 1);
        assert_eq!(snap.funnel_mfe_60s_ge_0_40, 1);
        // MAE — только 30s / 60s, 10s НЕ должно быть.
        assert_eq!(snap.funnel_mae_10s_ge_0_20, 0);
        assert_eq!(snap.funnel_mae_10s_ge_0_40, 0);
        assert_eq!(snap.funnel_mae_30s_ge_0_20, 1);
        assert_eq!(snap.funnel_mae_30s_ge_0_40, 1);
        assert_eq!(snap.funnel_mae_60s_ge_0_20, 1);
        assert_eq!(snap.funnel_mae_60s_ge_0_40, 1);
    }

    #[test]
    fn post_fill_funnel_snapshot_resets_counters() {
        let agg = MomentumV2PostFillAgg::default();
        agg.record_tp_leg_hit(0);
        agg.record_still_open_over_30s();
        agg.record_mae_10s_ge_0_20();
        agg.record_mfe_60s_ge_0_40();
        agg.record_funnel_exit(MomentumV2PostFillFunnelExit::Toxic);
        let s1 = agg.take_snapshot();
        assert_eq!(s1.funnel_tp0_hit, 1);
        assert_eq!(s1.funnel_still_open_over_30s, 1);
        assert_eq!(s1.funnel_mae_10s_ge_0_20, 1);
        assert_eq!(s1.funnel_mfe_60s_ge_0_40, 1);
        assert_eq!(s1.funnel_exit_toxic, 1);
        let s2 = agg.take_snapshot();
        assert_eq!(s2.funnel_tp0_hit, 0);
        assert_eq!(s2.funnel_still_open_over_30s, 0);
        assert_eq!(s2.funnel_mae_10s_ge_0_20, 0);
        assert_eq!(s2.funnel_mfe_60s_ge_0_40, 0);
        assert_eq!(s2.funnel_exit_toxic, 0);
    }

    #[test]
    fn post_fill_funnel_format_5m_line_contains_raw_and_ratios_and_zero_safe() {
        let agg = MomentumV2PostFillAgg::default();
        for _ in 0..10 {
            agg.record_fill_opened();
        }
        agg.record_tp_leg_hit(0);
        agg.record_tp_leg_hit(0);
        agg.record_tp_leg_hit(1);
        agg.record_funnel_exit(MomentumV2PostFillFunnelExit::Toxic);
        agg.record_funnel_exit(MomentumV2PostFillFunnelExit::StopLoss);
        agg.record_funnel_exit(MomentumV2PostFillFunnelExit::SlBe);
        agg.record_funnel_exit(MomentumV2PostFillFunnelExit::Time);
        agg.record_funnel_exit(MomentumV2PostFillFunnelExit::Operator);
        agg.record_funnel_exit(MomentumV2PostFillFunnelExit::Other);
        agg.record_still_open_over_30s();
        agg.record_still_open_over_30s();
        agg.record_still_open_over_60s();
        agg.record_still_open_over_120s();
        agg.record_mae_10s_ge_0_20();
        agg.record_mae_10s_ge_0_40();
        agg.record_mfe_10s_ge_0_20();
        agg.record_mfe_30s_ge_0_20();
        agg.record_mae_60s_ge_0_40();

        let snap = agg.take_snapshot();
        let line = MomentumV2PostFillAgg::format_5m_post_fill_funnel_line(&snap);

        assert!(line.contains("[MOMENTUM_V2_POST_FILL_FUNNEL]"));
        assert!(line.contains("fill_total=10"));
        assert!(line.contains("tp0_hit=2"));
        assert!(line.contains("tp1_hit=1"));
        assert!(line.contains("tp2_hit=0"));
        assert!(line.contains("exit_toxic=1"));
        assert!(line.contains("exit_stop_loss=1"));
        assert!(line.contains("exit_sl_be=1"));
        assert!(line.contains("exit_time=1"));
        assert!(line.contains("exit_operator=1"));
        assert!(line.contains("exit_other=1"));
        assert!(line.contains("still_open_over_30s=2"));
        assert!(line.contains("still_open_over_60s=1"));
        assert!(line.contains("still_open_over_120s=1"));
        assert!(line.contains("mae_10s_ge_0_20=1"));
        assert!(line.contains("mae_10s_ge_0_40=1"));
        assert!(line.contains("mfe_10s_ge_0_20=1"));
        assert!(line.contains("mfe_30s_ge_0_20=1"));
        assert!(line.contains("mae_60s_ge_0_40=1"));

        // 10 fills → tp0_rate=2/10=0.200000
        assert!(line.contains("tp0_rate=0.200000"));
        assert!(line.contains("toxic_exit_rate=0.100000"));
        assert!(line.contains("stop_loss_rate=0.100000"));
        assert!(line.contains("be_exit_rate=0.100000"));
        assert!(line.contains("time_exit_rate=0.100000"));
        assert!(line.contains("survive_30s_rate=0.200000"));
        assert!(line.contains("survive_60s_rate=0.100000"));
        assert!(line.contains("survive_120s_rate=0.100000"));
        assert!(line.contains("mae_10s_0_40_rate=0.100000"));
        assert!(line.contains("mfe_10s_0_20_rate=0.100000"));
    }

    // --- FILTER_BREAKDOWN tests (task: ADD EXACT FILTER-BREAKDOWN TELEMETRY) ---

    #[test]
    fn filter_breakdown_bucket_labels_are_canonical() {
        assert_eq!(
            MomentumV2FilterDDiag::Session.bucket_label(),
            "session_block"
        );
        assert_eq!(
            MomentumV2FilterDDiag::AdverseSelection.bucket_label(),
            "adverse_block"
        );
        assert_eq!(
            MomentumV2FilterDDiag::FlatRegime.bucket_label(),
            "flat_regime_block"
        );
        assert_eq!(MomentumV2FilterDDiag::Obi.bucket_label(), "obi_block");
        assert_eq!(MomentumV2FilterDDiag::Spread.bucket_label(), "spread_block");
        assert_eq!(
            MomentumV2FilterDDiag::Liquidation.bucket_label(),
            "liquidity_block"
        );
        assert_eq!(
            MomentumV2FilterDDiag::Cooldown.bucket_label(),
            "cooldown_block"
        );
        assert_eq!(MomentumV2FilterDDiag::Ev.bucket_label(), "ev_block");
        assert_eq!(
            MomentumV2FilterDDiag::LeadLag.bucket_label(),
            "lead_lag_block"
        );
        assert_eq!(
            MomentumV2FilterDDiag::Breadth.bucket_label(),
            "breadth_block"
        );
        assert_eq!(
            MomentumV2FilterDDiag::Other.bucket_label(),
            "other_filter_block"
        );
    }

    #[test]
    fn filter_breakdown_exact_pre_eval_bucket_increments_correct_counter() {
        let cases = [
            (MomentumV2FilterDDiag::Session, "session"),
            (MomentumV2FilterDDiag::AdverseSelection, "adverse"),
            (MomentumV2FilterDDiag::FlatRegime, "flat"),
            (MomentumV2FilterDDiag::Obi, "obi"),
            (MomentumV2FilterDDiag::Spread, "spread"),
            (MomentumV2FilterDDiag::Liquidation, "liq"),
            (MomentumV2FilterDDiag::Cooldown, "cooldown"),
            (MomentumV2FilterDDiag::Ev, "ev"),
            (MomentumV2FilterDDiag::LeadLag, "lead_lag"),
            (MomentumV2FilterDDiag::Breadth, "breadth"),
            (MomentumV2FilterDDiag::Other, "other"),
        ];
        for (b, label) in cases {
            let agg = MomentumV2EntryTailAgg::default();
            agg.record_block_filter_d_bucket(b);
            let s = agg.take_snapshot();
            assert_eq!(s.block_filter_d, 1, "aggregate filter_fail for {label}");
            let got = match b {
                MomentumV2FilterDDiag::Session => s.block_filter_d_session,
                MomentumV2FilterDDiag::AdverseSelection => s.block_filter_d_adverse,
                MomentumV2FilterDDiag::FlatRegime => s.block_filter_d_flat,
                MomentumV2FilterDDiag::Obi => s.block_filter_d_obi,
                MomentumV2FilterDDiag::Spread => s.block_filter_d_spread,
                MomentumV2FilterDDiag::Liquidation => s.block_filter_d_liq,
                MomentumV2FilterDDiag::Cooldown => s.block_filter_d_cooldown,
                MomentumV2FilterDDiag::Ev => s.block_filter_d_ev,
                MomentumV2FilterDDiag::LeadLag => s.block_filter_d_lead_lag,
                MomentumV2FilterDDiag::Breadth => s.block_filter_d_breadth,
                MomentumV2FilterDDiag::Other => s.block_filter_d_other,
            };
            assert_eq!(got, 1, "exact bucket counter for {label}");
            // Все прочие exact buckets должны остаться 0 (first-hit-wins per tick).
            let sum_exact = s.block_filter_d_session
                + s.block_filter_d_adverse
                + s.block_filter_d_flat
                + s.block_filter_d_obi
                + s.block_filter_d_spread
                + s.block_filter_d_liq
                + s.block_filter_d_cooldown
                + s.block_filter_d_ev
                + s.block_filter_d_lead_lag
                + s.block_filter_d_breadth
                + s.block_filter_d_other;
            assert_eq!(
                sum_exact, 1,
                "only one exact bucket incremented for {label}"
            );
            assert_eq!(
                sum_exact, s.block_filter_d,
                "exact-bucket sum matches aggregate for {label}"
            );
        }
    }

    #[test]
    fn filter_breakdown_exact_post_eval_branch_increments_correct_counter() {
        let agg = MomentumV2EntryTailAgg::default();
        agg.record_block_sizing();
        agg.record_block_sizing();
        agg.record_block_depth();
        agg.record_block_distance();
        agg.record_block_distance();
        agg.record_block_distance();
        let s = agg.take_snapshot();
        assert_eq!(s.block_sizing, 2);
        assert_eq!(s.block_depth, 1);
        assert_eq!(s.block_distance, 3);
    }

    #[test]
    fn filter_breakdown_snapshot_resets_all_counters() {
        let agg = MomentumV2EntryTailAgg::default();
        agg.record_ready_total();
        agg.record_block_filter_d_bucket(MomentumV2FilterDDiag::Obi);
        agg.record_block_filter_d_bucket(MomentumV2FilterDDiag::Spread);
        agg.record_block_sizing();
        agg.record_block_depth();
        agg.record_block_distance();
        let s1 = agg.take_snapshot();
        assert!(s1.ready_total > 0);
        assert!(s1.block_filter_d > 0);
        assert!(s1.block_sizing > 0);
        let s2 = agg.take_snapshot();
        assert_eq!(s2.ready_total, 0);
        assert_eq!(s2.block_filter_d, 0);
        assert_eq!(s2.block_filter_d_obi, 0);
        assert_eq!(s2.block_filter_d_spread, 0);
        assert_eq!(s2.block_sizing, 0);
        assert_eq!(s2.block_depth, 0);
        assert_eq!(s2.block_distance, 0);
    }

    #[test]
    fn filter_breakdown_safe_ratio_zero_denominator_returns_zero() {
        assert_eq!(safe_ratio(0, 0), 0.0);
        assert_eq!(safe_ratio(9, 0), 0.0);
    }

    #[test]
    fn filter_breakdown_format_5m_line_contains_raw_and_ratio_fields() {
        let agg = MomentumV2EntryTailAgg::default();
        for _ in 0..100 {
            agg.record_ready_total();
        }
        for _ in 0..10 {
            agg.record_block_filter_d_bucket(MomentumV2FilterDDiag::Obi);
        }
        for _ in 0..5 {
            agg.record_block_filter_d_bucket(MomentumV2FilterDDiag::Session);
        }
        for _ in 0..5 {
            agg.record_block_filter_d_bucket(MomentumV2FilterDDiag::Spread);
        }
        for _ in 0..8 {
            agg.record_block_sizing();
        }
        for _ in 0..4 {
            agg.record_block_depth();
        }
        for _ in 0..4 {
            agg.record_block_distance();
        }
        let snap = agg.take_snapshot();
        let line = MomentumV2EntryTailAgg::format_5m_filter_breakdown_line(&snap);

        // Tag.
        assert!(line.contains("[MOMENTUM_V2_FILTER_BREAKDOWN]"));
        // Raw totals.
        assert!(line.contains("ready_total=100"));
        assert!(line.contains("filter_fail_total=20"));
        assert!(line.contains("post_eval_fail_total=16"));
        // Raw exact pre-eval buckets.
        assert!(line.contains("session_block=5"));
        assert!(line.contains("obi_block=10"));
        assert!(line.contains("spread_block=5"));
        assert!(line.contains("adverse_block=0"));
        assert!(line.contains("flat_regime_block=0"));
        assert!(line.contains("liquidity_block=0"));
        assert!(line.contains("cooldown_block=0"));
        assert!(line.contains("ev_block=0"));
        assert!(line.contains("lead_lag_block=0"));
        assert!(line.contains("breadth_block=0"));
        assert!(line.contains("other_filter_block=0"));
        // Raw exact post-eval buckets.
        assert!(line.contains("sizing_fail=8"));
        assert!(line.contains("depth_fail=4"));
        assert!(line.contains("distance_fail=4"));
        // Derived ratios (per-ready).
        assert!(line.contains("obi_rate_ready=0.100000"));
        assert!(line.contains("session_rate_ready=0.050000"));
        assert!(line.contains("spread_rate_ready=0.050000"));
        assert!(line.contains("sizing_rate_ready=0.080000"));
        assert!(line.contains("depth_rate_ready=0.040000"));
        assert!(line.contains("distance_rate_ready=0.040000"));
        // Derived shares of aggregate.
        assert!(line.contains("obi_share_filter_fail=0.500000"));
        assert!(line.contains("session_share_filter_fail=0.250000"));
        assert!(line.contains("spread_share_filter_fail=0.250000"));
        assert!(line.contains("sizing_share_post_eval_fail=0.500000"));
        assert!(line.contains("depth_share_post_eval_fail=0.250000"));
        assert!(line.contains("distance_share_post_eval_fail=0.250000"));
    }

    #[test]
    fn filter_breakdown_format_5m_line_zero_denominators_are_safe() {
        let agg = MomentumV2EntryTailAgg::default();
        let snap = agg.take_snapshot();
        let line = MomentumV2EntryTailAgg::format_5m_filter_breakdown_line(&snap);
        assert!(line.contains("[MOMENTUM_V2_FILTER_BREAKDOWN]"));
        assert!(line.contains("ready_total=0"));
        assert!(line.contains("filter_fail_total=0"));
        assert!(line.contains("post_eval_fail_total=0"));
        assert!(line.contains("obi_rate_ready=0.000000"));
        assert!(line.contains("sizing_rate_ready=0.000000"));
        assert!(line.contains("obi_share_filter_fail=0.000000"));
        assert!(line.contains("sizing_share_post_eval_fail=0.000000"));
    }

    #[test]
    fn filter_breakdown_aggregate_equals_sum_of_exact_buckets() {
        let agg = MomentumV2EntryTailAgg::default();
        for b in [
            MomentumV2FilterDDiag::Session,
            MomentumV2FilterDDiag::AdverseSelection,
            MomentumV2FilterDDiag::FlatRegime,
            MomentumV2FilterDDiag::Obi,
            MomentumV2FilterDDiag::Spread,
            MomentumV2FilterDDiag::Liquidation,
            MomentumV2FilterDDiag::Cooldown,
            MomentumV2FilterDDiag::Ev,
            MomentumV2FilterDDiag::LeadLag,
            MomentumV2FilterDDiag::Breadth,
            MomentumV2FilterDDiag::Other,
        ] {
            agg.record_block_filter_d_bucket(b);
            agg.record_block_filter_d_bucket(b);
        }
        let s = agg.take_snapshot();
        let sum_exact = s.block_filter_d_session
            + s.block_filter_d_adverse
            + s.block_filter_d_flat
            + s.block_filter_d_obi
            + s.block_filter_d_spread
            + s.block_filter_d_liq
            + s.block_filter_d_cooldown
            + s.block_filter_d_ev
            + s.block_filter_d_lead_lag
            + s.block_filter_d_breadth
            + s.block_filter_d_other;
        assert_eq!(sum_exact, s.block_filter_d);
        assert_eq!(sum_exact, 22);
    }

    #[test]
    fn post_fill_funnel_format_5m_line_zero_fills_is_safe() {
        let agg = MomentumV2PostFillAgg::default();
        let snap = agg.take_snapshot();
        let line = MomentumV2PostFillAgg::format_5m_post_fill_funnel_line(&snap);
        assert!(line.contains("fill_total=0"));
        assert!(line.contains("tp0_rate=0.000000"));
        assert!(line.contains("toxic_exit_rate=0.000000"));
        assert!(line.contains("stop_loss_rate=0.000000"));
        assert!(line.contains("be_exit_rate=0.000000"));
        assert!(line.contains("time_exit_rate=0.000000"));
        assert!(line.contains("survive_30s_rate=0.000000"));
        assert!(line.contains("mae_10s_0_40_rate=0.000000"));
        assert!(line.contains("mfe_10s_0_20_rate=0.000000"));
    }

    // ---------- Param-source cohort metrics (task TAG EVERY MOMENTUM_V2 TRADE) ----------

    use crate::adaptive::MomentumV2ParamSource;

    #[test]
    fn param_source_open_counters_increment_per_cohort() {
        let agg = MomentumV2ParamSourceAgg::new();
        agg.record_open(MomentumV2ParamSource::Static);
        agg.record_open(MomentumV2ParamSource::Static);
        agg.record_open(MomentumV2ParamSource::AdaptiveToxicOnly);
        agg.record_open(MomentumV2ParamSource::AdaptiveTpOnly);
        agg.record_open(MomentumV2ParamSource::AdaptiveToxicAndTp);
        agg.record_open(MomentumV2ParamSource::AdaptiveToxicAndTp);
        let s = agg.take_snapshot();
        assert_eq!(s.opened_static, 2);
        assert_eq!(s.opened_toxic_only, 1);
        assert_eq!(s.opened_tp_only, 1);
        assert_eq!(s.opened_both, 2);
        assert_eq!(s.opened_total(), 6);
        // Reset: второй snapshot должен показать все нули.
        let s2 = agg.take_snapshot();
        assert_eq!(s2.opened_total(), 0);
    }

    #[test]
    fn param_source_close_counters_increment_per_cohort() {
        let agg = MomentumV2ParamSourceAgg::new();
        agg.record_close(MomentumV2ParamSource::Static);
        agg.record_close(MomentumV2ParamSource::AdaptiveToxicOnly);
        agg.record_close(MomentumV2ParamSource::AdaptiveToxicOnly);
        agg.record_close(MomentumV2ParamSource::AdaptiveTpOnly);
        agg.record_close(MomentumV2ParamSource::AdaptiveToxicAndTp);
        let s = agg.take_snapshot();
        assert_eq!(s.closed_static, 1);
        assert_eq!(s.closed_toxic_only, 2);
        assert_eq!(s.closed_tp_only, 1);
        assert_eq!(s.closed_both, 1);
        assert_eq!(s.closed_total(), 5);
    }

    #[test]
    fn param_source_tp0_hit_counters_increment_per_cohort() {
        let agg = MomentumV2ParamSourceAgg::new();
        agg.record_tp0_hit(MomentumV2ParamSource::Static);
        agg.record_tp0_hit(MomentumV2ParamSource::Static);
        agg.record_tp0_hit(MomentumV2ParamSource::Static);
        agg.record_tp0_hit(MomentumV2ParamSource::AdaptiveTpOnly);
        let s = agg.take_snapshot();
        assert_eq!(s.tp0_hit_static, 3);
        assert_eq!(s.tp0_hit_toxic_only, 0);
        assert_eq!(s.tp0_hit_tp_only, 1);
        assert_eq!(s.tp0_hit_both, 0);
    }

    #[test]
    fn param_source_toxic_exit_counters_increment_per_cohort() {
        let agg = MomentumV2ParamSourceAgg::new();
        agg.record_toxic_exit(MomentumV2ParamSource::AdaptiveToxicOnly);
        agg.record_toxic_exit(MomentumV2ParamSource::AdaptiveToxicAndTp);
        agg.record_toxic_exit(MomentumV2ParamSource::AdaptiveToxicAndTp);
        let s = agg.take_snapshot();
        assert_eq!(s.toxic_exit_static, 0);
        assert_eq!(s.toxic_exit_toxic_only, 1);
        assert_eq!(s.toxic_exit_tp_only, 0);
        assert_eq!(s.toxic_exit_both, 2);
    }

    #[test]
    fn param_source_open_log_line_contains_all_raw_fields_and_ratios() {
        let agg = MomentumV2ParamSourceAgg::new();
        agg.record_open(MomentumV2ParamSource::Static);
        agg.record_open(MomentumV2ParamSource::Static);
        agg.record_open(MomentumV2ParamSource::AdaptiveToxicOnly);
        agg.record_open(MomentumV2ParamSource::AdaptiveToxicAndTp);
        let s = agg.take_snapshot();
        let line = MomentumV2ParamSourceAgg::format_5m_param_source_open_line(&s);
        assert!(line.starts_with("[MOMENTUM_V2_PARAM_SOURCE_OPEN]"));
        assert!(line.contains("opened_total=4"));
        assert!(line.contains("static_opened=2"));
        assert!(line.contains("adaptive_toxic_only_opened=1"));
        assert!(line.contains("adaptive_tp_only_opened=0"));
        assert!(line.contains("adaptive_both_opened=1"));
        assert!(line.contains("static_rate=0.500000"));
        assert!(line.contains("adaptive_toxic_only_rate=0.250000"));
        assert!(line.contains("adaptive_tp_only_rate=0.000000"));
        assert!(line.contains("adaptive_both_rate=0.250000"));
    }

    #[test]
    fn param_source_close_log_line_contains_cohort_and_tp0_and_toxic_rates() {
        let agg = MomentumV2ParamSourceAgg::new();
        agg.record_close(MomentumV2ParamSource::Static);
        agg.record_close(MomentumV2ParamSource::Static);
        agg.record_close(MomentumV2ParamSource::Static);
        agg.record_close(MomentumV2ParamSource::Static);
        agg.record_close(MomentumV2ParamSource::AdaptiveToxicAndTp);
        agg.record_close(MomentumV2ParamSource::AdaptiveToxicAndTp);
        agg.record_tp0_hit(MomentumV2ParamSource::Static);
        agg.record_tp0_hit(MomentumV2ParamSource::AdaptiveToxicAndTp);
        agg.record_toxic_exit(MomentumV2ParamSource::Static);
        let s = agg.take_snapshot();
        let line = MomentumV2ParamSourceAgg::format_5m_param_source_close_line(&s);
        assert!(line.starts_with("[MOMENTUM_V2_PARAM_SOURCE_CLOSE]"));
        assert!(line.contains("closed_total=6"));
        assert!(line.contains("static_closed=4"));
        assert!(line.contains("adaptive_toxic_only_closed=0"));
        assert!(line.contains("adaptive_tp_only_closed=0"));
        assert!(line.contains("adaptive_both_closed=2"));
        assert!(line.contains("tp0_hit_static=1"));
        assert!(line.contains("tp0_hit_adaptive_toxic_only=0"));
        assert!(line.contains("tp0_hit_adaptive_tp_only=0"));
        assert!(line.contains("tp0_hit_adaptive_both=1"));
        assert!(line.contains("toxic_exit_static=1"));
        assert!(line.contains("toxic_exit_adaptive_toxic_only=0"));
        assert!(line.contains("toxic_exit_adaptive_tp_only=0"));
        assert!(line.contains("toxic_exit_adaptive_both=0"));
        // tp0_rate_static = 1/4 = 0.25
        assert!(line.contains("tp0_rate_static=0.250000"));
        // tp0_rate_adaptive_both = 1/2 = 0.50
        assert!(line.contains("tp0_rate_adaptive_both=0.500000"));
        // toxic_exit_rate_static = 1/4
        assert!(line.contains("toxic_exit_rate_static=0.250000"));
        // Unseen cohorts — safe zero via post_fill_safe_ratio (no panic, prints 0.000000).
        assert!(line.contains("tp0_rate_adaptive_toxic_only=0.000000"));
        assert!(line.contains("toxic_exit_rate_adaptive_tp_only=0.000000"));
    }

    #[test]
    fn param_source_zero_denominator_ratios_are_safe() {
        let agg = MomentumV2ParamSourceAgg::new();
        let s = agg.take_snapshot();
        let open = MomentumV2ParamSourceAgg::format_5m_param_source_open_line(&s);
        let close = MomentumV2ParamSourceAgg::format_5m_param_source_close_line(&s);
        assert!(open.contains("opened_total=0"));
        assert!(open.contains("static_rate=0.000000"));
        assert!(open.contains("adaptive_toxic_only_rate=0.000000"));
        assert!(close.contains("closed_total=0"));
        assert!(close.contains("tp0_rate_static=0.000000"));
        assert!(close.contains("toxic_exit_rate_adaptive_both=0.000000"));
    }

    // ---------- Edge / PnL by cohort (task ADD PNL / EDGE BY COHORT) ----------

    #[test]
    fn edge_cohort_sum_and_count_aggregate_correctly_per_cohort() {
        let agg = MomentumV2ParamSourceAgg::new();
        agg.record_pnl_by_cohort(MomentumV2ParamSource::Static, 0.10);
        agg.record_pnl_by_cohort(MomentumV2ParamSource::Static, -0.05);
        agg.record_pnl_by_cohort(MomentumV2ParamSource::Static, 0.20);
        agg.record_pnl_by_cohort(MomentumV2ParamSource::AdaptiveToxicOnly, 0.40);
        agg.record_pnl_by_cohort(MomentumV2ParamSource::AdaptiveTpOnly, -0.30);
        agg.record_pnl_by_cohort(MomentumV2ParamSource::AdaptiveToxicAndTp, 0.25);
        agg.record_pnl_by_cohort(MomentumV2ParamSource::AdaptiveToxicAndTp, 0.15);
        let s = agg.take_snapshot();
        assert_eq!(s.count_pnl_static, 3);
        assert_eq!(s.count_pnl_toxic_only, 1);
        assert_eq!(s.count_pnl_tp_only, 1);
        assert_eq!(s.count_pnl_both, 2);
        // Суммы в микро-% (pnl * 1e6). 0.10 + -0.05 + 0.20 = 0.25
        assert_eq!(s.sum_pnl_micro_static, 250_000);
        assert_eq!(s.sum_pnl_micro_toxic_only, 400_000);
        assert_eq!(s.sum_pnl_micro_tp_only, -300_000);
        assert_eq!(s.sum_pnl_micro_both, 400_000);
        // Проверяем avg: 0.25 / 3 = 0.0833...
        let avg_static =
            MomentumV2ParamSourceAgg::avg_pnl_pct(s.sum_pnl_micro_static, s.count_pnl_static);
        assert!(
            (avg_static - 0.0833333).abs() < 1e-5,
            "avg_static={}",
            avg_static
        );
        let avg_both =
            MomentumV2ParamSourceAgg::avg_pnl_pct(s.sum_pnl_micro_both, s.count_pnl_both);
        assert!((avg_both - 0.20).abs() < 1e-9, "avg_both={}", avg_both);
    }

    #[test]
    fn edge_cohort_snapshot_resets_counters_and_sums() {
        let agg = MomentumV2ParamSourceAgg::new();
        agg.record_pnl_by_cohort(MomentumV2ParamSource::Static, 0.50);
        let _ = agg.take_snapshot();
        let s2 = agg.take_snapshot();
        assert_eq!(s2.count_pnl_static, 0);
        assert_eq!(s2.sum_pnl_micro_static, 0);
    }

    #[test]
    fn edge_cohort_avg_safe_on_zero_count() {
        assert_eq!(MomentumV2ParamSourceAgg::avg_pnl_pct(0, 0), 0.0);
        assert_eq!(MomentumV2ParamSourceAgg::avg_pnl_pct(123_456, 0), 0.0);
        assert_eq!(MomentumV2ParamSourceAgg::avg_pnl_pct(-42, 0), 0.0);
    }

    #[test]
    fn edge_cohort_nan_and_inf_are_dropped_silently() {
        let agg = MomentumV2ParamSourceAgg::new();
        agg.record_pnl_by_cohort(MomentumV2ParamSource::Static, f64::NAN);
        agg.record_pnl_by_cohort(MomentumV2ParamSource::Static, f64::INFINITY);
        agg.record_pnl_by_cohort(MomentumV2ParamSource::Static, f64::NEG_INFINITY);
        // Но один валидный — должен пройти.
        agg.record_pnl_by_cohort(MomentumV2ParamSource::Static, 0.05);
        let s = agg.take_snapshot();
        assert_eq!(s.count_pnl_static, 1);
        assert_eq!(s.sum_pnl_micro_static, 50_000);
    }

    #[test]
    fn edge_cohort_maps_correct_cohort_to_correct_bucket() {
        // Гарантируем, что `record_pnl_by_cohort` не путает когорты: пишем по
        // одному в каждую и проверяем, что counts/sums не пересеклись.
        let agg = MomentumV2ParamSourceAgg::new();
        agg.record_pnl_by_cohort(MomentumV2ParamSource::Static, 1.0);
        agg.record_pnl_by_cohort(MomentumV2ParamSource::AdaptiveToxicOnly, 2.0);
        agg.record_pnl_by_cohort(MomentumV2ParamSource::AdaptiveTpOnly, 3.0);
        agg.record_pnl_by_cohort(MomentumV2ParamSource::AdaptiveToxicAndTp, 4.0);
        let s = agg.take_snapshot();
        assert_eq!(s.count_pnl_static, 1);
        assert_eq!(s.count_pnl_toxic_only, 1);
        assert_eq!(s.count_pnl_tp_only, 1);
        assert_eq!(s.count_pnl_both, 1);
        assert_eq!(s.sum_pnl_micro_static, 1_000_000);
        assert_eq!(s.sum_pnl_micro_toxic_only, 2_000_000);
        assert_eq!(s.sum_pnl_micro_tp_only, 3_000_000);
        assert_eq!(s.sum_pnl_micro_both, 4_000_000);
    }

    #[test]
    fn edge_cohort_log_line_contains_avg_and_delta_and_is_zero_safe() {
        let agg = MomentumV2ParamSourceAgg::new();
        // Пустой snapshot: avg/delta = 0.000000, no panic.
        let s0 = agg.take_snapshot();
        let empty = MomentumV2ParamSourceAgg::format_5m_edge_by_cohort_line(&s0);
        assert!(empty.starts_with("[MOMENTUM_V2_EDGE_BY_COHORT]"));
        assert!(empty.contains("count_pnl_static=0"));
        assert!(empty.contains("avg_pnl_static=0.000000"));
        assert!(empty.contains("avg_pnl_adaptive_both=0.000000"));
        assert!(empty.contains("edge_delta_adaptive_both_vs_static=0.000000"));
        // Populated snapshot: static avg = -0.10, both avg = +0.50 → delta = +0.60.
        agg.record_pnl_by_cohort(MomentumV2ParamSource::Static, -0.20);
        agg.record_pnl_by_cohort(MomentumV2ParamSource::Static, 0.00);
        agg.record_pnl_by_cohort(MomentumV2ParamSource::AdaptiveToxicOnly, 0.10);
        agg.record_pnl_by_cohort(MomentumV2ParamSource::AdaptiveTpOnly, -0.05);
        agg.record_pnl_by_cohort(MomentumV2ParamSource::AdaptiveToxicAndTp, 0.50);
        let s = agg.take_snapshot();
        let line = MomentumV2ParamSourceAgg::format_5m_edge_by_cohort_line(&s);
        assert!(line.contains("count_pnl_static=2"));
        assert!(line.contains("count_pnl_adaptive_toxic_only=1"));
        assert!(line.contains("count_pnl_adaptive_tp_only=1"));
        assert!(line.contains("count_pnl_adaptive_both=1"));
        // Raw sums в %: -0.20 + 0.00 = -0.20.
        assert!(
            line.contains("sum_pnl_static_pct=-0.200000"),
            "line={}",
            line
        );
        assert!(line.contains("sum_pnl_adaptive_both_pct=0.500000"));
        // Avgs.
        assert!(line.contains("avg_pnl_static=-0.100000"));
        assert!(line.contains("avg_pnl_adaptive_toxic_only=0.100000"));
        assert!(line.contains("avg_pnl_adaptive_tp_only=-0.050000"));
        assert!(line.contains("avg_pnl_adaptive_both=0.500000"));
        // Derived delta: 0.50 - (-0.10) = 0.60.
        assert!(
            line.contains("edge_delta_adaptive_both_vs_static=0.600000"),
            "line={}",
            line
        );
        // Parity deltas (too useful to skip):
        // toxic_only 0.10 - (-0.10) = 0.20; tp_only -0.05 - (-0.10) = 0.05.
        assert!(line.contains("edge_delta_adaptive_toxic_only_vs_static=0.200000"));
        assert!(line.contains("edge_delta_adaptive_tp_only_vs_static=0.050000"));
    }

    // ---------- Forensics (task PERSIST EXACT OPEN-TIME ADAPTIVE PARAMS) ----------

    #[test]
    fn forensics_toxic_bucket_static_vs_adaptive_increment() {
        let agg = MomentumV2ParamSourceAgg::new();
        agg.record_open_toxic_threshold(false, -0.50);
        agg.record_open_toxic_threshold(false, -0.70);
        agg.record_open_toxic_threshold(true, -0.40);
        let s = agg.take_snapshot();
        assert_eq!(s.count_open_toxic_threshold_static, 2);
        assert_eq!(s.count_open_toxic_threshold_adaptive, 1);
        assert_eq!(s.sum_open_toxic_threshold_micro_static, -1_200_000);
        assert_eq!(s.sum_open_toxic_threshold_micro_adaptive, -400_000);
        // Snapshot resets: повторный вызов даёт нули.
        let s2 = agg.take_snapshot();
        assert_eq!(s2.count_open_toxic_threshold_static, 0);
        assert_eq!(s2.sum_open_toxic_threshold_micro_static, 0);
    }

    #[test]
    fn forensics_tp_bucket_static_vs_adaptive_increment() {
        let agg = MomentumV2ParamSourceAgg::new();
        agg.record_open_tp_ladder(false, 0.30, 0.60, 1.00);
        agg.record_open_tp_ladder(false, 0.20, 0.50, 0.90);
        agg.record_open_tp_ladder(true, 0.40, 0.80, 1.20);
        let s = agg.take_snapshot();
        assert_eq!(s.count_open_tp_static, 2);
        assert_eq!(s.count_open_tp_adaptive, 1);
        assert_eq!(s.sum_open_tp0_micro_static, 500_000);
        assert_eq!(s.sum_open_tp1_micro_static, 1_100_000);
        assert_eq!(s.sum_open_tp2_micro_static, 1_900_000);
        assert_eq!(s.sum_open_tp0_micro_adaptive, 400_000);
        assert_eq!(s.sum_open_tp1_micro_adaptive, 800_000);
        assert_eq!(s.sum_open_tp2_micro_adaptive, 1_200_000);
    }

    #[test]
    fn forensics_ignores_nan_and_inf_values() {
        let agg = MomentumV2ParamSourceAgg::new();
        agg.record_open_toxic_threshold(false, f64::NAN);
        agg.record_open_toxic_threshold(true, f64::INFINITY);
        agg.record_open_tp_ladder(false, f64::NAN, f64::INFINITY, f64::NEG_INFINITY);
        // Non-finite TOXIC не должен инкрементить ни count, ни sum.
        // TP ladder с полностью non-finite значениями — тоже не инкрементит count.
        let s = agg.take_snapshot();
        assert_eq!(s.count_open_toxic_threshold_static, 0);
        assert_eq!(s.count_open_toxic_threshold_adaptive, 0);
        assert_eq!(s.count_open_tp_static, 0);
        assert_eq!(s.sum_open_tp0_micro_static, 0);
    }

    #[test]
    fn forensics_tp_partial_nan_still_counts_finite_components() {
        let agg = MomentumV2ParamSourceAgg::new();
        // tp0 finite, tp1 NaN, tp2 finite: count++; sum_tp0 и sum_tp2 — ок.
        agg.record_open_tp_ladder(false, 0.30, f64::NAN, 1.00);
        let s = agg.take_snapshot();
        assert_eq!(s.count_open_tp_static, 1);
        assert_eq!(s.sum_open_tp0_micro_static, 300_000);
        assert_eq!(s.sum_open_tp1_micro_static, 0);
        assert_eq!(s.sum_open_tp2_micro_static, 1_000_000);
    }

    #[test]
    fn forensics_avg_open_param_pct_zero_safe() {
        assert_eq!(MomentumV2ParamSourceAgg::avg_open_param_pct(0, 0), 0.0);
        // sum нетривиальный, но count=0 — всё равно 0.0 (никакого /0).
        assert_eq!(
            MomentumV2ParamSourceAgg::avg_open_param_pct(1_000_000, 0),
            0.0
        );
        assert!((MomentumV2ParamSourceAgg::avg_open_param_pct(3_000_000, 2) - 1.5).abs() < 1e-12);
    }

    #[test]
    fn forensics_static_toxic_decision_persists_static_value_and_flag_false() {
        // Integration-lite: собираем open-time forensics ровно как в strategy_thread.rs
        // (через тот же публичный API decide_* + MomentumV2OpenForensics семантика —
        // `value()` / `is_adaptive()` / `values()`), проверяем, что static-decision
        // при `used_adaptive_toxic = false` сохраняет статический порог.
        let tox = crate::adaptive::decide_toxic_threshold(
            "MOMENTUM_V2",
            false,
            crate::adaptive::AdaptiveMode::Active,
            -0.60,
            -0.40,
        );
        assert!(!tox.is_adaptive());
        assert!((tox.value() - (-0.60)).abs() < 1e-12);
    }

    #[test]
    fn forensics_adaptive_toxic_decision_persists_adaptive_value_and_flag_true() {
        let tox = crate::adaptive::decide_toxic_threshold(
            "MOMENTUM_V2",
            true,
            crate::adaptive::AdaptiveMode::Active,
            -0.60,
            -0.40,
        );
        assert!(tox.is_adaptive());
        // Значение должно быть после safety-clamp'а; `-0.40` попадает в `[-1.5, -0.2]`.
        assert!((tox.value() - (-0.40)).abs() < 1e-12);
    }

    #[test]
    fn forensics_static_tp_decision_persists_static_tuple_and_flag_false() {
        let tp = crate::adaptive::decide_tp_params(
            "MOMENTUM_V2",
            false,
            crate::adaptive::AdaptiveMode::Active,
            0.30,
            0.60,
            1.00,
            0.40,
            0.80,
            1.20,
        );
        assert!(!tp.is_adaptive());
        let (t0, t1, t2) = tp.values();
        assert!((t0 - 0.30).abs() < 1e-12);
        assert!((t1 - 0.60).abs() < 1e-12);
        assert!((t2 - 1.00).abs() < 1e-12);
    }

    #[test]
    fn forensics_adaptive_tp_decision_persists_adaptive_tuple_and_flag_true() {
        let tp = crate::adaptive::decide_tp_params(
            "MOMENTUM_V2",
            true,
            crate::adaptive::AdaptiveMode::Active,
            0.30,
            0.60,
            1.00,
            0.40,
            0.80,
            1.20,
        );
        assert!(tp.is_adaptive());
        let (t0, t1, t2) = tp.values();
        assert!((t0 - 0.40).abs() < 1e-12);
        assert!((t1 - 0.80).abs() < 1e-12);
        assert!((t2 - 1.20).abs() < 1e-12);
    }

    #[test]
    fn forensics_open_time_values_are_used_directly_not_recomputed() {
        // Проверяем, что метод агрегатора берёт ровно те значения, что ему
        // передают, без скрытого пересчёта (нужно для инварианта «open-time
        // values carried to close without recomputation»).
        let agg = MomentumV2ParamSourceAgg::new();
        let static_tox_val = -0.6789;
        let adaptive_tp0 = 0.1234;
        let adaptive_tp1 = 0.5678;
        let adaptive_tp2 = 0.9999;
        agg.record_open_toxic_threshold(false, static_tox_val);
        agg.record_open_tp_ladder(true, adaptive_tp0, adaptive_tp1, adaptive_tp2);
        let s = agg.take_snapshot();
        // Точность сохраняется до последнего знака после round-trip через micro-%.
        let back_tox = MomentumV2ParamSourceAgg::avg_open_param_pct(
            s.sum_open_toxic_threshold_micro_static,
            s.count_open_toxic_threshold_static,
        );
        let back_tp0 = MomentumV2ParamSourceAgg::avg_open_param_pct(
            s.sum_open_tp0_micro_adaptive,
            s.count_open_tp_adaptive,
        );
        assert!((back_tox - static_tox_val).abs() < 1e-6);
        assert!((back_tp0 - adaptive_tp0).abs() < 1e-6);
    }

    #[test]
    fn forensics_log_line_contains_all_required_fields_zero_safe() {
        let agg = MomentumV2ParamSourceAgg::new();
        let empty = agg.take_snapshot();
        let line_e = MomentumV2ParamSourceAgg::format_5m_open_param_forensics_line(&empty);
        assert!(line_e.starts_with("[MOMENTUM_V2_OPEN_PARAM_FORENSICS]"));
        // Все требуемые raw-поля/средние должны присутствовать даже на пустом окне.
        for tag in [
            "opened_total=",
            "opened_static=",
            "opened_adaptive_toxic_only=",
            "opened_adaptive_tp_only=",
            "opened_adaptive_both=",
            "avg_open_toxic_threshold_pct_static=",
            "avg_open_toxic_threshold_pct_adaptive=",
            "avg_open_tp0_pct_static=",
            "avg_open_tp0_pct_adaptive=",
            "avg_open_tp1_pct_static=",
            "avg_open_tp1_pct_adaptive=",
            "avg_open_tp2_pct_static=",
            "avg_open_tp2_pct_adaptive=",
        ] {
            assert!(line_e.contains(tag), "tag `{}` missing in: {}", tag, line_e);
        }
        // Populated: static-avg(toxic) = (-0.40 + -0.60)/2 = -0.50;
        //            adaptive-avg(toxic) = -0.30;
        //            static-avg(tp0) = (0.20 + 0.30)/2 = 0.25; adaptive-avg(tp0) = 0.40.
        agg.record_open(MomentumV2ParamSource::Static);
        agg.record_open(MomentumV2ParamSource::Static);
        agg.record_open(MomentumV2ParamSource::AdaptiveToxicAndTp);
        agg.record_open_toxic_threshold(false, -0.40);
        agg.record_open_toxic_threshold(false, -0.60);
        agg.record_open_toxic_threshold(true, -0.30);
        agg.record_open_tp_ladder(false, 0.20, 0.50, 0.90);
        agg.record_open_tp_ladder(false, 0.30, 0.60, 1.10);
        agg.record_open_tp_ladder(true, 0.40, 0.80, 1.20);
        let snap = agg.take_snapshot();
        let line = MomentumV2ParamSourceAgg::format_5m_open_param_forensics_line(&snap);
        assert!(line.contains("opened_total=3"));
        assert!(line.contains("opened_static=2"));
        assert!(line.contains("opened_adaptive_both=1"));
        assert!(
            line.contains("avg_open_toxic_threshold_pct_static=-0.500000"),
            "line={}",
            line
        );
        assert!(line.contains("avg_open_toxic_threshold_pct_adaptive=-0.300000"));
        assert!(line.contains("avg_open_tp0_pct_static=0.250000"));
        assert!(line.contains("avg_open_tp0_pct_adaptive=0.400000"));
        assert!(line.contains("avg_open_tp1_pct_static=0.550000"));
        assert!(line.contains("avg_open_tp2_pct_adaptive=1.200000"));
    }
}
