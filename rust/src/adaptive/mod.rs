//! Adaptive Layer Phase 1 для MOMENTUM_V2.
//!
//! Design Doc v0.2. Этот модуль:
//! - копит закрытые сделки (см. [`aggregator`]),
//! - пересчитывает candidate-параметры статистическими методами (см. [`calibration`]),
//! - применяет per-subsystem guards ([`guards`]),
//! - хранит runtime-snapshot в `Arc<RwLock<AdaptiveParams>>`.
//!
//! **Phase 1 work-mode — `Observe`**: Layer считает и логирует, но НЕ применяет параметры к стратегии.
//! Переключение в `Active` — ручное (см. §8 Design Doc v0.2).

pub mod aggregator;
pub mod calibration;
pub mod guards;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use crate::audit::trade_exit_record::TradeExitRecord;

use aggregator::{TradeAggregator, DEFAULT_GLOBAL_CAP, DEFAULT_SYMBOL_CAP, DEFAULT_TTL_MS};
use calibration::{
    alpha_for, effective_mfe_pct, ema_step, include_for_toxic, include_for_tp, quartiles,
    relative_delta, time_to_tp0_ms, winsorize, WINSOR_PCT,
};
use guards::{evaluate as evaluate_guards, GuardPolicy};

/// Режим работы.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdaptiveMode {
    /// Полностью выключено — `snapshot()` всё равно работает, но возвращает `defaults`.
    Off,
    /// Считаем/логируем, но стратегия НЕ должна читать `snapshot()` для подмены параметров.
    Observe,
    /// Стратегия может читать `snapshot()`. Активация Phase 1 — вручную.
    Active,
}

impl AdaptiveMode {
    /// Ровно как в контрольном файле: `off` / `observe` / `active` (case-insensitive,
    /// допускается trim whitespace и окружающие `\r\n`). Пустые / неизвестные значения —
    /// `None` (вызывающий код должен игнорировать попытку переключения).
    pub fn parse(s: &str) -> Option<AdaptiveMode> {
        let t = s.trim();
        if t.is_empty() {
            return None;
        }
        match t.to_ascii_lowercase().as_str() {
            "off" => Some(AdaptiveMode::Off),
            "observe" => Some(AdaptiveMode::Observe),
            "active" => Some(AdaptiveMode::Active),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            AdaptiveMode::Off => "Off",
            AdaptiveMode::Observe => "Observe",
            AdaptiveMode::Active => "Active",
        }
    }
}

/// Forensics (task PERSIST EXACT OPEN-TIME ADAPTIVE PARAMS): стабильный числовой код
/// `AdaptiveMode` для записи в `TradeExitRecord.momentum_v2_open_mode`. Маппинг
/// зафиксирован: `Off=0`, `Observe=1`, `Active=2`.
#[inline]
pub fn adaptive_mode_code(mode: AdaptiveMode) -> u8 {
    match mode {
        AdaptiveMode::Off => 0,
        AdaptiveMode::Observe => 1,
        AdaptiveMode::Active => 2,
    }
}

/// Обратное преобразование `u8 → AdaptiveMode` (для тестов / форматтеров логов).
/// Неизвестные значения → `None`.
#[inline]
pub fn adaptive_mode_from_code(code: u8) -> Option<AdaptiveMode> {
    match code {
        0 => Some(AdaptiveMode::Off),
        1 => Some(AdaptiveMode::Observe),
        2 => Some(AdaptiveMode::Active),
        _ => None,
    }
}

/// Источник параметров текущего `snapshot()`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParamSource {
    Defaults,
    Global,
    Symbol(String),
}

/// Runtime-параметры, читаемые стратегией. `Copy` — без аллокаций при snapshot().
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AdaptiveParams {
    pub toxic_threshold_pct: f64,
    pub toxic_min_hold_ms: u64,
    pub tp0_pct: f64,
    pub tp1_pct: f64,
    pub tp2_pct: f64,
    /// Монотонный счётчик успешных обновлений (для корреляции с логами).
    pub generation: u64,
}

impl AdaptiveParams {
    /// Safe-defaults на старте (Design Doc v0.2 §D5 clamps — середины диапазонов, консервативно).
    pub fn defaults() -> Self {
        Self {
            toxic_threshold_pct: -0.40,
            toxic_min_hold_ms: 10_000,
            tp0_pct: 0.30,
            tp1_pct: 0.60,
            tp2_pct: 1.00,
            generation: 0,
        }
    }
}

/// Жёсткие clamp-рельсы (Design Doc v0.2 §D5). Применяются на чтении `snapshot()`,
/// внутреннее EMA-состояние хранится без clamp.
#[derive(Debug, Clone, Copy)]
pub struct ClampBounds {
    pub toxic_threshold_pct: (f64, f64),
    pub tp0_pct: (f64, f64),
    pub tp1_pct: (f64, f64),
    pub tp2_pct: (f64, f64),
    pub toxic_min_hold_ms: (u64, u64),
}

impl Default for ClampBounds {
    fn default() -> Self {
        Self {
            toxic_threshold_pct: (-1.50, -0.20),
            tp0_pct: (0.10, 1.00),
            tp1_pct: (0.20, 2.00),
            tp2_pct: (0.30, 3.00),
            toxic_min_hold_ms: (5_000, 60_000),
        }
    }
}

#[inline]
fn clamp_f(v: f64, lo: f64, hi: f64) -> f64 {
    if !v.is_finite() {
        return lo;
    }
    v.max(lo).min(hi)
}

#[inline]
fn clamp_u(v: u64, lo: u64, hi: u64) -> u64 {
    v.max(lo).min(hi)
}

fn apply_clamps_monotonic(mut p: AdaptiveParams, b: &ClampBounds) -> AdaptiveParams {
    p.toxic_threshold_pct = clamp_f(
        p.toxic_threshold_pct,
        b.toxic_threshold_pct.0,
        b.toxic_threshold_pct.1,
    );
    p.tp0_pct = clamp_f(p.tp0_pct, b.tp0_pct.0, b.tp0_pct.1);
    p.tp1_pct = clamp_f(p.tp1_pct, b.tp1_pct.0, b.tp1_pct.1);
    p.tp2_pct = clamp_f(p.tp2_pct, b.tp2_pct.0, b.tp2_pct.1);
    p.toxic_min_hold_ms = clamp_u(
        p.toxic_min_hold_ms,
        b.toxic_min_hold_ms.0,
        b.toxic_min_hold_ms.1,
    );
    if p.tp1_pct < p.tp0_pct {
        p.tp1_pct = p.tp0_pct;
    }
    if p.tp2_pct < p.tp1_pct {
        p.tp2_pct = p.tp1_pct;
    }
    p
}

/// Safety-clamp границы TOXIC threshold при частичном Active rollout (task
/// `ENABLE ADAPTIVE MODE — TOXIC ONLY`). Соответствуют `ClampBounds::default().toxic_threshold_pct`,
/// но зафиксированы отдельными константами, чтобы clamp в точке применения нельзя было
/// случайно разъехать с clamp в `apply_clamps_monotonic`.
pub const TOXIC_THRESHOLD_PCT_CLAMP_LO: f64 = -1.50;
pub const TOXIC_THRESHOLD_PCT_CLAMP_HI: f64 = -0.20;

/// Решение switch'а для TOXIC threshold: какое значение реально применять к стратегии.
///
/// - `Static(v)` — использовать статический `config.toxic_excursion_threshold_pct`
///   (adaptive выключен, или mode != Active, или strategy не MOMENTUM_V2).
/// - `Adaptive { applied, raw }` — использовать adaptive (уже clamped до
///   `[TOXIC_THRESHOLD_PCT_CLAMP_LO, TOXIC_THRESHOLD_PCT_CLAMP_HI]`);
///   `raw` — исходное snapshot-значение до clamp'а (для лога / диагностики).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ToxicThresholdDecision {
    Static(f64),
    Adaptive { applied: f64, raw: f64 },
}

impl ToxicThresholdDecision {
    #[inline]
    pub fn value(&self) -> f64 {
        match *self {
            ToxicThresholdDecision::Static(v) => v,
            ToxicThresholdDecision::Adaptive { applied, .. } => applied,
        }
    }
    #[inline]
    pub fn is_adaptive(&self) -> bool {
        matches!(self, ToxicThresholdDecision::Adaptive { .. })
    }
}

/// Чистое решение: какое значение TOXIC threshold использовать. Применяется только
/// к `MOMENTUM_V2`, и только если `adaptive_toxic_enabled && mode == Active`.
/// Safety-clamp (`[-1.5, -0.2]`) применяется ПЕРЕД возвратом `Adaptive`, даже если в
/// `AdaptiveParams.toxic_threshold_pct` уже применён clamp из `apply_clamps_monotonic`.
#[inline]
pub fn decide_toxic_threshold(
    strategy: &str,
    adaptive_toxic_enabled: bool,
    mode: AdaptiveMode,
    static_threshold: f64,
    adaptive_snapshot_value: f64,
) -> ToxicThresholdDecision {
    if strategy != "MOMENTUM_V2" || !adaptive_toxic_enabled || mode != AdaptiveMode::Active {
        return ToxicThresholdDecision::Static(static_threshold);
    }
    let raw = adaptive_snapshot_value;
    let applied = if raw.is_finite() {
        raw.max(TOXIC_THRESHOLD_PCT_CLAMP_LO)
            .min(TOXIC_THRESHOLD_PCT_CLAMP_HI)
    } else {
        TOXIC_THRESHOLD_PCT_CLAMP_LO
    };
    ToxicThresholdDecision::Adaptive { applied, raw }
}

/// Канонический тэг источника параметров для конкретной сделки MOMENTUM_V2.
/// Ставится один раз в момент открытия и не пересчитывается на close —
/// нужен как «cohort label» чтобы разводить статистику static vs adaptive-трейдов
/// без post-hoc join'ов.
///
/// Дискриминанты стабильны и совпадают с `as_u8` / `from_u8`, чтобы их можно
/// было тривиально сериализовать как `Option<u8>` в `TradeExitRecord` (старые
/// JSONL без поля читаются как `None` через `#[serde(default)]`).
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MomentumV2ParamSource {
    Static = 0,
    AdaptiveToxicOnly = 1,
    AdaptiveTpOnly = 2,
    AdaptiveToxicAndTp = 3,
}

impl MomentumV2ParamSource {
    pub const ALL: [MomentumV2ParamSource; 4] = [
        MomentumV2ParamSource::Static,
        MomentumV2ParamSource::AdaptiveToxicOnly,
        MomentumV2ParamSource::AdaptiveTpOnly,
        MomentumV2ParamSource::AdaptiveToxicAndTp,
    ];

    #[inline]
    pub fn as_u8(self) -> u8 {
        self as u8
    }

    #[inline]
    pub fn from_u8(v: u8) -> Option<MomentumV2ParamSource> {
        match v {
            0 => Some(MomentumV2ParamSource::Static),
            1 => Some(MomentumV2ParamSource::AdaptiveToxicOnly),
            2 => Some(MomentumV2ParamSource::AdaptiveTpOnly),
            3 => Some(MomentumV2ParamSource::AdaptiveToxicAndTp),
            _ => None,
        }
    }

    #[inline]
    pub fn as_str(self) -> &'static str {
        match self {
            MomentumV2ParamSource::Static => "static",
            MomentumV2ParamSource::AdaptiveToxicOnly => "adaptive_toxic_only",
            MomentumV2ParamSource::AdaptiveTpOnly => "adaptive_tp_only",
            MomentumV2ParamSource::AdaptiveToxicAndTp => "adaptive_toxic_and_tp",
        }
    }
}

/// Pure mapping (toxic_decision, tp_decision) → cohort tag. Основано на
/// `is_adaptive()` обеих decision'ов: только сам факт, что decision вернул
/// `Adaptive`, считается адаптивным (как и в hot-path).
#[inline]
pub fn classify_param_source(
    toxic: &ToxicThresholdDecision,
    tp: &TpDecision,
) -> MomentumV2ParamSource {
    match (toxic.is_adaptive(), tp.is_adaptive()) {
        (false, false) => MomentumV2ParamSource::Static,
        (true, false) => MomentumV2ParamSource::AdaptiveToxicOnly,
        (false, true) => MomentumV2ParamSource::AdaptiveTpOnly,
        (true, true) => MomentumV2ParamSource::AdaptiveToxicAndTp,
    }
}

/// Safety-clamp границы TP levels при частичном Active rollout
/// (task `ENABLE ADAPTIVE TP READ-PATH`). Совпадают с `ClampBounds::default().tpN_pct`,
/// но зафиксированы отдельными константами, чтобы clamp в точке применения нельзя было
/// случайно разъехать с clamp в `apply_clamps_monotonic`.
pub const TP0_PCT_CLAMP_LO: f64 = 0.10;
pub const TP0_PCT_CLAMP_HI: f64 = 1.00;
pub const TP1_PCT_CLAMP_LO: f64 = 0.20;
pub const TP1_PCT_CLAMP_HI: f64 = 2.00;
pub const TP2_PCT_CLAMP_LO: f64 = 0.30;
pub const TP2_PCT_CLAMP_HI: f64 = 3.00;

/// Решение switch'а для TP-лестницы: какие значения реально применять при построении
/// TP для НОВОЙ позиции MOMENTUM_V2.
///
/// - `Static { tp0, tp1, tp2 }` — статические `config.momentum_v2_tpN_pct`
///   (adaptive выключен, или mode != Active, или strategy не MOMENTUM_V2, или любой из
///   adaptive-входов non-finite и безопасный fix невозможен).
/// - `Adaptive { applied_tpN, raw_tpN }` — adaptive, уже clamped по
///   `[TPN_PCT_CLAMP_LO, TPN_PCT_CLAMP_HI]` и с принудительной монотонностью
///   `tp0 <= tp1 <= tp2`; `raw_*` — исходные snapshot-значения до fix/clamp.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TpDecision {
    Static {
        tp0: f64,
        tp1: f64,
        tp2: f64,
    },
    Adaptive {
        applied_tp0: f64,
        applied_tp1: f64,
        applied_tp2: f64,
        raw_tp0: f64,
        raw_tp1: f64,
        raw_tp2: f64,
    },
}

impl TpDecision {
    /// Финальные значения tp0/tp1/tp2 для построения TP ladder.
    #[inline]
    pub fn values(&self) -> (f64, f64, f64) {
        match *self {
            TpDecision::Static { tp0, tp1, tp2 } => (tp0, tp1, tp2),
            TpDecision::Adaptive {
                applied_tp0,
                applied_tp1,
                applied_tp2,
                ..
            } => (applied_tp0, applied_tp1, applied_tp2),
        }
    }
    #[inline]
    pub fn is_adaptive(&self) -> bool {
        matches!(self, TpDecision::Adaptive { .. })
    }
}

#[inline]
fn clamp_tp(raw: f64, lo: f64, hi: f64) -> f64 {
    if raw.is_finite() {
        raw.max(lo).min(hi)
    } else {
        lo
    }
}

/// Чистое решение: какие значения tp0/tp1/tp2 применять при открытии НОВОЙ позиции.
/// Применяется только к `MOMENTUM_V2`, и только если `adaptive_tp_enabled && mode == Active`.
///
/// Safety:
/// 1. Любой non-finite adaptive вход → fallback на static (безопасно, без паники).
/// 2. Каждое значение clamped по `[TPN_PCT_CLAMP_LO, TPN_PCT_CLAMP_HI]`.
/// 3. Монотонность `tp0 <= tp1 <= tp2` принудительно восстанавливается после clamp.
/// 4. Если после fix хотя бы одна пара совпала так, что tuple «слипся» (tp0==tp1==tp2
///    на любом из клампов) — не fail, просто возвращаем значения: downstream
///    увидит одинаковые уровни и сам выберет как строить ladder. Но если всё tuple
///    целиком non-finite (fallback lo/lo/lo) мы считаем это degenerate и откатываемся
///    на static — так безопаснее для новой позиции.
#[inline]
pub fn decide_tp_params(
    strategy: &str,
    adaptive_tp_enabled: bool,
    mode: AdaptiveMode,
    static_tp0_pct: f64,
    static_tp1_pct: f64,
    static_tp2_pct: f64,
    adaptive_tp0_pct: f64,
    adaptive_tp1_pct: f64,
    adaptive_tp2_pct: f64,
) -> TpDecision {
    let static_dec = TpDecision::Static {
        tp0: static_tp0_pct,
        tp1: static_tp1_pct,
        tp2: static_tp2_pct,
    };
    if strategy != "MOMENTUM_V2" || !adaptive_tp_enabled || mode != AdaptiveMode::Active {
        return static_dec;
    }
    // Policy: если все три adaptive входа NaN/Inf — это неинициализированный / битый
    // snapshot, адаптив на такой ошибке применять НЕЛЬЗЯ — тихо падаем на static.
    if !adaptive_tp0_pct.is_finite()
        && !adaptive_tp1_pct.is_finite()
        && !adaptive_tp2_pct.is_finite()
    {
        return static_dec;
    }
    let raw_tp0 = adaptive_tp0_pct;
    let raw_tp1 = adaptive_tp1_pct;
    let raw_tp2 = adaptive_tp2_pct;

    let t0 = clamp_tp(raw_tp0, TP0_PCT_CLAMP_LO, TP0_PCT_CLAMP_HI);
    let mut t1 = clamp_tp(raw_tp1, TP1_PCT_CLAMP_LO, TP1_PCT_CLAMP_HI);
    let mut t2 = clamp_tp(raw_tp2, TP2_PCT_CLAMP_LO, TP2_PCT_CLAMP_HI);

    if t1 < t0 {
        t1 = t0;
    }
    if t2 < t1 {
        t2 = t1;
    }

    // Повторный sanity: после fix всё должно быть finite и монотонно.
    let sane = t0.is_finite()
        && t1.is_finite()
        && t2.is_finite()
        && t0 <= t1
        && t1 <= t2
        && t0 >= TP0_PCT_CLAMP_LO
        && t2 <= TP2_PCT_CLAMP_HI;
    if !sane {
        return static_dec;
    }

    TpDecision::Adaptive {
        applied_tp0: t0,
        applied_tp1: t1,
        applied_tp2: t2,
        raw_tp0,
        raw_tp1,
        raw_tp2,
    }
}

/// Параметры триггера пересчёта (Design Doc v0.2 §D1).
#[derive(Debug, Clone, Copy)]
pub struct RecomputeConfig {
    /// Раз в N успешно принятых сделок.
    pub every_n_trades: u64,
    /// Не чаще раза в `rate_limit_ms`.
    pub rate_limit_ms: u64,
    pub ttl_ms: u64,
}

impl Default for RecomputeConfig {
    fn default() -> Self {
        Self {
            every_n_trades: 10,
            rate_limit_ms: 300_000,
            ttl_ms: DEFAULT_TTL_MS,
        }
    }
}

/// Главный entry-point для стратегии. Thread-safe.
pub struct AdaptiveLayer {
    mode: RwLock<AdaptiveMode>,
    params: Arc<RwLock<AdaptiveParams>>,
    /// Внутреннее EMA-состояние БЕЗ clamp'а.
    raw_state: RwLock<AdaptiveParams>,
    bounds: ClampBounds,
    aggregator: RwLock<TradeAggregator>,
    recompute_cfg: RecomputeConfig,
    last_recompute_ms: AtomicU64,
    update_count: AtomicU64,
}

impl AdaptiveLayer {
    pub fn new(mode: AdaptiveMode) -> Self {
        Self::with_config(mode, RecomputeConfig::default(), ClampBounds::default())
    }

    pub fn with_config(
        mode: AdaptiveMode,
        recompute_cfg: RecomputeConfig,
        bounds: ClampBounds,
    ) -> Self {
        let defaults = AdaptiveParams::defaults();
        Self {
            mode: RwLock::new(mode),
            params: Arc::new(RwLock::new(defaults)),
            raw_state: RwLock::new(defaults),
            bounds,
            aggregator: RwLock::new(TradeAggregator::new(DEFAULT_GLOBAL_CAP, DEFAULT_SYMBOL_CAP)),
            recompute_cfg,
            last_recompute_ms: AtomicU64::new(0),
            update_count: AtomicU64::new(0),
        }
    }

    #[inline]
    pub fn mode(&self) -> AdaptiveMode {
        let g = match self.mode.read() {
            Ok(g) => g,
            Err(poisoned) => {
                tracing::warn!(
                    target: "adaptive",
                    "[ADAPTIVE_RWLOCK_POISONED] component=mode access=read action=use_poisoned_snapshot function=mode"
                );
                poisoned.into_inner()
            }
        };
        *g
    }

    /// Устанавливает режим. Если mode изменился — возвращает `Some((old, new))` и пишет
    /// структурированный лог `[ADAPTIVE_MODE_SWITCH] old=... new=...`. Если равен
    /// текущему — возвращает `None` и НЕ логирует (чтобы 10s-поллер не спамил журнал).
    pub fn set_mode(&self, mode: AdaptiveMode) -> Option<(AdaptiveMode, AdaptiveMode)> {
        let mut w = match self.mode.write() {
            Ok(g) => g,
            Err(poisoned) => {
                tracing::warn!(
                    target: "adaptive",
                    "[ADAPTIVE_RWLOCK_POISONED] component=mode access=write action=use_poisoned_snapshot function=set_mode"
                );
                poisoned.into_inner()
            }
        };
        let old = *w;
        if old == mode {
            return None;
        }
        *w = mode;
        drop(w);
        tracing::info!(
            target: "strategy",
            "[ADAPTIVE_MODE_SWITCH] old={} new={}",
            old.as_str(),
            mode.as_str(),
        );
        Some((old, mode))
    }

    /// Runtime-переключатель из строки (контент файла `adaptive_mode.txt`). Поведение:
    /// - empty / unknown / non-finite → `None`, mode не трогаем;
    /// - валидное + совпадает с текущим → `None` (no-op, нет лога);
    /// - валидное + отличается → `set_mode(new)` → `Some((old, new))` + `[ADAPTIVE_MODE_SWITCH]`.
    pub fn apply_mode_from_file_value(&self, raw: &str) -> Option<(AdaptiveMode, AdaptiveMode)> {
        let parsed = AdaptiveMode::parse(raw)?;
        self.set_mode(parsed)
    }

    /// Snapshot параметров для runtime-чтения стратегией. Всегда применяет clamp/monotonicity fix.
    pub fn snapshot(&self) -> AdaptiveParams {
        let g = match self.raw_state.read() {
            Ok(g) => g,
            Err(poisoned) => {
                tracing::warn!(
                    target: "adaptive",
                    "[ADAPTIVE_RWLOCK_POISONED] component=raw_state access=read action=use_poisoned_snapshot function=snapshot"
                );
                poisoned.into_inner()
            }
        };
        let raw = *g;
        apply_clamps_monotonic(raw, &self.bounds)
    }

    /// Событийный хук: вызывается после каждой успешно закрытой сделки.
    /// Безопасен к Phase 1 (Observe) — никогда не пишет в `params`, пока не разрешит guard.
    pub fn on_trade_close(&self, rec: &TradeExitRecord) {
        if self.mode() == AdaptiveMode::Off {
            return;
        }
        if rec.strategy != "MOMENTUM_V2" {
            return;
        }
        let accepted = {
            let mut agg = match self.aggregator.write() {
                Ok(g) => g,
                Err(_) => {
                    tracing::warn!(
                        target: "adaptive",
                        "[ADAPTIVE_RWLOCK_POISONED] component=aggregator access=write action=skip_trade_record function=on_trade_close"
                    );
                    return;
                }
            };
            agg.push(rec);
            agg.accepted_count()
        };
        if self.should_recompute(accepted, rec.ts_ms) {
            self.recompute(rec.ts_ms);
        }
    }

    fn should_recompute(&self, accepted: u64, now_ms: u64) -> bool {
        if accepted == 0 || self.recompute_cfg.every_n_trades == 0 {
            return false;
        }
        if accepted % self.recompute_cfg.every_n_trades != 0 {
            return false;
        }
        let last = self.last_recompute_ms.load(Ordering::Relaxed);
        if last > 0 && now_ms.saturating_sub(last) < self.recompute_cfg.rate_limit_ms {
            return false;
        }
        true
    }

    fn recompute(&self, now_ms: u64) {
        self.last_recompute_ms.store(now_ms, Ordering::Relaxed);

        let (window_records, agg_global_len) = {
            let agg = match self.aggregator.read() {
                Ok(g) => g,
                Err(poisoned) => {
                    tracing::warn!(
                        target: "adaptive",
                        "[ADAPTIVE_RWLOCK_POISONED] component=aggregator access=read action=use_poisoned_snapshot function=recompute"
                    );
                    poisoned.into_inner()
                }
            };
            let n = agg.global_len();
            let cloned: Vec<TradeExitRecord> = agg.global_window().into_iter().cloned().collect();
            (cloned, n)
        };
        let refs: Vec<&TradeExitRecord> = window_records.iter().collect();
        let guards: GuardPolicy = evaluate_guards(&refs, now_ms, self.recompute_cfg.ttl_ms);

        let active = self.mode() == AdaptiveMode::Active;
        let current = {
            let g = match self.raw_state.read() {
                Ok(g) => g,
                Err(poisoned) => {
                    tracing::warn!(
                        target: "adaptive",
                        "[ADAPTIVE_RWLOCK_POISONED] component=raw_state access=read action=use_poisoned_snapshot function=recompute"
                    );
                    poisoned.into_inner()
                }
            };
            *g
        };
        let mut next = current;
        let mut applied_any = false;

        if guards.can_update_toxic {
            if let Some(candidate) = compute_toxic_candidate(&refs) {
                let rd = relative_delta(current.toxic_threshold_pct, candidate, 0.10);
                let a = alpha_for(rd);
                let blended = ema_step(current.toxic_threshold_pct, candidate, a);
                if blended.is_finite() {
                    next.toxic_threshold_pct = blended;
                    applied_any = true;
                }
            }
        } else {
            emit_guard_skip("toxic", &guards);
        }

        if guards.can_update_tp {
            if let Some((p25, p50, p75)) = compute_tp_candidate(&refs) {
                let rd0 = relative_delta(current.tp0_pct, p25, 0.05);
                let rd1 = relative_delta(current.tp1_pct, p50, 0.05);
                let rd2 = relative_delta(current.tp2_pct, p75, 0.05);
                next.tp0_pct = ema_step(current.tp0_pct, p25, alpha_for(rd0));
                next.tp1_pct = ema_step(current.tp1_pct, p50, alpha_for(rd1));
                next.tp2_pct = ema_step(current.tp2_pct, p75, alpha_for(rd2));
                applied_any = true;
            }
        } else {
            emit_guard_skip("tp", &guards);
        }

        if guards.can_update_hold {
            if let Some(p25) = compute_hold_candidate_ms(&refs) {
                let rd = relative_delta(current.toxic_min_hold_ms as f64, p25 as f64, 1000.0);
                let a = alpha_for(rd);
                let blended = ema_step(current.toxic_min_hold_ms as f64, p25 as f64, a).round();
                if blended.is_finite() && blended >= 0.0 {
                    next.toxic_min_hold_ms = blended as u64;
                    applied_any = true;
                }
            }
        } else {
            emit_guard_skip("hold", &guards);
        }

        if applied_any {
            let gen = self.update_count.fetch_add(1, Ordering::Relaxed) + 1;
            next.generation = gen;
            match self.raw_state.write() {
                Ok(mut g) => {
                    *g = next;
                }
                Err(poisoned) => {
                    tracing::warn!(
                        target: "adaptive",
                        "[ADAPTIVE_RWLOCK_POISONED] component=raw_state access=write action=use_poisoned_snapshot function=recompute_commit"
                    );
                    *poisoned.into_inner() = next;
                }
            }
            if active {
                match self.params.write() {
                    Ok(mut g) => {
                        *g = next;
                    }
                    Err(poisoned) => {
                        tracing::warn!(
                            target: "adaptive",
                            "[ADAPTIVE_RWLOCK_POISONED] component=params access=write action=use_poisoned_snapshot function=recompute_commit"
                        );
                        *poisoned.into_inner() = next;
                    }
                }
            }
            let applied = apply_clamps_monotonic(next, &self.bounds);
            tracing::info!(
                target: "strategy",
                "[ADAPTIVE_UPDATE] mode={:?} window={} gen={} toxic_pct={:.4} min_hold_ms={} tp0={:.4} tp1={:.4} tp2={:.4}",
                self.mode(),
                agg_global_len,
                applied.generation,
                applied.toxic_threshold_pct,
                applied.toxic_min_hold_ms,
                applied.tp0_pct,
                applied.tp1_pct,
                applied.tp2_pct,
            );
        }

        let snap = apply_clamps_monotonic(next, &self.bounds);
        tracing::info!(
            target: "strategy",
            "[ADAPTIVE_PARAMS] mode={:?} window={} gen={} toxic_pct={:.4} min_hold_ms={} tp0={:.4} tp1={:.4} tp2={:.4} guards=(tox={},tp={},hold={})",
            self.mode(),
            agg_global_len,
            snap.generation,
            snap.toxic_threshold_pct,
            snap.toxic_min_hold_ms,
            snap.tp0_pct,
            snap.tp1_pct,
            snap.tp2_pct,
            guards.can_update_toxic,
            guards.can_update_tp,
            guards.can_update_hold,
        );
    }
}

fn emit_guard_skip(subsystem: &str, guards: &GuardPolicy) {
    let relevant: Vec<&String> = guards
        .reasons
        .iter()
        .filter(|r| r.starts_with(subsystem))
        .collect();
    if !relevant.is_empty() {
        tracing::info!(
            target: "strategy",
            "[ADAPTIVE_GUARD_SKIP] subsystem={} reasons={:?}",
            subsystem,
            relevant
        );
    }
}

fn compute_toxic_candidate(records: &[&TradeExitRecord]) -> Option<f64> {
    let mae_abs: Vec<f64> = records
        .iter()
        .copied()
        .filter(|r| include_for_toxic(r))
        .filter_map(|r| {
            if r.max_adverse_pct.is_finite() {
                Some(r.max_adverse_pct.abs())
            } else {
                None
            }
        })
        .collect();
    if mae_abs.is_empty() {
        return None;
    }
    let w = winsorize(&mae_abs, WINSOR_PCT);
    let (_p25, _p50, p75) = quartiles(&w)?;
    Some(-p75)
}

fn compute_tp_candidate(records: &[&TradeExitRecord]) -> Option<(f64, f64, f64)> {
    let values: Vec<f64> = records
        .iter()
        .copied()
        .filter(|r| include_for_tp(r))
        .filter_map(|r| effective_mfe_pct(r))
        .collect();
    if values.is_empty() {
        return None;
    }
    let w = winsorize(&values, WINSOR_PCT);
    quartiles(&w)
}

/// Self-protection (task ADD SELF-PROTECTION): какая из adaptive-когорт была
/// фактически сравнена со static в конкретном 5m-окне. Захватывается в
/// `AutoDemoteDecision` — нужно как поле `checked_cohort` в логах
/// `[MOMENTUM_V2_ADAPTIVE_AUTO_DEMOTE_CHECK]` / `[MOMENTUM_V2_ADAPTIVE_AUTO_DEMOTED]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AutoDemoteCohort {
    AdaptiveBoth,
    AdaptiveToxicOnly,
    AdaptiveTpOnly,
}

impl AutoDemoteCohort {
    #[inline]
    pub fn as_str(self) -> &'static str {
        match self {
            AutoDemoteCohort::AdaptiveBoth => "adaptive_both",
            AutoDemoteCohort::AdaptiveToxicOnly => "adaptive_toxic_only",
            AutoDemoteCohort::AdaptiveTpOnly => "adaptive_tp_only",
        }
    }
}

/// Self-protection: выход `evaluate_auto_demote`. Разделяет «нет решения»
/// (фичфлаг выключен / не Active / не хватает выборки) от валидного решения
/// `KeepActive` / `DemoteToObserve` и всегда несёт актуальное значение streak,
/// которое вызывающая сторона обязана записать обратно в runtime-state.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AutoDemoteDecision {
    /// Решение не принято: либо фичфлаг off, либо mode != Active, либо
    /// не набралось `min_*_closes` ни в одной из adaptive-когорт. Streak
    /// в этом случае сбрасывается в 0 (см. контракт в TASK 4).
    NoDecision { new_bad_streak: u64 },
    /// Окно валидно, adaptive-когорта не хуже static-порога: streak может
    /// либо остаться 0 (если был 0), либо сброситься в 0 (если был > 0).
    KeepActive {
        checked_cohort: AutoDemoteCohort,
        edge_delta_pct: f64,
        new_bad_streak: u64,
    },
    /// Окно валидно и adaptive хуже static на `>= threshold` подряд
    /// `consecutive_windows_required` окон. Вызывающая сторона обязана
    /// выполнить `set_mode(Observe)` и сбросить streak.
    DemoteToObserve {
        checked_cohort: AutoDemoteCohort,
        edge_delta_pct: f64,
        new_bad_streak: u64,
    },
}

/// Self-protection: чистая функция авто-демоушна. Без I/O, без чтения глобалов.
/// Строго детерминирована от аргументов — чтобы её можно было юнит-тестировать
/// без реального `AdaptiveLayer` и 5m-таймера.
///
/// Контракт — см. `TASK 4` в задаче `ADD SELF-PROTECTION`:
/// - feature off ИЛИ mode != Active → `NoDecision { new_bad_streak: 0 }`;
/// - валидной adaptive-когорты нет (все `adaptive_*_count < min_adaptive_closes`) ИЛИ
///   `static_count < min_static_closes` → `NoDecision { new_bad_streak: 0 }`;
/// - выбор когорты: adaptive_both → toxic_only → tp_only (первая с достаточной выборкой);
/// - `edge_delta_pct = avg_adaptive - avg_static`; «плохо» ⇔ `edge_delta_pct <= threshold_pct`
///   (`threshold_pct` отрицательный, см. default `-0.20`);
/// - «плохо» → streak + 1; если новое значение `>= consecutive_windows_required` →
///   `DemoteToObserve { new_bad_streak: new_streak }` (вызов reset'ит его в 0);
/// - «не плохо» → streak = 0 и `KeepActive`.
///
/// NaN/Inf в `avg_pnl_pct` обрабатываются как «не плохо» (`edge_delta_pct`
/// сравнивается через `is_finite` + `<=`), чтобы мусор в PnL не ронял систему
/// в Observe по ошибке.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_auto_demote(
    enabled: bool,
    current_mode: AdaptiveMode,
    min_static_closes: u64,
    min_adaptive_closes: u64,
    edge_delta_threshold_pct: f64,
    consecutive_windows_required: u64,
    static_count: u64,
    static_avg_pnl_pct: f64,
    adaptive_both_count: u64,
    adaptive_both_avg_pnl_pct: f64,
    adaptive_toxic_only_count: u64,
    adaptive_toxic_only_avg_pnl_pct: f64,
    adaptive_tp_only_count: u64,
    adaptive_tp_only_avg_pnl_pct: f64,
    current_bad_streak: u64,
) -> AutoDemoteDecision {
    // Feature gate + режим.
    if !enabled || current_mode != AdaptiveMode::Active {
        return AutoDemoteDecision::NoDecision { new_bad_streak: 0 };
    }
    // Static side обязательна всегда.
    if static_count < min_static_closes {
        return AutoDemoteDecision::NoDecision { new_bad_streak: 0 };
    }
    // Приоритетная выборка когорты: both → toxic_only → tp_only.
    let (checked_cohort, adaptive_avg) = if adaptive_both_count >= min_adaptive_closes {
        (AutoDemoteCohort::AdaptiveBoth, adaptive_both_avg_pnl_pct)
    } else if adaptive_toxic_only_count >= min_adaptive_closes {
        (
            AutoDemoteCohort::AdaptiveToxicOnly,
            adaptive_toxic_only_avg_pnl_pct,
        )
    } else if adaptive_tp_only_count >= min_adaptive_closes {
        (
            AutoDemoteCohort::AdaptiveTpOnly,
            adaptive_tp_only_avg_pnl_pct,
        )
    } else {
        return AutoDemoteDecision::NoDecision { new_bad_streak: 0 };
    };
    // NaN/Inf-safe edge delta: считаем только если оба числа finite,
    // иначе трактуем окно как «не плохо» (нельзя сравнивать).
    let static_avg = static_avg_pnl_pct;
    let edge_delta_pct = adaptive_avg - static_avg;
    let is_bad = edge_delta_pct.is_finite()
        && static_avg.is_finite()
        && adaptive_avg.is_finite()
        && edge_delta_threshold_pct.is_finite()
        && edge_delta_pct <= edge_delta_threshold_pct;
    if is_bad {
        let new_streak = current_bad_streak.saturating_add(1);
        if consecutive_windows_required == 0 || new_streak >= consecutive_windows_required {
            AutoDemoteDecision::DemoteToObserve {
                checked_cohort,
                edge_delta_pct,
                new_bad_streak: new_streak,
            }
        } else {
            AutoDemoteDecision::KeepActive {
                checked_cohort,
                edge_delta_pct,
                new_bad_streak: new_streak,
            }
        }
    } else {
        AutoDemoteDecision::KeepActive {
            checked_cohort,
            edge_delta_pct,
            new_bad_streak: 0,
        }
    }
}

fn compute_hold_candidate_ms(records: &[&TradeExitRecord]) -> Option<u64> {
    let hold_samples: Vec<f64> = records
        .iter()
        .copied()
        .filter(|r| include_for_toxic(r))
        .filter_map(|r| time_to_tp0_ms(r))
        .map(|v| v as f64)
        .collect();
    if hold_samples.is_empty() {
        return None;
    }
    let w = winsorize(&hold_samples, WINSOR_PCT);
    let (p25, _p50, _p75) = quartiles(&w)?;
    if p25.is_finite() && p25 >= 0.0 {
        Some(p25.round() as u64)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk(
        strategy: &str,
        mae: f64,
        mfe: f64,
        ts_ms: u64,
        ceilings: Option<[f64; 3]>,
    ) -> TradeExitRecord {
        TradeExitRecord {
            ts_ms,
            ts_utc: "".into(),
            symbol: "BTC/USDT:USDT".into(),
            strategy: strategy.into(),
            direction: "LONG".into(),
            order_link_id: "o".into(),
            entry_price: 100.0,
            exit_price: 101.0,
            contracts: 1.0,
            contracts_opened_max: 1.0,
            notional_usdt: 100.0,
            hold_duration_ms: 1000,
            pnl_usdt: 0.0,
            pnl_pct: 0.0,
            is_win: false,
            exit_reason: "TIME_EXIT".into(),
            close_reason_resolved: "TIME_EXIT".into(),
            lifecycle_label: "OPEN->TIME".into(),
            realized_r: None,
            tp0_hit: false,
            tp1_hit: false,
            tp2_hit: false,
            max_unrealized_pct: mfe,
            max_adverse_pct: mae,
            obi_at_exit: 0.0,
            vpin_at_exit: 0.0,
            atr_at_exit: 0.0,
            spread_pct_at_exit: 0.0,
            regime_at_exit: "".into(),
            sl_price_final: 0.0,
            sl_updates_count: 0,
            be_triggered: false,
            entry_obi: 0.0,
            entry_vpin: 0.0,
            entry_confidence_score: 0,
            entry_ts_ms: ts_ms.saturating_sub(2000),
            tp0_fill_ts_ms: None,
            tp_ceilings_at_open_pct: ceilings,
            highest_tp_hit: None,
            momentum_v2_param_source: None,
            momentum_v2_open_mode: None,
            momentum_v2_used_adaptive_toxic: None,
            momentum_v2_used_adaptive_tp: None,
            momentum_v2_open_toxic_threshold_pct: None,
            momentum_v2_open_tp0_pct: None,
            momentum_v2_open_tp1_pct: None,
            momentum_v2_open_tp2_pct: None,
            pnl_estimated: None,
            smart_trail_confirmed: false,
            smart_trail_update_count: 0,
            smart_trail_last_confirmed_sl: None,
            smart_trail_activation_r_observed: None,
            entry_order_type: None,
            entry_liquidity: None,
            entry_fee_mode: None,
            entry_fee_bps_est: None,
            entry_spread_savings_bps: None,
            limit_queue_wait_ms: None,
            limit_fill_ratio: None,
            signal_to_fill_ms: None,
            momentum_v3_requotes_used: None,
            momentum_v3_intended_limit_price: None,
            momentum_v3_signal_mid_price: None,
            entry_improvement_bps_vs_signal_mid: None,
            entry_improvement_bps_vs_ioc_ref: None,
        }
    }

    #[test]
    fn observe_recomputes_raw_state_but_guards_gate_updates() {
        let cfg = RecomputeConfig {
            every_n_trades: 25,
            rate_limit_ms: 0,
            ttl_ms: 0,
        };
        let layer = AdaptiveLayer::with_config(AdaptiveMode::Observe, cfg, ClampBounds::default());
        for i in 0..25 {
            let mut r = mk(
                "MOMENTUM_V2",
                -0.25 - (i as f64) * 0.01,
                0.35,
                100 + i,
                None,
            );
            r.is_win = i % 3 == 0;
            layer.on_trade_close(&r);
        }
        let s = layer.snapshot();
        let defaults = AdaptiveParams::defaults();
        assert!(s.toxic_threshold_pct.is_finite());
        assert!(s.tp0_pct >= 0.1);
        assert!(
            s.generation > 0,
            "toxic guard должен пройти с 25 MAE-сэмплами"
        );
        assert_ne!(s.toxic_threshold_pct, defaults.toxic_threshold_pct);
    }

    #[test]
    fn ignores_non_momentum_v2() {
        let layer = AdaptiveLayer::new(AdaptiveMode::Active);
        for i in 0..30 {
            layer.on_trade_close(&mk("VACUUM", -0.5, 0.5, 100 + i, None));
        }
        assert_eq!(
            layer.aggregator.read().unwrap().accepted_count(),
            0,
            "non-MOMENTUM_V2 не должны накапливаться"
        );
    }

    #[test]
    fn snapshot_always_clamped_and_monotonic() {
        let layer = AdaptiveLayer::new(AdaptiveMode::Active);
        {
            let mut raw = layer.raw_state.write().unwrap();
            raw.tp0_pct = 10.0;
            raw.tp1_pct = 0.1;
            raw.tp2_pct = 0.05;
            raw.toxic_threshold_pct = 5.0;
            raw.toxic_min_hold_ms = 1_000_000;
        }
        let s = layer.snapshot();
        let b = ClampBounds::default();
        assert!(s.tp0_pct <= b.tp0_pct.1);
        assert!(s.tp1_pct >= s.tp0_pct);
        assert!(s.tp2_pct >= s.tp1_pct);
        assert!(s.toxic_threshold_pct <= b.toxic_threshold_pct.1);
        assert!(s.toxic_min_hold_ms <= b.toxic_min_hold_ms.1);
    }

    // --- Partial Active rollout (TOXIC only) tests ---

    #[test]
    fn decide_toxic_threshold_non_momentum_v2_always_static() {
        for mode in [
            AdaptiveMode::Off,
            AdaptiveMode::Observe,
            AdaptiveMode::Active,
        ] {
            let d = decide_toxic_threshold("VACUUM", true, mode, -0.55, -0.35);
            assert_eq!(d, ToxicThresholdDecision::Static(-0.55));
            assert!(!d.is_adaptive());
            assert!((d.value() - (-0.55)).abs() < 1e-12);
        }
    }

    #[test]
    fn decide_toxic_threshold_flag_disabled_returns_static() {
        let d = decide_toxic_threshold("MOMENTUM_V2", false, AdaptiveMode::Active, -0.55, -0.35);
        assert_eq!(d, ToxicThresholdDecision::Static(-0.55));
        assert!(!d.is_adaptive());
    }

    #[test]
    fn decide_toxic_threshold_mode_observe_returns_static() {
        let d = decide_toxic_threshold("MOMENTUM_V2", true, AdaptiveMode::Observe, -0.55, -0.35);
        assert_eq!(d, ToxicThresholdDecision::Static(-0.55));
        assert!(!d.is_adaptive());
        let d_off = decide_toxic_threshold("MOMENTUM_V2", true, AdaptiveMode::Off, -0.55, -0.35);
        assert_eq!(d_off, ToxicThresholdDecision::Static(-0.55));
    }

    #[test]
    fn decide_toxic_threshold_active_uses_adaptive_value() {
        let d = decide_toxic_threshold("MOMENTUM_V2", true, AdaptiveMode::Active, -0.55, -0.35);
        assert!(d.is_adaptive());
        match d {
            ToxicThresholdDecision::Adaptive { applied, raw } => {
                assert!((applied - (-0.35)).abs() < 1e-12);
                assert!((raw - (-0.35)).abs() < 1e-12);
            }
            _ => panic!("expected Adaptive"),
        }
    }

    #[test]
    fn decide_toxic_threshold_clamp_applied_on_out_of_range_low() {
        let d = decide_toxic_threshold("MOMENTUM_V2", true, AdaptiveMode::Active, -0.55, -3.00);
        match d {
            ToxicThresholdDecision::Adaptive { applied, raw } => {
                assert!(
                    (applied - TOXIC_THRESHOLD_PCT_CLAMP_LO).abs() < 1e-12,
                    "clamped to lower bound"
                );
                assert!((raw - (-3.00)).abs() < 1e-12, "raw unchanged");
            }
            _ => panic!("expected Adaptive"),
        }
    }

    #[test]
    fn decide_toxic_threshold_clamp_applied_on_out_of_range_high() {
        let d = decide_toxic_threshold("MOMENTUM_V2", true, AdaptiveMode::Active, -0.55, -0.05);
        match d {
            ToxicThresholdDecision::Adaptive { applied, raw } => {
                assert!(
                    (applied - TOXIC_THRESHOLD_PCT_CLAMP_HI).abs() < 1e-12,
                    "clamped to upper bound"
                );
                assert!((raw - (-0.05)).abs() < 1e-12);
            }
            _ => panic!("expected Adaptive"),
        }
    }

    #[test]
    fn decide_toxic_threshold_clamp_applied_on_positive_and_non_finite() {
        let d_pos = decide_toxic_threshold("MOMENTUM_V2", true, AdaptiveMode::Active, -0.55, 5.0);
        let d_nan =
            decide_toxic_threshold("MOMENTUM_V2", true, AdaptiveMode::Active, -0.55, f64::NAN);
        for d in [d_pos, d_nan] {
            match d {
                ToxicThresholdDecision::Adaptive { applied, .. } => {
                    assert!(applied >= TOXIC_THRESHOLD_PCT_CLAMP_LO);
                    assert!(applied <= TOXIC_THRESHOLD_PCT_CLAMP_HI);
                }
                _ => panic!("expected Adaptive"),
            }
        }
    }

    #[test]
    fn decide_toxic_threshold_within_range_passes_through() {
        for raw in [-1.50, -1.00, -0.50, -0.30, -0.20] {
            let d = decide_toxic_threshold("MOMENTUM_V2", true, AdaptiveMode::Active, -0.55, raw);
            match d {
                ToxicThresholdDecision::Adaptive { applied, raw: r } => {
                    assert!((applied - raw).abs() < 1e-12, "no clamp inside range");
                    assert!((r - raw).abs() < 1e-12);
                }
                _ => panic!("expected Adaptive"),
            }
        }
    }

    // --- Runtime mode switch tests (task ENABLE RUNTIME SWITCH) ---

    #[test]
    fn parse_adaptive_mode_accepts_canonical_values_case_insensitive() {
        assert_eq!(AdaptiveMode::parse("off"), Some(AdaptiveMode::Off));
        assert_eq!(AdaptiveMode::parse("OFF"), Some(AdaptiveMode::Off));
        assert_eq!(AdaptiveMode::parse(" off\n"), Some(AdaptiveMode::Off));
        assert_eq!(AdaptiveMode::parse("observe"), Some(AdaptiveMode::Observe));
        assert_eq!(AdaptiveMode::parse("Observe"), Some(AdaptiveMode::Observe));
        assert_eq!(
            AdaptiveMode::parse("\tOBSERVE\r\n"),
            Some(AdaptiveMode::Observe)
        );
        assert_eq!(AdaptiveMode::parse("active"), Some(AdaptiveMode::Active));
        assert_eq!(AdaptiveMode::parse("ACTIVE"), Some(AdaptiveMode::Active));
        assert_eq!(AdaptiveMode::parse("active\n"), Some(AdaptiveMode::Active));
    }

    #[test]
    fn parse_adaptive_mode_rejects_empty_and_invalid() {
        assert_eq!(AdaptiveMode::parse(""), None);
        assert_eq!(AdaptiveMode::parse("   "), None);
        assert_eq!(AdaptiveMode::parse("\n"), None);
        assert_eq!(AdaptiveMode::parse("foo"), None);
        assert_eq!(AdaptiveMode::parse("on"), None);
        assert_eq!(AdaptiveMode::parse("active!"), None);
        assert_eq!(AdaptiveMode::parse("observe active"), None);
        assert_eq!(AdaptiveMode::parse("1"), None);
    }

    #[test]
    fn set_mode_returns_old_and_new_only_on_change() {
        let layer = AdaptiveLayer::new(AdaptiveMode::Observe);
        assert_eq!(layer.mode(), AdaptiveMode::Observe);
        let r1 = layer.set_mode(AdaptiveMode::Active);
        assert_eq!(r1, Some((AdaptiveMode::Observe, AdaptiveMode::Active)));
        assert_eq!(layer.mode(), AdaptiveMode::Active);
        // Идемпотентно: тот же режим → None, лог не пишется.
        let r2 = layer.set_mode(AdaptiveMode::Active);
        assert_eq!(r2, None);
        assert_eq!(layer.mode(), AdaptiveMode::Active);
        // Обратный переход Active → Observe.
        let r3 = layer.set_mode(AdaptiveMode::Observe);
        assert_eq!(r3, Some((AdaptiveMode::Active, AdaptiveMode::Observe)));
        assert_eq!(layer.mode(), AdaptiveMode::Observe);
    }

    #[test]
    fn apply_mode_from_file_value_switches_on_valid_change() {
        let layer = AdaptiveLayer::new(AdaptiveMode::Observe);
        let r = layer.apply_mode_from_file_value("active\n");
        assert_eq!(r, Some((AdaptiveMode::Observe, AdaptiveMode::Active)));
        assert_eq!(layer.mode(), AdaptiveMode::Active);
        // Повторное применение того же содержимого — no-op.
        let r = layer.apply_mode_from_file_value("ACTIVE");
        assert_eq!(r, None);
        assert_eq!(layer.mode(), AdaptiveMode::Active);
    }

    #[test]
    fn apply_mode_from_file_value_ignores_invalid_and_empty() {
        let layer = AdaptiveLayer::new(AdaptiveMode::Observe);
        for bad in ["", "  ", "\n", "on", "foo", "active?", "1"] {
            let r = layer.apply_mode_from_file_value(bad);
            assert_eq!(r, None, "invalid input {bad:?} must not switch mode");
            assert_eq!(layer.mode(), AdaptiveMode::Observe);
        }
    }

    #[test]
    fn apply_mode_from_file_value_round_trip_observe_active_observe() {
        let layer = AdaptiveLayer::new(AdaptiveMode::Observe);
        assert_eq!(
            layer.apply_mode_from_file_value("active"),
            Some((AdaptiveMode::Observe, AdaptiveMode::Active))
        );
        assert_eq!(
            layer.apply_mode_from_file_value("observe"),
            Some((AdaptiveMode::Active, AdaptiveMode::Observe))
        );
        assert_eq!(
            layer.apply_mode_from_file_value("off"),
            Some((AdaptiveMode::Observe, AdaptiveMode::Off))
        );
        assert_eq!(layer.mode(), AdaptiveMode::Off);
    }

    #[test]
    fn mode_switch_does_not_panic_on_nonsense_strings() {
        let layer = AdaptiveLayer::new(AdaptiveMode::Observe);
        // Любой нелегальный ввод не должен паниковать и менять режим.
        for s in [
            "🦀",
            "\u{0000}",
            &"x".repeat(10_000),
            "observe\0active",
            "OFF;active",
        ] {
            let r = layer.apply_mode_from_file_value(s);
            assert_eq!(r, None);
        }
        assert_eq!(layer.mode(), AdaptiveMode::Observe);
    }

    #[test]
    fn adaptive_mode_as_str_is_stable_for_logs() {
        assert_eq!(AdaptiveMode::Off.as_str(), "Off");
        assert_eq!(AdaptiveMode::Observe.as_str(), "Observe");
        assert_eq!(AdaptiveMode::Active.as_str(), "Active");
    }

    #[test]
    fn decide_toxic_threshold_static_path_does_not_read_adaptive() {
        // Контракт: при выключенном флаге/режиме функция не должна использовать adaptive
        // значение — даже если оно вменяемое (static должен возвращаться bitwise).
        let sval = -0.777;
        let d = decide_toxic_threshold("MOMENTUM_V2", false, AdaptiveMode::Active, sval, -0.40);
        assert_eq!(d, ToxicThresholdDecision::Static(sval));
        assert!((d.value() - sval).abs() < 1e-12);
    }

    // --- Adaptive TP read-path tests (task ENABLE ADAPTIVE TP READ-PATH) ---

    const S0: f64 = 0.30;
    const S1: f64 = 0.60;
    const S2: f64 = 1.00;

    fn assert_static(d: TpDecision, t0: f64, t1: f64, t2: f64) {
        match d {
            TpDecision::Static { tp0, tp1, tp2 } => {
                assert!((tp0 - t0).abs() < 1e-12);
                assert!((tp1 - t1).abs() < 1e-12);
                assert!((tp2 - t2).abs() < 1e-12);
            }
            other => panic!("expected Static, got {:?}", other),
        }
    }

    #[test]
    fn decide_tp_flag_off_active_uses_static() {
        let d = decide_tp_params(
            "MOMENTUM_V2",
            false,
            AdaptiveMode::Active,
            S0,
            S1,
            S2,
            0.40,
            0.80,
            1.20,
        );
        assert_static(d, S0, S1, S2);
        assert!(!d.is_adaptive());
    }

    #[test]
    fn decide_tp_flag_on_observe_uses_static() {
        let d = decide_tp_params(
            "MOMENTUM_V2",
            true,
            AdaptiveMode::Observe,
            S0,
            S1,
            S2,
            0.40,
            0.80,
            1.20,
        );
        assert_static(d, S0, S1, S2);
    }

    #[test]
    fn decide_tp_flag_on_off_mode_uses_static() {
        let d = decide_tp_params(
            "MOMENTUM_V2",
            true,
            AdaptiveMode::Off,
            S0,
            S1,
            S2,
            0.40,
            0.80,
            1.20,
        );
        assert_static(d, S0, S1, S2);
    }

    #[test]
    fn decide_tp_flag_on_active_valid_tuple_uses_adaptive() {
        let d = decide_tp_params(
            "MOMENTUM_V2",
            true,
            AdaptiveMode::Active,
            S0,
            S1,
            S2,
            0.40,
            0.80,
            1.20,
        );
        match d {
            TpDecision::Adaptive {
                applied_tp0,
                applied_tp1,
                applied_tp2,
                raw_tp0,
                raw_tp1,
                raw_tp2,
            } => {
                assert!((applied_tp0 - 0.40).abs() < 1e-12);
                assert!((applied_tp1 - 0.80).abs() < 1e-12);
                assert!((applied_tp2 - 1.20).abs() < 1e-12);
                assert!((raw_tp0 - 0.40).abs() < 1e-12);
                assert!((raw_tp1 - 0.80).abs() < 1e-12);
                assert!((raw_tp2 - 1.20).abs() < 1e-12);
                assert!(applied_tp0 <= applied_tp1 && applied_tp1 <= applied_tp2);
            }
            other => panic!("expected Adaptive, got {:?}", other),
        }
        assert!(d.is_adaptive());
    }

    #[test]
    fn decide_tp_clamp_low_bounds_each_level() {
        // tp0 ниже 0.10, tp1 ниже 0.20, tp2 ниже 0.30 — все zalipают к lo bounds.
        let d = decide_tp_params(
            "MOMENTUM_V2",
            true,
            AdaptiveMode::Active,
            S0,
            S1,
            S2,
            0.01,
            0.05,
            0.10,
        );
        match d {
            TpDecision::Adaptive {
                applied_tp0,
                applied_tp1,
                applied_tp2,
                ..
            } => {
                assert!((applied_tp0 - TP0_PCT_CLAMP_LO).abs() < 1e-12);
                assert!((applied_tp1 - TP1_PCT_CLAMP_LO).abs() < 1e-12);
                assert!((applied_tp2 - TP2_PCT_CLAMP_LO).abs() < 1e-12);
                assert!(applied_tp0 <= applied_tp1 && applied_tp1 <= applied_tp2);
            }
            other => panic!("expected Adaptive, got {:?}", other),
        }
    }

    #[test]
    fn decide_tp_clamp_high_bounds_each_level() {
        // tp0 > 1.00, tp1 > 2.00, tp2 > 3.00 — все zalipают к hi bounds.
        let d = decide_tp_params(
            "MOMENTUM_V2",
            true,
            AdaptiveMode::Active,
            S0,
            S1,
            S2,
            5.0,
            10.0,
            20.0,
        );
        match d {
            TpDecision::Adaptive {
                applied_tp0,
                applied_tp1,
                applied_tp2,
                raw_tp0,
                ..
            } => {
                assert!((applied_tp0 - TP0_PCT_CLAMP_HI).abs() < 1e-12);
                assert!((applied_tp1 - TP1_PCT_CLAMP_HI).abs() < 1e-12);
                assert!((applied_tp2 - TP2_PCT_CLAMP_HI).abs() < 1e-12);
                assert!((raw_tp0 - 5.0).abs() < 1e-12);
            }
            other => panic!("expected Adaptive, got {:?}", other),
        }
    }

    #[test]
    fn decide_tp_monotonic_fix_when_tp1_below_tp0() {
        // raw tp1=0.20 < clamped tp0=0.50 → после fix tp1=tp0=0.50.
        let d = decide_tp_params(
            "MOMENTUM_V2",
            true,
            AdaptiveMode::Active,
            S0,
            S1,
            S2,
            0.50,
            0.20,
            0.90,
        );
        match d {
            TpDecision::Adaptive {
                applied_tp0,
                applied_tp1,
                applied_tp2,
                raw_tp1,
                ..
            } => {
                assert!((applied_tp0 - 0.50).abs() < 1e-12);
                assert!((applied_tp1 - 0.50).abs() < 1e-12);
                assert!((applied_tp2 - 0.90).abs() < 1e-12);
                assert!(applied_tp0 <= applied_tp1 && applied_tp1 <= applied_tp2);
                assert!((raw_tp1 - 0.20).abs() < 1e-12);
            }
            other => panic!("expected Adaptive, got {:?}", other),
        }
    }

    #[test]
    fn decide_tp_monotonic_fix_when_tp2_below_tp1() {
        // tp2=0.30 < tp1=0.80 → tp2=tp1=0.80.
        let d = decide_tp_params(
            "MOMENTUM_V2",
            true,
            AdaptiveMode::Active,
            S0,
            S1,
            S2,
            0.40,
            0.80,
            0.30,
        );
        match d {
            TpDecision::Adaptive {
                applied_tp0,
                applied_tp1,
                applied_tp2,
                ..
            } => {
                assert!((applied_tp0 - 0.40).abs() < 1e-12);
                assert!((applied_tp1 - 0.80).abs() < 1e-12);
                assert!((applied_tp2 - 0.80).abs() < 1e-12);
                assert!(applied_tp0 <= applied_tp1 && applied_tp1 <= applied_tp2);
            }
            other => panic!("expected Adaptive, got {:?}", other),
        }
    }

    #[test]
    fn decide_tp_all_nonfinite_falls_back_to_static() {
        let d = decide_tp_params(
            "MOMENTUM_V2",
            true,
            AdaptiveMode::Active,
            S0,
            S1,
            S2,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        );
        assert_static(d, S0, S1, S2);
        assert!(!d.is_adaptive());
    }

    #[test]
    fn decide_tp_partial_nonfinite_clamps_safely_and_goes_adaptive() {
        // Один non-finite вход → НЕ полный fallback, но clamp_tp у него → lo bound.
        // Downstream fix монотонности поднимет соседей при необходимости.
        let d = decide_tp_params(
            "MOMENTUM_V2",
            true,
            AdaptiveMode::Active,
            S0,
            S1,
            S2,
            f64::NAN,
            0.80,
            1.20,
        );
        match d {
            TpDecision::Adaptive {
                applied_tp0,
                applied_tp1,
                applied_tp2,
                ..
            } => {
                // tp0 → lo bound, остальные в своих границах, монотонно.
                assert!((applied_tp0 - TP0_PCT_CLAMP_LO).abs() < 1e-12);
                assert!((applied_tp1 - 0.80).abs() < 1e-12);
                assert!((applied_tp2 - 1.20).abs() < 1e-12);
                assert!(applied_tp0 <= applied_tp1 && applied_tp1 <= applied_tp2);
            }
            other => panic!("expected Adaptive with lo-clamped tp0, got {:?}", other),
        }
    }

    #[test]
    fn decide_tp_non_momentum_v2_always_static() {
        for strat in [
            "VACUUM",
            "ABSORPTION",
            "MOMENTUM_BREAKOUT",
            "PREDICTIVE_FLASH",
            "",
        ] {
            let d = decide_tp_params(
                strat,
                true,
                AdaptiveMode::Active,
                S0,
                S1,
                S2,
                0.40,
                0.80,
                1.20,
            );
            assert_static(d, S0, S1, S2);
            assert!(!d.is_adaptive(), "strategy {strat} must be Static");
        }
    }

    #[test]
    fn decide_tp_values_helper_returns_applied_or_static() {
        let ds = decide_tp_params(
            "MOMENTUM_V2",
            false,
            AdaptiveMode::Active,
            S0,
            S1,
            S2,
            0.40,
            0.80,
            1.20,
        );
        assert_eq!(ds.values(), (S0, S1, S2));
        let da = decide_tp_params(
            "MOMENTUM_V2",
            true,
            AdaptiveMode::Active,
            S0,
            S1,
            S2,
            0.40,
            0.80,
            1.20,
        );
        let (a0, a1, a2) = da.values();
        assert!((a0 - 0.40).abs() < 1e-12);
        assert!((a1 - 0.80).abs() < 1e-12);
        assert!((a2 - 1.20).abs() < 1e-12);
    }

    #[test]
    fn decide_tp_log_guard_invariant_adaptive_only_on_adaptive_variant() {
        // Контракт: is_adaptive() ⇔ ветка Adaptive. Используется в strategy_thread.rs
        // как guard перед emit log-а [MOMENTUM_V2_ADAPTIVE_TP_ACTIVE].
        let cases: &[(bool, AdaptiveMode, &str, bool)] = &[
            (true, AdaptiveMode::Active, "MOMENTUM_V2", true),
            (true, AdaptiveMode::Observe, "MOMENTUM_V2", false),
            (true, AdaptiveMode::Off, "MOMENTUM_V2", false),
            (false, AdaptiveMode::Active, "MOMENTUM_V2", false),
            (true, AdaptiveMode::Active, "VACUUM", false),
        ];
        for &(flag, mode, strat, expect_adaptive) in cases {
            let d = decide_tp_params(strat, flag, mode, S0, S1, S2, 0.40, 0.80, 1.20);
            assert_eq!(
                d.is_adaptive(),
                expect_adaptive,
                "flag={flag} mode={:?} strat={strat} expected_adaptive={expect_adaptive}",
                mode
            );
        }
    }

    // ---------- Cohort-tag mapping (task TAG EVERY MOMENTUM_V2 TRADE) ----------

    fn tox_static() -> ToxicThresholdDecision {
        ToxicThresholdDecision::Static(-0.6)
    }
    fn tox_adaptive() -> ToxicThresholdDecision {
        ToxicThresholdDecision::Adaptive {
            applied: -0.7,
            raw: -0.7,
        }
    }
    fn tp_static() -> TpDecision {
        TpDecision::Static {
            tp0: 0.30,
            tp1: 0.60,
            tp2: 1.00,
        }
    }
    fn tp_adaptive() -> TpDecision {
        TpDecision::Adaptive {
            applied_tp0: 0.40,
            applied_tp1: 0.80,
            applied_tp2: 1.20,
            raw_tp0: 0.40,
            raw_tp1: 0.80,
            raw_tp2: 1.20,
        }
    }

    #[test]
    fn param_source_static_static_maps_to_static() {
        assert_eq!(
            classify_param_source(&tox_static(), &tp_static()),
            MomentumV2ParamSource::Static
        );
    }

    #[test]
    fn param_source_adaptive_toxic_only() {
        assert_eq!(
            classify_param_source(&tox_adaptive(), &tp_static()),
            MomentumV2ParamSource::AdaptiveToxicOnly
        );
    }

    #[test]
    fn param_source_adaptive_tp_only() {
        assert_eq!(
            classify_param_source(&tox_static(), &tp_adaptive()),
            MomentumV2ParamSource::AdaptiveTpOnly
        );
    }

    #[test]
    fn param_source_both_adaptive() {
        assert_eq!(
            classify_param_source(&tox_adaptive(), &tp_adaptive()),
            MomentumV2ParamSource::AdaptiveToxicAndTp
        );
    }

    #[test]
    fn param_source_u8_roundtrip_is_stable() {
        // Дискриминанты стабильны — важно для `Option<u8>` в TradeExitRecord (serde).
        for src in MomentumV2ParamSource::ALL {
            let back = MomentumV2ParamSource::from_u8(src.as_u8());
            assert_eq!(back, Some(src));
        }
        assert_eq!(MomentumV2ParamSource::Static.as_u8(), 0);
        assert_eq!(MomentumV2ParamSource::AdaptiveToxicOnly.as_u8(), 1);
        assert_eq!(MomentumV2ParamSource::AdaptiveTpOnly.as_u8(), 2);
        assert_eq!(MomentumV2ParamSource::AdaptiveToxicAndTp.as_u8(), 3);
        assert_eq!(MomentumV2ParamSource::from_u8(4), None);
        assert_eq!(MomentumV2ParamSource::from_u8(255), None);
    }

    #[test]
    fn adaptive_mode_code_roundtrip_is_stable() {
        // Кодировка зафиксирована контрактом (task PERSIST EXACT OPEN-TIME ADAPTIVE PARAMS).
        assert_eq!(adaptive_mode_code(AdaptiveMode::Off), 0);
        assert_eq!(adaptive_mode_code(AdaptiveMode::Observe), 1);
        assert_eq!(adaptive_mode_code(AdaptiveMode::Active), 2);
        // Roundtrip: code → mode → code.
        for m in [
            AdaptiveMode::Off,
            AdaptiveMode::Observe,
            AdaptiveMode::Active,
        ] {
            let c = adaptive_mode_code(m);
            assert_eq!(adaptive_mode_from_code(c), Some(m));
        }
        // Unknown codes → None.
        assert_eq!(adaptive_mode_from_code(3), None);
        assert_eq!(adaptive_mode_from_code(255), None);
    }

    #[test]
    fn param_source_as_str_is_stable() {
        assert_eq!(MomentumV2ParamSource::Static.as_str(), "static");
        assert_eq!(
            MomentumV2ParamSource::AdaptiveToxicOnly.as_str(),
            "adaptive_toxic_only"
        );
        assert_eq!(
            MomentumV2ParamSource::AdaptiveTpOnly.as_str(),
            "adaptive_tp_only"
        );
        assert_eq!(
            MomentumV2ParamSource::AdaptiveToxicAndTp.as_str(),
            "adaptive_toxic_and_tp"
        );
    }

    // ---------- evaluate_auto_demote (task ADD SELF-PROTECTION) ----------

    /// Шорткат для тестов — дефолтные параметры auto-demote, прокидываем точечно
    /// только то, что тест реально хочет варьировать.
    #[allow(clippy::too_many_arguments)]
    fn eval_ad(
        enabled: bool,
        mode: AdaptiveMode,
        static_c: u64,
        static_avg: f64,
        both_c: u64,
        both_avg: f64,
        tox_c: u64,
        tox_avg: f64,
        tp_c: u64,
        tp_avg: f64,
        streak: u64,
    ) -> AutoDemoteDecision {
        evaluate_auto_demote(
            enabled, mode, 10, 10, -0.20, 3, static_c, static_avg, both_c, both_avg, tox_c,
            tox_avg, tp_c, tp_avg, streak,
        )
    }

    #[test]
    fn auto_demote_disabled_returns_no_decision_and_resets_streak() {
        // Штраф-условия выполнены (Active, sample ok, delta < threshold),
        // но фичфлаг выкл. — решение не принимается, streak в 0.
        let d = eval_ad(
            false,
            AdaptiveMode::Active,
            50,
            0.10,
            50,
            -0.50,
            0,
            0.0,
            0,
            0.0,
            7,
        );
        assert_eq!(d, AutoDemoteDecision::NoDecision { new_bad_streak: 0 });
    }

    #[test]
    fn auto_demote_mode_not_active_returns_no_decision() {
        for mode in [AdaptiveMode::Off, AdaptiveMode::Observe] {
            let d = eval_ad(true, mode, 50, 0.10, 50, -0.50, 0, 0.0, 0, 0.0, 2);
            assert_eq!(d, AutoDemoteDecision::NoDecision { new_bad_streak: 0 });
        }
    }

    #[test]
    fn auto_demote_insufficient_static_no_decision() {
        let d = eval_ad(
            true,
            AdaptiveMode::Active,
            9, // < min_static_closes = 10
            0.10,
            50,
            -0.50,
            50,
            -0.50,
            50,
            -0.50,
            5,
        );
        assert_eq!(d, AutoDemoteDecision::NoDecision { new_bad_streak: 0 });
    }

    #[test]
    fn auto_demote_insufficient_all_adaptive_cohorts_no_decision() {
        let d = eval_ad(
            true,
            AdaptiveMode::Active,
            50, // static ok
            0.10,
            9, // both < 10
            -0.50,
            9, // toxic_only < 10
            -0.50,
            9, // tp_only < 10
            -0.50,
            5,
        );
        assert_eq!(d, AutoDemoteDecision::NoDecision { new_bad_streak: 0 });
    }

    #[test]
    fn auto_demote_prefers_adaptive_both_when_enough_sample() {
        let d = eval_ad(
            true,
            AdaptiveMode::Active,
            50,
            0.10,
            50, // both ok
            -0.50,
            50, // toxic_only ok — но должен быть проигнорирован
            0.50,
            50, // tp_only ok — но должен быть проигнорирован
            0.50,
            0,
        );
        match d {
            AutoDemoteDecision::KeepActive { checked_cohort, .. } => {
                assert_eq!(checked_cohort, AutoDemoteCohort::AdaptiveBoth);
            }
            other => panic!("expected KeepActive (both), got {:?}", other),
        }
    }

    #[test]
    fn auto_demote_falls_back_to_toxic_only_when_both_short() {
        let d = eval_ad(
            true,
            AdaptiveMode::Active,
            50,
            0.10,
            9, // both short → fall through
            -0.50,
            50, // toxic_only ok
            0.50,
            50, // tp_only ok — но должен быть проигнорирован
            0.50,
            0,
        );
        match d {
            AutoDemoteDecision::KeepActive { checked_cohort, .. } => {
                assert_eq!(checked_cohort, AutoDemoteCohort::AdaptiveToxicOnly);
            }
            other => panic!("expected KeepActive (toxic_only), got {:?}", other),
        }
    }

    #[test]
    fn auto_demote_falls_back_to_tp_only_when_both_and_toxic_short() {
        let d = eval_ad(
            true,
            AdaptiveMode::Active,
            50,
            0.10,
            9,
            -0.50,
            9,
            -0.50,
            50, // tp_only ok
            -0.50,
            1,
        );
        // tp_only хуже на 0.60 → streak инкрементируется, но не достиг 3 → KeepActive.
        match d {
            AutoDemoteDecision::KeepActive {
                checked_cohort,
                new_bad_streak,
                ..
            } => {
                assert_eq!(checked_cohort, AutoDemoteCohort::AdaptiveTpOnly);
                assert_eq!(new_bad_streak, 2);
            }
            other => panic!("expected KeepActive (tp_only, streak=2), got {:?}", other),
        }
    }

    #[test]
    fn auto_demote_bad_edge_increments_streak_but_does_not_demote_yet() {
        // Первая «плохая» итерация: streak 0 → 1, req=3, не демоутим.
        let d = eval_ad(
            true,
            AdaptiveMode::Active,
            50,
            0.10,
            50,
            -0.50, // delta = -0.60 <= -0.20 → bad
            0,
            0.0,
            0,
            0.0,
            0,
        );
        match d {
            AutoDemoteDecision::KeepActive {
                new_bad_streak,
                edge_delta_pct,
                checked_cohort,
            } => {
                assert_eq!(new_bad_streak, 1);
                assert_eq!(checked_cohort, AutoDemoteCohort::AdaptiveBoth);
                assert!((edge_delta_pct - (-0.60)).abs() < 1e-9);
            }
            other => panic!("expected KeepActive, got {:?}", other),
        }
    }

    #[test]
    fn auto_demote_acceptable_edge_resets_streak() {
        // Adaptive НЕ хуже threshold → streak reset в 0 даже если был большим.
        let d = eval_ad(
            true,
            AdaptiveMode::Active,
            50,
            0.10,
            50,
            0.05, // delta = -0.05 > -0.20 (not bad)
            0,
            0.0,
            0,
            0.0,
            2,
        );
        match d {
            AutoDemoteDecision::KeepActive { new_bad_streak, .. } => {
                assert_eq!(new_bad_streak, 0);
            }
            other => panic!("expected KeepActive with streak=0, got {:?}", other),
        }
    }

    #[test]
    fn auto_demote_no_decision_always_resets_streak() {
        // Even with prior streak=5, insufficient sample resets to 0.
        let d = eval_ad(
            true,
            AdaptiveMode::Active,
            9,
            0.10,
            50,
            -0.50,
            0,
            0.0,
            0,
            0.0,
            5,
        );
        assert_eq!(d, AutoDemoteDecision::NoDecision { new_bad_streak: 0 });
    }

    #[test]
    fn auto_demote_demotes_exactly_when_streak_reaches_required() {
        // streak = 2, third bad window → new_streak = 3 = required → DemoteToObserve.
        let d = eval_ad(
            true,
            AdaptiveMode::Active,
            50,
            0.10,
            50,
            -0.50,
            0,
            0.0,
            0,
            0.0,
            2,
        );
        match d {
            AutoDemoteDecision::DemoteToObserve {
                checked_cohort,
                new_bad_streak,
                edge_delta_pct,
            } => {
                assert_eq!(checked_cohort, AutoDemoteCohort::AdaptiveBoth);
                assert_eq!(new_bad_streak, 3);
                assert!((edge_delta_pct - (-0.60)).abs() < 1e-9);
            }
            other => panic!("expected DemoteToObserve, got {:?}", other),
        }
    }

    #[test]
    fn auto_demote_nan_pnl_treated_as_not_bad() {
        // NaN в любой стороне не должен триггерить демоушн (защита от мусорного PnL).
        let d = eval_ad(
            true,
            AdaptiveMode::Active,
            50,
            f64::NAN,
            50,
            -0.50,
            0,
            0.0,
            0,
            0.0,
            2,
        );
        match d {
            AutoDemoteDecision::KeepActive { new_bad_streak, .. } => {
                assert_eq!(new_bad_streak, 0);
            }
            other => panic!("expected KeepActive (NaN-safe reset), got {:?}", other),
        }
        let d2 = eval_ad(
            true,
            AdaptiveMode::Active,
            50,
            0.10,
            50,
            f64::INFINITY,
            0,
            0.0,
            0,
            0.0,
            2,
        );
        match d2 {
            AutoDemoteDecision::KeepActive { new_bad_streak, .. } => {
                assert_eq!(new_bad_streak, 0);
            }
            other => panic!("expected KeepActive (Inf-safe reset), got {:?}", other),
        }
    }

    #[test]
    fn auto_demote_zero_required_windows_demotes_on_first_bad_window() {
        // consecutive_windows_required == 0 — pathological edge case; защита
        // от бесконечного накопления: одно плохое окно уже демоутит.
        let d = evaluate_auto_demote(
            true,
            AdaptiveMode::Active,
            10,
            10,
            -0.20,
            0,
            50,
            0.10,
            50,
            -0.50,
            0,
            0.0,
            0,
            0.0,
            0,
        );
        assert!(matches!(d, AutoDemoteDecision::DemoteToObserve { .. }));
    }

    #[test]
    fn auto_demote_integration_streak_to_demotion_and_reset() {
        // Wiring-light тест: три подряд «плохих» окна через helper'ы, проверяем
        // что вызывающая сторона получила DemoteToObserve ровно на третьем.
        let al = AdaptiveLayer::new(AdaptiveMode::Active);
        let mut streak = 0u64;
        for i in 0..3 {
            let d = evaluate_auto_demote(
                true,
                al.mode(),
                10,
                10,
                -0.20,
                3,
                50,
                0.10,
                50,
                -0.50,
                0,
                0.0,
                0,
                0.0,
                streak,
            );
            match d {
                AutoDemoteDecision::KeepActive { new_bad_streak, .. } => {
                    assert!(i < 2, "should keep active only on first two windows");
                    streak = new_bad_streak;
                }
                AutoDemoteDecision::DemoteToObserve {
                    new_bad_streak: _, ..
                } => {
                    assert_eq!(i, 2, "demotion must fire on 3rd bad window");
                    // После DemoteToObserve вызывающая сторона обязана
                    // сбросить streak + дернуть set_mode.
                    streak = 0;
                    let switched = al.set_mode(AdaptiveMode::Observe);
                    assert!(switched.is_some(), "set_mode should switch Active→Observe");
                    break;
                }
                AutoDemoteDecision::NoDecision { .. } => {
                    panic!("unexpected NoDecision in integration");
                }
            }
        }
        assert_eq!(streak, 0);
        assert_eq!(al.mode(), AdaptiveMode::Observe);
        // Сразу после демоушна evaluate_auto_demote в Observe должен вернуть
        // NoDecision — чтобы второй раз не тригериться.
        let d = evaluate_auto_demote(
            true,
            al.mode(),
            10,
            10,
            -0.20,
            3,
            50,
            0.10,
            50,
            -0.50,
            0,
            0.0,
            0,
            0.0,
            streak,
        );
        assert_eq!(d, AutoDemoteDecision::NoDecision { new_bad_streak: 0 });
    }
}
