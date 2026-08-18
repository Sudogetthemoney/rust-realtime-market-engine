//! Iron Sentinel: PTRM RiskGate — единая точка проверки перед открытием позиции.
//!
//! RiskGate владеет состоянием Equity/Exposure. Gateway запрашивает разрешение
//! (`check_before_open()`) перед отправкой ордера; при «No» ордер не попадает
//! в сетевой буфер (place_* на биржу не вызывается). Strategy только обновляет
//! состояние (positions_count, realized_pnl). Режим `emergency_only` задаёт
//! `risk_coordinator` через `RiskEmergencyHandle`. При зависании
//! или баге в Strategy пачка ордеров не уйдёт — каждый Open идёт через Gateway.
//!
//! Аудит A4: жёсткие лимиты в коде — значения из конфига ограничиваются константами,
//! чтобы нельзя было ослабить защиту через .env без пересборки.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use chrono::Datelike;

/// Максимум одновременных позиций (hard cap). Конфиг не может поднять выше.
pub const HARD_MAX_POSITIONS: usize = 20;
/// Максимальная допустимая доля просадки от initial_equity (5%). Конфиг не может ослабить.
pub const HARD_MAX_DRAWDOWN_RATIO: f64 = 0.05;
/// Safety Switch (аудит Stage 2): макс. суммарная экспозиция в USDT (hard cap). Сброс при старте.
pub const HARD_MAX_EXPOSURE_USDT: f64 = 50_000.0;
/// Максимальная доля equity на одну позицию (capital protection). Например 0.02 = 2%.
pub const HARD_MAX_POSITION_NOTIONAL_PCT: f64 = 0.10;
/// Порог длины очереди ордеров: при len < этого значения сбрасываем backpressure_reduce_only (см. ORDER_CHANNEL_CAPACITY).
pub const BACKPRESSURE_CLEAR_THRESHOLD: usize = 2048;
const EMERGENCY_ONLY_LOG_COOLDOWN_SECS: u64 = 60;
static LAST_EMERGENCY_ONLY_LOG_TS: AtomicU64 = AtomicU64::new(0);

/// Снимок PTRM для диагностики (без секретов): только счётчики/лимиты RiskGate.
#[derive(Clone, Debug)]
pub struct RiskGatePtrmDiag {
    pub positions_count: usize,
    pub max_positions: usize,
    pub total_exposure_usdt: f64,
    pub max_exposure_usdt: f64,
    pub max_position_notional_pct: f64,
    pub current_equity: f64,
    pub portfolio_stop_active: bool,
    pub daily_portfolio_stop_pct: f64,
}

/// Причина блокировки открытия позиции.
#[derive(Clone, Debug, PartialEq)]
pub enum BlockReason {
    EmergencyOnly,
    MaxPositions,
    Drawdown,
    MaxExposure,
    /// Kill switch по equity: текущий equity упал относительно initial больше чем max_drawdown_ratio.
    EquityDrawdown,
    /// Одна позиция не может быть больше max_position_notional_pct от equity.
    MaxPositionNotional,
    /// Локальный shadow balance недостаточен для ордера (резерв не прошёл).
    InsufficientShadowBalance,
    /// Очередь ордеров переполнена — временно только закрытие/UpdateSl (ReduceOnly до очистки).
    BackpressureReduceOnly,
    /// SequenceManager: DEGRADED (WS потерян, gap sequence, …) — новые входы запрещены, без Brake-Glass.
    LedgerDegraded,
    /// SequenceManager: CRITICAL (баланс / явный аудит) — Brake-Glass разрешён.
    LedgerCritical,
    /// Дневной портфельный стоп: просадка от якоря UTC-дня ≥ `daily_portfolio_stop_pct` (%).
    DailyPortfolioStop,
    /// Graceful drain: no new entry exposure after drain begins.
    EntriesDrain,
}

impl BlockReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            BlockReason::EmergencyOnly => "ptrm_emergency_only",
            BlockReason::MaxPositions => "max_positions",
            BlockReason::Drawdown => "drawdown",
            BlockReason::MaxExposure => "max_exposure_usdt",
            BlockReason::EquityDrawdown => "equity_drawdown",
            BlockReason::MaxPositionNotional => "max_position_notional",
            BlockReason::InsufficientShadowBalance => "insufficient_shadow_balance",
            BlockReason::BackpressureReduceOnly => "backpressure_reduce_only",
            BlockReason::LedgerDegraded => "ledger_degraded",
            BlockReason::LedgerCritical => "ledger_critical",
            BlockReason::DailyPortfolioStop => "daily_portfolio_stop",
            BlockReason::EntriesDrain => "entries_drain",
        }
    }
}

/// Состояние RiskGate (обновляется Strategy/Gateway/Main, читается Gateway).
struct RiskGateState {
    positions_count: usize,
    max_positions: usize,
    realized_pnl: f64,
    initial_equity: f64,
    /// Текущий equity с API (для kill switch по просадке депозита).
    current_equity: f64,
    max_drawdown_ratio: f64,
    /// Safety Switch: суммарная экспозиция открытых позиций в USDT (сброс при старте).
    total_exposure_usdt: f64,
    /// Лимит экспозиции в USDT (из конфига, не выше HARD_MAX_EXPOSURE_USDT).
    max_exposure_usdt: f64,
    /// Капитал-защита: одна позиция не более этой доли от current_equity (0 = выключено). Ограничивается HARD_MAX_POSITION_NOTIONAL_PCT.
    max_position_notional_pct: f64,
    /// Дневной стоп: порог просадки от якоря дня в процентах (например 5.0 = 5%). 0 = выкл.
    daily_portfolio_stop_pct: f64,
    /// Календарный день (ordinal) для сброса якоря UTC.
    portfolio_stop_calendar_day: u32,
    /// Equity в начале текущего UTC-дня (после первого апдейта с биржи).
    portfolio_day_anchor_equity: f64,
    /// Сработал дневной стоп — новые входы запрещены до следующего UTC-дня.
    portfolio_stop_active: bool,
    /// Pending entry exposure (PostOnly/V3 placed or about to place, not yet filled).
    pending_exposure_usdt: f64,
    /// Pending open slots (reserved until fill/cancel) so concurrent workers cannot overrun max_positions.
    pending_opens: usize,
}

/// Глобальный лимитный шлюз (Pre-Trade Risk Management).
/// Strategy вызывает update_* и set_backpressure_reduce_only; Gateway вызывает check_before_open.
/// Включение/снятие `emergency_only` — через `crate::risk_coordinator::RiskEmergencyHandle`.
pub struct RiskGate {
    state: RwLock<RiskGateState>,
    emergency_only: AtomicBool,
    /// Счётчик отказов `check_before_open` пока активен `emergency_only` (аудит координатора).
    emergency_only_entry_block_count: AtomicU64,
    /// Последняя причина включения emergency (статическая строка из координатора).
    emergency_only_reason: RwLock<Option<String>>,
    /// Unix epoch ms при последнем переходе emergency_only → true (0 если сейчас false).
    emergency_only_since_epoch_ms: AtomicU64,
    /// При переполнении tx_order: только закрытие/UpdateSl; сбрасывается Gateway при len < threshold.
    backpressure_reduce_only: AtomicBool,
    /// Graceful drain: block new entry reservations / places; protective cmds still allowed.
    entries_drain: AtomicBool,
    shadow_ledger: Option<Arc<crate::shadow_ledger::ShadowLedger>>,
    /// TZ 5.1: при DEGRADED/CRITICAL блокируем открытие (LedgerDegraded / LedgerCritical).
    sequence_manager: Option<Arc<crate::sequence_manager::SequenceManager>>,
}

impl RiskGate {
    /// initial_equity: начальное equity сессии (для расчёта drawdown).
    /// max_positions: максимум одновременных позиций (ограничивается HARD_MAX_POSITIONS).
    /// max_drawdown_ratio: допустимая доля убытка от initial_equity (ограничивается HARD_MAX_DRAWDOWN_RATIO).
    /// max_exposure_usdt: макс. суммарная экспозиция в USDT (Safety Switch; ограничивается HARD_MAX_EXPOSURE_USDT).
    /// max_position_notional_pct: макс. доля equity на одну позицию (0 = выключено; ограничивается HARD_MAX_POSITION_NOTIONAL_PCT).
    pub fn new(
        initial_equity: f64,
        max_positions: usize,
        max_drawdown_ratio: f64,
        max_exposure_usdt: f64,
    ) -> Self {
        Self::new_with_capital_protection(
            initial_equity,
            max_positions,
            max_drawdown_ratio,
            max_exposure_usdt,
            0.0,
        )
    }

    /// С capital protection: max_position_notional_pct (например 0.02 = 2% equity на одну позицию).
    pub fn new_with_capital_protection(
        initial_equity: f64,
        max_positions: usize,
        max_drawdown_ratio: f64,
        max_exposure_usdt: f64,
        max_position_notional_pct: f64,
    ) -> Self {
        let max_positions = max_positions.min(HARD_MAX_POSITIONS).max(1);
        let max_drawdown_ratio = max_drawdown_ratio.min(HARD_MAX_DRAWDOWN_RATIO).max(0.0);
        let max_exposure_usdt = max_exposure_usdt.min(HARD_MAX_EXPOSURE_USDT).max(0.0);
        let max_position_notional_pct = max_position_notional_pct
            .min(HARD_MAX_POSITION_NOTIONAL_PCT)
            .max(0.0);
        let ie = initial_equity.max(0.0);
        Self {
            state: RwLock::new(RiskGateState {
                positions_count: 0,
                max_positions,
                realized_pnl: 0.0,
                initial_equity: ie,
                current_equity: ie,
                max_drawdown_ratio,
                total_exposure_usdt: 0.0,
                max_exposure_usdt,
                max_position_notional_pct,
                daily_portfolio_stop_pct: 0.0,
                portfolio_stop_calendar_day: 0,
                portfolio_day_anchor_equity: 0.0,
                portfolio_stop_active: false,
                pending_exposure_usdt: 0.0,
                pending_opens: 0,
            }),
            emergency_only: AtomicBool::new(false),
            emergency_only_entry_block_count: AtomicU64::new(0),
            emergency_only_reason: RwLock::new(None),
            emergency_only_since_epoch_ms: AtomicU64::new(0),
            backpressure_reduce_only: AtomicBool::new(false),
            entries_drain: AtomicBool::new(false),
            shadow_ledger: None,
            sequence_manager: None,
        }
    }

    /// Привязать SequenceManager для проверки NOMINAL/DEGRADED/CRITICAL (TZ 5.1).
    pub fn with_sequence_manager(
        mut self,
        sm: Arc<crate::sequence_manager::SequenceManager>,
    ) -> Self {
        self.sequence_manager = Some(sm);
        self
    }

    /// Привязать ShadowLedger для проверки доступной маржи перед открытием.
    pub fn with_shadow_ledger(mut self, shadow: Arc<crate::shadow_ledger::ShadowLedger>) -> Self {
        self.shadow_ledger = Some(shadow);
        self
    }

    /// Дневной портфельный стоп (% просадки от якоря UTC-дня). 0 = выключено.
    pub fn with_daily_portfolio_stop_pct(self, pct: f64) -> Self {
        if let Ok(mut s) = self.state.write() {
            s.daily_portfolio_stop_pct = pct.max(0.0);
        }
        self
    }
}

impl RiskGate {
    /// Проверка перед открытием: emergency_only, drain, backpressure, SequenceManager (Ledger), positions, drawdown, exposure(+pending), shadow balance.
    pub fn check_before_open(&self, additional_notional_usdt: f64) -> Result<(), BlockReason> {
        if self.entries_drain.load(Ordering::SeqCst) {
            return Err(BlockReason::EntriesDrain);
        }
        if self.emergency_only.load(Ordering::Relaxed) {
            self.emergency_only_entry_block_count
                .fetch_add(1, Ordering::Relaxed);
            return Err(BlockReason::EmergencyOnly);
        }
        if self.backpressure_reduce_only.load(Ordering::Relaxed) {
            return Err(BlockReason::BackpressureReduceOnly);
        }
        if let Some(ref sm) = self.sequence_manager {
            if !sm.is_open_allowed() {
                return Err(match sm.state() {
                    crate::sequence_manager::LedgerState::Critical => BlockReason::LedgerCritical,
                    _ => BlockReason::LedgerDegraded,
                });
            }
        }
        let state = match self.state.read() {
            Ok(s) => s,
            Err(_) => return Err(BlockReason::MaxExposure), // fail-closed on poison
        };
        if state.portfolio_stop_active {
            return Err(BlockReason::DailyPortfolioStop);
        }
        if state.positions_count + state.pending_opens >= state.max_positions {
            return Err(BlockReason::MaxPositions);
        }
        if state.initial_equity > 0.0 && state.max_drawdown_ratio > 0.0 && state.realized_pnl < 0.0
        {
            let loss_pct = -state.realized_pnl / state.initial_equity;
            if loss_pct >= state.max_drawdown_ratio {
                return Err(BlockReason::Drawdown);
            }
        }
        if state.max_drawdown_ratio > 0.0 && state.initial_equity > 0.0 {
            let current = state.current_equity;
            let initial = state.initial_equity;
            let drawdown = (initial - current) / initial;
            if drawdown > state.max_drawdown_ratio {
                return Err(BlockReason::EquityDrawdown);
            }
        }
        if state.max_position_notional_pct > 0.0
            && state.current_equity > 0.0
            && additional_notional_usdt > 0.0
        {
            let pct = additional_notional_usdt / state.current_equity;
            if pct > state.max_position_notional_pct {
                return Err(BlockReason::MaxPositionNotional);
            }
        }
        if state.max_exposure_usdt > 0.0 && additional_notional_usdt > 0.0 {
            let new_total = state.total_exposure_usdt
                + state.pending_exposure_usdt
                + additional_notional_usdt;
            if new_total > state.max_exposure_usdt {
                return Err(BlockReason::MaxExposure);
            }
        }
        if let Some(ref shadow) = self.shadow_ledger {
            if additional_notional_usdt > 0.0 && !shadow.can_reserve(additional_notional_usdt) {
                return Err(BlockReason::InsufficientShadowBalance);
            }
        }
        Ok(())
    }

    /// Atomic reserve of pending exposure under write lock (filled + pending + new ≤ max).
    /// Call before entry REST; pair with [`release_reserved_exposure`] or [`confirm_reserved_exposure`].
    pub fn try_reserve_exposure(&self, additional_notional_usdt: f64) -> Result<(), BlockReason> {
        if self.entries_drain.load(Ordering::SeqCst) {
            return Err(BlockReason::EntriesDrain);
        }
        if crate::fee_rate_sot::fee_rate_drift_active() {
            // DEMO_FEE_RATE_DRIFT: no new entries (drain also armed by hook).
            return Err(BlockReason::EntriesDrain);
        }
        if self.emergency_only.load(Ordering::Relaxed) {
            self.emergency_only_entry_block_count
                .fetch_add(1, Ordering::Relaxed);
            return Err(BlockReason::EmergencyOnly);
        }
        if self.backpressure_reduce_only.load(Ordering::Relaxed) {
            return Err(BlockReason::BackpressureReduceOnly);
        }
        if let Some(ref sm) = self.sequence_manager {
            if !sm.is_open_allowed() {
                return Err(match sm.state() {
                    crate::sequence_manager::LedgerState::Critical => BlockReason::LedgerCritical,
                    _ => BlockReason::LedgerDegraded,
                });
            }
        }
        let mut state = match self.state.write() {
            Ok(s) => s,
            Err(_) => return Err(BlockReason::MaxExposure),
        };
        if self.entries_drain.load(Ordering::SeqCst) {
            return Err(BlockReason::EntriesDrain);
        }
        if state.portfolio_stop_active {
            return Err(BlockReason::DailyPortfolioStop);
        }
        if state.positions_count + state.pending_opens >= state.max_positions {
            return Err(BlockReason::MaxPositions);
        }
        if state.initial_equity > 0.0 && state.max_drawdown_ratio > 0.0 && state.realized_pnl < 0.0
        {
            let loss_pct = -state.realized_pnl / state.initial_equity;
            if loss_pct >= state.max_drawdown_ratio {
                return Err(BlockReason::Drawdown);
            }
        }
        if state.max_drawdown_ratio > 0.0 && state.initial_equity > 0.0 {
            let drawdown = (state.initial_equity - state.current_equity) / state.initial_equity;
            if drawdown > state.max_drawdown_ratio {
                return Err(BlockReason::EquityDrawdown);
            }
        }
        if state.max_position_notional_pct > 0.0
            && state.current_equity > 0.0
            && additional_notional_usdt > 0.0
        {
            let pct = additional_notional_usdt / state.current_equity;
            if pct > state.max_position_notional_pct {
                return Err(BlockReason::MaxPositionNotional);
            }
        }
        if state.max_exposure_usdt > 0.0 && additional_notional_usdt > 0.0 {
            let new_total = state.total_exposure_usdt
                + state.pending_exposure_usdt
                + additional_notional_usdt;
            if new_total > state.max_exposure_usdt + 1e-9 {
                return Err(BlockReason::MaxExposure);
            }
        }
        // Shadow check without holding shadow mutex across long awaits — can_reserve is atomic.
        if let Some(ref shadow) = self.shadow_ledger {
            if additional_notional_usdt > 0.0 && !shadow.can_reserve(additional_notional_usdt) {
                return Err(BlockReason::InsufficientShadowBalance);
            }
        }
        if additional_notional_usdt > 0.0 {
            state.pending_exposure_usdt += additional_notional_usdt;
        }
        state.pending_opens = state.pending_opens.saturating_add(1);
        tracing::info!(
            target: "strategy",
            "[RISK_EXPOSURE_RESERVED] pending_exposure={:.4} filled_exposure={:.4} pending_opens={} max_exposure={:.4}",
            state.pending_exposure_usdt,
            state.total_exposure_usdt,
            state.pending_opens,
            state.max_exposure_usdt
        );
        Ok(())
    }

    /// Release a prior [`try_reserve_exposure`] exactly once (cancel / reject / drain abort).
    pub fn release_reserved_exposure(&self, reserved_notional_usdt: f64) {
        let Ok(mut state) = self.state.write() else {
            return;
        };
        if reserved_notional_usdt > 0.0 {
            state.pending_exposure_usdt =
                (state.pending_exposure_usdt - reserved_notional_usdt).max(0.0);
        }
        state.pending_opens = state.pending_opens.saturating_sub(1);
        tracing::info!(
            target: "strategy",
            "[RISK_EXPOSURE_RELEASED] released={:.4} pending_exposure={:.4} pending_opens={}",
            reserved_notional_usdt,
            state.pending_exposure_usdt,
            state.pending_opens
        );
    }

    /// Convert reservation → filled exposure exactly once on entry fill.
    pub fn confirm_reserved_exposure(&self, reserved_notional_usdt: f64, filled_notional_usdt: f64) {
        let Ok(mut state) = self.state.write() else {
            return;
        };
        if reserved_notional_usdt > 0.0 {
            state.pending_exposure_usdt =
                (state.pending_exposure_usdt - reserved_notional_usdt).max(0.0);
        }
        state.pending_opens = state.pending_opens.saturating_sub(1);
        if filled_notional_usdt > 0.0 {
            state.total_exposure_usdt += filled_notional_usdt;
        }
        tracing::info!(
            target: "strategy",
            "[RISK_EXPOSURE_CONFIRMED] reserved={:.4} filled={:.4} pending_exposure={:.4} total_exposure={:.4}",
            reserved_notional_usdt,
            filled_notional_usdt,
            state.pending_exposure_usdt,
            state.total_exposure_usdt
        );
    }

    pub fn pending_exposure_usdt(&self) -> f64 {
        self.state
            .read()
            .map(|s| s.pending_exposure_usdt)
            .unwrap_or(0.0)
    }

    pub fn pending_opens(&self) -> usize {
        self.state.read().map(|s| s.pending_opens).unwrap_or(0)
    }

    /// Begin graceful drain: no new entry reservations or places.
    pub fn begin_entries_drain(&self) {
        self.entries_drain.store(true, Ordering::SeqCst);
        tracing::warn!(
            target: "strategy",
            "[ENTRIES_DRAIN_BEGIN] no_new_entry_after_drain=true pending_exposure={:.4} pending_opens={}",
            self.pending_exposure_usdt(),
            self.pending_opens()
        );
    }

    pub fn is_entries_drain(&self) -> bool {
        self.entries_drain.load(Ordering::SeqCst)
    }

    /// True if a worker may still create new entry exposure (pending reserve or drain not complete).
    pub fn can_create_new_entry_exposure(&self) -> bool {
        if self.is_entries_drain() && self.pending_opens() == 0 && self.pending_exposure_usdt() < 1e-9
        {
            return false;
        }
        if self.is_entries_drain() {
            // Drain active: only in-flight pending can still convert; no *new* reservations.
            return self.pending_opens() > 0 || self.pending_exposure_usdt() > 1e-9;
        }
        true
    }

    /// Entry place allowed only when not draining (re-check immediately before REST place).
    pub fn entry_place_allowed(&self) -> bool {
        !self.is_entries_drain() && !self.is_emergency_only()
    }

    /// TZ 5.1 P3.3 Brake-Glass: только **CRITICAL** (не DEGRADED). Обрыв WS даёт DEGRADED — без Brake-Glass.
    #[inline]
    pub fn is_ledger_critical(&self) -> bool {
        self.sequence_manager
            .as_ref()
            .is_some_and(|sm| sm.state() == crate::sequence_manager::LedgerState::Critical)
    }

    /// Блок новых входов: **DEGRADED** или **CRITICAL** (закрытия не блокируются здесь).
    #[inline]
    pub fn is_ledger_degraded(&self) -> bool {
        self.sequence_manager
            .as_ref()
            .is_some_and(|sm| !sm.is_open_allowed())
    }
}

impl RiskGate {
    /// Обновить число открытых позиций (Strategy: при восстановлении, Filled, PositionClosed).
    pub fn update_positions_count(&self, count: usize) {
        if let Ok(mut s) = self.state.write() {
            s.positions_count = count;
        }
    }

    /// Увеличить счётчик позиций на 1 и добавить экспозицию (Gateway/Strategy: при Filled на открытие).
    pub fn increment_positions(&self) {
        if let Ok(mut s) = self.state.write() {
            s.positions_count = s.positions_count.saturating_add(1);
        }
    }

    /// Safety Switch: добавить экспозицию при открытии позиции (Gateway после Open Filled: notional = fill_sz × fill_px × ct_val).
    pub fn add_exposure(&self, notional_usdt: f64) {
        if notional_usdt <= 0.0 {
            return;
        }
        if let Ok(mut s) = self.state.write() {
            s.total_exposure_usdt += notional_usdt;
        }
    }

    /// Safety Switch: вычесть экспозицию при закрытии.
    /// CloseMarket: Gateway при `PositionClosed` (`notional_closed` = то же измерение, что add).
    /// TP/SL reduce-only: Strategy на каждом reduce `Filled` (delta = fill_px × fill_sz_delta × ct_val), кроме `close_*` id.
    pub fn subtract_exposure(&self, notional_usdt: f64) {
        if notional_usdt <= 0.0 {
            return;
        }
        if let Ok(mut s) = self.state.write() {
            s.total_exposure_usdt = (s.total_exposure_usdt - notional_usdt).max(0.0);
        }
    }

    /// Уменьшить счётчик позиций на 1 и опционально добавить PnL (Strategy: при очистке позиции перед CloseMarket).
    pub fn decrement_positions_and_add_pnl(&self, pnl_usd: f64) {
        if let Ok(mut s) = self.state.write() {
            s.positions_count = s.positions_count.saturating_sub(1);
            s.realized_pnl += pnl_usd;
        }
    }

    /// Только добавить PnL к реализованному (Strategy: при получении PositionClosed после того как позиция уже снята).
    pub fn add_realized_pnl_only(&self, pnl_usd: f64) {
        if let Ok(mut s) = self.state.write() {
            s.realized_pnl += pnl_usd;
        }
    }

    /// Только координатор риска (`risk_coordinator`): атомарная запись флага без логов.
    #[inline]
    pub(crate) fn set_emergency_only_atomic(&self, value: bool, reason: Option<&'static str>) {
        self.emergency_only.store(value, Ordering::Relaxed);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        if value {
            self.emergency_only_since_epoch_ms
                .store(now, Ordering::Relaxed);
            if let Ok(mut r) = self.emergency_only_reason.write() {
                *r = reason.map(|s| s.to_string());
            }
        } else {
            self.emergency_only_since_epoch_ms
                .store(0, Ordering::Relaxed);
            if let Ok(mut r) = self.emergency_only_reason.write() {
                *r = None;
            }
        }
    }

    #[inline]
    pub fn positions_count(&self) -> usize {
        self.state.read().map(|s| s.positions_count).unwrap_or(0)
    }

    #[inline]
    pub fn total_exposure_usdt(&self) -> f64 {
        self.state
            .read()
            .map(|s| s.total_exposure_usdt)
            .unwrap_or(0.0)
    }

    /// If tracked exposure exceeds reconciled `target_usdt`, clamp down (no exchange calls).
    /// Returns `(before, after)` when a write occurred.
    pub fn correct_exposure_down_to(&self, target_usdt: f64) -> Option<(f64, f64)> {
        if !target_usdt.is_finite() || target_usdt < 0.0 {
            return None;
        }
        let Ok(mut s) = self.state.write() else {
            return None;
        };
        let before = s.total_exposure_usdt;
        if before <= target_usdt + 1e-6 {
            return None;
        }
        s.total_exposure_usdt = target_usdt.max(0.0);
        Some((before, s.total_exposure_usdt))
    }

    /// Сколько раз подряд блокировали открытие при активном emergency_only (счётчик монотонный).
    #[inline]
    pub fn emergency_only_blocked_entries_count(&self) -> u64 {
        self.emergency_only_entry_block_count
            .load(Ordering::Relaxed)
    }

    /// Метка времени включения emergency_only (epoch ms), если сейчас активен; иначе 0.
    #[inline]
    pub fn emergency_only_since_epoch_ms(&self) -> u64 {
        if !self.is_emergency_only() {
            return 0;
        }
        self.emergency_only_since_epoch_ms.load(Ordering::Relaxed)
    }

    /// Throttled alert при переходе в emergency (вызывает `risk_coordinator`).
    pub(crate) fn maybe_alert_emergency_only_activated() {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let last = LAST_EMERGENCY_ONLY_LOG_TS.load(Ordering::Relaxed);
        if now.saturating_sub(last) >= EMERGENCY_ONLY_LOG_COOLDOWN_SECS {
            LAST_EMERGENCY_ONLY_LOG_TS.store(now, Ordering::Relaxed);
            tracing::warn!(target: "alerts", "[EMERGENCY_ONLY] RiskGate set — no new opens, close-only mode");
        }
    }

    /// Только для тестов (`tests/*.rs` собираются без `cfg(test)` у lib — метод публичный, скрыт из доки).
    /// В продакшене используйте `risk_coordinator::RiskEmergencyHandle`.
    #[doc(hidden)]
    pub fn set_emergency_only_for_test(&self, value: bool) {
        self.set_emergency_only_atomic(value, None);
    }

    /// Backpressure: очередь ордеров переполнена — только закрытие/UpdateSl до очистки (Gateway сбрасывает при len < threshold).
    pub fn set_backpressure_reduce_only(&self, value: bool) {
        self.backpressure_reduce_only
            .store(value, Ordering::Relaxed);
        if value {
            tracing::warn!(target: "alerts", "[BACKPRESSURE] tx_order full — reduce-only until queue drains");
        }
    }

    pub fn is_backpressure_reduce_only(&self) -> bool {
        self.backpressure_reduce_only.load(Ordering::Relaxed)
    }

    pub fn is_emergency_only(&self) -> bool {
        self.emergency_only.load(Ordering::Relaxed)
    }

    /// Диагностический снимок состояния RiskGate для логов MOMENTUM_V3 (консервативно: реальные счётчики).
    pub fn ptrm_diag_snapshot(&self) -> Option<RiskGatePtrmDiag> {
        let s = self.state.read().ok()?;
        Some(RiskGatePtrmDiag {
            positions_count: s.positions_count,
            max_positions: s.max_positions,
            total_exposure_usdt: s.total_exposure_usdt,
            max_exposure_usdt: s.max_exposure_usdt,
            max_position_notional_pct: s.max_position_notional_pct,
            current_equity: s.current_equity,
            portfolio_stop_active: s.portfolio_stop_active,
            daily_portfolio_stop_pct: s.daily_portfolio_stop_pct,
        })
    }

    /// Последние локально наблюдаемые seq (seen, sent) из SequenceManager, если привязан.
    pub fn sequence_exchange_seq_snapshot(&self) -> Option<(u64, u64)> {
        self.sequence_manager
            .as_ref()
            .map(|sm| (sm.last_seen_exchange_seq(), sm.last_sent_seq()))
    }

    /// Состояние sequence ledger для PTRM-логов.
    pub fn sequence_ledger_state(&self) -> Option<crate::sequence_manager::LedgerState> {
        self.sequence_manager.as_ref().map(|sm| sm.state())
    }

    /// Причина emergency_only для периодической сводки (без ослабления gate).
    pub fn emergency_only_active_reason_snapshot(&self) -> Option<String> {
        if !self.is_emergency_only() {
            return None;
        }
        if let Ok(r) = self.emergency_only_reason.read() {
            if let Some(ref s) = *r {
                return Some(s.clone());
            }
        }
        if self.backpressure_reduce_only.load(Ordering::Relaxed) {
            return Some("backpressure_reduce_only".to_string());
        }
        if self.is_ledger_degraded() {
            return Some(format!("ledger_{:?}", self.sequence_ledger_state()));
        }
        Some("emergency_only_active".to_string())
    }

    /// Сводка блоков `check_before_open` по причинам (диагностика; не влияет на gate).
    pub fn open_blocks_by_reason_summary(&self) -> String {
        let mut parts = Vec::new();
        if self.is_emergency_only() {
            parts.push("emergency_only".to_string());
        }
        if self.backpressure_reduce_only.load(Ordering::Relaxed) {
            parts.push("backpressure_reduce_only".to_string());
        }
        if self.is_ledger_degraded() {
            parts.push("ledger_degraded_or_critical".to_string());
        }
        if parts.is_empty() {
            "none".to_string()
        } else {
            parts.join(",")
        }
    }

    /// Аудит A5: локальная оценка equity для сверки с API (initial_equity + realized_pnl).
    pub fn get_equity_estimate(&self) -> (f64, f64) {
        let state = match self.state.read() {
            Ok(state) => state,
            Err(poisoned) => {
                tracing::warn!(
                    target: "risk_gate",
                    "[RISK_GATE_STATE_LOCK_POISONED] function=get_equity_estimate action=use_poisoned_snapshot"
                );
                poisoned.into_inner()
            }
        };
        (state.initial_equity, state.realized_pnl)
    }

    /// Обновить текущий equity с API. При просадке (initial - current) / initial >= max_drawdown_ratio проверка блокирует открытие (EquityDrawdown).
    /// Дневной портфельный стоп: якорь — первое значение equity в каждый UTC-календарный день.
    pub fn update_current_equity(&self, current_equity: f64) {
        let eq = current_equity.max(0.0);
        let day_id = chrono::Utc::now().date_naive().num_days_from_ce() as u32;
        if let Ok(mut s) = self.state.write() {
            if s.portfolio_stop_calendar_day != day_id {
                s.portfolio_stop_calendar_day = day_id;
                s.portfolio_day_anchor_equity = eq;
                s.portfolio_stop_active = false;
            }
            if s.daily_portfolio_stop_pct > 0.0
                && s.portfolio_day_anchor_equity > 0.0
                && !s.portfolio_stop_active
            {
                let drop_pct =
                    (s.portfolio_day_anchor_equity - eq) / s.portfolio_day_anchor_equity * 100.0;
                if drop_pct >= s.daily_portfolio_stop_pct {
                    s.portfolio_stop_active = true;
                    tracing::warn!(
                        target: "alerts",
                        "[PORTFOLIO_STOP] daily drawdown {:.2}% ≥ {:.2}% (anchor={:.2} equity={:.2}) — new entries blocked until UTC midnight",
                        drop_pct,
                        s.daily_portfolio_stop_pct,
                        s.portfolio_day_anchor_equity,
                        eq
                    );
                }
            }
            s.current_equity = eq;
        }
    }

    /// Подсказки для Telegram ENTRY сразу после fill в Gateway: Strategy ещё не увеличила `positions_count`.
    /// Equity: `current_equity` с API/WS, иначе оценка `initial_equity + realized_pnl`.
    pub fn entry_notify_hints(&self) -> (f64, u8) {
        let s = match self.state.read() {
            Ok(s) => s,
            Err(poisoned) => {
                tracing::warn!(
                    target: "risk_gate",
                    "[RISK_GATE_STATE_LOCK_POISONED] function=entry_notify_hints action=use_poisoned_snapshot"
                );
                poisoned.into_inner()
            }
        };
        let eq = if s.current_equity > 1e-6 {
            s.current_equity
        } else {
            (s.initial_equity + s.realized_pnl).max(0.0)
        };
        let pos = s.positions_count.saturating_add(1).min(255) as u8;
        (eq, pos)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn risk_gate_blocks_when_emergency() {
        let g = RiskGate::new(10_000.0, 3, 0.01, 20_000.0);
        assert!(g.check_before_open(1000.0).is_ok());
        g.set_emergency_only_for_test(true);
        assert_eq!(g.check_before_open(0.0), Err(BlockReason::EmergencyOnly));
    }

    #[test]
    fn risk_gate_blocks_when_max_positions() {
        let g = RiskGate::new(10_000.0, 2, 0.0, 20_000.0);
        g.update_positions_count(2);
        assert_eq!(g.check_before_open(100.0), Err(BlockReason::MaxPositions));
        g.update_positions_count(1);
        assert!(g.check_before_open(100.0).is_ok());
    }

    #[test]
    fn risk_gate_blocks_on_drawdown() {
        let g = RiskGate::new(10_000.0, 5, 0.01, 20_000.0);
        g.decrement_positions_and_add_pnl(-150.0); // -1.5%
        assert_eq!(g.check_before_open(100.0), Err(BlockReason::Drawdown));
    }

    #[test]
    fn risk_gate_blocks_on_max_exposure() {
        let g = RiskGate::new(10_000.0, 5, 0.0, 5_000.0);
        g.add_exposure(4_000.0);
        assert!(g.check_before_open(500.0).is_ok()); // 4000+500 <= 5000
        assert_eq!(g.check_before_open(1_500.0), Err(BlockReason::MaxExposure)); // 4000+1500 > 5000
        g.subtract_exposure(2_000.0);
        assert!(g.check_before_open(1_500.0).is_ok());
    }

    #[test]
    fn risk_gate_blocks_on_equity_drawdown() {
        let g = RiskGate::new(10_000.0, 5, 0.05, 20_000.0);
        g.update_current_equity(9_600.0);
        assert!(g.check_before_open(100.0).is_ok());
        g.update_current_equity(9_400.0);
        assert_eq!(g.check_before_open(100.0), Err(BlockReason::EquityDrawdown));
    }

    #[test]
    fn risk_gate_blocks_on_max_position_notional() {
        let g = RiskGate::new_with_capital_protection(10_000.0, 5, 0.0, 20_000.0, 0.02);
        g.update_current_equity(10_000.0);
        assert!(g.check_before_open(100.0).is_ok());
        assert!(g.check_before_open(200.0).is_ok());
        assert_eq!(
            g.check_before_open(250.0),
            Err(BlockReason::MaxPositionNotional)
        );
    }

    #[test]
    fn risk_gate_blocks_on_insufficient_shadow_balance() {
        let shadow = Arc::new(crate::shadow_ledger::ShadowLedger::new(500.0));
        let g = RiskGate::new(10_000.0, 5, 0.0, 20_000.0).with_shadow_ledger(shadow.clone());
        assert!(g.check_before_open(300.0).is_ok());
        assert_eq!(
            g.check_before_open(600.0),
            Err(BlockReason::InsufficientShadowBalance)
        );
    }

    #[test]
    fn is_ledger_critical_false_without_sequence_manager() {
        let g = RiskGate::new(10_000.0, 5, 0.0, 20_000.0);
        assert!(!g.is_ledger_critical());
    }

    #[test]
    fn is_ledger_critical_follows_sequence_manager() {
        use std::sync::Arc;
        let sm = Arc::new(crate::sequence_manager::SequenceManager::new());
        let g = RiskGate::new(10_000.0, 5, 0.0, 20_000.0).with_sequence_manager(sm.clone());
        assert!(!g.is_ledger_critical());
        sm.set_critical();
        assert!(g.is_ledger_critical());
    }

    #[test]
    fn connection_lost_degraded_blocks_open_but_not_brake_glass() {
        use std::sync::Arc;
        let sm = Arc::new(crate::sequence_manager::SequenceManager::new());
        let g = RiskGate::new(10_000.0, 5, 0.0, 20_000.0).with_sequence_manager(sm.clone());
        sm.set_connection_lost();
        assert!(!g.is_ledger_critical());
        assert!(g.is_ledger_degraded());
        assert_eq!(g.check_before_open(100.0), Err(BlockReason::LedgerDegraded));
    }

    #[test]
    fn is_ledger_degraded_true_when_critical() {
        use std::sync::Arc;
        let sm = Arc::new(crate::sequence_manager::SequenceManager::new());
        let g = RiskGate::new(10_000.0, 5, 0.0, 20_000.0).with_sequence_manager(sm.clone());
        sm.set_critical();
        assert!(g.is_ledger_critical());
        assert!(g.is_ledger_degraded());
        assert_eq!(g.check_before_open(1.0), Err(BlockReason::LedgerCritical));
    }

    #[test]
    fn concurrent_reserve_cannot_exceed_max_exposure() {
        use std::sync::Arc;
        use std::thread;
        let g = Arc::new(RiskGate::new(10_000.0, 10, 0.0, 1_000.0));
        let mut handles = vec![];
        for _ in 0..8 {
            let g2 = g.clone();
            handles.push(thread::spawn(move || g2.try_reserve_exposure(600.0)));
        }
        let mut oks = 0;
        let mut errs = 0;
        for h in handles {
            match h.join().unwrap() {
                Ok(()) => oks += 1,
                Err(BlockReason::MaxExposure) => errs += 1,
                Err(e) => panic!("unexpected {e:?}"),
            }
        }
        assert_eq!(oks, 1, "only one 600-notional reserve fits in 1000");
        assert_eq!(errs, 7);
        assert!((g.pending_exposure_usdt() - 600.0).abs() < 1e-6);
        g.release_reserved_exposure(600.0);
        assert!(g.pending_exposure_usdt() < 1e-9);
        assert_eq!(g.pending_opens(), 0);
    }

    #[test]
    fn reserve_fill_confirm_exactly_once_no_double() {
        let g = RiskGate::new(10_000.0, 5, 0.0, 5_000.0);
        g.try_reserve_exposure(1_000.0).unwrap();
        g.confirm_reserved_exposure(1_000.0, 1_000.0);
        assert!((g.total_exposure_usdt() - 1_000.0).abs() < 1e-6);
        assert!(g.pending_exposure_usdt() < 1e-9);
        // Duplicate confirm with zero reserved must not invent pending debt; filled add only if reserved path.
        g.confirm_reserved_exposure(0.0, 0.0);
        assert!((g.total_exposure_usdt() - 1_000.0).abs() < 1e-6);
    }

    #[test]
    fn drain_blocks_new_reserve_and_place() {
        let g = RiskGate::new(10_000.0, 5, 0.0, 5_000.0);
        g.try_reserve_exposure(100.0).unwrap();
        g.begin_entries_drain();
        assert_eq!(g.try_reserve_exposure(100.0), Err(BlockReason::EntriesDrain));
        assert!(!g.entry_place_allowed());
        // In-flight pending still counts until released.
        assert!(g.can_create_new_entry_exposure());
        g.release_reserved_exposure(100.0);
        assert!(!g.can_create_new_entry_exposure());
    }
}
