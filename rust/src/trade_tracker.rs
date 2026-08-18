//! HFT-grade трекер: атомарные счётчики для get_stats() (lock-free), блокировка только на opens map.
//! P3-2: rolling win-rate для PTRM. P4-1: per-strategy PnL/WR. P4-2: per-strategy rolling для alpha decay.
//! Per-strategy wins/losses, avg hold, exit-reason histogram — attribution + heartbeat.

use crate::audit::SlippageStatsSnapshot;

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Mutex;

/// Данные входа для [SLIPPAGE_LOG] и slippage_stats при закрытии сделки.
#[derive(Clone, Copy, Debug)]
pub struct EntrySlippageAtClose {
    pub planned_price: f64,
    pub fill_price: f64,
    pub direction_long: bool,
    pub entry_was_maker: bool,
    pub notional_usd: f64,
    pub fee_maker_rebate_bps: f64,
    pub fee_taker_bps: f64,
}

#[derive(Default, Clone)]
struct SlippageAccum {
    sum_abs_bps: f64,
    samples: u64,
    max_abs_bps: f64,
    maker_rebate_total: f64,
    taker_fee_total: f64,
}

/// Размер массивов per-strategy (индекс = StrategyKind as usize).
pub const STRATEGY_KIND_COUNT: usize = 7;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(usize)]
pub enum StrategyKind {
    Vacuum = 0,
    Absorption = 1,
    Momentum = 2,
    MomentumV2 = 3,
    Recovered = 4,
    MomentumV3 = 5,
    Unknown = 6,
}

impl StrategyKind {
    pub fn from_str(s: &str) -> Self {
        match s.trim().to_uppercase().as_str() {
            "VACUUM" => Self::Vacuum,
            "ABSORPTION" => Self::Absorption,
            "MOMENTUM_V2" | "PREDICTIVE_FLASH" => Self::MomentumV2,
            "MOMENTUM_BREAKOUT" | "MOMENTUM" => Self::Momentum,
            "RECOVERED" => Self::Recovered,
            "MOMENTUM_V3_LIMIT_PULLBACK" | "MOMENTUM_V3" => Self::MomentumV3,
            _ => Self::Unknown,
        }
    }

    pub fn idx(self) -> usize {
        self as usize
    }
}

#[derive(Debug, Clone)]
pub struct StrategyStats {
    pub closed: u64,
    pub stops: u64,
    pub pnl: f64,
}

impl StrategyStats {
    pub fn win_count(&self) -> u64 {
        self.closed.saturating_sub(self.stops)
    }

    pub fn win_rate(&self) -> f64 {
        if self.closed == 0 {
            return 0.0;
        }
        self.win_count() as f64 / self.closed as f64 * 100.0
    }
}

/// Расширенная статистика по стратегии (heartbeat / отчёты).
#[derive(Debug, Clone)]
pub struct StrategyAttributionStats {
    pub kind: StrategyKind,
    pub label: &'static str,
    pub wins: u64,
    pub losses: u64,
    pub total_closed: u64,
    pub avg_pnl_usd: f64,
    pub avg_hold_time_ms: u64,
    pub most_common_exit_reason: String,
}

#[inline]
pub fn strategy_kind_label(k: StrategyKind) -> &'static str {
    match k {
        StrategyKind::Vacuum => "VACUUM",
        StrategyKind::Absorption => "ABSORPTION",
        StrategyKind::Momentum => "MOMENTUM",
        StrategyKind::MomentumV2 => "MOMENTUM_V2",
        StrategyKind::Recovered => "RECOVERED",
        StrategyKind::MomentumV3 => "MOMENTUM_V3",
        StrategyKind::Unknown => "UNKNOWN",
    }
}

/// Формат среднего удержания для Telegram (коротко).
pub fn fmt_avg_hold_ms(ms: u64) -> String {
    if ms == 0 {
        return "—".to_string();
    }
    if ms >= 3_600_000 {
        format!("{:.1}h", ms as f64 / 3_600_000.0)
    } else if ms >= 60_000 {
        format!("{}m", ms / 60_000)
    } else {
        format!("{}s", (ms / 1000).max(1))
    }
}

/// Лёгкий трекер открытий/закрытий: агрегация без блокировки hot path при чтении статистики.
pub struct TradeTracker {
    opens: Mutex<HashMap<String, OpenRecord>>,
    closed_count: AtomicU64,
    stop_count: AtomicU64,
    /// f64 как bits для атомарного накопления PnL без блокировки get_stats.
    total_pnl_bits: AtomicU64,
    /// P3-2: глобальное скользящее окно исходов сделок.
    recent_results: Mutex<VecDeque<bool>>,
    rolling_window: usize,
    min_sample: usize,
    min_win_rate: f64,
    recovery_win_rate: f64,
    /// P4-2: отдельные окна по стратегиям (размер = alpha_decay_window).
    strategy_recent_results: [Mutex<VecDeque<bool>>; STRATEGY_KIND_COUNT],
    alpha_decay_window: usize,
    alpha_decay_min_sample: usize,
    strategy_closed: [AtomicU64; STRATEGY_KIND_COUNT],
    strategy_stops: [AtomicU64; STRATEGY_KIND_COUNT],
    strategy_pnl_micro: [AtomicI64; STRATEGY_KIND_COUNT],
    strategy_wins: [AtomicU64; STRATEGY_KIND_COUNT],
    strategy_losses: [AtomicU64; STRATEGY_KIND_COUNT],
    strategy_hold_ms_total: [AtomicU64; STRATEGY_KIND_COUNT],
    strategy_exit_counts: Mutex<Vec<HashMap<String, u64>>>,
    slippage_accum: Mutex<SlippageAccum>,
}

struct OpenRecord {
    #[allow(dead_code)]
    side: String,
    #[allow(dead_code)]
    fill_price: f64,
    #[allow(dead_code)]
    fill_size: f64,
}

/// Снимок глобального окна `recent_results` для PTRM (один lock).
#[derive(Debug, Clone, Copy)]
struct PtrmRollingSnapshot {
    len: usize,
    win_rate: f64,
}

fn strategy_deques() -> [Mutex<VecDeque<bool>>; STRATEGY_KIND_COUNT] {
    std::array::from_fn(|_| Mutex::new(VecDeque::new()))
}

fn strategy_exit_maps_init() -> Mutex<Vec<HashMap<String, u64>>> {
    Mutex::new((0..STRATEGY_KIND_COUNT).map(|_| HashMap::new()).collect())
}

impl TradeTracker {
    pub fn new() -> Result<Self, std::io::Error> {
        Self::with_ptrm_and_alpha(15, 5, 35.0, 50.0, 20, 10)
    }

    /// Параметры из Config (env).
    pub fn with_ptrm_and_alpha(
        rolling_window: usize,
        min_sample: usize,
        min_win_rate_pct: f64,
        recovery_win_rate_pct: f64,
        alpha_decay_window: usize,
        alpha_decay_min_sample: usize,
    ) -> Result<Self, std::io::Error> {
        let rw = rolling_window.max(1);
        Ok(Self {
            opens: Mutex::new(HashMap::new()),
            closed_count: AtomicU64::new(0),
            stop_count: AtomicU64::new(0),
            total_pnl_bits: AtomicU64::new(0f64.to_bits()),
            recent_results: Mutex::new(VecDeque::with_capacity(rw.min(256).saturating_add(1))),
            rolling_window: rw,
            min_sample: min_sample.max(1),
            min_win_rate: min_win_rate_pct / 100.0,
            recovery_win_rate: recovery_win_rate_pct / 100.0,
            strategy_recent_results: strategy_deques(),
            alpha_decay_window: alpha_decay_window.max(1),
            alpha_decay_min_sample: alpha_decay_min_sample.max(1),
            strategy_closed: std::array::from_fn(|_| AtomicU64::new(0)),
            strategy_stops: std::array::from_fn(|_| AtomicU64::new(0)),
            strategy_pnl_micro: std::array::from_fn(|_| AtomicI64::new(0)),
            strategy_wins: std::array::from_fn(|_| AtomicU64::new(0)),
            strategy_losses: std::array::from_fn(|_| AtomicU64::new(0)),
            strategy_hold_ms_total: std::array::from_fn(|_| AtomicU64::new(0)),
            strategy_exit_counts: strategy_exit_maps_init(),
            slippage_accum: Mutex::new(SlippageAccum::default()),
        })
    }

    pub fn record_open(&self, symbol: &str, side: &str, fill_price: f64, fill_size: f64) {
        if let Ok(mut g) = self.opens.lock() {
            g.insert(
                symbol.to_string(),
                OpenRecord {
                    side: side.to_string(),
                    fill_price,
                    fill_size,
                },
            );
        }
    }

    pub fn record_close(
        &self,
        symbol: &str,
        _side: &str,
        _close_fill_price: f64,
        _close_fill_size: f64,
        pnl_usd: Option<f64>,
        exit_reason: &str,
        strategy: StrategyKind,
        hold_time_ms: u64,
        _entry_price: f64,
        entry_slippage: Option<EntrySlippageAtClose>,
    ) {
        {
            if let Ok(mut g) = self.opens.lock() {
                g.remove(symbol);
            }
        }
        self.closed_count.fetch_add(1, Ordering::Relaxed);
        let is_stop = pnl_usd.map(|p| p < 0.0).unwrap_or(false)
            || exit_reason.to_lowercase().contains("sl")
            || exit_reason.to_lowercase().contains("stop");
        if is_stop {
            self.stop_count.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(p) = pnl_usd {
            add_f64_atomic(&self.total_pnl_bits, p);
        }

        let idx = strategy.idx();
        if idx < STRATEGY_KIND_COUNT {
            self.strategy_closed[idx].fetch_add(1, Ordering::Relaxed);
            if is_stop {
                self.strategy_stops[idx].fetch_add(1, Ordering::Relaxed);
            }
            if let Some(p) = pnl_usd {
                let micro = (p * 1_000_000.0) as i64;
                self.strategy_pnl_micro[idx].fetch_add(micro, Ordering::Relaxed);
            }
            if hold_time_ms > 0 {
                self.strategy_hold_ms_total[idx].fetch_add(hold_time_ms, Ordering::Relaxed);
            }
            match pnl_usd {
                Some(p) if p.is_finite() && p >= 0.0 => {
                    self.strategy_wins[idx].fetch_add(1, Ordering::Relaxed);
                }
                Some(p) if p.is_finite() && p < 0.0 => {
                    self.strategy_losses[idx].fetch_add(1, Ordering::Relaxed);
                }
                Some(_) => {}
                None => {
                    // NET closedPnl часто приходит позже: не считаем «проигрышем».
                    // Согласовано с глобальным WR в heartbeat: (closed − stops) / closed.
                    if is_stop {
                        self.strategy_losses[idx].fetch_add(1, Ordering::Relaxed);
                    } else {
                        self.strategy_wins[idx].fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            if let Ok(mut maps) = self.strategy_exit_counts.lock() {
                if idx < maps.len() {
                    let m = &mut maps[idx];
                    *m.entry(exit_reason.to_string()).or_insert(0) += 1;
                }
            }
        }

        // Без PnL (или NaN): как heartbeat WR — не-стоп не считаем проигрышем в окне PTRM.
        let is_win_for_rolling = match pnl_usd {
            Some(p) if p.is_finite() => p >= 0.0,
            Some(_) | None => !is_stop,
        };
        self.update_rolling_win_rate(is_win_for_rolling);
        self.update_strategy_rolling(strategy, is_win_for_rolling);

        if let Some(es) = entry_slippage {
            if es.planned_price > 1e-12 && es.fill_price.is_finite() && es.planned_price.is_finite()
            {
                let bps_signed = if es.direction_long {
                    (es.fill_price - es.planned_price) / es.planned_price * 10_000.0
                } else {
                    (es.planned_price - es.fill_price) / es.planned_price * 10_000.0
                };
                let abs_b = bps_signed.abs();
                if let Ok(mut g) = self.slippage_accum.lock() {
                    g.sum_abs_bps += abs_b;
                    g.samples = g.samples.saturating_add(1);
                    g.max_abs_bps = g.max_abs_bps.max(abs_b);
                    if es.entry_was_maker {
                        g.maker_rebate_total +=
                            es.notional_usd * es.fee_maker_rebate_bps / 10_000.0;
                    } else {
                        g.taker_fee_total += es.notional_usd * es.fee_taker_bps / 10_000.0;
                    }
                }
            }
        }
    }

    pub fn slippage_stats_snapshot(&self) -> SlippageStatsSnapshot {
        let g = self
            .slippage_accum
            .lock()
            .map(|x| x.clone())
            .unwrap_or_default();
        let avg = if g.samples > 0 {
            g.sum_abs_bps / g.samples as f64
        } else {
            0.0
        };
        let net = g.maker_rebate_total - g.taker_fee_total;
        SlippageStatsSnapshot {
            avg_bps: avg,
            max_bps: g.max_abs_bps,
            maker_rebate_total: g.maker_rebate_total,
            taker_fee_total: g.taker_fee_total,
            net_fee_pnl: net,
            slippage_samples: g.samples,
            sum_abs_bps: g.sum_abs_bps,
        }
    }

    fn update_rolling_win_rate(&self, is_win: bool) {
        match self.recent_results.lock() {
            Ok(mut results) => {
                results.push_back(is_win);
                while results.len() > self.rolling_window {
                    results.pop_front();
                }
            }
            Err(_) => {
                tracing::warn!(
                    target: "trade_tracker",
                    "[TRADE_TRACKER_MUTEX_POISONED] component=recent_results action=skip_rolling_update function=update_rolling_win_rate"
                );
            }
        }
    }

    fn update_strategy_rolling(&self, strategy: StrategyKind, is_win: bool) {
        let idx = strategy.idx();
        if idx >= STRATEGY_KIND_COUNT {
            return;
        }
        match self.strategy_recent_results[idx].lock() {
            Ok(mut results) => {
                results.push_back(is_win);
                while results.len() > self.alpha_decay_window {
                    results.pop_front();
                }
            }
            Err(_) => {
                tracing::warn!(
                    target: "trade_tracker",
                    "[TRADE_TRACKER_MUTEX_POISONED] component=strategy_recent_results action=skip_strategy_rolling_update function=update_strategy_rolling strategy={}",
                    strategy_kind_label(strategy)
                );
            }
        }
    }

    fn ptrm_rolling_snapshot(&self) -> Option<PtrmRollingSnapshot> {
        let results = match self.recent_results.lock() {
            Ok(results) => results,
            Err(_) => {
                tracing::warn!(
                    target: "trade_tracker",
                    "[TRADE_TRACKER_MUTEX_POISONED] component=recent_results action=return_none function=ptrm_rolling_snapshot"
                );
                return None;
            }
        };
        let len = results.len();
        let win_rate = if len == 0 {
            1.0
        } else {
            let wins = results.iter().filter(|&&w| w).count();
            wins as f64 / len as f64
        };
        Some(PtrmRollingSnapshot { len, win_rate })
    }

    /// Текущий win-rate в глобальном окне PTRM (0.0–1.0).
    pub fn rolling_win_rate(&self) -> f64 {
        let results = match self.recent_results.lock() {
            Ok(results) => results,
            // Match the existing empty-window behavior: this is a no-data/safe default,
            // not a real 100% win-rate observation. PTRM uses ptrm_rolling_snapshot()
            // and does not rely on this fallback.
            Err(_) => {
                tracing::warn!(
                    target: "trade_tracker",
                    "[TRADE_TRACKER_MUTEX_POISONED] component=recent_results action=return_default function=rolling_win_rate default_win_rate=1.0"
                );
                return 1.0;
            }
        };
        if results.is_empty() {
            return 1.0;
        }
        let wins = results.iter().filter(|&&w| w).count();
        wins as f64 / results.len() as f64
    }

    pub fn has_enough_sample(&self) -> bool {
        match self.recent_results.lock() {
            Ok(results) => results.len() >= self.min_sample,
            Err(_) => {
                tracing::warn!(
                    target: "trade_tracker",
                    "[TRADE_TRACKER_MUTEX_POISONED] component=recent_results action=return_false function=has_enough_sample"
                );
                false
            }
        }
    }

    pub fn should_reduce_size_rolling(&self) -> bool {
        match self.ptrm_rolling_snapshot() {
            None => false,
            Some(s) if s.len < self.min_sample => false,
            Some(s) => s.win_rate < self.min_win_rate,
        }
    }

    pub fn can_recover_size(&self) -> bool {
        match self.ptrm_rolling_snapshot() {
            None => false,
            Some(s) if s.len < self.min_sample => true,
            Some(s) => s.win_rate >= self.recovery_win_rate,
        }
    }

    pub fn strategy_rolling_win_rate_pct(&self, kind: StrategyKind) -> Option<f64> {
        let idx = kind.idx();
        if idx >= STRATEGY_KIND_COUNT {
            return None;
        }
        let results = match self.strategy_recent_results[idx].lock() {
            Ok(results) => results,
            Err(_) => {
                tracing::warn!(
                    target: "trade_tracker",
                    "[TRADE_TRACKER_MUTEX_POISONED] component=strategy_recent_results action=return_none function=strategy_rolling_win_rate_pct strategy={}",
                    strategy_kind_label(kind)
                );
                return None;
            }
        };
        if results.len() < self.alpha_decay_min_sample {
            return None;
        }
        let wins = results.iter().filter(|&&w| w).count();
        Some(wins as f64 / results.len() as f64 * 100.0)
    }

    pub fn get_strategy_stats(&self, kind: StrategyKind) -> StrategyStats {
        let idx = kind.idx();
        if idx >= STRATEGY_KIND_COUNT {
            return StrategyStats {
                closed: 0,
                stops: 0,
                pnl: 0.0,
            };
        }
        let closed = self.strategy_closed[idx].load(Ordering::Relaxed);
        let stops = self.strategy_stops[idx].load(Ordering::Relaxed);
        let pnl = self.strategy_pnl_micro[idx].load(Ordering::Relaxed) as f64 / 1_000_000.0;
        StrategyStats { closed, stops, pnl }
    }

    /// Сводка по каждой стратегии: W/L, средний PnL, среднее удержание, частый exit_reason.
    pub fn get_stats_by_strategy(&self) -> Vec<StrategyAttributionStats> {
        let maps: Vec<HashMap<String, u64>> = match self.strategy_exit_counts.lock() {
            Ok(guard) => guard.clone(),
            Err(_) => {
                tracing::warn!(
                    target: "trade_tracker",
                    "[TRADE_TRACKER_MUTEX_POISONED] component=strategy_exit_counts action=return_empty_exit_counts function=get_stats_by_strategy"
                );
                Vec::new()
            }
        };
        let kinds = [
            StrategyKind::Vacuum,
            StrategyKind::Absorption,
            StrategyKind::Momentum,
            StrategyKind::MomentumV2,
            StrategyKind::Recovered,
            StrategyKind::MomentumV3,
            StrategyKind::Unknown,
        ];
        let mut out = Vec::with_capacity(kinds.len());
        for kind in kinds {
            let idx = kind.idx();
            if idx >= STRATEGY_KIND_COUNT {
                continue;
            }
            let closed = self.strategy_closed[idx].load(Ordering::Relaxed);
            let wins = self.strategy_wins[idx].load(Ordering::Relaxed);
            let losses = self.strategy_losses[idx].load(Ordering::Relaxed);
            let pnl = self.strategy_pnl_micro[idx].load(Ordering::Relaxed) as f64 / 1_000_000.0;
            let hold_total = self.strategy_hold_ms_total[idx].load(Ordering::Relaxed);
            let avg_pnl = if closed > 0 { pnl / closed as f64 } else { 0.0 };
            let avg_hold = if closed > 0 { hold_total / closed } else { 0 };
            let most_common = maps
                .get(idx)
                .and_then(|m| m.iter().max_by_key(|(_, c)| *c).map(|(k, _)| k.clone()))
                .unwrap_or_default();
            out.push(StrategyAttributionStats {
                kind,
                label: strategy_kind_label(kind),
                wins,
                losses,
                total_closed: closed,
                avg_pnl_usd: avg_pnl,
                avg_hold_time_ms: avg_hold,
                most_common_exit_reason: most_common,
            });
        }
        out
    }

    /// Снимок глобального окна для stats_snapshot (до rolling_window элементов).
    pub fn recent_results_snapshot(&self) -> Vec<bool> {
        match self.recent_results.lock() {
            Ok(results) => results.iter().copied().collect(),
            Err(_) => {
                tracing::warn!(
                    target: "trade_tracker",
                    "[TRADE_TRACKER_MUTEX_POISONED] component=recent_results action=return_empty_snapshot function=recent_results_snapshot"
                );
                Vec::new()
            }
        }
    }

    pub fn load_recent_results(&self, results: Vec<bool>) {
        match self.recent_results.lock() {
            Ok(mut deque) => {
                deque.clear();
                for r in results.into_iter().take(self.rolling_window) {
                    deque.push_back(r);
                }
            }
            Err(_) => {
                tracing::warn!(
                    target: "trade_tracker",
                    "[TRADE_TRACKER_MUTEX_POISONED] component=recent_results action=skip_load function=load_recent_results"
                );
            }
        }
    }

    /// Lock-free чтение статистики для persistence и heartbeat.
    #[inline(always)]
    pub fn get_stats(&self) -> (f64, u64, u64) {
        let pnl = f64::from_bits(self.total_pnl_bits.load(Ordering::Relaxed));
        let closed = self.closed_count.load(Ordering::Relaxed);
        let stops = self.stop_count.load(Ordering::Relaxed);
        (pnl, closed, stops)
    }

    /// Загрузить при старте из stats_snapshot.json (деплой не убивает историю).
    pub fn load_snapshot(
        &self,
        total_pnl_usd: f64,
        closed_count: u64,
        stop_count: u64,
        recent_trade_results: &[bool],
        slippage: Option<&SlippageStatsSnapshot>,
    ) {
        self.total_pnl_bits
            .store(total_pnl_usd.to_bits(), Ordering::Relaxed);
        self.closed_count.store(closed_count, Ordering::Relaxed);
        self.stop_count.store(stop_count, Ordering::Relaxed);
        self.load_recent_results(recent_trade_results.to_vec());
        if let Some(s) = slippage {
            if let Ok(mut g) = self.slippage_accum.lock() {
                g.samples = s.slippage_samples;
                g.sum_abs_bps = s.sum_abs_bps;
                g.max_abs_bps = s.max_bps;
                g.maker_rebate_total = s.maker_rebate_total;
                g.taker_fee_total = s.taker_fee_total;
            }
        }
    }

    pub fn save_snapshot(&self) -> Result<(), std::io::Error> {
        let _ = self.recent_results_snapshot();
        Ok(())
    }
}

#[inline(always)]
fn add_f64_atomic(atom: &AtomicU64, delta: f64) {
    loop {
        let old_bits = atom.load(Ordering::Relaxed);
        let old = f64::from_bits(old_bits);
        let new = old + delta;
        let new_bits = new.to_bits();
        if atom
            .compare_exchange_weak(old_bits, new_bits, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strategy_kind_from_str() {
        assert_eq!(StrategyKind::from_str("VACUUM"), StrategyKind::Vacuum);
        assert_eq!(StrategyKind::from_str("vacuum"), StrategyKind::Vacuum);
        assert_eq!(
            StrategyKind::from_str("ABSORPTION"),
            StrategyKind::Absorption
        );
        assert_eq!(
            StrategyKind::from_str("MOMENTUM_BREAKOUT"),
            StrategyKind::Momentum
        );
        assert_eq!(
            StrategyKind::from_str("MOMENTUM_V2"),
            StrategyKind::MomentumV2
        );
        assert_eq!(StrategyKind::from_str("RECOVERED"), StrategyKind::Recovered);
        assert_eq!(
            StrategyKind::from_str("MOMENTUM_V3_LIMIT_PULLBACK"),
            StrategyKind::MomentumV3
        );
        assert_eq!(StrategyKind::from_str("???"), StrategyKind::Unknown);
    }

    #[test]
    fn trade_tracker_new_ok() {
        let t = TradeTracker::new().unwrap();
        assert!(std::mem::size_of_val(&t) > 0);
    }

    #[test]
    fn rolling_ptrm_not_active_until_min_sample() {
        let t = TradeTracker::with_ptrm_and_alpha(5, 5, 35.0, 50.0, 10, 5).unwrap();
        for _ in 0..4 {
            t.record_close(
                "S",
                "long",
                0.0,
                0.0,
                Some(-1.0),
                "SL",
                StrategyKind::Vacuum,
                0,
                0.0,
                None,
            );
        }
        assert!(!t.has_enough_sample());
        assert!(!t.should_reduce_size_rolling());
        t.record_close(
            "S",
            "long",
            0.0,
            0.0,
            Some(-1.0),
            "SL",
            StrategyKind::Vacuum,
            0,
            0.0,
            None,
        );
        assert!(t.has_enough_sample());
        assert!(t.rolling_win_rate() < 0.35);
        assert!(t.should_reduce_size_rolling());
    }

    #[test]
    fn rolling_ptrm_recovery_hysteresis() {
        let t = TradeTracker::with_ptrm_and_alpha(10, 3, 0.35, 0.50, 10, 3).unwrap();
        for _ in 0..9 {
            t.record_close(
                "S",
                "long",
                0.0,
                0.0,
                Some(-1.0),
                "SL",
                StrategyKind::Vacuum,
                0,
                0.0,
                None,
            );
        }
        assert!(t.should_reduce_size_rolling());
        assert!(!t.can_recover_size());
        for _ in 0..10 {
            t.record_close(
                "S",
                "long",
                0.0,
                0.0,
                Some(1.0),
                "TP",
                StrategyKind::Vacuum,
                0,
                0.0,
                None,
            );
        }
        assert!(t.can_recover_size());
    }

    /// Normal-path equivalence for PTRM methods via single snapshot (insufficient → reduce off / recover on; bad → reduce on / recover off; good window → both allow size).
    #[test]
    fn ptrm_rolling_snapshot_normal_path_equivalence() {
        let t = TradeTracker::with_ptrm_and_alpha(10, 5, 35.0, 50.0, 10, 5).unwrap();
        for _ in 0..4 {
            t.record_close(
                "S",
                "long",
                0.0,
                0.0,
                Some(-1.0),
                "SL",
                StrategyKind::Vacuum,
                0,
                0.0,
                None,
            );
        }
        assert!(!t.should_reduce_size_rolling());
        assert!(t.can_recover_size());
        t.record_close(
            "S",
            "long",
            0.0,
            0.0,
            Some(-1.0),
            "SL",
            StrategyKind::Vacuum,
            0,
            0.0,
            None,
        );
        assert!(t.should_reduce_size_rolling());
        assert!(!t.can_recover_size());
        for _ in 0..10 {
            t.record_close(
                "S",
                "long",
                0.0,
                0.0,
                Some(1.0),
                "TP",
                StrategyKind::Vacuum,
                0,
                0.0,
                None,
            );
        }
        assert!(!t.should_reduce_size_rolling());
        assert!(t.can_recover_size());
    }

    #[test]
    fn trade_tracker_record_open_close() {
        let t = TradeTracker::new().unwrap();
        t.record_open("BTC/USDT:USDT", "long", 50000.0, 0.1);
        t.record_close(
            "BTC/USDT:USDT",
            "long",
            51000.0,
            0.1,
            Some(100.0),
            "TP",
            StrategyKind::Vacuum,
            120_000,
            50000.0,
            None,
        );
        let (pnl, closed, stops) = t.get_stats();
        assert_eq!(pnl, 100.0);
        assert_eq!(closed, 1);
        assert_eq!(stops, 0);
        let v = t.get_strategy_stats(StrategyKind::Vacuum);
        assert_eq!(v.closed, 1);
        assert_eq!(v.stops, 0);
        let bys = t.get_stats_by_strategy();
        let vac = bys.iter().find(|s| s.kind == StrategyKind::Vacuum).unwrap();
        assert_eq!(vac.wins, 1);
        assert_eq!(vac.losses, 0);
        assert_eq!(vac.avg_hold_time_ms, 120_000);
        assert_eq!(vac.most_common_exit_reason, "TP");
        let _ = t.save_snapshot();
    }

    #[test]
    fn strategy_alpha_decay_window() {
        let t = TradeTracker::with_ptrm_and_alpha(20, 5, 35.0, 50.0, 5, 3).unwrap();
        for _ in 0..5 {
            t.record_close(
                "S",
                "long",
                0.0,
                0.0,
                Some(-1.0),
                "SL",
                StrategyKind::Momentum,
                0,
                0.0,
                None,
            );
        }
        let wr = t.strategy_rolling_win_rate_pct(StrategyKind::Momentum);
        assert!(wr.is_some());
        assert_eq!(wr.unwrap(), 0.0);
    }

    /// Pending NET closedPnl: non-stop exits must not count as 0% rolling (was: `unwrap_or(false)` → all losses).
    #[test]
    fn rolling_treats_pending_pnl_non_stop_as_win_slot() {
        let t = TradeTracker::with_ptrm_and_alpha(5, 3, 35.0, 50.0, 10, 3).unwrap();
        for i in 0..3 {
            t.record_close(
                "S",
                "long",
                0.0,
                0.0,
                None,
                "TOXIC_FLOW",
                StrategyKind::Absorption,
                1000,
                9.0 + i as f64,
                None,
            );
        }
        assert!(t.has_enough_sample());
        assert!((t.rolling_win_rate() - 1.0).abs() < 1e-9);
    }

    #[test]
    fn rolling_pending_sl_reason_still_counts_loss() {
        let t = TradeTracker::with_ptrm_and_alpha(5, 3, 35.0, 50.0, 10, 3).unwrap();
        for _ in 0..3 {
            t.record_close(
                "S",
                "long",
                0.0,
                0.0,
                None,
                "SL_HIT",
                StrategyKind::Absorption,
                1000,
                9.0,
                None,
            );
        }
        assert!(t.has_enough_sample());
        assert!((t.rolling_win_rate() - 0.0).abs() < 1e-9);
    }
}
