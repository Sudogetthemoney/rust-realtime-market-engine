//! Sentinel 3.1: Impulse Detector — детектор пампов/дампов для перехода в VOLATILE_MODE.

use std::collections::VecDeque;

use crate::strategy_vacuum::RecentTrade;

/// История цен по тикам для расчёта velocity, high/low, exhaustion.
const PRICE_HISTORY_MS: u64 = 30_000;

/// Состояние детектора импульса по одному символу.
pub struct ImpulseState {
    /// (price, ts_ms), храним до 30 с.
    price_history: VecDeque<(f64, u64)>,
}

impl ImpulseState {
    pub fn new() -> Self {
        Self {
            price_history: VecDeque::with_capacity(500),
        }
    }

    /// Обновить цену по тику (вызывать из Trade / OrderBook).
    pub fn push_price(&mut self, price: f64, ts_ms: u64) {
        self.price_history.push_back((price, ts_ms));
        let cutoff = ts_ms.saturating_sub(PRICE_HISTORY_MS);
        while self
            .price_history
            .front()
            .map(|(_, t)| *t < cutoff)
            .unwrap_or(false)
        {
            self.price_history.pop_front();
        }
    }

    /// Цена на момент ts_ms - window_ms (или None).
    fn price_at(&self, ts_ms: u64, window_ms: u64) -> Option<f64> {
        let target = ts_ms.saturating_sub(window_ms);
        self.price_history
            .iter()
            .find(|(_, t)| *t >= target)
            .map(|(p, _)| *p)
    }

    /// High / Low за последние window_ms.
    fn high_low(&self, ts_ms: u64, window_ms: u64) -> Option<(f64, f64)> {
        let cutoff = ts_ms.saturating_sub(window_ms);
        let in_window: Vec<f64> = self
            .price_history
            .iter()
            .filter(|(_, t)| *t >= cutoff)
            .map(|(p, _)| *p)
            .collect();
        if in_window.is_empty() {
            return None;
        }
        let high = in_window.iter().cloned().fold(0.0f64, f64::max);
        let low = in_window.iter().cloned().fold(f64::MAX, f64::min);
        Some((high, low))
    }

    /// Текущая цена (последний тик).
    pub fn last_price(&self) -> Option<f64> {
        self.price_history.back().map(|(p, _)| *p)
    }

    /// 1) Price velocity > threshold_pct за 500 ms.
    pub fn condition_velocity(&self, ts_ms: u64, threshold_pct: f64) -> bool {
        let now_price = match self.last_price() {
            Some(p) => p,
            None => return false,
        };
        let old_price = match self.price_at(ts_ms, 500) {
            Some(p) => p,
            None => return false,
        };
        if old_price <= 0.0 {
            return false;
        }
        let vel_pct = (now_price - old_price).abs() / old_price * 100.0;
        vel_pct > threshold_pct
    }

    /// 2) Trade flow imbalance: buy_vol_1s / sell_vol_1s > mult (long) или sell/buy > mult (short).
    pub fn condition_trade_imbalance(
        recent_trades: &[RecentTrade],
        ts_ms: u64,
        mult: f64,
        direction_long: bool,
    ) -> bool {
        let cutoff = ts_ms.saturating_sub(1000);
        let mut buy_vol = 0.0;
        let mut sell_vol = 0.0;
        for (_, size, is_buy, t) in recent_trades.iter() {
            if *t < cutoff {
                continue;
            }
            if *is_buy {
                buy_vol += size;
            } else {
                sell_vol += size;
            }
        }
        if buy_vol < 1e-9 || sell_vol < 1e-9 {
            return false;
        }
        if direction_long {
            buy_vol / sell_vol > mult
        } else {
            sell_vol / buy_vol > mult
        }
    }

    /// 3) Volume spike: volume_1s > volume_30s_avg * mult.
    pub fn condition_volume_spike(recent_trades: &[RecentTrade], ts_ms: u64, mult: f64) -> bool {
        let cutoff_1s = ts_ms.saturating_sub(1000);
        let cutoff_30s = ts_ms.saturating_sub(30_000);
        let mut vol_1s = 0.0;
        let mut vol_30s = 0.0;
        for (_, size, _, t) in recent_trades.iter() {
            if *t >= cutoff_30s {
                vol_30s += size;
            }
            if *t >= cutoff_1s {
                vol_1s += size;
            }
        }
        let vol_30s_avg = vol_30s / 30.0;
        if vol_30s_avg < 1e-9 {
            return false;
        }
        vol_1s > vol_30s_avg * mult
    }

    /// Liquidity Sweep / Trade burst: за 200ms много сделок и движение цены > min_move_pct.
    /// Возвращает Some((activated, direction_long)): true = вверх (long), false = вниз (short).
    pub fn condition_trade_burst_200ms(
        recent_trades: &[RecentTrade],
        ts_ms: u64,
        min_trades: u32,
        min_move_pct: f64,
    ) -> Option<(bool, bool)> {
        const WINDOW_MS: u64 = 200;
        let cutoff = ts_ms.saturating_sub(WINDOW_MS);
        let in_window: Vec<&RecentTrade> = recent_trades
            .iter()
            .filter(|(_, _, _, t)| *t >= cutoff)
            .collect();
        if in_window.len() < min_trades as usize {
            return None;
        }
        let first_price = in_window.first().map(|(p, _, _, _)| *p)?;
        let last_price = in_window.last().map(|(p, _, _, _)| *p)?;
        if first_price <= 0.0 {
            return None;
        }
        let move_pct = (last_price - first_price).abs() / first_price * 100.0;
        if move_pct < min_move_pct {
            return None;
        }
        let direction_long = last_price > first_price;
        Some((true, direction_long))
    }

    /// 4) Breakout: price_now > high_10s (long) или price_now < low_10s (short).
    pub fn condition_breakout(&self, ts_ms: u64, direction_long: bool) -> Option<(bool, f64)> {
        let now_price = self.last_price()?;
        let (high_10s, low_10s) = self.high_low(ts_ms, 10_000)?;
        let breakout = if direction_long {
            now_price > high_10s
        } else {
            now_price < low_10s
        };
        let level = if direction_long { high_10s } else { low_10s };
        Some((breakout, level))
    }

    /// Движение цены за последние 3 с в % (exhaustion — порог: ATR%%×mult или легаси-pct из sentinel).
    pub fn price_move_last_3s(&self, ts_ms: u64) -> Option<f64> {
        let now_price = self.last_price()?;
        let old_price = self.price_at(ts_ms, 3000)?;
        if old_price <= 0.0 {
            return None;
        }
        Some((now_price - old_price).abs() / old_price * 100.0)
    }

    /// Дистанция от уровня пробоя в %: (price_now - breakout_level) / breakout_level * 100.
    pub fn distance_from_breakout_pct(&self, breakout_level: f64) -> Option<f64> {
        let now = self.last_price()?;
        if breakout_level <= 0.0 {
            return None;
        }
        Some((now - breakout_level).abs() / breakout_level * 100.0)
    }

    /// Проверка: минимум 3 из 4 условий для направления. Возвращает (activated, direction_long, breakout_level).
    pub fn check_impulse(
        &self,
        recent_trades: &[RecentTrade],
        ts_ms: u64,
        velocity_threshold_pct: f64,
        volume_mult: f64,
        trade_imbalance: f64,
    ) -> Option<(bool, bool, f64)> {
        let now_price = self.last_price()?;
        let (high_10s, low_10s) = self.high_low(ts_ms, 10_000)?;

        let vel_ok = self.condition_velocity(ts_ms, velocity_threshold_pct);
        let vol_ok = Self::condition_volume_spike(recent_trades, ts_ms, volume_mult);
        let long_breakout = now_price > high_10s;
        let short_breakout = now_price < low_10s;
        let imbalance_long =
            Self::condition_trade_imbalance(recent_trades, ts_ms, trade_imbalance, true);
        let imbalance_short =
            Self::condition_trade_imbalance(recent_trades, ts_ms, trade_imbalance, false);

        let count_long = [vel_ok, vol_ok, long_breakout, imbalance_long]
            .iter()
            .filter(|&&x| x)
            .count();
        let count_short = [vel_ok, vol_ok, short_breakout, imbalance_short]
            .iter()
            .filter(|&&x| x)
            .count();

        if count_long >= 3 {
            return Some((true, true, high_10s));
        }
        if count_short >= 3 {
            return Some((true, false, low_10s));
        }
        None
    }
}

impl Default for ImpulseState {
    fn default() -> Self {
        Self::new()
    }
}
