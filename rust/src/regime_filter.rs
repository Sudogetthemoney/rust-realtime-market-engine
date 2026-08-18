//! Фильтр рыночного режима по BTC (5m): блокировка LONG в даунтренде, SHORT в сильном аптренде.

use std::collections::VecDeque;

/// Режим по BTC: последние closes 5m, EMA20, EMA50.
pub struct RegimeFilter {
    btc_closes: VecDeque<f64>,
    pub ema20: f64,
    pub ema50: f64,
}

fn calc_ema(prices: &[f64], period: usize) -> f64 {
    if prices.is_empty() || period == 0 {
        return 0.0;
    }
    let k = 2.0 / (period as f64 + 1.0);
    let mut ema = prices[0];
    for &p in prices.iter().skip(1) {
        ema = k * p + (1.0 - k) * ema;
    }
    ema
}

impl RegimeFilter {
    pub fn new() -> Self {
        Self {
            btc_closes: VecDeque::new(),
            ema20: 0.0,
            ema50: 0.0,
        }
    }

    /// Вызывать при каждом обновлении цены BTC (close 5m или last из ticker как приближение).
    pub fn update(&mut self, btc_price: f64) {
        self.btc_closes.push_back(btc_price);
        if self.btc_closes.len() > 50 {
            self.btc_closes.pop_front();
        }
        let n = self.btc_closes.len();
        if n >= 20 {
            let slice: Vec<f64> = self.btc_closes.iter().copied().collect();
            self.ema20 = calc_ema(&slice, 20);
        }
        if n >= 50 {
            let slice: Vec<f64> = self.btc_closes.iter().copied().collect();
            self.ema50 = calc_ema(&slice, 50);
        }
    }

    /// Тренд вниз: EMA20 < EMA50.
    pub fn is_downtrend(&self) -> bool {
        self.ema20 > 0.0 && self.ema50 > 0.0 && self.ema20 < self.ema50
    }

    /// Быстрое падение: BTC упал более чем на threshold_pct за один шаг (последние два close).
    pub fn is_fast_drop(&self, threshold_pct: f64) -> bool {
        if self.btc_closes.len() < 2 {
            return false;
        }
        let n = self.btc_closes.len();
        let (Some(last), Some(prev)) = (
            self.btc_closes.back().copied(),
            self.btc_closes.get(n.saturating_sub(2)).copied(),
        ) else {
            tracing::warn!(
                target: "regime",
                "[REGIME_INVARIANT_BROKEN] component=filter action=return_false function=is_fast_drop reason=deque_bounds_fast_drop"
            );
            return false;
        };
        if prev <= 0.0 {
            return false;
        }
        (prev - last) / prev * 100.0 > threshold_pct
    }

    /// Блокировать LONG: даунтренд или быстрое падение.
    pub fn block_long(&self, regime_filter_enabled: bool, fast_drop_pct: f64) -> bool {
        (regime_filter_enabled && self.is_downtrend()) || self.is_fast_drop(fast_drop_pct)
    }

    /// Блокировать SHORT: сильный аптренд (EMA20 > EMA50 * 1.002).
    pub fn block_short(&self, regime_filter_enabled: bool) -> bool {
        regime_filter_enabled
            && self.ema20 > 0.0
            && self.ema50 > 0.0
            && self.ema20 > self.ema50 * 1.002
    }
}

impl Default for RegimeFilter {
    fn default() -> Self {
        Self::new()
    }
}
