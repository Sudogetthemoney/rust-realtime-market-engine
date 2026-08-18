//! Sentinel 3.0: Liquidation Window — давление ликвидаций за окно (например 10s).
//! pressure = sum за окно / rolling_mean; триггер pressure > 5.0 для блокировки входов.

use std::collections::VecDeque;

const ROLLING_MEAN_WINDOWS: usize = 6;

pub struct LiquidationWindow {
    events: VecDeque<(f64, u64)>,
    window_ms: u64,
    /// Суммы по последним окнам (для rolling mean). Обновляется при вызове pressure().
    sum_history: VecDeque<f64>,
    last_sum_ts_ms: u64,
}

impl LiquidationWindow {
    pub fn new(window_ms: u64) -> Self {
        Self {
            events: VecDeque::new(),
            window_ms,
            sum_history: VecDeque::with_capacity(ROLLING_MEAN_WINDOWS + 1),
            last_sum_ts_ms: 0,
        }
    }

    pub fn push(&mut self, size_usd: f64, ts_ms: u64) {
        self.events.push_back((size_usd, ts_ms));
        while self.events.len() > 1 {
            let Some((_, t)) = self.events.front().copied() else {
                tracing::warn!(
                    target: "liquidation",
                    "[LIQUIDATION_INVARIANT_BROKEN] component=events action=break_loop function=push reason=front_missing_with_len_gt_1"
                );
                break;
            };
            if ts_ms.saturating_sub(t) > self.window_ms {
                self.events.pop_front();
            } else {
                break;
            }
        }
    }

    /// Сумма size_usd за текущее окно.
    fn sum_current(&self, now_ms: u64) -> f64 {
        self.events
            .iter()
            .filter(|(_, ts)| now_ms.saturating_sub(*ts) <= self.window_ms)
            .map(|(size, _)| size)
            .sum()
    }

    /// pressure = sum за окно / rolling_mean. Триггер: pressure > 5.0 → блокировать входы.
    /// rolling_mean — среднее по последним ROLLING_MEAN_WINDOWS суммам (обновляется раз в окно).
    pub fn pressure(&mut self, now_ms: u64) -> f64 {
        let sum = self.sum_current(now_ms);
        if now_ms.saturating_sub(self.last_sum_ts_ms) >= self.window_ms && self.last_sum_ts_ms > 0 {
            self.sum_history.push_back(sum);
            if self.sum_history.len() > ROLLING_MEAN_WINDOWS {
                self.sum_history.pop_front();
            }
            self.last_sum_ts_ms = now_ms;
        } else if self.last_sum_ts_ms == 0 {
            self.last_sum_ts_ms = now_ms;
        }

        let rolling_mean = if self.sum_history.is_empty() {
            sum.max(1.0)
        } else {
            let n: f64 = self.sum_history.len() as f64;
            self.sum_history.iter().sum::<f64>() / n
        };
        if rolling_mean < 1e-9 {
            return 0.0;
        }
        sum / rolling_mean
    }
}
