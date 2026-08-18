//! P6-1: Weighted OFI (Cont–Kukanov) + short-window trade imbalance.

/// Уровень стакана для WOFI (цена, количество).
#[derive(Clone, Copy, Debug, Default)]
pub struct PriceLevel {
    pub price: f64,
    pub qty: f64,
}

/// Weighted Order Flow Imbalance: OFI на N уровнях с убывающими весами decay^(i-1).
pub struct WeightedOfi {
    prev_bids: Vec<(f64, f64)>,
    prev_asks: Vec<(f64, f64)>,
    levels: usize,
    decay: f64,
    smoothed: f64,
    ema_alpha: f64,
    raw: f64,
}

impl WeightedOfi {
    pub fn new(levels: usize, decay: f64, ema_alpha: f64) -> Self {
        Self {
            prev_bids: Vec::with_capacity(levels),
            prev_asks: Vec::with_capacity(levels),
            levels,
            decay,
            smoothed: 0.0,
            ema_alpha: ema_alpha.clamp(0.0, 1.0),
            raw: 0.0,
        }
    }

    fn tuples_to_levels(top: &[(f64, f64)], n: usize) -> Vec<PriceLevel> {
        top.iter()
            .take(n)
            .map(|(p, q)| PriceLevel { price: *p, qty: *q })
            .collect()
    }

    /// Обновление по топ-N bid/ask (как `WeightedOrderbook::top_n_levels`).
    pub fn update_from_tuples(&mut self, top_bids: &[(f64, f64)], top_asks: &[(f64, f64)]) {
        let bids = Self::tuples_to_levels(top_bids, self.levels);
        let asks = Self::tuples_to_levels(top_asks, self.levels);
        self.update(&bids, &asks);
    }

    pub fn update(&mut self, top_bids: &[PriceLevel], top_asks: &[PriceLevel]) {
        if self.prev_bids.is_empty() {
            self.prev_bids = top_bids
                .iter()
                .take(self.levels)
                .map(|l| (l.price, l.qty))
                .collect();
            self.prev_asks = top_asks
                .iter()
                .take(self.levels)
                .map(|l| (l.price, l.qty))
                .collect();
            return;
        }

        let mut wofi = 0.0_f64;
        for i in 0..self.levels {
            let weight = self.decay.powi(i as i32);
            let bid_ofi = match (top_bids.get(i), self.prev_bids.get(i)) {
                (Some(cur), Some(prev)) => {
                    if cur.price >= prev.0 {
                        cur.qty - prev.1.max(0.0)
                    } else {
                        -prev.1
                    }
                }
                _ => 0.0,
            };
            let ask_ofi = match (top_asks.get(i), self.prev_asks.get(i)) {
                (Some(cur), Some(prev)) => {
                    if cur.price <= prev.0 {
                        cur.qty - prev.1.max(0.0)
                    } else {
                        -prev.1
                    }
                }
                _ => 0.0,
            };
            wofi += weight * (bid_ofi - ask_ofi);
        }
        self.raw = wofi;
        let a = self.ema_alpha;
        self.smoothed = a * wofi + (1.0 - a) * self.smoothed;
        self.prev_bids = top_bids
            .iter()
            .take(self.levels)
            .map(|l| (l.price, l.qty))
            .collect();
        self.prev_asks = top_asks
            .iter()
            .take(self.levels)
            .map(|l| (l.price, l.qty))
            .collect();
    }

    #[inline]
    pub fn smoothed(&self) -> f64 {
        self.smoothed
    }

    #[inline]
    pub fn raw(&self) -> f64 {
        self.raw
    }

    pub fn normalized(&self, max_expected: f64) -> f64 {
        if max_expected <= 0.0 {
            return 0.0;
        }
        (self.smoothed / max_expected).clamp(-1.0, 1.0)
    }

    pub fn reset(&mut self) {
        self.prev_bids.clear();
        self.prev_asks.clear();
        self.smoothed = 0.0;
        self.raw = 0.0;
    }
}

/// Дисбаланс агрессивных сделок за окно `window_ms` (Lee-Ready направление снаружи).
pub struct TradeImbalance {
    window: std::collections::VecDeque<(u64, f64, f64)>,
    window_ms: u64,
}

impl TradeImbalance {
    pub fn new(window_ms: u64) -> Self {
        Self {
            window: std::collections::VecDeque::new(),
            window_ms,
        }
    }

    pub fn push(&mut self, ts_ms: u64, size: f64, is_buy: bool) {
        if is_buy {
            self.window.push_back((ts_ms, size, 0.0));
        } else {
            self.window.push_back((ts_ms, 0.0, size));
        }
        let cutoff = ts_ms.saturating_sub(self.window_ms);
        while self.window.front().map_or(false, |e| e.0 < cutoff) {
            self.window.pop_front();
        }
    }

    pub fn imbalance(&self) -> f64 {
        let (buy_vol, sell_vol) = self
            .window
            .iter()
            .fold((0.0_f64, 0.0_f64), |acc, e| (acc.0 + e.1, acc.1 + e.2));
        let total = buy_vol + sell_vol;
        if total <= 0.0 {
            return 0.0;
        }
        (buy_vol - sell_vol) / total
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trade_imbalance_all_buys() {
        let mut ti = TradeImbalance::new(1000);
        ti.push(100, 10.0, true);
        ti.push(200, 10.0, true);
        assert!((ti.imbalance() - 1.0).abs() < 1e-9);
    }

    #[test]
    fn trade_imbalance_balanced() {
        let mut ti = TradeImbalance::new(1000);
        ti.push(100, 10.0, true);
        ti.push(200, 10.0, false);
        assert!(ti.imbalance().abs() < 1e-9);
    }

    #[test]
    fn trade_imbalance_window_expiry() {
        let mut ti = TradeImbalance::new(500);
        ti.push(0, 10.0, true);
        ti.push(600, 10.0, false);
        assert!((ti.imbalance() - (-1.0)).abs() < 1e-9);
    }
}
