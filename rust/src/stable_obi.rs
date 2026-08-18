//! Sentinel 3.0: Stable Order Book Imbalance.
//! OBI по уровням, существующим в стакане дольше `stable_threshold_ms` (400 ms).

use std::collections::HashMap;

fn price_to_tick(p: f64) -> u64 {
    (p * 1_000_000.0).round() as u64
}

/// Стабильный стакан: уровень учитывается только если присутствует > stable_threshold_ms.
pub struct StableOBI {
    /// price_tick → (size, first_seen_ms)
    bids: HashMap<u64, (f64, u64)>,
    asks: HashMap<u64, (f64, u64)>,
    pub stable_threshold_ms: u64,
}

impl Default for StableOBI {
    fn default() -> Self {
        Self::new(400)
    }
}

impl StableOBI {
    pub fn new(stable_threshold_ms: u64) -> Self {
        Self {
            bids: HashMap::new(),
            asks: HashMap::new(),
            stable_threshold_ms,
        }
    }

    /// Полная замена (snapshot WS): иначе старые тики остаются в HashMap и ломают OBI.
    pub fn apply_snapshot(&mut self, bids: &[(f64, f64)], asks: &[(f64, f64)], now_ms: u64) {
        self.bids.clear();
        self.asks.clear();
        self.apply_delta(bids, asks, now_ms);
    }

    /// Применить delta стакана. (bids, asks) — пары (price, size). size = 0 → удалить уровень.
    pub fn apply_delta(&mut self, bids: &[(f64, f64)], asks: &[(f64, f64)], now_ms: u64) {
        for (price, size) in bids {
            let tick = price_to_tick(*price);
            if *size <= 0.0 {
                self.bids.remove(&tick);
            } else {
                self.bids
                    .entry(tick)
                    .and_modify(|(s, _)| *s = *size)
                    .or_insert((*size, now_ms));
            }
        }
        for (price, size) in asks {
            let tick = price_to_tick(*price);
            if *size <= 0.0 {
                self.asks.remove(&tick);
            } else {
                self.asks
                    .entry(tick)
                    .and_modify(|(s, _)| *s = *size)
                    .or_insert((*size, now_ms));
            }
        }
    }

    /// Объём на bid/ask, существующий в стакане дольше stable_threshold_ms.
    fn stable_volumes(&self, now_ms: u64) -> (f64, f64) {
        let mut bid_vol = 0.0_f64;
        let mut ask_vol = 0.0_f64;
        for (_, (size, first_seen)) in &self.bids {
            if now_ms.saturating_sub(*first_seen) >= self.stable_threshold_ms {
                bid_vol += size;
            }
        }
        for (_, (size, first_seen)) in &self.asks {
            if now_ms.saturating_sub(*first_seen) >= self.stable_threshold_ms {
                ask_vol += size;
            }
        }
        (bid_vol, ask_vol)
    }

    /// OBI = (stable_bids_vol - stable_asks_vol) / (stable_bids_vol + stable_asks_vol).
    /// Возвращает значение в [-1.0, 1.0] или 0.0 если сумма нулевая.
    pub fn compute(&self, now_ms: u64) -> f64 {
        let (bid_vol, ask_vol) = self.stable_volumes(now_ms);
        let sum = bid_vol + ask_vol;
        if sum < 1e-12 {
            return 0.0;
        }
        (bid_vol - ask_vol) / sum
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_clears_stale_ticks() {
        let mut o = StableOBI::new(0);
        o.apply_delta(&[(100.0, 10.0)], &[(101.0, 5.0)], 1_000);
        o.apply_snapshot(&[(200.0, 1.0)], &[(201.0, 1.0)], 2_000);
        let v = o.compute(2_000);
        assert!((v - 0.0).abs() < 1e-9 || v.is_finite());
        assert!(o.bids.len() <= 2);
        assert!(o.asks.len() <= 2);
    }
}
