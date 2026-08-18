//! Sentinel 3.0: Microprice и velocity (производная по времени).
//! Microprice = взвешенная цена по топ-N уровням стакана.

use std::collections::VecDeque;

/// История (microprice, ts_ms), последние 50 значений для velocity.
const HISTORY_LEN: usize = 50;
/// Окно для velocity: разница между текущим и 100 ms назад.
const VELOCITY_WINDOW_MS: u64 = 100;

pub struct MicropriceCalc {
    history: VecDeque<(f64, u64)>,
}

impl Default for MicropriceCalc {
    fn default() -> Self {
        Self::new()
    }
}

impl MicropriceCalc {
    pub fn new() -> Self {
        Self {
            history: VecDeque::with_capacity(HISTORY_LEN + 1),
        }
    }

    pub fn clear(&mut self) {
        self.history.clear();
    }

    /// Microprice = sum(bid_i * ask_vol_i + ask_i * bid_vol_i) / sum(bid_vol_i + ask_vol_i) для i в 0..n.
    /// Упрощённая формула по топ-n уровням: mp = (sum bid*ask_vol + sum ask*bid_vol) / (sum bid_vol + sum ask_vol).
    fn microprice_from_levels(bids: &[(f64, f64)], asks: &[(f64, f64)], n: usize) -> f64 {
        let bids = &bids[..bids.len().min(n)];
        let asks = &asks[..asks.len().min(n)];
        let mut num = 0.0_f64;
        let mut den = 0.0_f64;
        for (i, &(bid_p, bid_v)) in bids.iter().enumerate() {
            let (ask_p, ask_v) = asks.get(i).copied().unwrap_or((0.0, 0.0));
            num += bid_p * ask_v + ask_p * bid_v;
            den += bid_v + ask_v;
        }
        if den < 1e-12 {
            return 0.0;
        }
        num / den
    }

    /// Обновить microprice по текущему стакану и записать в историю.
    pub fn update(&mut self, bids: &[(f64, f64)], asks: &[(f64, f64)], ts_ms: u64, n: usize) {
        let mp = Self::microprice_from_levels(bids, asks, n);
        if mp > 0.0 {
            self.history.push_back((mp, ts_ms));
            while self.history.len() > HISTORY_LEN {
                self.history.pop_front();
            }
        }
    }

    /// Текущий microprice (последнее значение в истории).
    pub fn microprice(&self) -> f64 {
        self.history.back().map(|(mp, _)| *mp).unwrap_or(0.0)
    }

    /// Velocity = (mp_now - mp_100ms_ago) / 100ms * 1000 (в % в секунду).
    /// Или: (mp_now - mp_old) / mp_old * (1000 / dt_sec) при dt_sec из окна ~100ms.
    pub fn velocity(&self) -> f64 {
        if self.history.len() < 2 {
            return 0.0;
        }
        let (mp_now, ts_now) = self.history.back().copied().unwrap_or((0.0, 0));
        let mut mp_old = mp_now;
        let mut ts_old = ts_now;
        for (mp, ts) in self.history.iter().rev().skip(1) {
            if ts_now.saturating_sub(*ts) >= VELOCITY_WINDOW_MS {
                mp_old = *mp;
                ts_old = *ts;
                break;
            }
            mp_old = *mp;
            ts_old = *ts;
        }
        let dt_ms = (ts_now - ts_old).max(1) as f64;
        if mp_old < 1e-12 {
            return 0.0;
        }
        let dt_sec = dt_ms / 1000.0;
        let pct_change = (mp_now - mp_old) / mp_old * 100.0;
        pct_change / dt_sec
    }
}
