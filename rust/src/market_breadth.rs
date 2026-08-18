//! Market breadth без аллокаций на тик: `mid_now` / `mid_ref` на символ;
//! раз в ≥60 с wall-секунды копируем now → ref (вызов из hot path один раз на тик при смене секунды).

use std::sync::atomic::{AtomicU64, Ordering};

pub struct MarketBreadth {
    n: usize,
    mids_now: Vec<AtomicU64>,
    mids_ref: Vec<AtomicU64>,
    last_rotate_sec: AtomicU64,
    init_done: AtomicU64,
}

impl MarketBreadth {
    pub fn new(n: usize) -> Self {
        let mids_now = (0..n).map(|_| AtomicU64::new(0)).collect();
        let mids_ref = (0..n).map(|_| AtomicU64::new(0)).collect();
        Self {
            n,
            mids_now,
            mids_ref,
            last_rotate_sec: AtomicU64::new(0),
            init_done: AtomicU64::new(0),
        }
    }

    #[inline]
    pub fn record_price(&self, idx: usize, mid: f64) {
        if idx >= self.n || !mid.is_finite() || mid <= 0.0 {
            return;
        }
        self.mids_now[idx].store(mid.to_bits(), Ordering::Relaxed);
    }

    /// Вызывать из strategy при обработке тика (один раз на символ/секунду достаточно).
    pub fn on_wall_sec(&self, wall_sec: u64) {
        if wall_sec == 0 {
            return;
        }
        if self.init_done.load(Ordering::Relaxed) == 0 {
            for i in 0..self.n {
                let b = self.mids_now[i].load(Ordering::Relaxed);
                self.mids_ref[i].store(b, Ordering::Relaxed);
            }
            self.last_rotate_sec.store(wall_sec, Ordering::Relaxed);
            self.init_done.store(1, Ordering::Relaxed);
            return;
        }
        let last = self.last_rotate_sec.load(Ordering::Relaxed);
        if wall_sec < last.saturating_add(60) {
            return;
        }
        for i in 0..self.n {
            let b = self.mids_now[i].load(Ordering::Relaxed);
            self.mids_ref[i].store(b, Ordering::Relaxed);
        }
        self.last_rotate_sec.store(wall_sec, Ordering::Relaxed);
    }

    /// Доля символов с (now−ref)/ref×100 < −down_pct среди пар с валидными ref>0 и now>0.
    pub fn down_fraction(&self, down_pct: f64) -> Option<f64> {
        if self.n == 0 {
            return None;
        }
        let thr = -down_pct.abs();
        let mut valid = 0_usize;
        let mut down = 0_usize;
        for i in 0..self.n {
            let nb = self.mids_now[i].load(Ordering::Relaxed);
            let rb = self.mids_ref[i].load(Ordering::Relaxed);
            if nb == 0 || rb == 0 {
                continue;
            }
            let cur = f64::from_bits(nb);
            let old = f64::from_bits(rb);
            if !cur.is_finite() || !old.is_finite() || old <= 0.0 {
                continue;
            }
            valid += 1;
            let chg = (cur - old) / old * 100.0;
            if chg < thr {
                down += 1;
            }
        }
        if valid == 0 {
            return None;
        }
        Some(down as f64 / valid as f64)
    }
}
