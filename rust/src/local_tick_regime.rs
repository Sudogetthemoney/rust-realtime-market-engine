//! Локальный режим по тикам (mid): EMA20/EMA50, обновление не чаще чем раз в `FLUSH_MS`.
//! Trend: |ema20 − ema50| > 0.3 × ATR (абсолютный ATR в цене). Иначе — Flat.

const FLUSH_MS: u64 = 500;

#[derive(Debug, Clone)]
pub struct LocalTickRegime {
    ema20: f64,
    ema50: f64,
    a20: f64,
    a50: f64,
    last_flush_ms: u64,
    seeded: bool,
}

impl Default for LocalTickRegime {
    fn default() -> Self {
        Self::new()
    }
}

impl LocalTickRegime {
    pub fn new() -> Self {
        let a20 = 2.0 / 21.0;
        let a50 = 2.0 / 51.0;
        Self {
            ema20: 0.0,
            ema50: 0.0,
            a20,
            a50,
            last_flush_ms: 0,
            seeded: false,
        }
    }

    /// Последняя котировка mid; EMA двигается не чаще одного раза в `FLUSH_MS`.
    pub fn observe_mid(&mut self, mid: f64, ts_ms: u64) {
        if !mid.is_finite() || mid <= 0.0 {
            return;
        }
        if !self.seeded {
            self.ema20 = mid;
            self.ema50 = mid;
            self.seeded = true;
            self.last_flush_ms = ts_ms;
            return;
        }
        if ts_ms.saturating_sub(self.last_flush_ms) < FLUSH_MS {
            return;
        }
        self.last_flush_ms = ts_ms;
        self.ema20 = self.a20 * mid + (1.0 - self.a20) * self.ema20;
        self.ema50 = self.a50 * mid + (1.0 - self.a50) * self.ema50;
    }

    /// true, если режим **флэт** (или нет данных / нулевой ATR).
    #[inline]
    pub fn is_flat(&self, atr_abs: f64) -> bool {
        if !self.seeded || !atr_abs.is_finite() || atr_abs < 1e-12 {
            return true;
        }
        (self.ema20 - self.ema50).abs() <= 0.3 * atr_abs
    }
}
