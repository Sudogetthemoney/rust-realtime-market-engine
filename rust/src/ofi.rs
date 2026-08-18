//! Order Flow Imbalance (OFI) по методу Cont 2010.
//! Динамика изменений объёмов на лучших уровнях (BestBid / BestAsk) между обновлениями стакана.
//! Отличает реальное давление от спуфинга: положительный OFI — приток в Bid; отрицательный OFI при росте цены — спуфинг.
//!
//! Zero-Allocation: история OFI — кольцевой буфер на [T; N], без heap в горячем пути.

const PRICE_EPS: f64 = 1e-12;
/// Максимум записей в истории OFI для фильтра токсичности (окно 100–300 мс при типичной частоте тиков).
const OFI_HISTORY_CAP: usize = 128;

/// Кольцевой буфер (ts_ms, ofi) фиксированного размера. Без аллокаций при push.
#[derive(Debug)]
struct OfiRingBuffer {
    data: [(u64, f64); OFI_HISTORY_CAP],
    write_idx: usize,
    count: usize,
}

impl OfiRingBuffer {
    const fn new() -> Self {
        Self {
            data: [(0, 0.0); OFI_HISTORY_CAP],
            write_idx: 0,
            count: 0,
        }
    }

    #[inline(always)]
    fn push(&mut self, ts_ms: u64, ofi: f64) {
        self.data[self.write_idx] = (ts_ms, ofi);
        self.write_idx = (self.write_idx + 1) % OFI_HISTORY_CAP;
        if self.count < OFI_HISTORY_CAP {
            self.count += 1;
        }
    }

    /// Сумма ofi по записям в [now_ms - window_ms, now_ms].
    #[inline(always)]
    fn sum_in_window(&self, now_ms: u64, window_ms: u64) -> f64 {
        let min_ts = now_ms.saturating_sub(window_ms);
        let mut sum = 0.0_f64;
        for i in 0..self.count {
            let idx = (self.write_idx + OFI_HISTORY_CAP - 1 - i) % OFI_HISTORY_CAP;
            let (t, ofi) = self.data[idx];
            if t >= min_ts && t <= now_ms {
                sum += ofi;
            }
        }
        sum
    }
}

impl Default for OfiRingBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for OfiRingBuffer {
    fn clone(&self) -> Self {
        Self {
            data: self.data,
            write_idx: self.write_idx,
            count: self.count,
        }
    }
}

/// Калькулятор OFI: хранит предыдущий снимок best bid/ask (price, volume), по новому снимку возвращает OFI.
/// Опционально: EMA-сглаживание (ofi_ema_alpha) для снижения шума на высоколиквидных парах.
/// История (ts_ms, ofi) — кольцевой буфер, без heap в горячем пути.
#[derive(Clone, Debug)]
pub struct OfiCalculator {
    prev_bid_price: f64,
    prev_bid_vol: f64,
    prev_ask_price: f64,
    prev_ask_vol: f64,
    initialized: bool,
    last_ofi_value: f64,
    ema_alpha: f64,
    last_ofi_ema: f64,
    ema_initialized: bool,
    ofi_history: OfiRingBuffer,
}

impl Default for OfiCalculator {
    fn default() -> Self {
        Self::new(0.0)
    }
}

impl OfiCalculator {
    /// ema_alpha: 0 = только raw; 0.1–0.3 = сглаживание для высоколиквидных пар.
    pub fn new(ema_alpha: f64) -> Self {
        Self {
            prev_bid_price: 0.0,
            prev_bid_vol: 0.0,
            prev_ask_price: 0.0,
            prev_ask_vol: 0.0,
            initialized: false,
            last_ofi_value: 0.0,
            ema_alpha: ema_alpha.clamp(0.0, 1.0),
            last_ofi_ema: 0.0,
            ema_initialized: false,
            ofi_history: OfiRingBuffer::new(),
        }
    }

    /// Обновить по новому best bid/ask. Возвращает OFI (DeltaBid − DeltaAsk) или None при первом вызове.
    /// best_bid: (price, size), best_ask: (price, size). Пустой уровень передавать как (0.0, 0.0).
    pub fn push(&mut self, best_bid: (f64, f64), best_ask: (f64, f64)) -> Option<f64> {
        let (new_bid_p, new_bid_v) = best_bid;
        let (new_ask_p, new_ask_v) = best_ask;

        if !self.initialized {
            self.prev_bid_price = new_bid_p;
            self.prev_bid_vol = new_bid_v;
            self.prev_ask_price = new_ask_p;
            self.prev_ask_vol = new_ask_v;
            self.initialized = true;
            return None;
        }

        let delta_bid = Self::delta_side(
            new_bid_p,
            new_bid_v,
            self.prev_bid_price,
            self.prev_bid_vol,
            true,
        );
        let delta_ask = Self::delta_side(
            new_ask_p,
            new_ask_v,
            self.prev_ask_price,
            self.prev_ask_vol,
            false,
        );

        self.prev_bid_price = new_bid_p;
        self.prev_bid_vol = new_bid_v;
        self.prev_ask_price = new_ask_p;
        self.prev_ask_vol = new_ask_v;

        let ofi = delta_bid - delta_ask;
        self.last_ofi_value = ofi;
        if self.ema_alpha > 0.0 {
            if !self.ema_initialized {
                self.last_ofi_ema = ofi;
                self.ema_initialized = true;
            } else {
                self.last_ofi_ema =
                    self.ema_alpha * ofi + (1.0 - self.ema_alpha) * self.last_ofi_ema;
            }
        }
        Some(ofi)
    }

    /// Текущее значение OFI (последнее вычисленное). 0.0 если ещё не было двух обновлений.
    pub fn last_ofi(&self) -> f64 {
        self.last_ofi_value
    }

    /// Сглаженное OFI (EMA). При ema_alpha > 0 возвращает EMA, иначе то же что last_ofi().
    pub fn smoothed_ofi(&self) -> f64 {
        if self.ema_alpha > 0.0 && self.ema_initialized {
            self.last_ofi_ema
        } else {
            self.last_ofi_value
        }
    }

    /// Обновить OFI по best bid/ask и записать в историю с ts_ms (zero-allocation ring buffer).
    #[inline(always)]
    pub fn push_with_ts(
        &mut self,
        best_bid: (f64, f64),
        best_ask: (f64, f64),
        ts_ms: u64,
    ) -> Option<f64> {
        let ofi = self.push(best_bid, best_ask)?;
        self.ofi_history.push(ts_ms, ofi);
        Some(ofi)
    }

    /// Сумма OFI в окне [now_ms - window_ms, now_ms]. Для пустого окна возвращает 0.0.
    #[inline(always)]
    fn sum_ofi_in_window(&self, now_ms: u64, window_ms: u64) -> f64 {
        self.ofi_history.sum_in_window(now_ms, window_ms)
    }

    /// True если за последние window_ms давление OFI против направления входа (long → нужен приток в bid; short → в ask).
    /// threshold: минимальная по модулю сумма OFI в окне, чтобы считать давление «против».
    pub fn ofi_against_entry(
        &self,
        direction_long: bool,
        now_ms: u64,
        window_ms: u64,
        threshold: f64,
    ) -> bool {
        let sum = self.sum_ofi_in_window(now_ms, window_ms);
        if direction_long {
            sum < -threshold
        } else {
            sum > threshold
        }
    }

    /// Cont 2010: Delta для одной стороны.
    /// bid_side: true = bid (улучшение = цена выше), false = ask (улучшение = цена ниже).
    fn delta_side(
        new_price: f64,
        new_vol: f64,
        old_price: f64,
        old_vol: f64,
        bid_side: bool,
    ) -> f64 {
        if old_price <= 0.0 && old_vol <= 0.0 {
            return new_vol;
        }
        if new_price <= 0.0 && new_vol <= 0.0 {
            return -old_vol;
        }
        let improved = if bid_side {
            new_price > old_price + PRICE_EPS
        } else {
            new_price < old_price - PRICE_EPS
        };
        let same_level = (new_price - old_price).abs() <= PRICE_EPS;
        let worse = if bid_side {
            new_price < old_price - PRICE_EPS
        } else {
            new_price > old_price + PRICE_EPS
        };

        if improved {
            new_vol
        } else if same_level {
            new_vol - old_vol
        } else if worse {
            -old_vol
        } else {
            0.0
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ofi_first_call_returns_none() {
        let mut ofi = OfiCalculator::new(0.0);
        assert!(ofi.push((100.0, 10.0), (101.0, 8.0)).is_none());
    }

    #[test]
    fn ofi_same_level_bid_volume_increase() {
        let mut ofi = OfiCalculator::new(0.0);
        let _ = ofi.push((100.0, 10.0), (101.0, 8.0));
        let v = ofi.push((100.0, 12.0), (101.0, 8.0));
        assert!(v.is_some());
        let ofi_val = v.unwrap();
        assert!((ofi_val - 2.0).abs() < 1e-6);
    }
}
