//! VPIN (Volume-Probability of Informed Trading): детектор токсичного потока.
//! Режимы: (1) окно по тикам, (2) по времени (ms), (3) по объёмным бакетам (bucket_volume).
//! VPIN = sum|V_buy - V_sell| / Total_Volume. При VPIN > threshold стратегия блокирует вход (токсичный поток).
//! Этап 4: Z-Score нормализация — токсично при current_vpin > mean_vpin + z*std_vpin (адаптивно к волатильности).

use std::collections::VecDeque;

const DEFAULT_WINDOW_TICKS: usize = 100;
const DEFAULT_MAX_BUCKETS: usize = 50;

/// Один тик: время биржи (ms), объём покупки/продажи, цена.
#[derive(Clone, Copy)]
struct Tick {
    ts_ms: u64,
    v_buy: f64,
    v_sell: f64,
    price: f64,
}

/// Детектор VPIN: окно тиков, по времени (ms) или по объёмным бакетам (bucket_volume из config).
pub struct VpinDetector {
    window: VecDeque<Tick>,
    max_ticks: usize,
    time_window_ms: Option<u64>,
    /// Режим бакетов по объёму: при Some(vol) накапливаем сделки до объёма vol, затем один бакет (v_buy, v_sell).
    bucket_volume: Option<f64>,
    /// Текущий незаполненный бакет (v_buy, v_sell).
    current_bucket: (f64, f64),
    /// Заполненные бакеты (v_buy, v_sell). VPIN = sum|v_buy - v_sell| / sum(v_buy + v_sell).
    volume_buckets: VecDeque<(f64, f64)>,
    max_buckets: usize,
    /// Не входить в toxic (гистерезис) пока в окне меньше стольки тиков (0 = без минимума).
    min_warmup_ticks: usize,
    /// В режиме бакетов: не входить в toxic пока не накоплено столько **закрытых** бакетов (0 = без минимума).
    min_warmup_buckets: usize,
}

impl VpinDetector {
    /// Окно по числу тиков (как раньше).
    pub fn new(window_ticks: usize) -> Self {
        Self {
            window: VecDeque::with_capacity(window_ticks.min(512)),
            max_ticks: window_ticks.max(1).min(1000),
            time_window_ms: None,
            bucket_volume: None,
            current_bucket: (0.0, 0.0),
            volume_buckets: VecDeque::with_capacity(DEFAULT_MAX_BUCKETS),
            max_buckets: DEFAULT_MAX_BUCKETS,
            min_warmup_ticks: 0,
            min_warmup_buckets: 0,
        }
    }

    /// Окно по времени: только тики за последние window_ms мс.
    pub fn new_with_time_window(window_ms: u64, max_ticks: usize) -> Self {
        Self {
            window: VecDeque::with_capacity(max_ticks.min(512)),
            max_ticks: max_ticks.max(1).min(2000),
            time_window_ms: Some(window_ms),
            bucket_volume: None,
            current_bucket: (0.0, 0.0),
            volume_buckets: VecDeque::with_capacity(DEFAULT_MAX_BUCKETS),
            max_buckets: DEFAULT_MAX_BUCKETS,
            min_warmup_ticks: 0,
            min_warmup_buckets: 0,
        }
    }

    /// Окно по объёмным бакетам (Easley): `bucket_volume` — суммарный объём (у нас USDT-номинал на бакет для linear); VPIN по окну бакетов.
    pub fn new_with_volume_buckets(bucket_volume: f64, max_buckets: usize) -> Self {
        Self {
            window: VecDeque::new(),
            max_ticks: 0,
            time_window_ms: None,
            bucket_volume: Some(bucket_volume.max(1e-12)),
            current_bucket: (0.0, 0.0),
            volume_buckets: VecDeque::with_capacity(max_buckets.min(128)),
            max_buckets: max_buckets.max(1).min(128),
            min_warmup_ticks: 0,
            min_warmup_buckets: 0,
        }
    }

    /// Пороги «прогрева» из конфига (hot-reload: вызывать каждый тик перед расчётом VPIN).
    pub fn set_warmup_thresholds(&mut self, min_ticks: usize, min_buckets: usize) {
        self.min_warmup_ticks = min_ticks;
        self.min_warmup_buckets = min_buckets;
    }

    /// Достаточно ли истории для активации VPIN emergency (защита от холодного старта).
    pub fn vpin_warmup_satisfied(&self) -> bool {
        if self.bucket_volume.is_some() {
            if self.min_warmup_buckets == 0 {
                return true;
            }
            return self.volume_buckets.len() >= self.min_warmup_buckets;
        }
        if self.min_warmup_ticks == 0 {
            return true;
        }
        self.active_ticks().count() >= self.min_warmup_ticks
    }

    /// Добавить сделку: один тик с объёмом на сторону buy или sell и временем биржи.
    pub fn push_trade(&mut self, price: f64, size: f64, is_buy: bool, ts_ms: u64) {
        if let Some(bv) = self.bucket_volume {
            let (vb, vs) = &mut self.current_bucket;
            if is_buy {
                *vb += size;
            } else {
                *vs += size;
            }
            let total = self.current_bucket.0 + self.current_bucket.1;
            if total >= bv {
                self.volume_buckets.push_back(self.current_bucket);
                if self.volume_buckets.len() > self.max_buckets {
                    self.volume_buckets.pop_front();
                }
                self.current_bucket = (0.0, 0.0);
            }
            return;
        }
        let tick = if is_buy {
            Tick {
                ts_ms,
                v_buy: size,
                v_sell: 0.0,
                price,
            }
        } else {
            Tick {
                ts_ms,
                v_buy: 0.0,
                v_sell: size,
                price,
            }
        };
        self.window.push_back(tick);
        while self.window.len() > self.max_ticks {
            self.window.pop_front();
        }
    }

    /// Слайс тиков, попадающих в текущее окно (по времени или все). Не используется в режиме бакетов.
    fn active_ticks(&self) -> impl Iterator<Item = &Tick> {
        let (start, end) = match self.time_window_ms {
            Some(ms) => {
                let now = self.window.back().map(|t| t.ts_ms).unwrap_or(0);
                let start_ts = now.saturating_sub(ms);
                (start_ts, now)
            }
            None => (0u64, u64::MAX),
        };
        self.window
            .iter()
            .filter(move |t| t.ts_ms >= start && t.ts_ms <= end)
    }

    /// VPIN = sum(|V_buy - V_sell|) / Total_Volume. В режиме бакетов — по бакетам; иначе по окну тиков/времени.
    pub fn vpin(&self) -> f64 {
        if let Some(_) = self.bucket_volume {
            let (mut sum_abs_diff, mut sum_vol) = (0.0_f64, 0.0_f64);
            for (vb, vs) in &self.volume_buckets {
                let vol = vb + vs;
                if vol > 0.0 {
                    sum_abs_diff += (vb - vs).abs();
                    sum_vol += vol;
                }
            }
            if sum_vol <= 0.0 {
                return 0.0;
            }
            return sum_abs_diff / sum_vol;
        }
        let total_buy: f64 = self.active_ticks().map(|t| t.v_buy).sum();
        let total_sell: f64 = self.active_ticks().map(|t| t.v_sell).sum();
        let total_volume = total_buy + total_sell;
        if total_volume <= 0.0 {
            return 0.0;
        }
        (total_buy - total_sell).abs() / total_volume
    }

    /// Токсичность: VPIN > threshold. В режиме бакетов — только по порогу; в режиме тиков — ещё и цена против дисбаланса.
    pub fn is_toxic(&self, threshold: f64) -> bool {
        if !self.vpin_warmup_satisfied() {
            return false;
        }
        let vpin = self.vpin();
        if vpin <= threshold || threshold <= 0.0 {
            return false;
        }
        if self.bucket_volume.is_some() {
            return true;
        }
        let ticks: Vec<&Tick> = self.active_ticks().collect();
        if ticks.len() < 2 {
            return false;
        }
        let total_buy: f64 = ticks.iter().map(|t| t.v_buy).sum();
        let total_sell: f64 = ticks.iter().map(|t| t.v_sell).sum();
        let first_price = ticks.first().map(|t| t.price).unwrap_or(0.0);
        let last_price = ticks.last().map(|t| t.price).unwrap_or(0.0);
        let buy_dominates = total_buy > total_sell;
        let price_fell = last_price < first_price;
        let price_rose = last_price > first_price;
        (buy_dominates && price_fell) || (!buy_dominates && price_rose)
    }
}

impl Default for VpinDetector {
    fn default() -> Self {
        Self::new(DEFAULT_WINDOW_TICKS)
    }
}

/// P13 / Этап 4: Z-Score VPIN — по последним N сэмплам (`sample_window` > 0) или по временному окну (`window_ms`).
/// `z_ring_cap` > 0 — кольцо последних Z для Z-of-Z (волатильность самого Z).
pub struct VpinZScoreTracker {
    time_samples: VecDeque<(u64, f64)>,
    window_ms: u64,
    time_cap: usize,
    /// Последние `sample_window` значений VPIN (если `sample_window` > 0).
    count_samples: VecDeque<f64>,
    sample_window: usize,
    z_ring: VecDeque<f64>,
    z_ring_cap: usize,
}

impl VpinZScoreTracker {
    pub fn new(window_ms: u64, sample_window: usize, z_ring_cap: usize) -> Self {
        let cap = z_ring_cap.min(512);
        Self {
            time_samples: VecDeque::with_capacity(512),
            window_ms,
            time_cap: 2048,
            count_samples: VecDeque::with_capacity(sample_window.max(1)),
            sample_window,
            z_ring: VecDeque::with_capacity(if cap > 0 { cap } else { 1 }),
            z_ring_cap: cap,
        }
    }

    pub fn push(&mut self, ts_ms: u64, vpin: f64) {
        if self.sample_window > 0 {
            self.count_samples.push_back(vpin);
            while self.count_samples.len() > self.sample_window {
                self.count_samples.pop_front();
            }
        }
        self.time_samples.push_back((ts_ms, vpin));
        while self.time_samples.len() > self.time_cap {
            self.time_samples.pop_front();
        }
        if self.window_ms > 0 {
            let cutoff = ts_ms.saturating_sub(self.window_ms);
            while self
                .time_samples
                .front()
                .map(|(t, _)| *t < cutoff)
                .unwrap_or(false)
            {
                self.time_samples.pop_front();
            }
        }
    }

    fn values_for_stats(&self, now_ms: u64) -> Vec<f64> {
        if self.sample_window > 0 {
            self.count_samples.iter().copied().collect()
        } else {
            let cutoff = now_ms.saturating_sub(self.window_ms);
            self.time_samples
                .iter()
                .filter(|(t, _)| *t >= cutoff)
                .map(|(_, v)| *v)
                .collect()
        }
    }

    #[inline]
    pub fn sample_count(&self, now_ms: u64) -> usize {
        self.values_for_stats(now_ms).len()
    }

    /// Достаточно сэмплов для применения Z-score (иначе только абсолютный `vpin_enter`).
    #[inline]
    pub fn has_enough_zscore_samples(&self, now_ms: u64, min_samples: u32) -> bool {
        let need = (min_samples.max(2)) as usize;
        self.sample_count(now_ms) >= need
    }

    /// (zscore, mean, std); `zscore = (current - mean) / std`.
    pub fn zscore_stats(&self, now_ms: u64, current_vpin: f64) -> Option<(f64, f64, f64)> {
        let values = self.values_for_stats(now_ms);
        if values.len() < 2 {
            return None;
        }
        let mean = values.iter().sum::<f64>() / values.len() as f64;
        let variance = values.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / values.len() as f64;
        let std = variance.sqrt().max(1e-12);
        let z = (current_vpin - mean) / std;
        Some((z, mean, std))
    }

    /// Токсично по Z-score: `zscore > z_sigma` (эквивалентно `current > mean + z_sigma * std`).
    pub fn is_toxic_zscore(&self, now_ms: u64, current_vpin: f64, z_sigma: f64) -> bool {
        self.zscore_stats(now_ms, current_vpin)
            .map(|(z, _, _)| z > z_sigma)
            .unwrap_or(false)
    }

    /// Добавить наблюдённый Z (после расчёта порога токсичности на этом тике).
    pub fn push_z_observation(&mut self, z: f64) {
        if self.z_ring_cap == 0 || !z.is_finite() {
            return;
        }
        self.z_ring.push_back(z);
        while self.z_ring.len() > self.z_ring_cap {
            self.z_ring.pop_front();
        }
    }

    /// Std последних Z в кольце; нужно минимум `min_len` точек.
    pub fn z_ring_std(&self, min_len: usize) -> Option<f64> {
        let need = min_len.max(2);
        if self.z_ring.len() < need {
            return None;
        }
        let v: Vec<f64> = self.z_ring.iter().copied().collect();
        let n = v.len() as f64;
        let mean = v.iter().sum::<f64>() / n;
        let var = v.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / n;
        Some(var.sqrt())
    }

    /// Z-of-Z: σ_eff = σ + mult×std(Z), затем cap. Пока мало точек в кольце — базовый σ.
    pub fn effective_toxic_sigma(
        &self,
        base_sigma: f64,
        enabled: bool,
        mult: f64,
        min_samples: u32,
        cap: f64,
    ) -> f64 {
        if !enabled || mult <= 0.0 || self.z_ring_cap == 0 {
            return base_sigma;
        }
        let need = min_samples.max(2) as usize;
        let Some(std_z) = self.z_ring_std(need) else {
            return base_sigma;
        };
        let eff = base_sigma + mult * std_z;
        if cap > 0.0 && cap.is_finite() {
            eff.min(cap)
        } else {
            eff
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vpin_empty_is_zero() {
        let d = VpinDetector::new(100);
        assert_eq!(d.vpin(), 0.0);
        assert!(!d.is_toxic(0.7));
    }

    #[test]
    fn vpin_all_buy_imbalance_one() {
        let mut d = VpinDetector::new(100);
        for i in 0..50 {
            d.push_trade(100.0 + i as f64 * 0.01, 1.0, true, 1000 + i as u64);
        }
        assert!((d.vpin() - 1.0).abs() < 1e-9);
    }

    #[test]
    fn toxic_buy_volume_price_falls() {
        let mut d = VpinDetector::new(100);
        for i in 0..90 {
            d.push_trade(100.0 - i as f64 * 0.1, 1.0, true, 1000 + i as u64);
        }
        for i in 0..10 {
            d.push_trade(91.0 - i as f64 * 0.05, 1.0, false, 1090 + i as u64);
        }
        assert!(d.vpin() > 0.7, "VPIN={} > 0.7", d.vpin());
        assert!(d.is_toxic(0.7));
    }

    #[test]
    fn not_toxic_when_price_follows_imbalance() {
        let mut d = VpinDetector::new(100);
        for i in 0..90 {
            d.push_trade(100.0 + i as f64 * 0.1, 1.0, true, 1000 + i as u64);
        }
        for i in 0..10 {
            d.push_trade(109.0 + i as f64 * 0.05, 1.0, false, 1090 + i as u64);
        }
        assert!(d.vpin() > 0.7, "VPIN={} > 0.7", d.vpin());
        assert!(!d.is_toxic(0.7));
    }

    #[test]
    fn vpin_volume_buckets() {
        let mut d = VpinDetector::new_with_volume_buckets(10.0, 50);
        for _ in 0..20 {
            d.push_trade(100.0, 1.0, true, 1000);
        }
        for _ in 0..10 {
            d.push_trade(100.0, 1.0, false, 1001);
        }
        let v = d.vpin();
        assert!(v >= 0.0 && v <= 1.0, "VPIN={}", v);
        assert!(d.is_toxic(0.2));
    }

    #[test]
    fn vpin_warmup_buckets_blocks_toxic_until_filled() {
        let mut d = VpinDetector::new_with_volume_buckets(10.0, 50);
        d.set_warmup_thresholds(0, 5);
        for _ in 0..20 {
            d.push_trade(100.0, 1.0, true, 1000);
        }
        assert!(d.vpin() > 0.9);
        assert!(
            !d.is_toxic(0.2),
            "до 5 закрытых бакетов toxic не должен включаться"
        );
        d.set_warmup_thresholds(0, 0);
        assert!(d.is_toxic(0.2));
    }

    #[test]
    fn vpin_zscore_sample_window_high_spike() {
        let mut t = VpinZScoreTracker::new(0, 20, 0);
        for _ in 0..20 {
            t.push(1000, 0.45);
        }
        t.push(1020, 0.95);
        let (z, mean, _) = t.zscore_stats(1020, 0.95).expect("stats");
        assert!(mean < 0.55, "mean={}", mean);
        assert!(z > 2.0, "z={}", z);
        assert!(t.has_enough_zscore_samples(1020, 10));
        assert!(t.is_toxic_zscore(1020, 0.95, 2.0));
    }

    #[test]
    fn vpin_z_of_z_effective_sigma_above_base_when_ring_volatile() {
        let mut t = VpinZScoreTracker::new(0, 0, 20);
        for z in [0.1_f64, -0.1, 2.5, -2.0, 1.8] {
            t.push_z_observation(z);
        }
        let eff = t.effective_toxic_sigma(2.0, true, 1.0, 5, 10.0);
        assert!(eff > 2.0, "Z-of-Z should raise σ above base, got {}", eff);
    }
}
