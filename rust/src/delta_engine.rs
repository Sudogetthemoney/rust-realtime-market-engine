//! Order Flow Hunter V3.2: скользящее окно 45с, линейная регрессия (Slope), ускорение дельты, POC.
//! Источники: aggTrade (сделки) → CVD; расчёт S_p (price slope), S_d (CVD slope), Acc_d.
//! POC — скользящее окно (те же 45с), а не календарная минута (конфликт с циклом Hunter).
//!
//! FIX V3.3: check_order_flow теперь принимает intended_long (направление сделки из engine.rs).
//! all_six = false если direction_long (OF) != intended_long — вход против потока заблокирован.
//!
//! ## Единицы и пороги
//! - **Price slope** \(S_p\): МНК по `price` (абсолютная котировка, USDT) и времени в **секундах** внутри окна → размерность **USDT/s** (для ETH ~3500 это обычно `1e-3…1`, не 1e-4).
//! - **CVD slope** \(S_d\): то же по накопленной дельте контрактов → **контракты/s** (масштаб зависит от ликвидности).
//! - `slope_min_threshold` в [`crate::config::OrderFlowConfig`]: мёртвая зона по **|EMA(slope)|** после сглаживания; при `0` фильтр по минимуму выключен. Подбирать по логам `target=delta_engine` (поля `raw_*`, `smoothed_*`, `pass_min`).
//! - Динамический порог от ATR (масштабировать порог с волатильностью) — возможное расширение; пока порог статичен из конфига.

use std::collections::{BTreeMap, VecDeque};

/// Один тик из потока сделок: время, цена, дельта (положительная = buy, отрицательная = sell).
#[derive(Clone, Copy)]
pub struct TradeTick {
    pub ts_ms: i64,
    pub price: f64,
    /// +size = market buy, -size = market sell (taker side).
    pub delta: f64,
}

/// Линейная регрессия МНК: slope по оси времени (x = индекс или нормализованное время).
/// Возвращает (slope, intercept). slope = угловой коэффициент.
fn linear_regression_slope(ys: &[f64], ts_ms: &[i64]) -> Option<f64> {
    let n = ys.len().min(ts_ms.len());
    if n < 2 {
        return None;
    }
    let start = ys.len().saturating_sub(n);
    let ys = &ys[start..];
    let ts = &ts_ms[ts_ms.len().saturating_sub(n)..];
    let t0 = ts[0];
    let mut sum_x = 0.0_f64;
    let mut sum_y = 0.0_f64;
    let mut sum_xx = 0.0_f64;
    let mut sum_xy = 0.0_f64;
    for (i, &y) in ys.iter().enumerate() {
        let x = (ts.get(i).copied().unwrap_or(t0) - t0) as f64 / 1000.0; // секунды от начала окна
        sum_x += x;
        sum_y += y;
        sum_xx += x * x;
        sum_xy += x * y;
    }
    let nf = n as f64;
    let denom = nf * sum_xx - sum_x * sum_x;
    if denom.abs() < 1e-20 {
        return None;
    }
    let slope = (nf * sum_xy - sum_x * sum_y) / denom;
    Some(slope)
}

#[inline]
fn ema_slope_output(
    raw: f64,
    prev_smoothed: Option<f64>,
    ema_alpha: f64,
    slope_min_threshold: f64,
) -> (f64, f64, bool) {
    let prev = prev_smoothed.unwrap_or(raw);
    let smoothed = ema_alpha * raw + (1.0 - ema_alpha) * prev;
    let pass = smoothed.abs() >= slope_min_threshold;
    let out = if pass { smoothed } else { 0.0 };
    (smoothed, out, pass)
}

/// Окно 45 секунд: храним тики (ts_ms, price, cvd_cumulative, delta_abs).
/// CVD накапливаем из delta; для регрессии нужны ряды: time, price, cvd.
/// POC — rolling 45s, синхрон с окном Slope/Acc.
#[derive(Clone)]
pub struct DeltaEngine {
    /// Длина окна в миллисекундах (45000).
    window_ms: i64,
    /// Буфер тиков в окне: (ts_ms, price, cvd, delta_abs) — delta_abs для вычитания при trim.
    buffer: VecDeque<(i64, f64, f64, f64)>,
    /// Предыдущий slope CVD для расчёта ускорения (обновляется с шагом slope_update_ms).
    prev_slope_d: f64,
    /// История последних N значений slope_d для определения ускорения CVD (кольцевой буфер, макс. 5).
    slope_d_history: VecDeque<f64>,
    /// Время последнего обновления slope (для фиксированного шага 500–1000 мс).
    last_slope_update_ms: i64,
    /// Шаг обновления slope в мс (фильтрация тикового шума).
    slope_update_step_ms: i64,
    /// EMA-коэффициент сглаживания slope в диапазоне [0, 1].
    ema_alpha: f64,
    /// Минимальный |slope| для ненулевого сигнала после сглаживания.
    slope_min_threshold: f64,
    /// Последний сглаженный slope цены.
    smoothed_price_slope: Option<f64>,
    /// Последний сглаженный slope дельты.
    smoothed_delta_slope: Option<f64>,
    /// Объём по ценовым уровням в скользящем окне (45с). Ключ = round(price * 10000).
    volume_in_window: BTreeMap<i64, f64>,
    /// История CVD для Z-score (скользящее окно ~3 мин, до 180 значений).
    cvd_history: VecDeque<f64>,
}

impl DeltaEngine {
    pub fn new(
        window_sec: u32,
        slope_update_step_ms: u32,
        ema_alpha: f64,
        slope_min_threshold: f64,
    ) -> Self {
        let alpha = ema_alpha.clamp(0.0, 1.0);
        Self {
            window_ms: (window_sec as i64) * 1000,
            buffer: VecDeque::new(),
            prev_slope_d: 0.0,
            slope_d_history: VecDeque::with_capacity(5),
            last_slope_update_ms: 0,
            slope_update_step_ms: slope_update_step_ms as i64,
            ema_alpha: alpha,
            slope_min_threshold: slope_min_threshold.max(0.0),
            smoothed_price_slope: None,
            smoothed_delta_slope: None,
            volume_in_window: BTreeMap::new(),
            cvd_history: VecDeque::with_capacity(180),
        }
    }

    /// Число тиков в окне.
    pub fn tick_count(&self) -> usize {
        self.buffer.len()
    }

    /// Добавить тик (из REST recent-trades или WS aggTrade). delta: +qty buy, -qty sell.
    pub fn push_tick(&mut self, ts_ms: i64, price: f64, delta: f64) {
        let cvd = self.buffer.back().map(|(_, _, c, _)| *c).unwrap_or(0.0) + delta;
        let delta_abs = delta.abs();
        let price_key = (price * 10000.0).round() as i64;
        *self.volume_in_window.entry(price_key).or_insert(0.0) += delta_abs;
        self.buffer.push_back((ts_ms, price, cvd, delta_abs));

        // Обрезать старые тики за окном и вычесть их объём из volume_in_window
        let cutoff = ts_ms - self.window_ms;
        while self
            .buffer
            .front()
            .map(|(t, _, _, _)| *t < cutoff)
            .unwrap_or(false)
        {
            if let Some((_, px, _, da)) = self.buffer.pop_front() {
                let pk = (px * 10000.0).round() as i64;
                if let std::collections::btree_map::Entry::Occupied(mut e) =
                    self.volume_in_window.entry(pk)
                {
                    *e.get_mut() -= da;
                    if *e.get() <= 0.0 {
                        e.remove();
                    }
                }
            }
        }
        // Обновить cvd_history для Z-score
        let current_cvd = self.buffer.back().map(|(_, _, c, _)| *c).unwrap_or(0.0);
        self.cvd_history.push_back(current_cvd);
        if self.cvd_history.len() > 180 {
            self.cvd_history.pop_front();
        }
    }

    /// Пересчитать кумулятивную дельту в буфере (если добавляли тики по одному, CVD уже накоплен).
    fn ensure_cvd_in_buffer(&mut self) {
        // Уже накапливаем при push_tick — ничего делать не нужно.
    }

    /// Slope цены S_p и slope дельты S_d (по CVD) за окно. `log_ctx` — подпись в `debug!(target="delta_engine")` при шаге `slope_update_step_ms`.
    pub fn slopes(&mut self, now_ms: i64, log_ctx: Option<&str>) -> (Option<f64>, Option<f64>) {
        self.ensure_cvd_in_buffer();
        if self.buffer.len() < 3 {
            return (None, None);
        }
        let do_update = self.last_slope_update_ms == 0
            || (now_ms - self.last_slope_update_ms) >= self.slope_update_step_ms;
        if do_update {
            self.last_slope_update_ms = now_ms;
        }

        let ts: Vec<i64> = self.buffer.iter().map(|(t, _, _, _)| *t).collect();
        let prices: Vec<f64> = self.buffer.iter().map(|(_, p, _, _)| *p).collect();
        let cvd: Vec<f64> = self.buffer.iter().map(|(_, _, c, _)| *c).collect();

        let mut raw_p: Option<f64> = None;
        let mut raw_d: Option<f64> = None;
        let mut pass_p = false;
        let mut pass_d = false;

        let s_p = linear_regression_slope(&prices, &ts).map(|raw| {
            raw_p = Some(raw);
            let (smoothed, out, pass) = ema_slope_output(
                raw,
                self.smoothed_price_slope,
                self.ema_alpha,
                self.slope_min_threshold,
            );
            self.smoothed_price_slope = Some(smoothed);
            pass_p = pass;
            out
        });
        let s_d = linear_regression_slope(&cvd, &ts).map(|raw| {
            raw_d = Some(raw);
            let (smoothed, out, pass) = ema_slope_output(
                raw,
                self.smoothed_delta_slope,
                self.ema_alpha,
                self.slope_min_threshold,
            );
            self.smoothed_delta_slope = Some(smoothed);
            pass_d = pass;
            out
        });

        if do_update && tracing::enabled!(target: "delta_engine", tracing::Level::DEBUG) {
            tracing::debug!(
                target: "delta_engine",
                symbol = log_ctx.unwrap_or("-"),
                tick_count = self.buffer.len(),
                slope_update_step_ms = self.slope_update_step_ms,
                slope_min_threshold = self.slope_min_threshold,
                ema_alpha = self.ema_alpha,
                raw_price_slope = raw_p,
                smoothed_price_slope = self.smoothed_price_slope,
                price_pass_min_threshold = pass_p,
                out_price_slope = s_p,
                raw_cvd_slope = raw_d,
                smoothed_cvd_slope = self.smoothed_delta_slope,
                cvd_pass_min_threshold = pass_d,
                out_cvd_slope = s_d,
                "delta_engine slopes: regression + EMA + |s| >= slope_min_threshold"
            );
        }

        (s_p, s_d)
    }

    /// Ускорение дельты: Acc_d = (S_d_now - S_d_prev) / dt при каждом фиксированном обновлении slope.
    pub fn delta_acceleration(&mut self, now_ms: i64) -> Option<f64> {
        let old_last = self.last_slope_update_ms;
        let (_, s_d) = self.slopes(now_ms, None);
        let s_d = s_d?;
        if old_last == 0 {
            self.set_prev_slope_d(s_d);
            return None;
        }
        if self.last_slope_update_ms != now_ms {
            return None;
        }
        let dt_sec = (now_ms - old_last) as f64 / 1000.0;
        if dt_sec <= 0.0 {
            return None;
        }
        // ПРАВИЛЬНЫЙ порядок: читаем старое значение, считаем разницу, только потом записываем новое.
        let prev_s_d = self.prev_slope_d();
        let acc_d = s_d - prev_s_d;
        let acc = acc_d / dt_sec;
        self.set_prev_slope_d(s_d);
        Some(acc)
    }

    /// Время последнего обновления slope (мс). Нужно для расчёта ускорения между циклами.
    pub fn last_slope_update_ms(&self) -> i64 {
        self.last_slope_update_ms
    }

    /// Предыдущий slope дельты (для ускорения между циклами).
    pub fn prev_slope_d(&self) -> f64 {
        self.prev_slope_d
    }

    /// Обновить сохранённый slope дельты после расчёта ускорения.
    pub fn set_prev_slope_d(&mut self, s_d: f64) {
        self.prev_slope_d = s_d;
        self.slope_d_history.push_back(s_d);
        if self.slope_d_history.len() > 5 {
            self.slope_d_history.pop_front();
        }
    }

    /// CVD ускоряется: последние 3 значения slope_d монотонны (для long — рост, для short — падение).
    pub fn cvd_accelerating(&self, direction_long: bool) -> bool {
        if self.slope_d_history.len() < 3 {
            return false;
        }
        let values: Vec<f64> = self.slope_d_history.iter().copied().collect();
        let last = values.len();
        let v = &values[last - 3..];
        if direction_long {
            v[1] > v[0] && v[2] > v[1]
        } else {
            v[1] < v[0] && v[2] < v[1]
        }
    }

    /// Z-score текущего CVD относительно истории окна. None если история < 30.
    pub fn cvd_zscore(&self) -> Option<f64> {
        if self.cvd_history.len() < 30 {
            return None;
        }
        let values: Vec<f64> = self.cvd_history.iter().copied().collect();
        let n = values.len() as f64;
        let mean = values.iter().sum::<f64>() / n;
        let variance = values.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / n;
        let std_dev = variance.sqrt();
        if std_dev < 1e-10 {
            return None;
        }
        let current_cvd = self.buffer.back().map(|(_, _, c, _)| *c).unwrap_or(0.0);
        Some((current_cvd - mean) / std_dev)
    }

    /// Ускорение дельты по уже вычисленному slope (между циклами Hunter).
    /// Вызывать после [`Self::slopes`]: использует время предыдущего обновления и prev_slope_d.
    pub fn delta_acceleration_from_slope(&mut self, now_ms: i64, s_d: f64) -> f64 {
        let prev_ts = self.last_slope_update_ms;
        if prev_ts <= 0 {
            self.set_prev_slope_d(s_d);
            return 0.0;
        }
        let dt_sec = (now_ms - prev_ts) as f64 / 1000.0;
        if dt_sec <= 0.0 {
            return 0.0;
        }
        // ПРАВИЛЬНЫЙ порядок: читаем prev, считаем acc_d, только потом set.
        let prev_s_d = self.prev_slope_d();
        let acc_d = s_d - prev_s_d;
        let acc = acc_d / dt_sec;
        self.set_prev_slope_d(s_d);
        acc
    }

    /// POC в скользящем окне (45с), синхрон с Slope/Acc. Ранее — календарная минута (конфликт с циклом Hunter).
    pub fn poc_current_minute(&self) -> Option<f64> {
        if self.volume_in_window.is_empty() {
            return None;
        }
        let (px_key, _) = self
            .volume_in_window
            .iter()
            .max_by(|a, b| a.1.partial_cmp(b.1).unwrap_or(std::cmp::Ordering::Equal))?;
        Some(*px_key as f64 / 10000.0)
    }

    /// Дивергенция: sign(S_p) != sign(S_d). Short: цена растёт (S_p>0), дельта падает (S_d<0). Long: наоборот.
    pub fn divergence(&self, s_p: f64, s_d: f64) -> Option<bool> {
        let sign_p = s_p.signum();
        let sign_d = s_d.signum();
        if sign_p == 0.0 || sign_d == 0.0 {
            return None;
        }
        if sign_p != sign_d {
            // Short: S_p > 0, S_d < 0 → direction_long = false
            // Long: S_p < 0, S_d > 0 → direction_long = true
            Some(s_p < 0.0)
        } else {
            None
        }
    }

    /// Сила расхождения (разница углов наклона) для логов div_score.
    pub fn div_score(s_p: f64, s_d: f64) -> f64 {
        (s_p - s_d).abs()
    }

    /// Триггер exhaustion: резкое отрицательное ускорение дельты при растущей цене (Short).
    pub fn exhaustion_short(s_p: f64, acc_d: f64) -> bool {
        s_p > 0.0 && acc_d < 0.0
    }

    /// Триггер exhaustion для Long: цена падает, ускорение дельты положительное (поглощение продавцов).
    pub fn exhaustion_long(s_p: f64, acc_d: f64) -> bool {
        s_p < 0.0 && acc_d > 0.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn linear_regression_slope_up() {
        let ys = vec![1.0, 2.0, 3.0, 4.0, 5.0];
        let ts = vec![0, 1000, 2000, 3000, 4000];
        let slope = linear_regression_slope(&ys, &ts).unwrap();
        assert!(slope > 0.0);
    }

    #[test]
    fn ema_slope_output_high_threshold_zeros_output() {
        let (smoothed, out, pass) = ema_slope_output(0.5, None, 0.2, 10.0);
        assert!((smoothed - 0.5).abs() < 1e-9);
        assert!(!pass);
        assert_eq!(out, 0.0);
    }

    #[test]
    fn ema_slope_output_zero_threshold_passes() {
        let (smoothed, out, pass) = ema_slope_output(0.3, Some(0.1), 0.2, 0.0);
        assert!(smoothed > 0.0);
        assert!(pass);
        assert!((out - smoothed).abs() < 1e-9);
    }
}
