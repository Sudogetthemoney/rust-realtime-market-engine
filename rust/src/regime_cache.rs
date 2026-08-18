//! Кэш режима BTC по свечам 5m: обновляется из ATR worker, не по тикам.
//! GET /v5/market/kline?symbol=BTCUSDT&interval=5&limit=60
//! Этап 7: Efficiency Ratio (Kaufman) для классификатора режима — тренд vs флэт (пила).

use std::collections::VecDeque;
use std::sync::RwLock;
use std::time::Instant;

/// Этап 7: режим по ER (Kaufman). ER > 0.6 — тренд (Momentum), ER < 0.3 — флэт/пила (Mean Reversion или выкл).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TrendRegime {
    /// ER < 0.3: флэт, пила — отключаем Momentum или включаем только Mean Reversion.
    Flat,
    /// 0.3 <= ER <= 0.6: нейтрал.
    Neutral,
    /// ER > 0.6: трендовый режим — включаем Momentum.
    Trend,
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

/// Режим по BTC 5m: до 60 closes, ema_short, ema_long, fast_drop_pct (изменение за 2 свечи).
pub struct RegimeCache {
    inner: RwLock<RegimeCacheInner>,
}

/// C4: режим спреда для адаптивного спреда (C2).
#[derive(Clone, Copy, PartialEq)]
pub enum SpreadRegime {
    Quiet, // боковик
    Normal,
    Trending, // активный тренд
}

struct RegimeCacheInner {
    btc_closes_5m: VecDeque<f64>,
    ema_short: f64,
    ema_long: f64,
    fast_drop_pct: f64,
    last_candle_ts: u64,
    last_update: Instant,
    /// C4: BTC ATR в % от цены (для high volatility regime). Обновляется ATR worker.
    btc_atr_pct: Option<f64>,
    /// P6-5: медленное EMA от BTC ATR% (прокси «средней» волатильности для динамических порогов).
    avg_btc_atr_pct_ema: f64,
}

impl RegimeCache {
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(RegimeCacheInner {
                btc_closes_5m: VecDeque::new(),
                ema_short: 0.0,
                ema_long: 0.0,
                fast_drop_pct: 0.0,
                last_candle_ts: 0,
                last_update: Instant::now(),
                btc_atr_pct: None,
                avg_btc_atr_pct_ema: 0.0,
            }),
        }
    }

    /// Обновить из закрытий свечей 5m. Периоды EMA из конфига (ema_short, ema_long).
    pub fn update_from_closes(
        &self,
        closes: &[f64],
        ema_short_period: usize,
        ema_long_period: usize,
    ) {
        if closes.is_empty() {
            return;
        }
        let mut inner = match self.inner.write() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        inner.btc_closes_5m.clear();
        for &c in closes.iter().take(60) {
            if c > 0.0 {
                inner.btc_closes_5m.push_back(c);
            }
        }
        while inner.btc_closes_5m.len() > 60 {
            inner.btc_closes_5m.pop_front();
        }
        let n = inner.btc_closes_5m.len();
        let slice: Vec<f64> = inner.btc_closes_5m.iter().copied().collect();
        if n >= ema_short_period {
            inner.ema_short = calc_ema(&slice, ema_short_period);
        }
        if n >= ema_long_period {
            inner.ema_long = calc_ema(&slice, ema_long_period);
        }
        inner.fast_drop_pct = if n >= 2 {
            match (
                inner.btc_closes_5m.back().copied(),
                inner.btc_closes_5m.get(n.saturating_sub(2)).copied(),
            ) {
                (Some(last), Some(prev)) if prev > 0.0 => (last - prev) / prev * 100.0,
                (Some(_), Some(_)) => 0.0,
                _ => {
                    tracing::warn!(
                        target: "regime",
                        "[REGIME_INVARIANT_BROKEN] component=cache action=return_default function=update_from_closes reason=deque_bounds_fast_drop"
                    );
                    0.0
                }
            }
        } else {
            0.0
        };
        inner.last_candle_ts = chrono::Utc::now().timestamp_millis().max(0) as u64;
        inner.last_update = Instant::now();
    }

    pub fn ema20(&self) -> f64 {
        self.ema_short()
    }

    pub fn ema50(&self) -> f64 {
        self.ema_long()
    }

    pub fn ema_short(&self) -> f64 {
        let inner = match self.inner.read() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        inner.ema_short
    }

    pub fn ema_long(&self) -> f64 {
        let inner = match self.inner.read() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        inner.ema_long
    }

    pub fn fast_drop_pct(&self) -> f64 {
        let inner = match self.inner.read() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        inner.fast_drop_pct
    }

    pub fn last_candle_ts(&self) -> u64 {
        let inner = match self.inner.read() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        inner.last_candle_ts
    }

    pub fn last_update(&self) -> Instant {
        let inner = match self.inner.read() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        inner.last_update
    }

    /// Блокировать LONG: даунтренд (ema_short < ema_long) или быстрое падение (fast_drop_pct < -threshold).
    pub fn block_long(&self, enabled: bool, fast_drop_pct_threshold: f64) -> bool {
        if !enabled {
            return false;
        }
        let inner = match self.inner.read() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        let downtrend =
            inner.ema_short > 0.0 && inner.ema_long > 0.0 && inner.ema_short < inner.ema_long;
        let fast_drop = inner.fast_drop_pct < -fast_drop_pct_threshold;
        downtrend || fast_drop
    }

    /// Блокировать SHORT: сильный аптренд (ema_short > ema_long * 1.002).
    pub fn block_short(&self, enabled: bool) -> bool {
        if !enabled {
            return false;
        }
        let inner = match self.inner.read() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        inner.ema_short > 0.0 && inner.ema_long > 0.0 && inner.ema_short > inner.ema_long * 1.002
    }

    /// C4: обновить BTC ATR в % (вызывается из ATR worker). atr_pct = atr / price * 100.
    pub fn set_btc_atr_pct(&self, atr_pct: f64) {
        if let Ok(mut inner) = self.inner.write() {
            let p = atr_pct.max(0.0);
            inner.btc_atr_pct = Some(p);
            if inner.avg_btc_atr_pct_ema <= 0.0 {
                inner.avg_btc_atr_pct_ema = p;
            } else {
                inner.avg_btc_atr_pct_ema = 0.995 * inner.avg_btc_atr_pct_ema + 0.005 * p;
            }
        }
    }

    /// C4: высокая волатильность (BTC ATR% >= threshold). Порог из конфига, напр. regime_trending_atr_threshold.
    pub fn is_high_volatility(&self, threshold_pct: f64) -> bool {
        let inner = match self.inner.read() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        inner
            .btc_atr_pct
            .map(|p| p >= threshold_pct)
            .unwrap_or(false)
    }

    /// C4 / P5: BTC ATR в % от цены (0.0 если ещё не задан ATR worker’ом).
    pub fn btc_atr_pct(&self) -> f64 {
        let inner = match self.inner.read() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        inner.btc_atr_pct.unwrap_or(0.0)
    }

    /// P6-5: сглаженное среднее BTC ATR% (для dynamic thresholds).
    pub fn avg_btc_atr_pct_24h(&self) -> f64 {
        let inner = match self.inner.read() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        if inner.avg_btc_atr_pct_ema > 0.0 {
            inner.avg_btc_atr_pct_ema
        } else {
            inner.btc_atr_pct.unwrap_or(0.0)
        }
    }

    /// C2: режим для адаптивного спреда — Quiet (боковик), Normal, Trending.
    pub fn spread_regime(&self) -> SpreadRegime {
        let inner = match self.inner.read() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        if inner.ema_short <= 0.0 || inner.ema_long <= 0.0 {
            return SpreadRegime::Normal;
        }
        let ratio = inner.ema_short / inner.ema_long;
        if (ratio - 1.0).abs() < 0.002 {
            SpreadRegime::Quiet
        } else if inner.ema_short > inner.ema_long * 1.002 {
            SpreadRegime::Trending
        } else {
            SpreadRegime::Normal
        }
    }

    /// Этап 7: Efficiency Ratio (Kaufman) по последним `period+1` закрытиям 5m.
    /// ER = |P_current - P_n_ago| / sum(|P_i - P_{i-1}|). 1.0 = чистый тренд, 0.0 = пила/флэт.
    pub fn efficiency_ratio(&self, period: usize) -> Option<f64> {
        let inner = match self.inner.read() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        let n = inner.btc_closes_5m.len();
        if n <= period {
            return None;
        }
        let slice: Vec<f64> = inner.btc_closes_5m.iter().copied().collect();
        let p_current = match slice.last().copied() {
            Some(p) => p,
            None => {
                tracing::warn!(
                    target: "regime",
                    "[REGIME_INVARIANT_BROKEN] component=cache action=return_none function=efficiency_ratio reason=empty_closes_slice"
                );
                return None;
            }
        };
        let idx_n_ago = n - 1 - period;
        let p_n_ago = match slice.get(idx_n_ago).copied() {
            Some(p) => p,
            None => {
                tracing::warn!(
                    target: "regime",
                    "[REGIME_INVARIANT_BROKEN] component=cache action=return_none function=efficiency_ratio reason=closes_index_oob"
                );
                return None;
            }
        };
        let net = (p_current - p_n_ago).abs();
        let mut sum_abs = 0.0;
        for i in (n - period)..n {
            if i > 0 {
                sum_abs += (slice[i] - slice[i - 1]).abs();
            }
        }
        if sum_abs < 1e-15 {
            return Some(0.0);
        }
        Some((net / sum_abs).min(1.0))
    }

    /// Этап 7: классификатор по ER. ER > trend_threshold → Trend, ER < flat_threshold → Flat, иначе Neutral.
    pub fn trend_regime_er(
        &self,
        period: usize,
        trend_threshold: f64,
        flat_threshold: f64,
    ) -> Option<TrendRegime> {
        let er = self.efficiency_ratio(period)?;
        Some(if er > trend_threshold {
            TrendRegime::Trend
        } else if er < flat_threshold {
            TrendRegime::Flat
        } else {
            TrendRegime::Neutral
        })
    }

    /// Этап 7: true если ER >= high_vol_threshold (для Dynamic Maker Offset).
    pub fn is_er_high_volatility(&self, period: usize, high_vol_threshold: f64) -> bool {
        self.efficiency_ratio(period)
            .map(|er| er >= high_vol_threshold)
            .unwrap_or(false)
    }
}

impl Default for RegimeCache {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn efficiency_ratio_trend() {
        let rc = RegimeCache::new();
        // Линейный рост: 100, 101, 102, ... 120 → net=20, sum_abs=20, ER=1.0
        let closes: Vec<f64> = (0..=20).map(|i| 100.0 + i as f64).collect();
        rc.update_from_closes(&closes, 5, 10);
        let er = rc.efficiency_ratio(20).unwrap();
        assert!(er > 0.99, "linear trend ER should be ~1.0, got {}", er);
        assert_eq!(rc.trend_regime_er(20, 0.6, 0.3), Some(TrendRegime::Trend));
    }

    #[test]
    fn efficiency_ratio_flat() {
        let rc = RegimeCache::new();
        // Пила: 100, 101, 100, 101, ... — малый net, большой sum_abs → ER ~ 0
        let closes: Vec<f64> = vec![
            100.0, 101.0, 100.0, 101.0, 100.0, 101.0, 100.0, 101.0, 100.0, 101.0, 100.0, 101.0,
            100.0, 101.0, 100.0, 101.0, 100.0, 101.0, 100.0, 101.0, 100.0,
        ];
        rc.update_from_closes(&closes, 5, 10);
        let er = rc.efficiency_ratio(20).unwrap();
        assert!(er < 0.3, "choppy ER should be low, got {}", er);
        assert_eq!(rc.trend_regime_er(20, 0.6, 0.3), Some(TrendRegime::Flat));
    }
}
