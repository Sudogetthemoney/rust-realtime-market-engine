//! SQS V7.2 — сумма 4 компонентов с весами 30/30/20/20 → 0-100.

const W_STRUCTURAL: f64 = 0.30;
const W_ORDER_FLOW: f64 = 0.30;
const W_VOLATILITY: f64 = 0.20;
const W_LIQUIDITY: f64 = 0.20;

/// Компоненты в [0, 1]. Итог в [0, 100].
#[inline]
pub fn compute_sqs_raw(structural: f64, order_flow: f64, volatility: f64, liquidity: f64) -> u8 {
    let raw = W_STRUCTURAL * structural.clamp(0., 1.)
        + W_ORDER_FLOW * order_flow.clamp(0., 1.)
        + W_VOLATILITY * volatility.clamp(0., 1.)
        + W_LIQUIDITY * liquidity.clamp(0., 1.);
    (raw * 100.0).round().clamp(0., 100.) as u8
}

/// Structural: breakout/rebound — упрощённо по положению цены в диапазоне.
pub fn structural_score(
    prices: &[f64],
    highs: &[f64],
    lows: &[f64],
    lookback: usize,
) -> (f64, &'static str) {
    if prices.len() < lookback {
        return (0.5, "NEUTRAL");
    }
    let start = prices.len() - lookback;
    let high_max = highs[start..].iter().cloned().fold(0.0_f64, f64::max);
    let low_min = lows[start..].iter().cloned().fold(f64::INFINITY, f64::min);
    let mid = (high_max + low_min) / 2.0;
    let current = prices[prices.len() - 1];
    let range = high_max - low_min;
    if range <= 0.0 {
        return (0.5, "NEUTRAL");
    }
    if current > mid + range * 0.25 {
        let s = 0.5 + (current - mid) / range * 0.5;
        return (s.min(1.0), "BULLISH");
    }
    if current < mid - range * 0.25 {
        let s = 0.5 + (mid - current) / range * 0.5;
        return (s.min(1.0), "BEARISH");
    }
    (0.5, "NEUTRAL")
}

/// Order flow: доля buy volume в окне.
pub fn order_flow_score(prices: &[f64], volumes: &[f64], lookback: usize) -> (f64, &'static str) {
    if prices.len() < 2 || volumes.len() < lookback {
        return (0.5, "NEUTRAL");
    }
    let n = (lookback + 1).min(prices.len());
    let mut buy_vol = 0.0_f64;
    let mut total = 0.0_f64;
    for i in (prices.len() - n + 1)..prices.len() {
        if i == 0 {
            continue;
        }
        total += volumes[i];
        if prices[i] > prices[i - 1] {
            buy_vol += volumes[i];
        }
    }
    if total <= 0.0 {
        return (0.5, "NEUTRAL");
    }
    let score = buy_vol / total;
    let dir = if score > 0.5 {
        "BULLISH"
    } else if score < 0.5 {
        "BEARISH"
    } else {
        "NEUTRAL"
    };
    (score, dir)
}

/// Volatility: z-score последнего return vs окно (упрощённо).
pub fn volatility_score(prices: &[f64], period: usize) -> f64 {
    if prices.len() < period + 1 {
        return 0.5;
    }
    let mut returns = Vec::with_capacity(period);
    for i in (prices.len() - period)..prices.len() {
        if i == 0 {
            continue;
        }
        if prices[i - 1] > 0.0 {
            returns.push((prices[i] - prices[i - 1]) / prices[i - 1]);
        }
    }
    if returns.is_empty() {
        return 0.5;
    }
    let mean = returns.iter().sum::<f64>() / returns.len() as f64;
    let var = returns.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / returns.len() as f64;
    let std = var.sqrt().max(1e-12);
    let z = (returns[returns.len() - 1] - mean) / std;
    (0.5 + z * 0.2).clamp(0.0, 1.0)
}

/// Liquidity: объём в 0.5% band, нормализованный (ref=100).
pub fn liquidity_score_from_depth(vol_05: f64, ref_vol: f64) -> f64 {
    (vol_05 / ref_vol).min(1.0).max(0.0)
}
