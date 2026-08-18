//! Индикаторы для детекции тренда (ТЗ v2.0). EMA быстрее реагирует на разворот, чем VWAP.

/// Exponential Moving Average. Реагирует на разворот быстрее, чем VWAP.
/// EMA[0] = prices[0], EMA[i] = alpha * prices[i] + (1 - alpha) * EMA[i-1], alpha = 2 / (period + 1).
pub fn ema(prices: &[f64], period: usize) -> Vec<f64> {
    if prices.is_empty() || period == 0 {
        return vec![];
    }
    let alpha = 2.0 / (period as f64 + 1.0);
    let mut out = Vec::with_capacity(prices.len());
    let mut prev = prices[0];
    out.push(prev);
    for &p in prices.iter().skip(1) {
        prev = alpha * p + (1.0 - alpha) * prev;
        out.push(prev);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ema_length() {
        let p = [1.0, 2.0, 3.0, 4.0, 5.0];
        let e = ema(&p, 3);
        assert_eq!(e.len(), 5);
    }

    #[test]
    fn ema_first_equals_first_price() {
        let p = [10.0, 11.0, 12.0];
        let e = ema(&p, 2);
        assert_eq!(e[0], 10.0);
    }
}
