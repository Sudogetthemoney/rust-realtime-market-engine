//! Sentinel 3.0: Correlation Filter — блокировка входа при высокой корреляции с уже открытой позицией.

use std::collections::{HashMap, HashSet, VecDeque};

pub struct CorrelationFilter {
    /// symbol → последние WINDOW_LEN цен (returns или цены для returns).
    price_history: HashMap<String, VecDeque<f64>>,
    window: usize,
}

impl CorrelationFilter {
    pub fn new(window: usize) -> Self {
        Self {
            price_history: HashMap::new(),
            window,
        }
    }
}

impl Default for CorrelationFilter {
    fn default() -> Self {
        Self::new(60)
    }
}

impl CorrelationFilter {
    pub fn update(&mut self, symbol: &str, price: f64) {
        let buf = self.price_history.entry(symbol.to_string()).or_default();
        buf.push_back(price);
        while buf.len() > self.window {
            buf.pop_front();
        }
    }

    fn returns(buf: &VecDeque<f64>) -> Vec<f64> {
        let v: Vec<f64> = buf.iter().copied().collect();
        if v.len() < 2 {
            return vec![];
        }
        v.windows(2)
            .map(|w| (w[1] - w[0]) / w[0].max(1e-12))
            .collect()
    }

    /// Pearson correlation между двумя рядами returns.
    pub fn correlation(&self, sym_a: &str, sym_b: &str) -> Option<f64> {
        let a = self.price_history.get(sym_a)?;
        let b = self.price_history.get(sym_b)?;
        let ra = Self::returns(a);
        let rb = Self::returns(b);
        let n = ra.len().min(rb.len());
        if n < 2 {
            return None;
        }
        let ra = &ra[..n];
        let rb = &rb[..n];
        let mean_a: f64 = ra.iter().sum::<f64>() / n as f64;
        let mean_b: f64 = rb.iter().sum::<f64>() / n as f64;
        let mut cov = 0.0_f64;
        let mut var_a = 0.0_f64;
        let mut var_b = 0.0_f64;
        for i in 0..n {
            let da = ra[i] - mean_a;
            let db = rb[i] - mean_b;
            cov += da * db;
            var_a += da * da;
            var_b += db * db;
        }
        let den = (var_a * var_b).sqrt();
        if den < 1e-15 {
            return None;
        }
        Some(cov / den)
    }

    /// Есть ли уже позиция в символе с корреляцией > threshold к symbol?
    pub fn is_blocked(
        &self,
        symbol: &str,
        symbols_with_positions: &HashSet<String>,
        threshold: f64,
    ) -> bool {
        for other in symbols_with_positions {
            if other == symbol {
                continue;
            }
            if let Some(r) = self.correlation(symbol, other) {
                if r >= threshold {
                    return true;
                }
            }
        }
        false
    }
}
