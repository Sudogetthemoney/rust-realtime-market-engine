//! Кэш баланса и 24h volume для Strategy (без .await в горячем пути). Обновляется воркером.

use std::collections::HashMap;
use std::sync::RwLock;

use crate::config::Config;
use crate::exchange::ExchangeClient;

/// Кэш: баланс USDT и объём 24h по символу (для фильтра ликвидности).
pub struct MarketContext {
    pub balance_usdt: f64,
    volume_24h: HashMap<String, f64>,
    leverage_configured: bool,
}

impl MarketContext {
    pub fn new() -> Self {
        Self {
            balance_usdt: 0.0,
            volume_24h: HashMap::new(),
            leverage_configured: false,
        }
    }

    pub fn balance(&self) -> f64 {
        self.balance_usdt
    }

    pub fn volume_24h(&self, symbol: &str) -> Option<f64> {
        self.volume_24h.get(symbol).copied()
    }

    pub fn set_volume_24h(&mut self, symbol: String, vol: f64) {
        self.volume_24h.insert(symbol, vol);
    }

    pub fn leverage_configured(&self) -> bool {
        self.leverage_configured
    }

    pub fn set_leverage_configured(&mut self, value: bool) {
        self.leverage_configured = value;
    }
}

impl Default for MarketContext {
    fn default() -> Self {
        Self::new()
    }
}

/// Воркер: раз в 15 с обновляет balance и 24h volume по символам.
pub async fn run_market_context_worker(
    client: std::sync::Arc<dyn ExchangeClient + Send + Sync>,
    symbols: Vec<String>,
    cache: std::sync::Arc<RwLock<MarketContext>>,
    _config: std::sync::Arc<Config>,
) {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(15));
    loop {
        interval.tick().await;
        if let Ok((_, _, equity, _)) = client.get_balance().await {
            if let Ok(mut guard) = cache.write() {
                guard.balance_usdt = equity;
            }
        }
        for symbol in &symbols {
            if let Ok(vol) = client.fetch_ticker_turnover_24h(symbol).await {
                if let Ok(mut guard) = cache.write() {
                    guard.set_volume_24h(symbol.clone(), vol);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn market_context_new_balance_zero() {
        let mc = MarketContext::new();
        assert_eq!(mc.balance(), 0.0);
        assert!(!mc.leverage_configured());
    }

    #[test]
    fn market_context_volume_24h() {
        let mut mc = MarketContext::new();
        assert!(mc.volume_24h("BTC/USDT:USDT").is_none());
        mc.set_volume_24h("BTC/USDT:USDT".into(), 1_000_000.0);
        assert_eq!(mc.volume_24h("BTC/USDT:USDT"), Some(1_000_000.0));
    }

    #[test]
    fn market_context_leverage_configured() {
        let mut mc = MarketContext::new();
        mc.set_leverage_configured(true);
        assert!(mc.leverage_configured());
    }
}
