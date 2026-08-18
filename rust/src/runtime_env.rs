//! Runtime env для live/demo: API keys, testnet, market_live. Загрузка из .env.

use std::env;

/// Режим источника рыночных данных: live (mainnet WS) или replay/testnet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MarketDataSource {
    /// wss://stream.bybit.com — реальный стакан с mainnet.
    Live,
    /// wss://stream-testnet.bybit.com или replay из файла.
    Replay,
}

impl MarketDataSource {
    pub fn from_env() -> Self {
        let v = env::var("BYBIT_MARKET_LIVE").unwrap_or_else(|_| "false".to_string());
        if v == "true" || v == "1" || v.eq_ignore_ascii_case("true") {
            MarketDataSource::Live
        } else {
            MarketDataSource::Replay
        }
    }
}

/// Минимальный runtime env для live/demo тестов и mixed mode (market live + trading testnet).
#[derive(Clone, Debug)]
pub struct RuntimeEnv {
    pub api_key: String,
    pub api_secret: String,
    pub testnet: bool,
    pub market_live: bool,
    pub symbol: String,
}

impl RuntimeEnv {
    /// Загрузить из переменных окружения. BYBIT_API_SECRET или BYBIT_SECRET_KEY.
    pub fn from_env() -> Result<Self, String> {
        let api_key = env::var("BYBIT_API_KEY").map_err(|_| "BYBIT_API_KEY not set")?;
        let api_secret = env::var("BYBIT_API_SECRET")
            .or_else(|_| env::var("BYBIT_SECRET_KEY"))
            .map_err(|_| "BYBIT_API_SECRET or BYBIT_SECRET_KEY not set")?;
        let testnet = env::var("BYBIT_TESTNET")
            .map(|v| v == "true" || v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(true);
        let market_live = env::var("BYBIT_MARKET_LIVE")
            .map(|v| v == "true" || v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);
        let symbol = env::var("SYMBOL").unwrap_or_else(|_| "BTCUSDT".to_string());
        Ok(Self {
            api_key: api_key.trim().to_string(),
            api_secret: api_secret.trim().to_string(),
            testnet,
            market_live,
            symbol,
        })
    }

    /// Символ в формате CCXT для клиента: BTC/USDT:USDT.
    pub fn symbol_ccxt(&self) -> String {
        let base = self
            .symbol
            .strip_suffix("USDT")
            .unwrap_or(self.symbol.as_str());
        format!("{}/USDT:USDT", base)
    }
}
