//! Живые метрики для health endpoint: OHLCV age, WebSocket, last error.

use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(Clone)]
pub struct LiveMetrics {
    /// Timestamp (ms) последней успешно полученной свечи OHLCV (любой символ).
    pub last_ohlcv_timestamp: Arc<RwLock<Option<i64>>>,
    /// WebSocket тикеров подключён и получает данные.
    pub websocket_connected: Arc<RwLock<bool>>,
    /// Последняя ошибка (OHLCV, WS, и т.д.) для диагностики.
    pub last_error: Arc<RwLock<Option<String>>>,
}

impl LiveMetrics {
    pub fn new() -> Self {
        Self {
            last_ohlcv_timestamp: Arc::new(RwLock::new(None)),
            websocket_connected: Arc::new(RwLock::new(false)),
            last_error: Arc::new(RwLock::new(None)),
        }
    }
}
