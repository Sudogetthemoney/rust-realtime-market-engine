//! Хелперы для live-тестов. Компилируется только с feature live_test.

/// Лимит размера ордера в USDT для live-тестов (защита от больших сумм).
pub const MAX_ORDER_SIZE_USD: f64 = 10.0;

/// Требует переменную окружения; при отсутствии — panic (test FAIL).
#[inline]
pub fn require_env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("Missing required env variable {}", name))
}

/// Проверка доступа к API. При ошибке (в т.ч. 401) — panic с подсказкой: демо-ключи → BYBIT_DEMO=true, testnet → BYBIT_TESTNET=true.
pub async fn require_api_ok(client: &dyn crate::exchange::ExchangeClient) {
    if let Err(e) = client.get_balance().await {
        panic!(
            "REST API error: {}. Демо-ключи (bybit.com) → BYBIT_DEMO=true; testnet-ключи → BYBIT_TESTNET=true. Проверьте .env и ключи.",
            e
        );
    }
}

/// Размер ордера, ограниченный max_order_size_usd (notional = size * price).
#[inline]
pub fn cap_size_by_usd(size: f64, price: f64, max_usd: f64) -> f64 {
    if price <= 0.0 {
        return size;
    }
    let notional = size * price;
    if notional <= max_usd {
        size
    } else {
        (max_usd / price).max(0.0)
    }
}
