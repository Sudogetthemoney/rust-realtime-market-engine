//! Live Bybit client для live_test: реальный REST/WS API. Использует crate::bybit::BybitClient.

use crate::bybit::BybitClient;
use crate::token_bucket::TokenBucket;
use std::sync::Arc;

/// Клиент для live-тестов: реальный Bybit REST API. Demo = api-demo.bybit.com (ключи с bybit.com Демо), testnet = api-testnet.bybit.com.
pub type BybitLiveClient = BybitClient;

/// Создаёт клиент из ключей. demo=true → api-demo.bybit.com (демо-ключи с bybit.com), иначе testnet/mainnet по флагу testnet.
pub fn new_live_client(
    api_key: String,
    secret: String,
    testnet: bool,
    demo: bool,
) -> Arc<BybitLiveClient> {
    let bucket = Arc::new(TokenBucket::new(50, 50.0));
    let client = BybitLiveClient::new(
        api_key,
        secret,
        testnet,
        demo,
        false,
        "cross".to_string(),
        "MergedSingle".to_string(),
        bucket,
    );
    Arc::new(client)
}

/// Создаёт BybitLiveClient из переменных окружения. BYBIT_DEMO=true → demo (api-demo.bybit.com), иначе BYBIT_TESTNET → testnet.
pub fn new_live_client_from_env() -> Result<Arc<BybitLiveClient>, String> {
    let api_key = std::env::var("BYBIT_API_KEY").map_err(|_| "BYBIT_API_KEY not set")?;
    let secret = std::env::var("BYBIT_API_SECRET")
        .or_else(|_| std::env::var("BYBIT_SECRET_KEY"))
        .map_err(|_| "BYBIT_API_SECRET or BYBIT_SECRET_KEY not set")?;
    let demo = std::env::var("BYBIT_DEMO")
        .map(|v| v == "true" || v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    let testnet = std::env::var("BYBIT_TESTNET")
        .map(|v| v == "true" || v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(!demo);
    Ok(new_live_client(
        api_key.trim().to_string(),
        secret.trim().to_string(),
        testnet,
        demo,
    ))
}
