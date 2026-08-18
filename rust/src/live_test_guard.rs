//! Защита от mainnet: live-тесты — ордера/баланс только на demo или testnet, рыночные данные (WS) с лайва.

use std::path::Path;

/// Загрузить .env: текущая папка, потом родитель (чтобы из rust/ подхватить .env из корня репо).
/// Не перезаписываем BYBIT_DEMO/BYBIT_TESTNET из .env — демо-ключи (bybit.com) → BYBIT_DEMO=true, testnet → BYBIT_TESTNET=true.
/// REST (ордера, баланс) → demo или testnet. WS (orderbook, trades) → лайв: BYBIT_MARKET_LIVE=true.
pub fn load_env() {
    let _ = dotenvy::dotenv();
    let cwd = std::env::current_dir().unwrap_or_else(|_| Path::new(".").to_path_buf());
    let parent_env = cwd.join("..").join(".env");
    if parent_env.exists() {
        let _ = dotenvy::from_path(&parent_env);
    }
    // Не трогаем BYBIT_TESTNET/BYBIT_DEMO — берём из .env (демо-ключи = BYBIT_DEMO=true).
    if std::env::var("BYBIT_MARKET_LIVE").ok().as_deref() != Some("true") {
        std::env::set_var("BYBIT_MARKET_LIVE", "true");
    }
    if std::env::var("BYBIT_API_SECRET").is_err() {
        if let Ok(v) = std::env::var("BYBIT_SECRET_KEY") {
            std::env::set_var("BYBIT_API_SECRET", v);
        }
    }
}

/// Требует: либо BYBIT_DEMO=true (демо-ключи с bybit.com), либо BYBIT_TESTNET=true. Иначе panic.
#[inline]
pub fn ensure_testnet() {
    load_env();
    let demo = std::env::var("BYBIT_DEMO")
        .map(|v| v == "true" || v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    let testnet = std::env::var("BYBIT_TESTNET")
        .map(|v| v == "true" || v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    assert!(
        demo || testnet,
        "LIVE TRADING: задайте BYBIT_DEMO=true (демо-ключи с bybit.com) или BYBIT_TESTNET=true (ключи с testnet.bybit.com)"
    );
}
