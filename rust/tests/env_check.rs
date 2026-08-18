//! Проверка env перед live-тестами: API key, secret, testnet enabled.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::live_test_guard::load_env;
use neuro_surgeon_core::runtime_env::RuntimeEnv;

#[test]
fn test_env_api_key_exists() {
    load_env();
    let key = std::env::var("BYBIT_API_KEY").expect("BYBIT_API_KEY must be set");
    assert!(!key.trim().is_empty(), "BYBIT_API_KEY must be non-empty");
}

#[test]
fn test_env_api_secret_exists() {
    load_env();
    let secret = std::env::var("BYBIT_API_SECRET")
        .or_else(|_| std::env::var("BYBIT_SECRET_KEY"))
        .expect("BYBIT_API_SECRET or BYBIT_SECRET_KEY must be set");
    assert!(!secret.trim().is_empty(), "API secret must be non-empty");
}

#[test]
fn test_env_testnet_enabled() {
    load_env();
    let demo = std::env::var("BYBIT_DEMO")
        .ok()
        .map(|v| v == "true" || v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    let testnet = std::env::var("BYBIT_TESTNET")
        .ok()
        .map(|v| v == "true" || v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    assert!(
        demo || testnet,
        "BYBIT_DEMO=true (демо-ключи) или BYBIT_TESTNET=true должны быть в .env"
    );
}

#[test]
fn test_runtime_env_from_env() {
    load_env();
    let env = RuntimeEnv::from_env().expect("RuntimeEnv::from_env() must succeed");
    assert!(!env.api_key.is_empty());
    assert!(!env.api_secret.is_empty());
}
