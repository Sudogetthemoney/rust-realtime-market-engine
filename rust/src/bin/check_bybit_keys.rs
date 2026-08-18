//! Проверка ключей Bybit: testnet и demo. Запуск:
//!   cargo run --bin check_bybit_keys
//! Ключи задаются в коде ниже (TESTNET_* и DEMO_*) или через env:
//!   BYBIT_TESTNET_KEY, BYBIT_TESTNET_SECRET — для api-testnet.bybit.com
//!   BYBIT_DEMO_KEY, BYBIT_DEMO_SECRET     — для api-demo.bybit.com

use hmac::{Hmac, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

const RECV_WINDOW: &str = "5000";

fn bybit_sign(
    api_key: &str,
    secret: &str,
    timestamp_ms: i64,
    query: &str,
) -> Result<String, String> {
    if secret.trim().is_empty() {
        return Err("API secret is empty after trim".to_string());
    }
    let prehash = format!("{}{}{}{}", timestamp_ms, api_key, RECV_WINDOW, query);
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes())
        .map_err(|e| format!("failed to initialize HMAC signer: {e}"))?;
    mac.update(prehash.as_bytes());
    Ok(hex::encode(mac.finalize().into_bytes()))
}

async fn check_wallet(
    base_url: &str,
    api_key: &str,
    secret: &str,
    label: &str,
) -> Result<(), String> {
    let query = "accountType=UNIFIED";
    let path = "/v5/account/wallet-balance";
    let url = format!("{}{}?{}", base_url, path, query);
    let timestamp_ms = chrono::Utc::now().timestamp_millis();
    let sign = bybit_sign(api_key, secret, timestamp_ms, query)?;

    let client = reqwest::Client::new();
    let resp = client
        .get(&url)
        .header("X-BAPI-API-KEY", api_key)
        .header("X-BAPI-SIGN", &sign)
        .header("X-BAPI-TIMESTAMP", timestamp_ms.to_string())
        .header("X-BAPI-RECV-WINDOW", RECV_WINDOW)
        .send()
        .await
        .map_err(|e| e.to_string())?;

    let status = resp.status();
    let body = resp.text().await.map_err(|e| e.to_string())?;

    if !status.is_success() {
        println!("{}: HTTP {} {}", label, status, body);
        return Err(format!("{} {}", status, body));
    }

    let v: serde_json::Value = serde_json::from_str(&body).map_err(|e| e.to_string())?;
    let code = v["retCode"].as_i64().unwrap_or(-1);
    let msg = v["retMsg"].as_str().unwrap_or("");

    if code != 0 {
        println!("{}: retCode={} retMsg={}", label, code, msg);
        return Err(format!("retCode={} retMsg={}", code, msg));
    }

    let list = v["result"]["list"].as_array();
    let total_eq = list
        .and_then(|a| a.first())
        .and_then(|o| o["totalEquity"].as_str())
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or(0.0);
    let avail = list
        .and_then(|a| a.first())
        .and_then(|o| o["totalAvailableBalance"].as_str())
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or(0.0);

    println!(
        "{}: OK  totalEquity={:.2}  totalAvailableBalance={:.2}",
        label, total_eq, avail
    );
    Ok(())
}

#[tokio::main]
async fn main() {
    let _ = dotenvy::dotenv();

    // Testnet — ключи с testnet.bybit.com (api key 2)
    let testnet_key =
        std::env::var("BYBIT_TESTNET_KEY").unwrap_or_else(|_| "rCis2ILrxw4GiFO3ri".into());
    let testnet_secret = std::env::var("BYBIT_TESTNET_SECRET")
        .unwrap_or_else(|_| "7kpwTGY1LZy4nsOJqSrixcb7PkPRGnTluxaG".into());

    // Demo — ключи с bybit.com Демо-торговля (API TEST 1)
    let demo_key = std::env::var("BYBIT_DEMO_KEY").unwrap_or_else(|_| "Uitth2yeDYGyYxBLmu".into());
    let demo_secret = std::env::var("BYBIT_DEMO_SECRET")
        .unwrap_or_else(|_| "BWUEtBKCCS3gNTqZUuOUX137yX2fpV2spUMr".into());

    println!("=== Bybit keys check ===\n");

    println!("1) Testnet (api-testnet.bybit.com) — ключи 'api key 2':");
    match check_wallet(
        "https://api-testnet.bybit.com",
        &testnet_key,
        &testnet_secret,
        "Testnet",
    )
    .await
    {
        Ok(()) => {}
        Err(e) => println!("   Error: {}\n", e),
    }

    println!("2) Demo (api-demo.bybit.com) — ключи 'API TEST 1':");
    match check_wallet(
        "https://api-demo.bybit.com",
        &demo_key,
        &demo_secret,
        "Demo",
    )
    .await
    {
        Ok(()) => {}
        Err(e) => println!("   Error: {}\n", e),
    }

    println!("=== done ===");
}
