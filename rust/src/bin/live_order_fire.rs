use hmac::{Hmac, Mac};
use neuro_surgeon_core::bybit::BybitClient;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::token_bucket::TokenBucket;
use sha2::Sha256;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

type HmacSha256 = Hmac<Sha256>;

const RECV_WINDOW: &str = "5000";
const SYMBOL: &str = "BTC/USDT:USDT";

fn load_env() {
    let _ = dotenvy::from_filename(".env");
    let _ = dotenvy::from_filename("../.env");
    let _ = dotenvy::dotenv();
}

fn bool_env(name: &str, default: bool) -> bool {
    std::env::var(name)
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(default)
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_else(|_| Duration::from_millis(0))
        .as_millis() as i64
}

fn bybit_sign(
    api_key: &str,
    secret: &str,
    timestamp_ms: i64,
    payload: &str,
) -> Result<String, String> {
    if secret.trim().is_empty() {
        return Err("BYBIT_API_SECRET / BYBIT_SECRET_KEY is empty after trim".to_string());
    }
    let prehash = format!("{}{}{}{}", timestamp_ms, api_key, RECV_WINDOW, payload);
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes())
        .map_err(|e| format!("failed to initialize HMAC signer: {e}"))?;
    mac.update(prehash.as_bytes());
    Ok(hex::encode(mac.finalize().into_bytes()))
}

async fn signed_post(
    http: &reqwest::Client,
    base_url: &str,
    api_key: &str,
    secret: &str,
    path: &str,
    body: &serde_json::Value,
) -> Result<serde_json::Value, String> {
    let body_str = body.to_string();
    let ts = now_ms();
    let sign = bybit_sign(api_key, secret, ts, &body_str)?;
    let url = format!("{}{}", base_url, path);

    let resp = http
        .post(url)
        .header("Content-Type", "application/json")
        .header("X-BAPI-API-KEY", api_key)
        .header("X-BAPI-SIGN", sign)
        .header("X-BAPI-TIMESTAMP", ts.to_string())
        .header("X-BAPI-RECV-WINDOW", RECV_WINDOW)
        .body(body_str)
        .send()
        .await
        .map_err(|e| e.to_string())?;

    let status = resp.status();
    let text = resp.text().await.map_err(|e| e.to_string())?;
    let parsed: serde_json::Value = serde_json::from_str(&text).map_err(|e| e.to_string())?;
    if !status.is_success() {
        return Err(format!("HTTP {} {}", status, parsed));
    }
    Ok(parsed)
}

fn strategy_gate(obi: f64, vpin: f64, volume_24h: f64, spread_pct: f64) -> Result<(), String> {
    let panic_on_block = bool_env("LIVE_TEST_PANIC_ON_BLOCK", false);
    let fail = |msg: &str| -> Result<(), String> {
        if panic_on_block {
            panic!("CRITICAL: Signal blocked at {}", msg);
        }
        Err(msg.to_string())
    };

    if obi < 0.95 {
        return fail("strategy gate: obi < 0.95");
    }
    if vpin > 0.20 {
        return fail("strategy gate: vpin > 0.20");
    }
    if volume_24h < 1_000_000.0 {
        return fail("strategy gate: volume_24h < 1_000_000");
    }
    if spread_pct > 0.50 {
        return fail("strategy gate: spread_pct > 0.50");
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), String> {
    load_env();
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let demo = bool_env("BYBIT_DEMO", false);
    let testnet = bool_env("BYBIT_TESTNET", false);
    if !demo {
        return Err("BYBIT_DEMO must be true for this test".to_string());
    }
    if testnet {
        return Err("BYBIT_TESTNET must be false when BYBIT_DEMO=true for this test".to_string());
    }

    let api_key =
        std::env::var("BYBIT_API_KEY").map_err(|_| "BYBIT_API_KEY not set".to_string())?;
    let secret = std::env::var("BYBIT_API_SECRET")
        .or_else(|_| std::env::var("BYBIT_SECRET_KEY"))
        .map_err(|_| "BYBIT_API_SECRET or BYBIT_SECRET_KEY not set".to_string())?;
    let base_url = "https://api-demo.bybit.com";
    let http = reqwest::Client::new();

    let bucket = Arc::new(TokenBucket::new(50, 50.0));
    let client = Arc::new(
        BybitClient::new(
            api_key.trim().to_string(),
            secret.trim().to_string(),
            testnet,
            demo,
            false,
            "cross".to_string(),
            "MergedSingle".to_string(),
            bucket,
        )
        .map_err(|e| format!("BybitClient::new failed: {e}"))?,
    );
    if !client.is_demo() {
        return Err("Live client is not in demo mode".to_string());
    }

    let (bid, ask, last): (f64, f64, f64) = client.fetch_ticker(SYMBOL).await?;
    let turnover_24h: f64 = client.fetch_ticker_turnover_24h(SYMBOL).await?;
    let spread_pct = if last > 0.0 {
        ((ask - bid) / last) * 100.0
    } else {
        0.0
    };
    let (ct_val, min_sz, lot_sz, max_order_qty, max_mkt_order_qty, tick_size, _exch_min_n): (
        f64,
        f64,
        f64,
        f64,
        f64,
        f64,
        f64,
    ) = client.get_instrument_info_cached(SYMBOL).await?;

    let symbol_bybit = "BTCUSDT";
    let ins_query = "category=linear&symbol=BTCUSDT";
    let ins_url = format!("{}/v5/market/instruments-info?{}", base_url, ins_query);
    let instrument_json: serde_json::Value = http
        .get(ins_url)
        .send()
        .await
        .map_err(|e| e.to_string())?
        .json()
        .await
        .map_err(|e| e.to_string())?;
    let min_notional = instrument_json["result"]["list"]
        .as_array()
        .and_then(|a| a.first())
        .and_then(|v| v.get("lotSizeFilter"))
        .and_then(|v| v.get("minNotionalValue"))
        .and_then(|v| v.as_str())
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or(0.0);

    println!(
        "[LIVE_TEST] Contract info: symbol={} ct_val={} min_sz={} lot_sz={} tick_size={} max_order_qty={} max_mkt_order_qty={} min_notional={}",
        symbol_bybit, ct_val, min_sz, lot_sz, tick_size, max_order_qty, max_mkt_order_qty, min_notional
    );
    println!("[LIVE_TEST] 24h turnover from ticker: {}", turnover_24h);

    let obi_injected = 0.99;
    let vpin_injected = 0.10;
    let volume_injected = 1_000_000.0_f64;
    strategy_gate(obi_injected, vpin_injected, volume_injected, spread_pct)?;
    println!(
        "[LIVE_TEST] Strategy::evaluate -> Action::Open (simulated) | OBI={:.2} VPIN={:.2} VOL={:.0} spread_pct={:.5}",
        obi_injected, vpin_injected, volume_injected, spread_pct
    );

    let target_notional: f64 = if min_notional > 0.0 {
        min_notional * 1.05
    } else {
        5.0
    };
    let raw_contracts: f64 = if last > 0.0 {
        target_notional / last
    } else {
        min_sz
    };
    let rounded_contracts: f64 = ((raw_contracts / lot_sz).ceil() * lot_sz).max(min_sz);
    if rounded_contracts <= 0.0 {
        return Err("round_to_precision produced zero contracts".to_string());
    }
    println!(
        "[LIVE_TEST] PositionManager -> contracts_raw={} contracts_rounded={}",
        raw_contracts, rounded_contracts
    );

    let limit_price_raw: f64 = bid * 0.98;
    let limit_price: f64 = if tick_size > 0.0 {
        ((limit_price_raw / tick_size).floor() * tick_size).max(tick_size)
    } else {
        limit_price_raw.max(0.01)
    };

    let limit_link_id = format!("live-limit-{}", now_ms());
    let market_link_id = format!("live-market-{}", now_ms() + 1);

    let limit_cmd = serde_json::json!({
        "category": "linear",
        "symbol": symbol_bybit,
        "side": "Buy",
        "orderType": "Limit",
        "qty": format!("{:.6}", rounded_contracts),
        "price": format!("{:.2}", limit_price),
        "timeInForce": "GTC",
        "positionIdx": 0,
        "orderLinkId": limit_link_id
    });
    println!(
        "[LIVE_TEST] Gateway -> OrderCommand::OpenLimit price={} qty={}",
        limit_price, rounded_contracts
    );
    println!("[LIVE_TEST] Sending LIMIT order...");
    let limit_json = signed_post(
        &http,
        base_url,
        api_key.trim(),
        secret.trim(),
        "/v5/order/create",
        &limit_cmd,
    )
    .await?;
    println!(
        "[LIVE_TEST] LIMIT response JSON: {}",
        serde_json::to_string_pretty(&limit_json).map_err(|e| e.to_string())?
    );
    let limit_order_id = limit_json["result"]["orderId"]
        .as_str()
        .ok_or("limit orderId missing")?
        .to_string();
    tokio::time::sleep(Duration::from_millis(700)).await;
    let (limit_status, _, _, _) = client.fetch_order(SYMBOL, &limit_order_id).await?;
    println!(
        "[LIVE_TEST] Sending LIMIT order... SUCCESS. OrderID: {} Status: {}",
        limit_order_id, limit_status
    );

    let market_contracts = rounded_contracts.max(0.001);
    let market_cmd = serde_json::json!({
        "category": "linear",
        "symbol": symbol_bybit,
        "side": "Buy",
        "orderType": "Market",
        "qty": format!("{:.6}", market_contracts),
        "timeInForce": "IOC",
        "positionIdx": 0,
        "orderLinkId": market_link_id
    });
    println!(
        "[LIVE_TEST] Gateway -> OrderCommand::OpenMarket qty={}",
        market_contracts
    );
    println!("[LIVE_TEST] Sending MARKET order...");
    let market_json = signed_post(
        &http,
        base_url,
        api_key.trim(),
        secret.trim(),
        "/v5/order/create",
        &market_cmd,
    )
    .await?;
    println!(
        "[LIVE_TEST] MARKET response JSON: {}",
        serde_json::to_string_pretty(&market_json).map_err(|e| e.to_string())?
    );
    let market_order_id = market_json["result"]["orderId"]
        .as_str()
        .ok_or("market orderId missing")?
        .to_string();
    tokio::time::sleep(Duration::from_millis(700)).await;
    let (market_status, _, _, _) = client.fetch_order(SYMBOL, &market_order_id).await?;
    println!(
        "[LIVE_TEST] Sending MARKET order... SUCCESS. OrderID: {} Status: {}",
        market_order_id, market_status
    );

    Ok(())
}
