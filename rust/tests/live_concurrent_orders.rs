//! Live: 5 задач place/cancel. Нет race, нет panic. Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::sync::Arc;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";

#[tokio::test]
async fn test_concurrent_orders() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
    let client = Arc::new(bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env"));
    require_api_ok(&**client).await;
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );

    let (bid, _, _) = client.fetch_ticker(SYMBOL).await.unwrap();
    let (_, _, _, _, min_sz, _, _) = client.get_instrument_info_cached(SYMBOL).await.unwrap();
    let price = bid * 0.5;
    let size = min_sz.max(0.001);

    let mut handles = Vec::new();
    for _ in 0..5 {
        let c = client.clone();
        let px = price;
        let sz = size;
        handles.push(tokio::spawn(async move {
            let id = c
                .place_limit_order(SYMBOL, "Buy", sz, px, None)
                .await
                .ok()
                .flatten();
            if let Some(ord_id) = id {
                let _ = c.cancel_order(SYMBOL, &ord_id).await;
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
}
