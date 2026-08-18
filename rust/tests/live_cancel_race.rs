//! Runtime safety: place → cancel → execution может прийти позже. State machine: CANCELLED | FILLED | PARTIALLY_FILLED, не одновременно.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";

#[tokio::test]
async fn test_cancel_race_state_machine() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );

    let (bid, _, _) = tokio::time::timeout(Duration::from_secs(10), client.fetch_ticker(SYMBOL))
        .await
        .unwrap()
        .unwrap();
    let (_, min_sz, _, _, _, _, _) = client.get_instrument_info_cached(SYMBOL).await.unwrap();
    let price = (bid * 0.5).max(0.01);
    let size = min_sz.max(0.001);

    let order_id = tokio::time::timeout(
        Duration::from_secs(10),
        client.place_limit_order(SYMBOL, "Buy", size, price, None),
    )
    .await
    .unwrap()
    .unwrap()
    .expect("order placed");

    let _ = client.cancel_order(SYMBOL, &order_id).await;

    for _ in 0..15 {
        let (state, _, _, _) = client.fetch_order(SYMBOL, &order_id).await.unwrap();
        let s = state.to_lowercase();
        assert!(
            s == "canceled"
                || s == "cancelled"
                || s == "filled"
                || s == "partially_filled"
                || s == "live",
            "state must be one of CANCELLED|FILLED|PARTIALLY_FILLED|live, got {}",
            state
        );
        if s == "canceled" || s == "cancelled" || s == "filled" || s == "partially_filled" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] cancel_race: state machine ok");
    }
}
