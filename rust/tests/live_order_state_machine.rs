//! Live: проверка переходов состояния ордера NEW -> PARTIALLY_FILLED -> FILLED / CANCELLED / REJECTED. Нельзя перескочить состояние.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";

fn order_state_rank(s: &str) -> u8 {
    match s.to_lowercase().as_str() {
        "new" | "untriggered" => 1,
        "partiallyfilled" | "partially_filled" => 2,
        "filled" => 3,
        "cancelled" | "canceled" => 3,
        "rejected" => 3,
        _ => 0,
    }
}

#[tokio::test]
async fn test_order_state_transitions_monotonic() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );

    let (bid, _ask, _) = tokio::time::timeout(Duration::from_secs(10), client.fetch_ticker(SYMBOL))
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

    let mut prev_rank: u8 = 0;
    for _ in 0..20 {
        let (state, _, _, _) = client.fetch_order(SYMBOL, &order_id).await.unwrap();
        let rank = order_state_rank(&state);
        assert!(
            rank >= prev_rank,
            "state must not go backwards: prev_rank={} state={}",
            prev_rank,
            state
        );
        prev_rank = rank;
        if rank >= 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    client.cancel_order(SYMBOL, &order_id).await.ok();
    let (state, _, _, _) = client.fetch_order(SYMBOL, &order_id).await.unwrap();
    let rank = order_state_rank(&state);
    assert!(rank >= prev_rank, "after cancel state monotonic");
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] order_state_machine final state={}", state);
    }
}
