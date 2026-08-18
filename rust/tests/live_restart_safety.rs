//! Runtime safety: open order, restart client — orders восстановлены.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";

#[tokio::test]
async fn test_restart_safety_orders_restored() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let client1 = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client1.as_ref()).await;
    let (bid, _, _) = tokio::time::timeout(Duration::from_secs(10), client1.fetch_ticker(SYMBOL))
        .await
        .unwrap()
        .unwrap();
    let (_, min_sz, _, _, _, _, _) = client1.get_instrument_info_cached(SYMBOL).await.unwrap();
    let order_id = tokio::time::timeout(
        Duration::from_secs(10),
        client1.place_limit_order(SYMBOL, "Buy", min_sz.max(0.001, None), bid * 0.5),
    )
    .await
    .unwrap()
    .unwrap()
    .expect("order placed");

    drop(client1);

    let client2 = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    let open = client2
        .get_pending_limit_orders_for_symbol(SYMBOL)
        .await
        .unwrap();
    let restored = open.iter().any(|(id, _, _)| id == &order_id);
    assert!(restored, "orders restored after restart");

    client2.cancel_order(SYMBOL, &order_id).await.ok();
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] restart_safety: orders restored");
    }
}
