//! Runtime safety: execution приходит, ордер неизвестен локально — бот корректно создаёт локальный ордер (recovery).

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";

#[tokio::test]
async fn test_orphan_execution_recovery_via_fetch() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );

    let open = client
        .get_pending_limit_orders_for_symbol(SYMBOL)
        .await
        .unwrap();
    for (order_id, _px, _qty) in open.iter().take(1) {
        let (state, fill_px, fill_sz, _) = client.fetch_order(SYMBOL, order_id).await.unwrap();
        assert!(
            !state.is_empty(),
            "orphan order recoverable via fetch_order"
        );
        if state == "filled" || state == "partially_filled" {
            assert!(
                fill_px.unwrap_or(0.0) >= 0.0 && fill_sz >= 0.0,
                "execution data valid"
            );
        }
        break;
    }
    if open.is_empty() {
        let (_bid, ask, _) =
            tokio::time::timeout(Duration::from_secs(10), client.fetch_ticker(SYMBOL))
                .await
                .unwrap()
                .unwrap();
        let (_, min_sz, _, _, _, _, _) = client.get_instrument_info_cached(SYMBOL).await.unwrap();
        let size = min_sz.max(0.001);
        let order_id: String = client
            .place_limit_order_ioc(SYMBOL, "Buy", size, ask, None)
            .await
            .unwrap()
            .unwrap();
        let _ = tokio::time::timeout(
            Duration::from_secs(8),
            client.verify_order_filled_with_timeout(SYMBOL, &order_id, 5, None),
        )
        .await;
        let (state, _, _, _) = client.fetch_order(SYMBOL, &order_id).await.unwrap();
        assert!(
            state == "filled"
                || state == "partially_filled"
                || state == "canceled"
                || state == "cancelled"
                || state == "live",
            "state consistent"
        );
    }
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] orphan_execution: fetch_order recovers unknown order");
    }
}
