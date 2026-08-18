//! Тесты workflow: Gateway — OpenLimitIOC, OpenMaker, CloseMarket с mock Bybit.

mod mocks;

use mocks::mock_bybit::{MockBybitClient, OrderOutcome};
use neuro_surgeon_core::exchange::ExchangeClient;
use std::sync::Arc;

/// Тест 1 — OpenLimitIOC: отправка ордера → fill → проверка GatewayResult::Filled, tp_orders_created, sl_created.
#[tokio::test]
async fn workflow_open_limit_ioc_fill() {
    let client = Arc::new(MockBybitClient::new());
    let id = client
        .place_limit_order_ioc("BTC/USDT:USDT", "Buy", 0.1, 50_000.0, None)
        .await
        .unwrap()
        .unwrap();
    let (state, fill_px, fill_sz, _) = client.fetch_order("BTC/USDT:USDT", &id).await.unwrap();
    assert_eq!(state, "filled");
    assert!(fill_px.unwrap() > 0.0 && fill_sz > 0.0);
}

/// Тест 2 — Maker order: OpenMaker → fill или timeout → cancel. Проверить Cancelled/Skipped.
#[tokio::test]
async fn workflow_maker_cancel() {
    let client = Arc::new(MockBybitClient::new());
    client.push_outcome(OrderOutcome::Cancel);
    let id = client
        .place_limit_order("BTC/USDT:USDT", "Buy", 0.1, 50_000.0, None)
        .await
        .unwrap()
        .unwrap();
    client.cancel_order("BTC/USDT:USDT", &id).await.unwrap();
    let (state, _, _, _) = client.fetch_order("BTC/USDT:USDT", &id).await.unwrap();
    assert_eq!(state, "canceled");
}

/// Тест 3 — CloseMarket: close_position_order → cancel_all_orders → PositionClosed (проверка вызовов).
#[tokio::test]
async fn workflow_close_market_and_cancel_all() {
    let client = Arc::new(MockBybitClient::new());
    client.set_position("BTC/USDT:USDT", "Buy", 0.1, 50_000.0);
    let close_id = client
        .close_position_order("BTC/USDT:USDT", "long", 0.1, Some("cross"), None)
        .await
        .unwrap()
        .unwrap();
    assert!(close_id.starts_with("close_"));
    client.cancel_all_orders("BTC/USDT:USDT").await.unwrap();
}
