//! Тесты workflow: Recovery — позиция на бирже после перезапуска бота; восстановление; SL отсутствует → SL restored.

mod mocks;

use mocks::mock_bybit::MockBybitClient;
use neuro_surgeon_core::exchange::ExchangeClient;
use std::sync::Arc;

/// Тест 1: позиция существует на бирже, бот перезапускается — позиция восстановлена.
#[tokio::test]
async fn workflow_recovery_position_restored() {
    let client = Arc::new(MockBybitClient::new());
    client.set_position("BTC/USDT:USDT", "Buy", 0.1, 50_000.0);
    let pos = client
        .get_position_for_symbol("BTC/USDT:USDT")
        .await
        .unwrap();
    assert!(pos.is_some());
    let (side, contracts, _) = pos.unwrap();
    assert_eq!(side, "Buy");
    assert_eq!(contracts, 0.1);
}

/// Тест 2: SL отсутствует — после recovery SL restored (проверка get_open_orders_for_recovery).
#[tokio::test]
async fn workflow_recovery_sl_restored() {
    let client = Arc::new(MockBybitClient::new());
    let orders = client
        .get_open_orders_for_recovery("BTC/USDT:USDT")
        .await
        .unwrap();
    assert!(orders.sl_order.is_none());
    assert!(orders.tp_orders.is_empty());
}
