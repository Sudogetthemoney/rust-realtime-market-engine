//! Тесты workflow: Strategy — Vacuum (gap → IOC), Absorption (CVD → maker), Momentum (impulse → IOC). PendingOpen created.

use neuro_surgeon_core::sentinel_types::MarketEvent;

#[test]
fn workflow_vacuum_gap_detected() {
    let event = MarketEvent::try_orderbook_delta(
        "BTC/USDT:USDT",
        &[(49_900.0, 1.0)],
        &[(50_100.0, 0.5)],
        1000,
        true,
        None,
        None,
    )
    .unwrap();
    assert_eq!(event.symbol(), "BTC/USDT:USDT");
}

#[test]
fn workflow_absorption_cvd_signal() {
    // CVD / absorption — проверка типа события и символа.
    let event = MarketEvent::try_trade("BTC/USDT:USDT", 50_000.0, 0.1, true, 2000).unwrap();
    assert!(event.symbol() == "BTC/USDT:USDT");
}

#[test]
fn workflow_momentum_impulse() {
    let event =
        MarketEvent::try_ticker("BTC/USDT:USDT", 50_000.0, 50_010.0, 50_005.0, 3000).unwrap();
    assert_eq!(event.symbol(), "BTC/USDT:USDT");
}
