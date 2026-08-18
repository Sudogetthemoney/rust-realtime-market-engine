//! Тест №1–№2 workflow: получение/парсинг рыночных событий и обработка стакана (snapshot + delta).
//! Использует только neuro_surgeon_core::weighted_orderbook и sentinel_types (без IO/Gateway).

use neuro_surgeon_core::sentinel_types::{MarketEvent, MarketEventEnvelope};
use neuro_surgeon_core::weighted_orderbook::WeightedOrderbook;

#[test]
fn workflow_market_event_orderbook_delta_snapshot() {
    let event = MarketEvent::try_orderbook_delta(
        "BTC/USDT:USDT",
        &[(50000.0, 1.0), (49900.0, 2.0), (49800.0, 3.0)],
        &[(50100.0, 1.5), (50200.0, 2.5), (50300.0, 0.5)],
        1000,
        true,
        None,
        None,
    )
    .unwrap();
    assert_eq!(event.symbol(), "BTC/USDT:USDT");

    let mut ob = WeightedOrderbook::new();
    if let MarketEvent::OrderBookDelta {
        bids,
        asks,
        ts_ms,
        is_snapshot,
        ..
    } = &event
    {
        assert!(is_snapshot);
        let bids_s = neuro_surgeon_core::sentinel_types::price_levels_as_pairs(bids);
        let asks_s = neuro_surgeon_core::sentinel_types::price_levels_as_pairs(asks);
        ob.apply_snapshot(bids_s, asks_s, *ts_ms as i64);
    }
    assert_eq!(ob.best_bid(), 50000.0);
    assert_eq!(ob.best_ask(), 50100.0);
    let (bid_vol, ask_vol) = ob.depth_top3_volume();
    assert_eq!(bid_vol, 6.0);
    assert_eq!(ask_vol, 4.5);
}

#[test]
fn workflow_market_event_orderbook_delta_then_delta() {
    let mut ob = WeightedOrderbook::new();
    ob.apply_snapshot(
        &[(100.0, 10.0), (99.0, 5.0)],
        &[(101.0, 8.0), (102.0, 4.0)],
        0,
    );
    ob.apply_delta(&[(100.0, 7.0)], &[(101.0, 6.0)], 1);
    assert_eq!(ob.best_bid(), 100.0);
    assert_eq!(ob.best_ask(), 101.0);
    assert_eq!(ob.last_volume_decrease(), 3.0 + 2.0);
}

#[test]
fn workflow_envelope_ts_recv_local() {
    let event = MarketEvent::try_ticker("ETH/USDT:USDT", 3000.0, 3001.0, 3000.5, 2000).unwrap();
    let envelope = MarketEventEnvelope::new(event, 2005);
    assert_eq!(envelope.symbol(), "ETH/USDT:USDT");
    assert_eq!(envelope.ts_recv_local_ms, 2005);
}
