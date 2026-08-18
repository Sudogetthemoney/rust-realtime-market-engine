//! Нагрузочные тесты: 10k market events. no panic, processing_time < threshold.

use neuro_surgeon_core::sentinel_types::{MarketEvent, MarketEventEnvelope};
use neuro_surgeon_core::weighted_orderbook::WeightedOrderbook;
use std::time::Instant;

#[test]
fn stress_10k_market_events_no_panic() {
    let mut ob = WeightedOrderbook::new();
    ob.apply_snapshot(
        &[(50_000.0, 1.0), (49_900.0, 2.0)],
        &[(50_100.0, 1.0), (50_200.0, 1.0)],
        0,
    );
    let start = Instant::now();
    for i in 0..10_000u64 {
        let b = (50_000.0 - (i % 10) as f64, 1.0);
        let a = (50_100.0 + (i % 10) as f64, 1.0);
        let event =
            MarketEvent::try_orderbook_delta("BTC/USDT:USDT", &[b], &[a], i, false, None, None)
                .unwrap();
        let envelope = MarketEventEnvelope::new(event, i);
        if let MarketEvent::OrderBookDelta {
            bids, asks, ts_ms, ..
        } = &envelope.event
        {
            let bids_s = neuro_surgeon_core::sentinel_types::price_levels_as_pairs(bids);
            let asks_s = neuro_surgeon_core::sentinel_types::price_levels_as_pairs(asks);
            ob.apply_delta(bids_s, asks_s, *ts_ms as i64);
        }
        let _ = envelope;
    }
    let elapsed = start.elapsed();
    assert!(
        elapsed.as_millis() < 5_000,
        "processing 10k events should take < 5s, took {:?}",
        elapsed
    );
}
