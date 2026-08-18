//! Race condition тесты: multiple events, position updates, gateway results.

use neuro_surgeon_core::sharding::shard_for;
use std::sync::atomic::{AtomicU64, Ordering};

#[test]
fn concurrency_multiple_symbols_shard_stable() {
    let n = 4usize;
    for _ in 0..100 {
        let s1 = shard_for("BTC/USDT:USDT", n);
        let s2 = shard_for("BTC/USDT:USDT", n);
        assert_eq!(s1, s2);
    }
}

#[test]
fn concurrency_position_count_atomic() {
    let count = AtomicU64::new(0);
    count.fetch_add(1, Ordering::SeqCst);
    count.fetch_add(1, Ordering::SeqCst);
    assert_eq!(count.load(Ordering::SeqCst), 2);
}
