//! Тесты workflow: Sharding — router(symbol) -> shard, result_dispatcher.

use neuro_surgeon_core::sharding::shard_for;

#[test]
fn workflow_sharding_router_symbol_to_shard() {
    let n = 4usize;
    let s0 = shard_for("BTC/USDT:USDT", n);
    let s1 = shard_for("ETH/USDT:USDT", n);
    assert!(s0 < n && s1 < n);
    assert_eq!(shard_for("BTC/USDT:USDT", n), s0);
}

#[test]
fn workflow_sharding_result_dispatcher_same_symbol_same_shard() {
    let n = 4usize;
    let sym = "BTC/USDT:USDT";
    assert_eq!(shard_for(sym, n), shard_for(sym, n));
}
