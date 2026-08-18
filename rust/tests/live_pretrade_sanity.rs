//! Pre-trade sanity: price > 0, size > 0, notional >= min_notional, price deviation < 5%.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::pretrade_sanity::pretrade_sanity_check;

const MIN_NOTIONAL: f64 = 5.0;
const MAX_DEVIATION_PCT: f64 = 5.0;

#[test]
fn test_pretrade_sanity_price_and_size() {
    assert!(pretrade_sanity_check(100.0, 0.1, MIN_NOTIONAL, None, MAX_DEVIATION_PCT).is_ok());
    assert!(pretrade_sanity_check(0.0, 0.01, MIN_NOTIONAL, None, MAX_DEVIATION_PCT).is_err());
    assert!(pretrade_sanity_check(100.0, 0.0, MIN_NOTIONAL, None, MAX_DEVIATION_PCT).is_err());
    assert!(pretrade_sanity_check(-1.0, 0.01, MIN_NOTIONAL, None, MAX_DEVIATION_PCT).is_err());
}

#[test]
fn test_pretrade_sanity_min_notional() {
    assert!(pretrade_sanity_check(100.0, 0.001, MIN_NOTIONAL, None, MAX_DEVIATION_PCT).is_err());
    assert!(pretrade_sanity_check(100.0, 0.1, MIN_NOTIONAL, None, MAX_DEVIATION_PCT).is_ok());
}

#[test]
fn test_pretrade_sanity_deviation() {
    let ref_price = 100_000.0;
    assert!(pretrade_sanity_check(
        100_000.0,
        0.01,
        MIN_NOTIONAL,
        Some(ref_price),
        MAX_DEVIATION_PCT
    )
    .is_ok());
    assert!(pretrade_sanity_check(
        106_000.0,
        0.01,
        MIN_NOTIONAL,
        Some(ref_price),
        MAX_DEVIATION_PCT
    )
    .is_err());
    assert!(pretrade_sanity_check(
        96_500.0,
        0.01,
        MIN_NOTIONAL,
        Some(ref_price),
        MAX_DEVIATION_PCT
    )
    .is_ok());
}
