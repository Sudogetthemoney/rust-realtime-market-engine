//! Max Order Rate: лимитер orders_per_second блокирует burst.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::order_rate_limiter::OrderRateLimiter;

const ORDERS_PER_SECOND: u32 = 5;

#[test]
fn test_order_rate_limiter_blocks_burst() {
    let limiter = OrderRateLimiter::new(ORDERS_PER_SECOND);
    let mut allowed = 0u32;
    for _ in 0..20 {
        if limiter.try_acquire() {
            allowed += 1;
        }
    }
    assert_eq!(
        allowed, ORDERS_PER_SECOND,
        "rate limiter blocks after {} orders in same second",
        ORDERS_PER_SECOND
    );

    std::thread::sleep(std::time::Duration::from_secs(1));
    for _ in 0..5 {
        assert!(
            limiter.try_acquire(),
            "after 1s window, new slots available"
        );
    }
    assert!(!limiter.try_acquire(), "6th in new second blocked");
}
