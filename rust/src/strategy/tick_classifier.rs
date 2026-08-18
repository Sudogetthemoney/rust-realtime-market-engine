//! P2-2: Lee–Ready-style aggressor classification (mid + tick rule).

/// Classify aggressor side: `true` = buy aggressor, `false` = sell aggressor.
pub fn classify_aggressor(
    price: f64,
    best_bid: f64,
    best_ask: f64,
    prev_price: Option<f64>,
    raw_is_buy: bool,
) -> bool {
    if best_bid <= 0.0 || best_ask <= 0.0 || best_ask < best_bid {
        return raw_is_buy;
    }
    let mid = (best_bid + best_ask) / 2.0;
    if price > mid {
        true
    } else if price < mid {
        false
    } else {
        match prev_price {
            Some(prev) if price > prev => true,
            Some(prev) if price < prev => false,
            _ => raw_is_buy,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn above_mid_is_buy() {
        // mid = 100.5 — need strictly greater than mid
        assert!(classify_aggressor(100.51, 100.0, 101.0, None, false));
    }

    #[test]
    fn below_mid_is_sell() {
        assert!(!classify_aggressor(99.5, 99.0, 101.0, None, true));
    }

    #[test]
    fn at_mid_uptick() {
        assert!(classify_aggressor(100.0, 99.0, 101.0, Some(99.5), false));
    }

    #[test]
    fn at_mid_downtick() {
        assert!(!classify_aggressor(100.0, 99.0, 101.0, Some(100.5), true));
    }

    #[test]
    fn at_mid_no_prev_fallback() {
        assert!(classify_aggressor(100.0, 99.0, 101.0, None, true));
        assert!(!classify_aggressor(100.0, 99.0, 101.0, None, false));
    }

    #[test]
    fn invalid_book_fallback() {
        assert!(classify_aggressor(100.0, 0.0, 0.0, None, true));
        assert!(!classify_aggressor(100.0, 101.0, 100.0, None, false));
    }
}
