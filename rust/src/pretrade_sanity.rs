//! Pre-trade sanity check: перед отправкой ордера проверки price, size, notional, deviation.

/// Результат проверки перед ордером.
pub fn pretrade_sanity_check(
    price: f64,
    size: f64,
    min_notional: f64,
    ref_price: Option<f64>,
    max_deviation_pct: f64,
) -> Result<(), String> {
    if price <= 0.0 {
        return Err("price must be > 0".to_string());
    }
    if size <= 0.0 {
        return Err("size must be > 0".to_string());
    }
    let notional = price * size;
    if notional < min_notional {
        return Err(format!(
            "notional {} < min_notional {}",
            notional, min_notional
        ));
    }
    if let Some(ref_p) = ref_price {
        if ref_p <= 0.0 {
            return Err("ref_price must be > 0 for deviation check".to_string());
        }
        let deviation_pct = ((price - ref_p).abs() / ref_p) * 100.0;
        if deviation_pct > max_deviation_pct {
            return Err(format!(
                "price deviation {:.2}% > {}%",
                deviation_pct, max_deviation_pct
            ));
        }
    }
    Ok(())
}
