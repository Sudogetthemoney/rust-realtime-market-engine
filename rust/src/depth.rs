//! §2.2 Depth Filter, Spread Guard. V3.2: Weighted Orderbook (anti-spoof), Spread Spike Guard.

/// Если |microprice − book_mid| / book_mid выше порога — для **знаменателя** спреда берём book_mid (защита от битого microprice).
pub const SPREAD_MICROPRICE_BOOK_MAX_REL_DIFF_DEFAULT: f64 = 0.02;
/// Спред (%) выше этого после санитизации считаем «ломаным стаканом» до следующего WS snapshot (см. `SymbolState::book_spread_hard_invalid`).
pub const SPREAD_HARD_INVALID_PCT: f64 = 5.0;

/// Валидный BBO: положительные конечные цены и bid < ask. Перекрёстный стакан не нормализуем (см. poison pill в strategy).
#[inline]
fn valid_book_sides_for_spread(bid: f64, ask: f64) -> Option<(f64, f64)> {
    if bid <= 0.0 || ask <= 0.0 || !bid.is_finite() || !ask.is_finite() {
        return None;
    }
    if bid >= ask {
        return None;
    }
    Some((bid, ask))
}

/// (bid, ask) в базовых единицах. spread_pct в процентах: **(ask − bid) / mid × 100**, mid = (bid+ask)/2.
pub fn spread_pct(bid: f64, ask: f64) -> f64 {
    let Some((bid, ask)) = valid_book_sides_for_spread(bid, ask) else {
        return 0.;
    };
    let mid = (bid + ask) / 2.;
    ((ask - bid) / mid) * 100.0
}

/// Знаменатель для `(ask−bid)/mid×100`: microprice, если он близок к середине стакана, иначе **book_mid**.
/// `None` — при некорректных bid/ask (тогда [`spread_pct_with_mid`] использует середину стакана сама).
#[inline]
pub fn choose_spread_mid_for_denominator(
    bid: f64,
    ask: f64,
    microprice_opt: Option<f64>,
    max_micro_vs_book_rel_diff: f64,
) -> Option<f64> {
    let (bid, ask) = valid_book_sides_for_spread(bid, ask)?;
    let book_mid = (bid + ask) / 2.0;
    if let Some(mp) = microprice_opt.filter(|m| *m > 0.0 && m.is_finite()) {
        let rel = (mp - book_mid).abs() / book_mid.max(1e-12);
        if rel > max_micro_vs_book_rel_diff {
            return Some(book_mid);
        }
        return Some(mp);
    }
    Some(book_mid)
}

/// Спред в % с тем же знаменателем, что в стратегии: microprice при согласовании с book, иначе book_mid.
#[inline]
pub fn spread_pct_sanitized_book_micro(bid: f64, ask: f64, microprice_opt: Option<f64>) -> f64 {
    let mid = choose_spread_mid_for_denominator(
        bid,
        ask,
        microprice_opt,
        SPREAD_MICROPRICE_BOOK_MAX_REL_DIFF_DEFAULT,
    );
    spread_pct_with_mid(bid, ask, mid)
}

/// Спред в % той же формулы, что и в [`spread_guard_with_mid`]: (ask−bid)/mid×100; mid = override или (bid+ask)/2.
#[inline]
pub fn spread_pct_with_mid(bid: f64, ask: f64, mid_override: Option<f64>) -> f64 {
    let Some((bid, ask)) = valid_book_sides_for_spread(bid, ask) else {
        return 0.0;
    };
    let mid = mid_override
        .filter(|&m| m > 0.0)
        .unwrap_or((bid + ask) / 2.0);
    if mid <= 0.0 {
        return 0.0;
    }
    ((ask - bid) / mid) * 100.0
}

/// Spread Guard: true если спред <= max_pct.
#[inline]
pub fn spread_guard(bid: f64, ask: f64, max_pct: f64) -> bool {
    spread_pct(bid, ask) <= max_pct
}

/// Spread Guard с подстановкой mid (например microprice). Сравнение по (ask−bid)/mid×100 при валидном BBO, без abs.
#[inline]
pub fn spread_guard_with_mid(bid: f64, ask: f64, mid_override: Option<f64>, max_pct: f64) -> bool {
    spread_pct_with_mid(bid, ask, mid_override) <= max_pct
}

pub use spread_guard as SpreadGuard;

/// Стакан: (price, size)[] для bid и ask. mid = текущая середина.
/// Возвращает (volume в 0.1% band, volume в 0.5% band).
pub fn depth_volume_01_05(bids: &[(f64, f64)], asks: &[(f64, f64)], mid: f64) -> (f64, f64) {
    if mid <= 0. {
        return (0., 0.);
    }
    let band_01 = mid * 0.001;
    let band_05 = mid * 0.005;
    let (low_01, high_01) = (mid - band_01, mid + band_01);
    let (low_05, high_05) = (mid - band_05, mid + band_05);
    let vol_01_b = bids
        .iter()
        .filter(|(p, _)| *p >= low_01 && *p <= mid)
        .map(|(_, s)| s)
        .sum::<f64>();
    let vol_01_a = asks
        .iter()
        .filter(|(p, _)| *p >= mid && *p <= high_01)
        .map(|(_, s)| s)
        .sum::<f64>();
    let vol_05_b = bids
        .iter()
        .filter(|(p, _)| *p >= low_05 && *p <= mid)
        .map(|(_, s)| s)
        .sum::<f64>();
    let vol_05_a = asks
        .iter()
        .filter(|(p, _)| *p >= mid && *p <= high_05)
        .map(|(_, s)| s)
        .sum::<f64>();
    (vol_01_b + vol_01_a, vol_05_b + vol_05_a)
}

/// V3.2 Spread Spike Guard: блокировка входа если Current_Spread > Average_Spread * 2.
#[inline]
pub fn spread_spike_guard(current_spread_pct: f64, avg_spread_pct: f64) -> bool {
    if avg_spread_pct <= 0.0 {
        return true;
    }
    current_spread_pct <= avg_spread_pct * 2.0
}

/// Ожидаемое проскальзывание в % при исполнении volume: насколько сдвинется средняя цена от mid.
/// buy=true: идём по asks вверх; buy=false: идём по bids вниз. 0 если mid<=0 или volume<=0.
pub fn expected_slippage_pct(
    buy: bool,
    bids: &[(f64, f64)],
    asks: &[(f64, f64)],
    mid: f64,
    volume: f64,
) -> f64 {
    if mid <= 0.0 || volume <= 0.0 {
        return 0.0;
    }
    if buy {
        let mut remaining = volume;
        let mut cost = 0.0;
        for &(px, sz) in asks.iter().filter(|(p, _)| *p >= mid) {
            let fill = remaining.min(sz);
            cost += fill * px;
            remaining -= fill;
            if remaining <= 0.0 {
                break;
            }
        }
        if cost <= 0.0 || volume <= 0.0 {
            return 0.0;
        }
        let avg_px = cost / volume;
        ((avg_px - mid) / mid) * 100.0
    } else {
        let mut remaining = volume;
        let mut cost = 0.0;
        let mut b: Vec<(f64, f64)> = bids
            .iter()
            .filter(|(p, _)| *p <= mid && *p > 0.0)
            .copied()
            .collect();
        b.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
        for (px, sz) in b {
            let fill = remaining.min(sz);
            cost += fill * px;
            remaining -= fill;
            if remaining <= 0.0 {
                break;
            }
        }
        if cost <= 0.0 || volume <= 0.0 {
            return 0.0;
        }
        let avg_px = cost / volume;
        ((mid - avg_px) / mid) * 100.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spread_pct_crossed_bbo_returns_zero() {
        assert!((spread_pct(100.05, 100.0) - 0.0).abs() < 1e-12);
        let ok = spread_pct(100.0, 100.05);
        assert!(ok > 0.0);
    }

    #[test]
    fn choose_spread_mid_falls_back_when_micro_far_from_book() {
        let bid = 2063.0;
        let ask = 2064.0;
        let book_mid = (bid + ask) / 2.0;
        let mp_bad = book_mid * 0.5;
        let m = choose_spread_mid_for_denominator(bid, ask, Some(mp_bad), 0.02).unwrap();
        assert!((m - book_mid).abs() < 1e-9);
        let mp_ok = book_mid * 1.005;
        let m2 = choose_spread_mid_for_denominator(bid, ask, Some(mp_ok), 0.02).unwrap();
        assert!((m2 - mp_ok).abs() < 1e-9);
    }
}
