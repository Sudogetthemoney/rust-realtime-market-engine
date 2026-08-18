//! Order Flow Imbalance (OFI) на каждом тике: сравнение изменений объёмов на Best Bid/Ask между обновлениями стакана.
//! Используется OfiCalculator (ofi.rs); здесь — контракт и обновление TickData для шардов стратегии.
//!
//! OFI обновляется при каждом OrderBookDelta (best_bid, best_ask); VPIN — при каждом Trade.
//! Результат (TickData) доступен в SymbolState.flow_metrics; при VPIN > threshold стратегия блокирует вход.
//! Этап 6: depth_volume_excluding_spoofing, fill_probability_ioc (Smart IOC).

use crate::market::spoofing::SpoofingTracker;
use crate::sentinel_types::TickData;

/// Собрать TickData из текущих значений OFI и VPIN (для записи в SymbolState.flow_metrics).
#[inline]
pub fn tick_data_from_flow(ofi_smoothed: f64, ofi_raw: f64, vpin: f64, ts_ms: u64) -> TickData {
    TickData {
        ofi_smoothed,
        ofi_raw,
        vpin,
        ts_ms,
    }
}

/// Проверка: блокировать ли вход из‑за токсичного потока (VPIN > threshold).
#[inline]
pub fn block_entry_vpin(vpin: f64, threshold: f64) -> bool {
    threshold > 0.0 && vpin > threshold
}

/// Этап 6: объём по топ-n уровням, исключая уровни, помеченные как спуфинг (отмена &lt; window_ms назад).
pub fn depth_volume_excluding_spoofing(
    bids: &[(f64, f64)],
    asks: &[(f64, f64)],
    now_ms: u64,
    tracker: &SpoofingTracker,
) -> (f64, f64) {
    let bid_vol: f64 = bids
        .iter()
        .filter(|(p, _)| !tracker.is_spoofed(true, *p, now_ms))
        .map(|(_, s)| s)
        .sum();
    let ask_vol: f64 = asks
        .iter()
        .filter(|(p, _)| !tracker.is_spoofed(false, *p, now_ms))
        .map(|(_, s)| s)
        .sum();
    (bid_vol, ask_vol)
}

/// Этап 6 Smart IOC: вероятность исполнения IOC по плотности стакана до limit_price.
/// long → считаем объём на ask от лучшего до limit_price; short → объём на bid от лучшего до limit_price.
/// Возвращает min(1.0, available_volume / contracts).
#[inline]
pub fn fill_probability_ioc(
    side_levels: &[(f64, f64)],
    limit_price: f64,
    is_buy: bool,
    contracts: f64,
) -> f64 {
    if contracts <= 0.0 {
        return 0.0;
    }
    let available: f64 = if is_buy {
        side_levels
            .iter()
            .take_while(|(p, _)| *p <= limit_price)
            .map(|(_, s)| s)
            .sum()
    } else {
        side_levels
            .iter()
            .take_while(|(p, _)| *p >= limit_price)
            .map(|(_, s)| s)
            .sum()
    };
    (available / contracts).min(1.0)
}
