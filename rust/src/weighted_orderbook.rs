//! V3.2 Phase 2: взвешенный стакан с aging по времени в стакане (защита от спуфинга).
//! Обновляется из WebSocket orderbook.50 (snapshot + delta); first_seen_ms задаётся при появлении уровня.
//! Этап 3 (L2 Microstructure): VOI (Velocity of Imbalance), Informed Flow, Absorption Depth.

use std::collections::HashMap;
use std::collections::VecDeque;

/// Уровень стакана: размер и время первого появления (для веса aging).
#[derive(Clone)]
struct Level {
    size: f64,
    first_seen_ms: i64,
}

/// Один отменённый уровень: (is_bid, price, volume_removed, ts_ms) для Anti-Spoofing (Этап 6).
pub type CancelRecord = (bool, f64, f64, i64);

/// Стакан с таймстампами по уровням. Обновляется из WS snapshot/delta.
pub struct WeightedOrderbook {
    bids: HashMap<String, Level>,
    asks: HashMap<String, Level>,
    /// Phase 5 Epic 5: объём снятия по последнему apply_delta (для Cancel Rate).
    last_volume_decrease: f64,
    /// Этап 6 Anti-Spoofing: отмены по уровням за последний apply_delta (is_bid, price, volume_removed, ts_ms).
    last_cancels: Vec<CancelRecord>,
}

fn price_key(p: f64) -> String {
    format!("{:.8}", p)
}

impl Default for WeightedOrderbook {
    fn default() -> Self {
        Self::new()
    }
}

impl WeightedOrderbook {
    pub fn new() -> Self {
        Self {
            bids: HashMap::new(),
            asks: HashMap::new(),
            last_volume_decrease: 0.0,
            last_cancels: Vec::new(),
        }
    }

    /// Полный сброс локального стакана (рассинхрон / BBO corruption).
    pub fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.last_volume_decrease = 0.0;
        self.last_cancels.clear();
    }

    /// Этап 6: забрать и очистить список отмен за последний apply_delta (для детекции спуфинга на уровнях 4–6).
    pub fn take_last_cancels(&mut self) -> Vec<CancelRecord> {
        std::mem::take(&mut self.last_cancels)
    }

    /// Объём уменьшения по стакану за последний apply_delta (для анти-спуфинга Cancel Rate).
    pub fn last_volume_decrease(&self) -> f64 {
        self.last_volume_decrease
    }

    /// Применить snapshot: полная замена стакана, все уровни получают first_seen = ts_ms.
    pub fn apply_snapshot(&mut self, bids: &[(f64, f64)], asks: &[(f64, f64)], ts_ms: i64) {
        let _ = ts_ms;
        self.last_volume_decrease = 0.0;
        self.last_cancels.clear();
        self.bids.clear();
        for (price, size) in bids {
            if *size > 0.0 {
                self.bids.insert(
                    price_key(*price),
                    Level {
                        size: *size,
                        first_seen_ms: ts_ms,
                    },
                );
            }
        }
        self.asks.clear();
        for (price, size) in asks {
            if *size > 0.0 {
                self.asks.insert(
                    price_key(*price),
                    Level {
                        size: *size,
                        first_seen_ms: ts_ms,
                    },
                );
            }
        }
    }

    /// Применить delta: обновить/вставить/удалить (size=0) уровни. Новые уровни получают first_seen = ts_ms.
    /// Phase 5: считаем last_volume_decrease (уменьшение объёма по уровням) для Cancel Rate.
    /// Этап 6: записываем каждую отмену в last_cancels (is_bid, price, volume_removed, ts_ms) для Anti-Spoofing.
    pub fn apply_delta(
        &mut self,
        bids_delta: &[(f64, f64)],
        asks_delta: &[(f64, f64)],
        ts_ms: i64,
    ) {
        self.last_cancels.clear();
        let mut decrease = 0.0_f64;
        let mut cancels = Vec::<CancelRecord>::new();
        for (price, size) in bids_delta {
            let k = price_key(*price);
            if *size <= 0.0 {
                if let Some(l) = self.bids.get(&k) {
                    decrease += l.size;
                    cancels.push((true, *price, l.size, ts_ms));
                }
                self.bids.remove(&k);
            } else {
                let old = self.bids.get(&k).map(|l| l.size).unwrap_or(0.0);
                if old > *size {
                    decrease += old - *size;
                    cancels.push((true, *price, old - *size, ts_ms));
                }
                self.bids
                    .entry(k)
                    .and_modify(|l| l.size = *size)
                    .or_insert(Level {
                        size: *size,
                        first_seen_ms: ts_ms,
                    });
            }
        }
        for (price, size) in asks_delta {
            let k = price_key(*price);
            if *size <= 0.0 {
                if let Some(l) = self.asks.get(&k) {
                    decrease += l.size;
                    cancels.push((false, *price, l.size, ts_ms));
                }
                self.asks.remove(&k);
            } else {
                let old = self.asks.get(&k).map(|l| l.size).unwrap_or(0.0);
                if old > *size {
                    decrease += old - *size;
                    cancels.push((false, *price, old - *size, ts_ms));
                }
                self.asks
                    .entry(k)
                    .and_modify(|l| l.size = *size)
                    .or_insert(Level {
                        size: *size,
                        first_seen_ms: ts_ms,
                    });
            }
        }
        self.last_cancels = cancels;
        self.last_volume_decrease = decrease;
    }

    /// (bids, asks) как (price, size, Option<first_seen_ms>) для совместимости.
    pub fn to_tuples(&self) -> (Vec<(f64, f64, Option<i64>)>, Vec<(f64, f64, Option<i64>)>) {
        let bids: Vec<(f64, f64, Option<i64>)> = self
            .bids
            .iter()
            .filter_map(|(k, l)| {
                k.parse::<f64>()
                    .ok()
                    .map(|p| (p, l.size, Some(l.first_seen_ms)))
            })
            .collect();
        let asks: Vec<(f64, f64, Option<i64>)> = self
            .asks
            .iter()
            .filter_map(|(k, l)| {
                k.parse::<f64>()
                    .ok()
                    .map(|p| (p, l.size, Some(l.first_seen_ms)))
            })
            .collect();
        (bids, asks)
    }

    /// Лучший bid (максимальная цена среди bid).
    pub fn best_bid(&self) -> f64 {
        self.bids
            .keys()
            .filter_map(|k| k.parse::<f64>().ok())
            .fold(0.0_f64, f64::max)
    }

    /// Лучший ask (минимальная цена среди ask). 0.0 если стакан пуст.
    pub fn best_ask(&self) -> f64 {
        let mut it = self.asks.keys().filter_map(|k| k.parse::<f64>().ok());
        it.next()
            .map(|first| it.fold(first, f64::min))
            .unwrap_or(0.0)
    }

    /// Объём на первых 3 уровнях (bid, ask) для Slippage Guard: не слать ордер, если стакан тоньше order_size*2.
    pub fn depth_top3_volume(&self) -> (f64, f64) {
        self.depth_volume_top_n(3)
    }

    /// 4.4 Impact: объём на первых n уровнях (bid, ask) для V-spread / Market Impact. (bid_vol, ask_vol).
    pub fn depth_volume_top_n(&self, n: usize) -> (f64, f64) {
        let (bids, asks) = self.top_n_levels(n);
        let bid_vol: f64 = bids.iter().map(|(_, s)| s).sum();
        let ask_vol: f64 = asks.iter().map(|(_, s)| s).sum();
        (bid_vol, ask_vol)
    }

    /// VBS (Volume Block Size): объём по блокам уровней 1–3, 4–5, 6–10 для Slippage Guard / спуфинг-детекции.
    /// Возвращает ((bid_1_3, bid_4_5, bid_6_10), (ask_1_3, ask_4_5, ask_6_10)).
    pub fn depth_volume_buckets_10(&self) -> ((f64, f64, f64), (f64, f64, f64)) {
        let (bids, asks) = self.top_n_levels(10);
        let bid_1_3: f64 = bids.iter().take(3).map(|(_, s)| s).sum();
        let bid_4_5: f64 = bids.iter().skip(3).take(2).map(|(_, s)| s).sum();
        let bid_6_10: f64 = bids.iter().skip(5).take(5).map(|(_, s)| s).sum();
        let ask_1_3: f64 = asks.iter().take(3).map(|(_, s)| s).sum();
        let ask_4_5: f64 = asks.iter().skip(3).take(2).map(|(_, s)| s).sum();
        let ask_6_10: f64 = asks.iter().skip(5).take(5).map(|(_, s)| s).sum();
        ((bid_1_3, bid_4_5, bid_6_10), (ask_1_3, ask_4_5, ask_6_10))
    }

    /// Этап 6: VBS до 20 уровней — блоки 1–5, 6–10, 11–20 для расширенного Slippage Guard.
    /// Возвращает ((bid_1_5, bid_6_10, bid_11_20), (ask_1_5, ask_6_10, ask_11_20)).
    pub fn depth_volume_buckets_20(&self) -> ((f64, f64, f64), (f64, f64, f64)) {
        let (bids, asks) = self.top_n_levels(20);
        let bid_1_5: f64 = bids.iter().take(5).map(|(_, s)| s).sum();
        let bid_6_10: f64 = bids.iter().skip(5).take(5).map(|(_, s)| s).sum();
        let bid_11_20: f64 = bids.iter().skip(10).take(10).map(|(_, s)| s).sum();
        let ask_1_5: f64 = asks.iter().take(5).map(|(_, s)| s).sum();
        let ask_6_10: f64 = asks.iter().skip(5).take(5).map(|(_, s)| s).sum();
        let ask_11_20: f64 = asks.iter().skip(10).take(10).map(|(_, s)| s).sum();
        (
            (bid_1_5, bid_6_10, bid_11_20),
            (ask_1_5, ask_6_10, ask_11_20),
        )
    }

    /// Топ-n уровней: bids по убыванию цены, asks по возрастанию. (price, size).
    pub fn top_n_levels(&self, n: usize) -> (Vec<(f64, f64)>, Vec<(f64, f64)>) {
        let mut bids: Vec<(f64, f64)> = self
            .bids
            .iter()
            .filter_map(|(k, l)| k.parse::<f64>().ok().map(|p| (p, l.size)))
            .collect();
        let mut asks: Vec<(f64, f64)> = self
            .asks
            .iter()
            .filter_map(|(k, l)| k.parse::<f64>().ok().map(|p| (p, l.size)))
            .collect();
        bids.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
        asks.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
        (
            bids.into_iter().take(n).collect(),
            asks.into_iter().take(n).collect(),
        )
    }

    /// Детекция gap: два соседних уровня с разрывом > gap_pct%.
    /// Возвращает (gap_start, gap_end, direction_long): gap в asks → true (LONG), gap в bids → false (SHORT).
    /// SL: LONG — ниже входа, SHORT — выше входа.
    pub fn detect_gap(&self, gap_pct: f64) -> Option<(f64, f64, bool)> {
        let threshold = gap_pct / 100.0;

        let (_, asks) = self.top_n_levels(50);
        for w in asks.windows(2) {
            let (p_lo, p_hi) = (w[0].0, w[1].0);
            if p_lo <= 0.0 {
                continue;
            }
            let ratio = (p_hi - p_lo) / p_lo;
            if ratio > threshold {
                return Some((p_lo, p_hi, true));
            }
        }

        let (bids, _) = self.top_n_levels(50);
        for w in bids.windows(2) {
            let (p_hi, p_lo) = (w[0].0, w[1].0);
            if p_lo <= 0.0 {
                continue;
            }
            let ratio = (p_hi - p_lo) / p_lo;
            if ratio > threshold {
                return Some((p_lo, p_hi, false));
            }
        }

        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Тест №2: apply_snapshot заполняет стакан; best_bid/best_ask и depth_top3_volume корректны.
    #[test]
    fn orderbook_apply_snapshot_and_depth() {
        let mut ob = WeightedOrderbook::new();
        let bids: Vec<(f64, f64)> = vec![(100.0, 10.0), (99.0, 5.0), (98.0, 3.0)];
        let asks: Vec<(f64, f64)> = vec![(101.0, 8.0), (102.0, 4.0), (103.0, 2.0)];
        ob.apply_snapshot(&bids, &asks, 1000);
        assert_eq!(ob.best_bid(), 100.0);
        assert_eq!(ob.best_ask(), 101.0);
        let (bid_vol, ask_vol) = ob.depth_top3_volume();
        assert_eq!(bid_vol, 18.0);
        assert_eq!(ask_vol, 14.0);
        let (b, a) = ob.depth_volume_top_n(2);
        assert_eq!(b, 15.0);
        assert_eq!(a, 12.0);
    }

    /// Тест №2: apply_delta обновляет/удаляет уровни; last_volume_decrease считается.
    #[test]
    fn orderbook_apply_delta() {
        let mut ob = WeightedOrderbook::new();
        ob.apply_snapshot(
            &[(100.0, 10.0), (99.0, 5.0)],
            &[(101.0, 8.0), (102.0, 4.0)],
            1000,
        );
        // Уменьшаем bid 100 с 10 до 7 — decrease += 3
        ob.apply_delta(&[(100.0, 7.0)], &[], 1001);
        assert_eq!(ob.best_bid(), 100.0);
        assert_eq!(ob.last_volume_decrease(), 3.0);
        // Удаляем уровень 99 (size=0)
        ob.apply_delta(&[(99.0, 0.0)], &[], 1002);
        assert_eq!(ob.best_bid(), 100.0);
        assert_eq!(ob.last_volume_decrease(), 5.0);
    }

    /// Тест №2: snapshot затем delta — итоговый стакан корректен.
    #[test]
    fn orderbook_snapshot_then_delta() {
        let mut ob = WeightedOrderbook::new();
        ob.apply_snapshot(
            &[(50000.0, 1.0), (49900.0, 2.0), (49800.0, 3.0)],
            &[(50100.0, 1.5), (50200.0, 2.5), (50300.0, 0.5)],
            0,
        );
        ob.apply_delta(&[(49700.0, 1.0)], &[(50400.0, 1.0)], 1);
        assert_eq!(ob.best_bid(), 50000.0);
        assert_eq!(ob.best_ask(), 50100.0);
        let (bid_vol, ask_vol) = ob.depth_top3_volume();
        assert_eq!(bid_vol, 6.0); // 1+2+3
        assert_eq!(ask_vol, 4.5); // 1.5+2.5+0.5
    }
}

/// Трекер стабильности ликвидности: возраст уровней стакана и история OBI для анти-спуфинга.
pub struct LiquidityStabilityTracker {
    bid_first_seen: HashMap<String, u64>,
    ask_first_seen: HashMap<String, u64>,
    obi_snapshots: VecDeque<(u64, f64)>,
}

impl LiquidityStabilityTracker {
    const OBI_SNAPSHOTS_CAP: usize = 64;

    pub fn new() -> Self {
        Self {
            bid_first_seen: HashMap::new(),
            ask_first_seen: HashMap::new(),
            obi_snapshots: VecDeque::new(),
        }
    }

    /// Вызывать при каждом apply_delta/apply_snapshot. Обновляет first_seen для уровней, пушит OBI.
    pub fn on_update(&mut self, bids: &[(f64, f64)], asks: &[(f64, f64)], ts_ms: u64, obi: f64) {
        for (price, size) in bids {
            let k = price_key(*price);
            if *size > 0.0 {
                self.bid_first_seen.entry(k).or_insert(ts_ms);
            } else {
                self.bid_first_seen.remove(&k);
            }
        }
        for (price, size) in asks {
            let k = price_key(*price);
            if *size > 0.0 {
                self.ask_first_seen.entry(k).or_insert(ts_ms);
            } else {
                self.ask_first_seen.remove(&k);
            }
        }
        self.obi_snapshots.push_back((ts_ms, obi));
        while self.obi_snapshots.len() > Self::OBI_SNAPSHOTS_CAP {
            self.obi_snapshots.pop_front();
        }
    }

    /// OBI был стабильным последние window_ms? (std_dev по снимкам в окне < min_stability)
    pub fn is_obi_stable(&self, window_ms: u64, min_stability: f64) -> bool {
        let now = self.obi_snapshots.back().map(|(t, _)| *t).unwrap_or(0);
        let cutoff = now.saturating_sub(window_ms);
        let values: Vec<f64> = self
            .obi_snapshots
            .iter()
            .filter(|(t, _)| *t >= cutoff)
            .map(|(_, v)| *v)
            .collect();
        if values.len() < 2 {
            return true;
        }
        let mean = values.iter().sum::<f64>() / values.len() as f64;
        let variance = values.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / values.len() as f64;
        let std_dev = variance.sqrt();
        std_dev < min_stability
    }

    /// Доля топ-N уровней bid/ask, существующих дольше threshold_ms (0.0..1.0).
    pub fn stable_liquidity_pct(
        &self,
        threshold_ms: u64,
        top_n: usize,
        current_bids: &[(f64, f64)],
        current_asks: &[(f64, f64)],
        now_ms: u64,
    ) -> f64 {
        let mut stable = 0u32;
        let mut total = 0u32;
        for (price, _) in current_bids.iter().take(top_n) {
            total += 1;
            if let Some(&first) = self.bid_first_seen.get(&price_key(*price)) {
                if now_ms.saturating_sub(first) >= threshold_ms {
                    stable += 1;
                }
            }
        }
        for (price, _) in current_asks.iter().take(top_n) {
            total += 1;
            if let Some(&first) = self.ask_first_seen.get(&price_key(*price)) {
                if now_ms.saturating_sub(first) >= threshold_ms {
                    stable += 1;
                }
            }
        }
        if total == 0 {
            return 1.0;
        }
        stable as f64 / total as f64
    }
}

impl Default for LiquidityStabilityTracker {
    fn default() -> Self {
        Self::new()
    }
}

/// Phase 5 Epic 5: трекер Cancel Rate — если за 500 мс снято >30% объёма без трейдов, считаем спуфинг.
#[derive(Clone, Debug, Default)]
pub struct CancelRateTracker {
    /// (ts_ms, volume_decrease, trade_volume) за окно 500 ms.
    window: VecDeque<(u64, f64, f64)>,
}

const CANCEL_RATE_WINDOW_MS: u64 = 500;

impl CancelRateTracker {
    pub fn new() -> Self {
        Self {
            window: VecDeque::new(),
        }
    }

    /// Учесть уменьшение объёма по стакану (delta).
    pub fn record_delta(&mut self, ts_ms: u64, volume_decrease: f64) {
        if volume_decrease > 0.0 {
            self.window.push_back((ts_ms, volume_decrease, 0.0));
        }
        self.prune(ts_ms);
    }

    /// Учесть объём сделки (MarketEvent::Trade).
    pub fn record_trade(&mut self, ts_ms: u64, volume: f64) {
        if volume > 0.0 {
            self.window.push_back((ts_ms, 0.0, volume));
        }
        self.prune(ts_ms);
    }

    fn prune(&mut self, now_ms: u64) {
        let cutoff = now_ms.saturating_sub(CANCEL_RATE_WINDOW_MS);
        while self
            .window
            .front()
            .map(|(t, _, _)| *t < cutoff)
            .unwrap_or(false)
        {
            self.window.pop_front();
        }
    }

    /// true если за последние 500 ms доля «снято без трейда» > threshold (0.55 = 55%).
    pub fn is_spoofing(&mut self, now_ms: u64, threshold: f64) -> bool {
        self.prune(now_ms);
        self.cancel_rate_after_prune() > threshold
    }

    fn cancel_rate_after_prune(&self) -> f64 {
        let (total_decrease, total_trade) = self
            .window
            .iter()
            .fold((0.0_f64, 0.0_f64), |(d, t), (_, dec, tr)| (d + dec, t + tr));
        if total_decrease <= 0.0 {
            return 0.0;
        }
        let total_activity = total_decrease + total_trade;
        if total_activity > 0.0 {
            (1.0 - (total_trade / total_activity)).clamp(0.0, 1.0)
        } else {
            1.0
        }
    }

    /// P5: доля отменённого объёма без сделок в окне 500 ms [0, 1] (без мутации — для чтения из `&SymbolState`).
    pub fn cancel_rate(&self, now_ms: u64) -> f64 {
        let cutoff = now_ms.saturating_sub(CANCEL_RATE_WINDOW_MS);
        let (total_decrease, total_trade) = self
            .window
            .iter()
            .filter(|(t, _, _)| *t >= cutoff)
            .fold((0.0_f64, 0.0_f64), |(d, t), (_, dec, tr)| (d + dec, t + tr));
        if total_decrease <= 0.0 {
            return 0.0;
        }
        let total_activity = total_decrease + total_trade;
        if total_activity > 0.0 {
            (1.0 - (total_trade / total_activity)).clamp(0.0, 1.0)
        } else {
            1.0
        }
    }
}

// --- Этап 3: Queue Position & Informed Flow (L2 Microstructure) ---

/// Velocity of Imbalance: производная OBI по времени за окно 100–500 ms (dOBI/dt, условно в 1/с).
pub struct VelocityOfImbalance {
    history: VecDeque<(u64, f64)>,
    window_ms: u64,
    cap: usize,
}

impl VelocityOfImbalance {
    pub fn new(window_ms: u64) -> Self {
        Self {
            history: VecDeque::with_capacity(128),
            window_ms: window_ms.clamp(100, 500),
            cap: 128,
        }
    }

    /// Добавить снимок OBI (вызывать после stable_obi.compute).
    pub fn push(&mut self, ts_ms: u64, obi: f64) {
        self.history.push_back((ts_ms, obi));
        while self.history.len() > self.cap {
            self.history.pop_front();
        }
    }

    /// Производная OBI по времени за последние window_ms.
    /// Возвращает (obi_new - obi_old) / (dt_sec), т.е. условные «единицы OBI в секунду»; None если данных мало.
    pub fn voi(&self, now_ms: u64) -> Option<f64> {
        let cutoff = now_ms.saturating_sub(self.window_ms);
        let in_window: Vec<(u64, f64)> = self
            .history
            .iter()
            .filter(|(t, _)| *t >= cutoff)
            .copied()
            .collect();
        if in_window.len() < 2 {
            return None;
        }
        let (t0, obi0) = in_window.first().copied()?;
        let (t1, obi1) = in_window.last().copied()?;
        let dt_ms = t1.saturating_sub(t0);
        if dt_ms == 0 {
            return None;
        }
        let dt_sec = dt_ms as f64 / 1000.0;
        Some((obi1 - obi0) / dt_sec)
    }
}

impl Default for VelocityOfImbalance {
    fn default() -> Self {
        Self::new(300)
    }
}

/// Cancel-on-Informed-Flow: порог = mean + 3*STD объёма «тика» (потребление на Best Bid за тик).
/// Если агрессивные продажи в Best Bid (объём за окно) превышают порог — Immediate Cancel для Buy Maker.
pub struct InformedFlowTracker {
    /// (ts_ms, volume_removed_at_best_bid) за каждый тик стакана.
    samples: VecDeque<(u64, f64)>,
    /// Окно для «текущего» informed (мс).
    short_window_ms: u64,
    /// Окно для калибровки mean/std (мс).
    long_window_ms: u64,
    cap: usize,
}

impl InformedFlowTracker {
    pub fn new(short_window_ms: u64, long_window_ms: u64) -> Self {
        Self {
            samples: VecDeque::with_capacity(256),
            short_window_ms: short_window_ms.min(500),
            long_window_ms: long_window_ms.max(5000),
            cap: 512,
        }
    }

    /// Учесть объём, снятый с Best Bid за последний тик (из last_cancels: is_bid && price == best_bid).
    pub fn record_best_bid_consumption(&mut self, ts_ms: u64, volume: f64) {
        self.samples.push_back((ts_ms, volume));
        while self.samples.len() > self.cap {
            self.samples.pop_front();
        }
    }

    /// true если текущий «informed» (средний объём за short_window на тик) > mean_long + 3*std_long.
    pub fn should_cancel_buy_maker(&self, now_ms: u64) -> bool {
        let long_cutoff = now_ms.saturating_sub(self.long_window_ms);
        let long_samples: Vec<f64> = self
            .samples
            .iter()
            .filter(|(t, _)| *t >= long_cutoff)
            .map(|(_, v)| *v)
            .collect();
        if long_samples.len() < 5 {
            return false;
        }
        let mean: f64 = long_samples.iter().sum::<f64>() / long_samples.len() as f64;
        let variance = long_samples.iter().map(|v| (v - mean).powi(2)).sum::<f64>()
            / long_samples.len() as f64;
        let std = variance.sqrt().max(1e-12);

        let short_cutoff = now_ms.saturating_sub(self.short_window_ms);
        let short_volumes: Vec<f64> = self
            .samples
            .iter()
            .filter(|(t, _)| *t >= short_cutoff)
            .map(|(_, v)| *v)
            .collect();
        if short_volumes.is_empty() {
            return false;
        }
        let avg_in_short = short_volumes.iter().sum::<f64>() / short_volumes.len() as f64;
        avg_in_short > mean + 3.0 * std
    }
}

impl Default for InformedFlowTracker {
    fn default() -> Self {
        Self::new(300, 30_000)
    }
}

/// Оценка «глубины поглощения»: если Best Bid тает быстрее, чем за cancel_rtt_ms можно отменить ордер — снять заранее.
pub struct AbsorptionDepthTracker {
    /// (ts_ms, best_bid_volume) после каждого обновления стакана.
    history: VecDeque<(u64, f64)>,
    cap: usize,
}

impl AbsorptionDepthTracker {
    pub fn new() -> Self {
        Self {
            history: VecDeque::with_capacity(64),
            cap: 64,
        }
    }

    pub fn push(&mut self, ts_ms: u64, best_bid_volume: f64) {
        self.history.push_back((ts_ms, best_bid_volume));
        while self.history.len() > self.cap {
            self.history.pop_front();
        }
    }

    /// Скорость уменьшения объёма на Best Bid (контрактов/мс). Оценка по последним точкам (линейная регрессия по паре).
    fn depletion_rate_contracts_per_ms(&self, now_ms: u64, lookback_ms: u64) -> Option<f64> {
        let cutoff = now_ms.saturating_sub(lookback_ms);
        let points: Vec<(u64, f64)> = self
            .history
            .iter()
            .filter(|(t, _)| *t >= cutoff)
            .copied()
            .collect();
        if points.len() < 2 {
            return None;
        }
        let mut total_dt = 0u64;
        let mut total_dv = 0.0_f64;
        let mut count = 0usize;
        for w in points.windows(2) {
            let (t0, v0) = w[0];
            let (t1, v1) = w[1];
            let dt = t1.saturating_sub(t0);
            if dt == 0 {
                continue;
            }
            if v1 < v0 {
                total_dt += dt;
                total_dv += v0 - v1;
                count += 1;
            }
        }
        if count == 0 || total_dt == 0 {
            return None;
        }
        Some(total_dv / total_dt as f64)
    }

    /// true если текущий объём на Best Bid будет «съеден» быстрее, чем cancel_rtt_ms (ордер надо снять заранее).
    pub fn should_cancel_before_hit(
        &self,
        now_ms: u64,
        cancel_rtt_ms: u64,
        lookback_ms: u64,
    ) -> bool {
        if cancel_rtt_ms == 0 {
            return false;
        }
        let current_vol = self.history.back().map(|(_, v)| *v).unwrap_or(0.0);
        if current_vol <= 0.0 {
            return false;
        }
        let rate = self.depletion_rate_contracts_per_ms(now_ms, lookback_ms);
        let Some(rate) = rate else { return false };
        if rate <= 0.0 {
            return false;
        }
        let time_to_deplete_ms = current_vol / rate;
        time_to_deplete_ms < cancel_rtt_ms as f64
    }
}

impl Default for AbsorptionDepthTracker {
    fn default() -> Self {
        Self::new()
    }
}
