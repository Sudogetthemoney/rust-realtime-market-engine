//! Local OHLCV Builder: сбор 1m свечей из потока publicTrade (Event-Driven Clock).
//! Закрытие свечи по первому тику, чей ts_ms (время биржи) перешагнул границу минуты.
//! При старте (один раз): опционально `seed_1m_from_rest_rows` — последние **закрытые** 1m с публичного REST,
//! чтобы MOMENTUM_V2 не ждал накопления 21+ минут только из тиков; дальше — только тики.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use crate::lifecycle;

const ATR_PERIOD: usize = 14;
const MAX_CANDLES: usize = 288;

/// Одна завершённая 1m свеча (O,H,L,C,V).
#[derive(Clone, Debug)]
pub struct Candle1m {
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    /// Время закрытия (граница минуты по бирже, ms).
    pub close_ts_ms: u64,
}

/// Состояние по одному символу: текущая незакрытая минута + история 1m.
struct SymbolOhlcvState {
    /// Текущая минута: (open, high, low, close, volume). None до первого тика.
    current: Option<(f64, f64, f64, f64, f64)>,
    /// Граница текущей минуты по бирже (ms). Свеча закрывается при первом тике с ts_ms >= next_boundary_ms.
    next_boundary_ms: u64,
    /// Завершённые 1m свечи (новые в конце).
    completed: Vec<Candle1m>,
}

impl SymbolOhlcvState {
    fn new() -> Self {
        Self {
            current: None,
            next_boundary_ms: 0,
            completed: Vec::with_capacity(MAX_CANDLES),
        }
    }

    /// Заполнить историю закрытых 1m из REST kline: `[start_ts_ms, o, h, l, c, vol]` по возрастанию времени.
    /// Пропускает незавершённую текущую минуту (`start_ts + 60s > now_ms`). Сбрасывает `current`.
    fn seed_completed_1m_from_rows(&mut self, rows: &[Vec<f64>], now_ms: u64) -> usize {
        const MINUTE_MS: u64 = 60_000;
        self.current = None;
        self.completed.clear();
        let mut n = 0usize;
        for row in rows {
            if row.len() < 6 {
                continue;
            }
            let start_ts = row[0].max(0.0).round() as u64;
            if start_ts.saturating_add(MINUTE_MS) > now_ms {
                continue;
            }
            let open = row[1];
            let high = row[2];
            let low = row[3];
            let close = row[4];
            let vol = row[5];
            if !open.is_finite() || !high.is_finite() || !low.is_finite() || !close.is_finite() {
                continue;
            }
            self.completed.push(Candle1m {
                open,
                high,
                low,
                close,
                volume: if vol.is_finite() { vol } else { 0.0 },
                close_ts_ms: start_ts,
            });
            n += 1;
        }
        while self.completed.len() > MAX_CANDLES {
            self.completed.remove(0);
        }
        self.next_boundary_ms = (now_ms / MINUTE_MS + 1) * MINUTE_MS;
        n
    }

    /// Обновить по тику. `(minute_just_closed, atr_sma)`: закрытие минуты независимо от ATR (раньше ATR молчал <15 свечей и стратегия не получала 1m close).
    fn push_trade(&mut self, price: f64, size: f64, ts_ms: u64) -> (bool, Option<(f64, f64, f64)>) {
        let minute_ms = 60_000;
        if self.next_boundary_ms == 0 {
            self.next_boundary_ms = (ts_ms / minute_ms + 1) * minute_ms;
        }
        if ts_ms >= self.next_boundary_ms {
            let mut closed_minute = false;
            if let Some((o, h, l, c, v)) = self.current.take() {
                let candle = Candle1m {
                    open: o,
                    high: h,
                    low: l,
                    close: c,
                    volume: v,
                    close_ts_ms: self.next_boundary_ms - minute_ms,
                };
                self.completed.push(candle);
                if self.completed.len() > MAX_CANDLES {
                    self.completed.remove(0);
                }
                closed_minute = true;
            }
            self.next_boundary_ms = (ts_ms / minute_ms + 1) * minute_ms;
            self.current = Some((price, price, price, price, size));
            let atr_sma = if closed_minute {
                self.calc_atr_sma()
            } else {
                None
            };
            return (closed_minute, atr_sma);
        }
        if let Some((_o, h, l, _c, v)) = &mut self.current {
            *h = (*h).max(price);
            *l = (*l).min(price);
            *_c = price;
            *v += size;
        } else {
            self.current = Some((price, price, price, price, size));
        }
        (false, None)
    }

    fn calc_atr_sma(&self) -> Option<(f64, f64, f64)> {
        if self.completed.len() < ATR_PERIOD + 1 {
            return None;
        }
        let n = self.completed.len();
        let start = n.saturating_sub(ATR_PERIOD + 1);
        let highs: Vec<f64> = self.completed[start..].iter().map(|c| c.high).collect();
        let lows: Vec<f64> = self.completed[start..].iter().map(|c| c.low).collect();
        let closes: Vec<f64> = self.completed[start..].iter().map(|c| c.close).collect();
        let atr = lifecycle::atr(&highs, &lows, &closes, ATR_PERIOD);
        if atr <= 0.0 {
            return None;
        }
        let sma_short = closes.iter().rev().take(5).sum::<f64>() / 5.0_f64.min(closes.len() as f64);
        let sma_long =
            closes.iter().rev().take(20).sum::<f64>() / 20.0_f64.min(closes.len() as f64);
        Some((atr, sma_short, sma_long))
    }

    fn last_atr(&self) -> Option<f64> {
        if self.completed.len() < ATR_PERIOD + 1 {
            return None;
        }
        let n = self.completed.len();
        let start = n.saturating_sub(ATR_PERIOD + 1);
        let highs: Vec<f64> = self.completed[start..].iter().map(|c| c.high).collect();
        let lows: Vec<f64> = self.completed[start..].iter().map(|c| c.low).collect();
        let closes: Vec<f64> = self.completed[start..].iter().map(|c| c.close).collect();
        let atr = lifecycle::atr(&highs, &lows, &closes, ATR_PERIOD);
        if atr > 0.0 {
            Some(atr)
        } else {
            None
        }
    }

    /// Последние N завершённых свечей в формате [ts, o, h, l, c, vol] (совместимо с Bybit kline).
    fn get_ohlcv_rows(&self, min_count: usize) -> Option<Vec<Vec<f64>>> {
        if self.completed.len() < min_count {
            return None;
        }
        let start = self.completed.len().saturating_sub(min_count);
        let rows: Vec<Vec<f64>> = self.completed[start..]
            .iter()
            .map(|c| {
                vec![
                    c.close_ts_ms as f64,
                    c.open,
                    c.high,
                    c.low,
                    c.close,
                    c.volume,
                ]
            })
            .collect();
        Some(rows)
    }

    /// SMA(5) и SMA(20) по close последних свечей. Для тренд-фильтра без REST.
    fn get_sma(&self) -> Option<(f64, f64)> {
        if self.completed.len() < 20 {
            return None;
        }
        let closes: Vec<f64> = self.completed.iter().map(|c| c.close).collect();
        let n = closes.len();
        let s5 = closes[n.saturating_sub(5)..].iter().sum::<f64>() / 5.0_f64.min(n as f64);
        let s20 = closes[n.saturating_sub(20)..].iter().sum::<f64>() / 20.0_f64.min(n as f64);
        Some((s5, s20))
    }

    /// Последние `n` завершённых свечей: [close_ts_ms, o, h, l, c, vol].
    fn get_last_rows(&self, n: usize) -> Option<Vec<Vec<f64>>> {
        if self.completed.is_empty() || n == 0 {
            return None;
        }
        let take = n.min(self.completed.len());
        let start = self.completed.len().saturating_sub(take);
        let rows: Vec<Vec<f64>> = self.completed[start..]
            .iter()
            .map(|c| {
                vec![
                    c.close_ts_ms as f64,
                    c.open,
                    c.high,
                    c.low,
                    c.close,
                    c.volume,
                ]
            })
            .collect();
        Some(rows)
    }
}

/// Локальная сборка 1m свечей из потока Trade; Event-Driven Clock по ts_ms биржи.
pub struct LocalOhlcvBuilder {
    state: Arc<RwLock<HashMap<String, SymbolOhlcvState>>>,
}

impl LocalOhlcvBuilder {
    pub fn new() -> Self {
        Self {
            state: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Добавить тик. `(minute_just_closed, atr_sma_opt)` — закрытие 1m и опционально ATR/SMA при ≥15 свечах.
    pub fn push_trade(
        &self,
        symbol: &str,
        price: f64,
        size: f64,
        ts_ms: u64,
    ) -> Option<(bool, Option<(f64, f64, f64)>)> {
        let mut guard = self.state.write().ok()?;
        let st = guard
            .entry(symbol.to_string())
            .or_insert_with(SymbolOhlcvState::new);
        Some(st.push_trade(price, size, ts_ms))
    }

    /// Старт: подставить закрытые 1m из `fetch_ohlcv(..., "1m", limit)` (формат строк как у BybitClient).
    /// `now_ms` — wall-clock UTC ms для отсечения открытой свечи.
    pub fn seed_1m_from_rest_rows(&self, symbol: &str, rows: &[Vec<f64>], now_ms: u64) -> usize {
        let mut guard = match self.state.write() {
            Ok(g) => g,
            Err(_) => return 0,
        };
        let st = guard
            .entry(symbol.to_string())
            .or_insert_with(SymbolOhlcvState::new);
        st.seed_completed_1m_from_rows(rows, now_ms)
    }

    /// Текущий локальный ATR по символу (из последних 14 завершённых 1m свечей).
    pub fn get_atr(&self, symbol: &str) -> Option<f64> {
        let guard = self.state.read().ok()?;
        guard.get(symbol).and_then(|st| st.last_atr())
    }

    /// Завершённые 1m свечи в формате [ts, o, h, l, c, vol] для absorption_sl_tp_from_candles.
    /// None если по символу меньше min_count свечей (стратегия не использует REST 1m при наличии local).
    pub fn get_ohlcv_1m(&self, symbol: &str, min_count: usize) -> Option<Vec<Vec<f64>>> {
        let guard = self.state.read().ok()?;
        guard
            .get(symbol)
            .and_then(|st| st.get_ohlcv_rows(min_count))
    }

    /// SMA(5), SMA(20) по символу для тренд-фильтра из локального агрегатора.
    pub fn get_sma(&self, symbol: &str) -> Option<(f64, f64)> {
        let guard = self.state.read().ok()?;
        guard.get(symbol).and_then(|st| st.get_sma())
    }

    /// P6-2: до `n` последних закрытых 1m свечей в формате kline (ts, o, h, l, c, v).
    pub fn get_last_n_candles(&self, symbol: &str, n: usize) -> Option<Vec<Vec<f64>>> {
        let guard = self.state.read().ok()?;
        guard.get(symbol).and_then(|st| st.get_last_rows(n))
    }
}

impl Default for LocalOhlcvBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod local_ohlcv_seed_tests {
    use super::LocalOhlcvBuilder;

    #[test]
    fn seed_empty_rows_yields_zero_bars() {
        let b = LocalOhlcvBuilder::new();
        let now = 1_764_000_000_000u64;
        assert_eq!(b.seed_1m_from_rest_rows("BTC/USDT:USDT", &[], now), 0);
    }

    #[test]
    fn seed_thirty_closed_bars_exposes_same_storage_via_get_last_n() {
        let minute = 60_000u64;
        let now_ms = 1_764_000_000_000u64;
        let base = now_ms.saturating_sub(45 * minute);
        let rows: Vec<Vec<f64>> = (0..30)
            .map(|i| {
                let t = base + i * minute;
                vec![t as f64, 100.0, 101.0, 99.0, 100.5, 10.0 + i as f64]
            })
            .collect();
        let b = LocalOhlcvBuilder::new();
        let n = b.seed_1m_from_rest_rows("BTC/USDT:USDT", &rows, now_ms);
        assert_eq!(n, 30);
        let got = b
            .get_last_n_candles("BTC/USDT:USDT", 240)
            .expect("last candles");
        assert_eq!(got.len(), 30);
        assert!(got.len() >= 21);
    }
}
