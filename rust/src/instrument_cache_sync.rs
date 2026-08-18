//! Lock-free кэш инструментов для горячего пути (Strategy, Sweeper).
//! Чтение — один atomic load + lookup в HashMap, без contention между шардами (в отличие от DashMap).

use std::collections::HashMap;
use std::sync::Arc;

use arc_swap::ArcSwap;

/// (ct_val, min_sz, lot_sz, max_order_qty, max_mkt_order_qty, tick_size, exchange_min_notional_usdt).
/// Последнее поле — `minNotionalValue` из Bybit `instruments-info` (0 если нет в ответе).
pub type InstrumentInfoRow = (f64, f64, f64, f64, f64, f64, f64);

/// Кэш инструмента. Обновляется при старте; в рантайме только чтение.
#[derive(Clone)]
pub struct InstrumentCacheSync(Arc<ArcSwap<Arc<HashMap<String, InstrumentInfoRow>>>>);

impl InstrumentCacheSync {
    pub fn new(map: HashMap<String, InstrumentInfoRow>) -> Self {
        Self(Arc::new(ArcSwap::from_pointee(Arc::new(map))))
    }

    /// Lock-free чтение (atomic load + hash lookup).
    #[inline]
    pub fn get(&self, symbol: &str) -> Option<InstrumentInfoRow> {
        self.0.load().get(symbol).copied()
    }

    pub fn len(&self) -> usize {
        self.0.load().len()
    }
}
