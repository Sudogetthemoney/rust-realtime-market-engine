//! P5.3: пул событий рынка — `crossbeam_queue::ArrayQueue` без блокировок, возврат слота в RAII (`Drop`).
//!
//! Горячий путь IO → Router → Strategy: [`crate::sentinel_types::MarketEventEnvelopeV2`] внутри [`PooledEvent`].
//! При пустом пуле [`EventPool::pull`] создаёт объект через [`Default`] (без heap внутри fixed-size полей).
//!
//! **P6:** `OrderCommand` / `GatewayResult` переведены на stack-буферы (`sentinel_types`). Опциональный пул результатов
//! (возврат слотов из Strategy) — см. `docs/P6_ZERO_ALLOC_ORDER_GATEWAY.md`.

use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use crossbeam_queue::ArrayQueue;
use once_cell::sync::Lazy;

use crate::sentinel_types::MarketEventEnvelopeV2;

/// Read-only fallback if `PooledEvent::event` is unexpectedly `None` (never on normal Ok-path after `pull`).
static POOLED_EVENT_DEREF_SENTINEL: Lazy<MarketEventEnvelopeV2> =
    Lazy::new(MarketEventEnvelopeV2::default);

/// Ёмкость пула по умолчанию (ТЗ P5.3). В production `main.rs` может задавать большее значение
/// (например `MARKET_SHARD_CHANNEL_CAPACITY`), согласованное с bounded crossbeam.
pub const DEFAULT_MARKET_EVENT_POOL_CAPACITY: usize = 1024;

#[derive(Clone)]
pub struct EventPool {
    queue: Arc<ArrayQueue<MarketEventEnvelopeV2>>,
}

impl EventPool {
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.max(1);
        let queue = Arc::new(ArrayQueue::new(cap));
        for _ in 0..cap {
            let _ = queue.push(MarketEventEnvelopeV2::default());
        }
        Self { queue }
    }

    /// Забрать слот из пула. Если пул опустошён (перегруз), создаётся новый envelope (cold path).
    #[inline]
    pub fn pull(&self) -> PooledEvent {
        let event = self.queue.pop().unwrap_or_default();
        PooledEvent {
            event: Some(event),
            queue: Arc::clone(&self.queue),
        }
    }

    #[inline]
    pub fn queue_capacity(&self) -> usize {
        self.queue.capacity()
    }
}

/// RAII: при `Drop` сброс полей и возврат в пул (повторное использование без аллокаций в горячем пути).
pub struct PooledEvent {
    event: Option<MarketEventEnvelopeV2>,
    queue: Arc<ArrayQueue<MarketEventEnvelopeV2>>,
}

impl Deref for PooledEvent {
    type Target = MarketEventEnvelopeV2;

    fn deref(&self) -> &Self::Target {
        match self.event.as_ref() {
            Some(e) => e,
            None => {
                tracing::warn!(
                    target: "object_pool",
                    "[OBJECT_POOL_MUTEX_POISONED] component=pooled_event action=use_sentinel_ref reason=mutex_poisoned function=deref"
                );
                &*POOLED_EVENT_DEREF_SENTINEL
            }
        }
    }
}

impl DerefMut for PooledEvent {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.event.get_or_insert_with(|| {
            tracing::warn!(
                target: "object_pool",
                "[OBJECT_POOL_MUTEX_POISONED] component=pooled_event action=insert_fresh_default reason=mutex_poisoned function=deref_mut"
            );
            MarketEventEnvelopeV2::default()
        })
    }
}

impl Drop for PooledEvent {
    fn drop(&mut self) {
        if let Some(mut ev) = self.event.take() {
            ev.reset_for_pool();
            // Если очередь переполнена (аномалия), объект отбрасываем — bounded канал обычно гарантирует обратный поток.
            let _ = self.queue.push(ev);
        }
    }
}
