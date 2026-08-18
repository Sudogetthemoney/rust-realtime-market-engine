//! Инфраструктура низкой латентности: пулы объектов, zero-alloc контракты (P5.3).

pub mod object_pool;

pub use object_pool::{EventPool, PooledEvent, DEFAULT_MARKET_EVENT_POOL_CAPACITY};
