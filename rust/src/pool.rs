//! Object pooling (ТЗ Sentinel 3.0, низкий приоритет): переиспользование буферов для стакана и тиков.

use std::sync::Mutex;

const MAX_POOLED: usize = 32;

/// Пул переиспользуемых Vec<T>. take() возвращает вектор из пула или новый; release(v) возвращает в пул.
pub struct VecPool<T> {
    stack: Mutex<Vec<Vec<T>>>,
    max_pooled: usize,
}

impl<T> Default for VecPool<T> {
    fn default() -> Self {
        Self {
            stack: Mutex::new(Vec::with_capacity(MAX_POOLED)),
            max_pooled: MAX_POOLED,
        }
    }
}

impl<T> VecPool<T> {
    pub fn new(max_pooled: usize) -> Self {
        Self {
            stack: Mutex::new(Vec::new()),
            max_pooled,
        }
    }

    /// Взять вектор из пула или создать новый.
    pub fn take(&self) -> Vec<T> {
        self.stack
            .lock()
            .ok()
            .and_then(|mut g| g.pop())
            .unwrap_or_else(Vec::new)
    }

    /// Вернуть вектор в пул (очищаем для переиспользования). Не возвращаем, если пул переполнен.
    pub fn release(&self, mut v: Vec<T>) {
        v.clear();
        if let Ok(mut g) = self.stack.lock() {
            if g.len() < self.max_pooled {
                g.push(v);
            }
        }
    }
}

/// Глобальный пул для уровней стакана (bids/asks). Использовать в горячем пути парсинга.
pub fn orderbook_levels_pool() -> &'static VecPool<(f64, f64)> {
    static POOL: std::sync::OnceLock<VecPool<(f64, f64)>> = std::sync::OnceLock::new();
    POOL.get_or_init(|| VecPool::new(MAX_POOLED))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_take_release() {
        let pool: VecPool<(f64, f64)> = VecPool::new(2);
        let v1 = pool.take();
        assert!(v1.is_empty());
        pool.release(vec![(1.0, 2.0), (3.0, 4.0)]);
        let v2 = pool.take();
        assert!(v2.is_empty());
        pool.release(v2);
    }
}
