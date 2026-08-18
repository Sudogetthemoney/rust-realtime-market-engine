//! Закрепление потоков за ядрами CPU (CPU Affinity) для критических зон Sentinel.
//!
//! Рекомендуемая схема (8 ядер): Gateway = Core 1, Strategy = Core 2, IO = Core 3.
//! Приоритет (Nice) задаётся снаружи: taskset + nice или isolcpus в GRUB.

use tracing;

/// Закрепляет текущий поток за ядром с индексом `core_id` (0-based).
/// Вызывать в начале run_gateway_thread / run_strategy_thread / run_io_thread.
/// Если закрепление недоступно или core_id вне диапазона — логирует и выходит без паники.
pub fn pin_current_thread_to_core(core_id: usize) {
    let core_ids = match core_affinity::get_core_ids() {
        Some(ids) if !ids.is_empty() => ids,
        _ => {
            tracing::debug!("[THREAD_AFFINITY] get_core_ids failed or empty, skip pinning");
            return;
        }
    };
    let Some(core) = core_ids.get(core_id) else {
        tracing::warn!(
            "[THREAD_AFFINITY] core_id={} out of range (max {}), skip pinning",
            core_id,
            core_ids.len().saturating_sub(1)
        );
        return;
    };
    if core_affinity::set_for_current(*core) {
        tracing::info!(
            "[THREAD_AFFINITY] current thread pinned to core {}",
            core_id
        );
    } else {
        tracing::warn!("[THREAD_AFFINITY] set_for_current(core {}) failed", core_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pin_does_not_panic() {
        pin_current_thread_to_core(0);
    }
}
