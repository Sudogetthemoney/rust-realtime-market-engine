//! Optimistic Ledger (Shadow Accounting): локальный учёт доступной маржи без ожидания ответа API (400–1200 ms).
//!
//! Жизненный цикл:
//! - **reserve(notional)** при отправке открытия — уменьшает `available`.
//! - **register_pending** / **remove_pending** — учёт ордеров до филла из WS.
//! - **confirm_fill** — без изменения `available` (маржа уже уменьшена reserve; позиция «заняла» эквивалент).
//! - **release(notional)** при Cancel/Reject/Skipped/Ghost и при **полном закрытии позиции** (`PositionClosed`) — маржа снова в `available`.
//!
//! `available` при старте и из wallet WS — только с биржи / reconcile; не восстанавливать из stats_snapshot.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

const MICRO_SCALE: f64 = 1_000_000.0;

fn to_micro(v: f64) -> u64 {
    (v.max(0.0) * MICRO_SCALE).round() as u64
}

fn from_micro(v: u64) -> f64 {
    (v as f64) / MICRO_SCALE
}

/// P11: pending open (maker) с символом для REST-верификации ghost.
#[derive(Clone, Debug)]
pub struct PendingReserve {
    pub notional: f64,
    pub ts_sent_ms: u64,
    pub symbol: String,
    /// Strategy tag when known (e.g. `MOMENTUM_V3_LIMIT_PULLBACK`); diagnostics only.
    pub strategy: Option<String>,
    /// V3 `setup_id` when known; diagnostics only.
    pub setup_id: Option<String>,
}

/// Локальный учёт доступной маржи (atomic). Обновляется при отправке/Cancel/Reject/Fill.
/// Этап 2: pending_reserves — order_id → данные; при филле из WS снимаем; P11 — stale → `pop_stale_pending_for_verify`.
pub struct ShadowLedger {
    available_margin_micro: AtomicU64,
    /// order_id → pending
    pending_reserves: Mutex<HashMap<String, PendingReserve>>,
}

impl ShadowLedger {
    pub fn new(initial_available_usdt: f64) -> Self {
        Self {
            available_margin_micro: AtomicU64::new(to_micro(initial_available_usdt)),
            pending_reserves: Mutex::new(HashMap::new()),
        }
    }

    /// Установить доступную маржу (синхронизация с API при старте или периодически).
    pub fn set_available(&self, available_usdt: f64) {
        self.available_margin_micro
            .store(to_micro(available_usdt), Ordering::Relaxed);
    }

    /// Сумма notionals в pending (ордера отправлены, филла из WS ещё не было).
    pub fn pending_reserved_notional(&self) -> f64 {
        self.pending_reserves
            .lock()
            .map(|g| g.values().map(|p| p.notional).sum())
            .unwrap_or(0.0)
    }

    /// Число записей в pending (открытые лимиты до филла / ghost-verify).
    pub fn pending_reserve_entry_count(&self) -> usize {
        self.pending_reserves.lock().map(|g| g.len()).unwrap_or(0)
    }

    /// Есть ли незавершённый pending по символу (тот же формат `symbol`, что в `register_pending`).
    pub fn has_pending_reserve_for_symbol(&self, symbol: &str) -> bool {
        self.pending_reserves
            .lock()
            .map(|g| g.values().any(|p| p.symbol == symbol))
            .unwrap_or(false)
    }

    /// Первый wallet snapshot после reconnect Private WS: синхронизация с биржей без потери локальных pending.
    /// При ненулевом pending: `max(0, total_equity - pending)`; иначе — `exchange_available` (как в обычных wallet push).
    pub fn reconcile_after_ws_reconnect(&self, total_equity: f64, exchange_available: f64) {
        let pending = self.pending_reserved_notional();
        let v = if pending > 0.0 {
            (total_equity - pending).max(0.0)
        } else {
            exchange_available
        };
        self.set_available(v);
    }

    /// Текущая доступная маржа (USDT).
    pub fn available(&self) -> f64 {
        from_micro(self.available_margin_micro.load(Ordering::Relaxed))
    }

    /// Можно ли зарезервировать сумму (без изменения состояния).
    pub fn can_reserve(&self, notional_usdt: f64) -> bool {
        if notional_usdt <= 0.0 {
            return true;
        }
        let need = to_micro(notional_usdt);
        let cur = self.available_margin_micro.load(Ordering::Relaxed);
        need <= cur
    }

    /// Зарезервировать маржу при отправке ордера. Возвращает false, если недостаточно средств.
    pub fn reserve(&self, notional_usdt: f64) -> bool {
        if notional_usdt <= 0.0 {
            return true;
        }
        let need = to_micro(notional_usdt);
        let prev = self
            .available_margin_micro
            .fetch_sub(need, Ordering::AcqRel);
        if prev < need {
            self.available_margin_micro
                .fetch_add(need, Ordering::AcqRel);
            return false;
        }
        true
    }

    /// Вернуть маржу при Cancel / Reject / Expired.
    pub fn release(&self, notional_usdt: f64) {
        if notional_usdt <= 0.0 {
            return;
        }
        self.available_margin_micro
            .fetch_add(to_micro(notional_usdt), Ordering::AcqRel);
    }

    /// Подтвердить исполнение: не трогает `available` (уже уменьшено в `reserve`). Только симметрия / будущий аудит.
    #[inline]
    pub fn confirm_fill(&self, _notional_usdt: f64) {}

    /// Этап 2: зарегистрировать pending reserve после отправки OpenLimit (order_id получен с биржи). P11: `symbol` для ghost verify.
    pub fn register_pending(
        &self,
        order_id: &str,
        notional_usdt: f64,
        ts_sent_ms: u64,
        symbol: &str,
    ) {
        self.register_pending_meta(order_id, notional_usdt, ts_sent_ms, symbol, None, None);
    }

    /// Same as [`Self::register_pending`] with optional strategy / `setup_id` for ghost diagnostics.
    pub fn register_pending_meta(
        &self,
        order_id: &str,
        notional_usdt: f64,
        ts_sent_ms: u64,
        symbol: &str,
        strategy: Option<&str>,
        setup_id: Option<&str>,
    ) {
        if order_id.is_empty() || notional_usdt <= 0.0 {
            return;
        }
        if let Ok(mut g) = self.pending_reserves.lock() {
            g.insert(
                order_id.to_string(),
                PendingReserve {
                    notional: notional_usdt,
                    ts_sent_ms,
                    symbol: symbol.to_string(),
                    strategy: strategy.map(str::to_string),
                    setup_id: setup_id.map(str::to_string),
                },
            );
        }
    }

    /// Этап 2: при филле из WS execution — снять pending (резерв не возвращаем, позиция открыта).
    pub fn remove_pending(&self, order_id: &str) {
        if order_id.is_empty() {
            return;
        }
        if let Ok(mut g) = self.pending_reserves.lock() {
            g.remove(order_id);
        }
    }

    /// P11: убрать pending без вызова `release` (например после REST «filled» при ghost verify — WS догонит).
    #[inline]
    pub fn remove_pending_if_present(&self, order_id: &str) -> Option<PendingReserve> {
        if order_id.is_empty() {
            return None;
        }
        self.pending_reserves
            .lock()
            .ok()
            .and_then(|mut g| g.remove(order_id))
    }

    /// P11: ордера старше `timeout_ms` — снять с pending **без** освобождения маржи; верификация async.
    pub fn pop_stale_pending_for_verify(
        &self,
        now_ms: u64,
        timeout_ms: u64,
    ) -> Vec<(String, PendingReserve)> {
        let mut out = Vec::new();
        if let Ok(mut g) = self.pending_reserves.lock() {
            let keys: Vec<String> = g
                .iter()
                .filter(|(_, pr)| now_ms.saturating_sub(pr.ts_sent_ms) > timeout_ms)
                .map(|(k, _)| k.clone())
                .collect();
            for order_id in keys {
                if let Some(pr) = g.remove(&order_id) {
                    out.push((order_id, pr));
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shadow_ledger_reserve_release() {
        let led = ShadowLedger::new(10_000.0);
        assert!(led.available() >= 9_999.0 && led.available() <= 10_001.0);
        assert!(led.can_reserve(5_000.0));
        assert!(led.reserve(5_000.0));
        assert!(led.available() >= 4_999.0 && led.available() <= 5_001.0);
        assert!(!led.can_reserve(6_000.0));
        assert!(!led.reserve(6_000.0));
        led.release(5_000.0);
        assert!(led.available() >= 9_999.0 && led.available() <= 10_001.0);
    }

    #[test]
    fn shadow_ledger_set_available() {
        let led = ShadowLedger::new(0.0);
        led.set_available(1_000.0);
        assert!(led.can_reserve(1_000.0));
        assert!(!led.can_reserve(1_000.1));
    }

    #[test]
    fn reconcile_after_ws_reconnect_uses_equity_minus_pending() {
        let led = ShadowLedger::new(10_000.0);
        assert!(led.reserve(500.0));
        led.register_pending("oid1", 500.0, 1, "BTC/USDT:USDT");
        led.reconcile_after_ws_reconnect(9_500.0, 9_000.0);
        assert!(
            (led.available() - 9_000.0).abs() < 1.0,
            "{}",
            led.available()
        );
    }

    #[test]
    fn pending_reserve_counts_by_symbol() {
        let led = ShadowLedger::new(10_000.0);
        assert_eq!(led.pending_reserve_entry_count(), 0);
        assert!(!led.has_pending_reserve_for_symbol("ETH/USDT:USDT"));
        led.register_pending("o1", 100.0, 1, "BTC/USDT:USDT");
        led.register_pending("o2", 50.0, 1, "BTC/USDT:USDT");
        assert_eq!(led.pending_reserve_entry_count(), 2);
        assert!(led.has_pending_reserve_for_symbol("BTC/USDT:USDT"));
        assert!(!led.has_pending_reserve_for_symbol("ETH/USDT:USDT"));
    }

    #[test]
    fn reconcile_after_ws_reconnect_no_pending_uses_exchange_available() {
        let led = ShadowLedger::new(10_000.0);
        led.reconcile_after_ws_reconnect(9_500.0, 8_888.0);
        assert!((led.available() - 8_888.0).abs() < 0.01);
    }
}
