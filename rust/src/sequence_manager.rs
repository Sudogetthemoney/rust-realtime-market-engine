//! SequenceManager — «контроллер полёта» для HFT-класса (TZ 5.1).
//!
//! Отслеживает crossSeq из Bybit V5 WebSocket execution и переключает режим работы
//! всей системы: NOMINAL / DEGRADED / CRITICAL.
//! **DEGRADED** — потеря WS / gap sequence / лаг: только блок новых входов, без Brake-Glass.
//! **CRITICAL** — явная проблема баланса/аудита или `set_critical`: разрешён Brake-Glass (принудительное закрытие).

use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};

/// Режим работы Ledger (3-level state machine).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum LedgerState {
    /// Все операции разрешены.
    Nominal = 0,
    /// Запрет на открытие позиций; закрытие/модификация разрешены (WS потерян, gap > 1, лаг).
    Degraded = 1,
    /// Реальная проблема баланса / явный аудит: Brake-Glass (принудительный выход по рынку).
    Critical = 2,
}

impl LedgerState {
    #[inline]
    pub fn from_u8(v: u8) -> Self {
        match v {
            1 => LedgerState::Degraded,
            2 => LedgerState::Critical,
            _ => LedgerState::Nominal,
        }
    }

    #[inline]
    pub fn as_u8(self) -> u8 {
        self as u8
    }

    /// Открытие новых позиций разрешено только в NOMINAL.
    #[inline]
    pub fn is_open_allowed(self) -> bool {
        matches!(self, LedgerState::Nominal)
    }
}

/// Контроллер последовательности и режима: crossSeq + NOMINAL/DEGRADED/CRITICAL.
/// Lock-free: только атомики. Вызывается из Gateway (next_sent_seq), bybit_private_ws (notify_exchange_seq),
/// main/IO (set_connection_lost → DEGRADED из NOMINAL).
pub struct SequenceManager {
    /// Локальный счётчик: инкремент при каждой отправке ордера (Gateway).
    last_sent_sequence_id: AtomicU64,
    /// Последний известный crossSeq с биржи (монотонно не убывает).
    last_seen_exchange_seq: AtomicU64,
    /// Текущий режим: 0 = Nominal, 1 = Degraded, 2 = Critical.
    state: AtomicU8,
}

impl SequenceManager {
    pub fn new() -> Self {
        Self {
            last_sent_sequence_id: AtomicU64::new(0),
            last_seen_exchange_seq: AtomicU64::new(0),
            state: AtomicU8::new(LedgerState::Nominal.as_u8()),
        }
    }

    /// Вызвать перед отправкой ордера на биржу (Gateway). Возвращает текущий sequence_id и инкрементирует счётчик.
    #[inline]
    pub fn next_sent_seq(&self) -> u64 {
        self.last_sent_sequence_id.fetch_add(1, Ordering::AcqRel)
    }

    /// Уведомить о получении crossSeq из WebSocket execution (Bybit V5).
    /// Политика: Gap = 1 допустимо (NOMINAL); Gap > 1 или Mismatch → DEGRADED.
    pub fn notify_exchange_seq(&self, cross_seq: u64) {
        let mut cur = self.last_seen_exchange_seq.load(Ordering::Acquire);
        loop {
            if cross_seq <= cur {
                break;
            }
            match self.last_seen_exchange_seq.compare_exchange_weak(
                cur,
                cross_seq,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(prev) => {
                    // Первый crossSeq после старта/reconnect: prev==0 — не считаем gap (иначе
                    // первый же execution с crossSeq≫0 даёт ложный gap и вечный DEGRADED → блок V3/V2 open).
                    if prev > 0 {
                        let gap = cross_seq.saturating_sub(prev);
                        if gap > 1 {
                            self.set_degraded();
                            tracing::warn!(
                                "[SEQUENCE] crossSeq gap {} (prev={}, cur={}) → DEGRADED",
                                gap,
                                prev,
                                cross_seq
                            );
                        }
                    }
                    break;
                }
                Err(e) => cur = e,
            }
        }
    }

    /// Текущий режим (без блокировок).
    #[inline]
    pub fn state(&self) -> LedgerState {
        LedgerState::from_u8(self.state.load(Ordering::Relaxed))
    }

    /// Открытие новых позиций разрешено только в NOMINAL.
    #[inline]
    pub fn is_open_allowed(&self) -> bool {
        self.state().is_open_allowed()
    }

    /// Переход в DEGRADED (Gap > 1, Mismatch или латентность > 150 мс — вызывается из стратегии/латентности отдельно).
    pub fn set_degraded(&self) {
        let prev = self
            .state
            .swap(LedgerState::Degraded.as_u8(), Ordering::Release);
        if prev != LedgerState::Degraded.as_u8() {
            tracing::warn!(target: "alerts", "[SEQUENCE] LedgerState → DEGRADED (no new opens)");
        }
    }

    /// Синоним политики «обрыв соединения» (см. `set_connection_lost`).
    #[inline]
    pub fn on_connection_lost(&self) {
        self.set_connection_lost();
    }

    /// Потеря private WS / heartbeat: **только NOMINAL → DEGRADED** (без Brake-Glass). Уже DEGRADED/CRITICAL не трогаем.
    pub fn set_connection_lost(&self) {
        loop {
            let cur = self.state.load(Ordering::Acquire);
            if cur != LedgerState::Nominal.as_u8() {
                return;
            }
            match self.state.compare_exchange(
                cur,
                LedgerState::Degraded.as_u8(),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    tracing::warn!(
                        target: "alerts",
                        "[SEQUENCE] LedgerState → DEGRADED (connection lost / heartbeat miss — no new opens, no brake-glass)"
                    );
                    return;
                }
                Err(c) if c == LedgerState::Nominal.as_u8() => continue,
                Err(_) => return,
            }
        }
    }

    /// Валидный wallet push после reconnect: **DEGRADED или CRITICAL → NOMINAL**.
    pub fn on_wallet_update_received(&self) {
        loop {
            let cur = self.state.load(Ordering::Acquire);
            if cur == LedgerState::Nominal.as_u8() {
                return;
            }
            if cur != LedgerState::Degraded.as_u8() && cur != LedgerState::Critical.as_u8() {
                return;
            }
            match self.state.compare_exchange(
                cur,
                LedgerState::Nominal.as_u8(),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    tracing::info!("[SEQUENCE] LedgerState → NOMINAL (wallet update received)");
                    return;
                }
                Err(c)
                    if c == LedgerState::Degraded.as_u8() || c == LedgerState::Critical.as_u8() =>
                {
                    continue;
                }
                Err(_) => return,
            }
        }
    }

    /// Явный переход в CRITICAL (баланс, латентность > порога Brake-Glass и т.п.).
    pub fn set_critical(&self) {
        let prev = self
            .state
            .swap(LedgerState::Critical.as_u8(), Ordering::Release);
        if prev != LedgerState::Critical.as_u8() {
            tracing::warn!(target: "alerts", "[SEQUENCE] LedgerState → CRITICAL");
        }
    }

    /// Восстановление в NOMINAL (ручной сброс или по таймеру при восстановлении лага/sequence).
    pub fn reset_nominal(&self) {
        let prev = self
            .state
            .swap(LedgerState::Nominal.as_u8(), Ordering::Release);
        if prev != LedgerState::Nominal.as_u8() {
            tracing::info!("[SEQUENCE] LedgerState → NOMINAL (recovery)");
        }
    }

    /// Для аудита: последний отправленный локальный sequence.
    #[inline]
    pub fn last_sent_seq(&self) -> u64 {
        self.last_sent_sequence_id.load(Ordering::Relaxed)
    }

    /// Для аудита: последний известный crossSeq с биржи.
    #[inline]
    pub fn last_seen_exchange_seq(&self) -> u64 {
        self.last_seen_exchange_seq.load(Ordering::Relaxed)
    }
}

impl Default for SequenceManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_nominal_allows_open() {
        let sm = SequenceManager::new();
        assert!(sm.is_open_allowed());
        assert_eq!(sm.state(), LedgerState::Nominal);
    }

    #[test]
    fn next_sent_seq_increments() {
        let sm = SequenceManager::new();
        assert_eq!(sm.next_sent_seq(), 0);
        assert_eq!(sm.next_sent_seq(), 1);
        assert_eq!(sm.last_sent_seq(), 2);
    }

    #[test]
    fn notify_exchange_seq_first_seen_never_degrades_on_jump_from_zero() {
        let sm = SequenceManager::new();
        sm.notify_exchange_seq(999_999);
        assert_eq!(sm.state(), LedgerState::Nominal);
        sm.notify_exchange_seq(1_000_000);
        assert_eq!(sm.state(), LedgerState::Nominal);
    }

    #[test]
    fn notify_exchange_seq_gap_one_stays_nominal() {
        let sm = SequenceManager::new();
        sm.next_sent_seq();
        sm.next_sent_seq();
        sm.notify_exchange_seq(1);
        assert_eq!(sm.state(), LedgerState::Nominal);
        sm.notify_exchange_seq(2);
        assert_eq!(sm.state(), LedgerState::Nominal);
    }

    #[test]
    fn notify_exchange_seq_gap_two_goes_degraded() {
        let sm = SequenceManager::new();
        sm.notify_exchange_seq(1);
        sm.notify_exchange_seq(3); // gap 2
        assert_eq!(sm.state(), LedgerState::Degraded);
        assert!(!sm.is_open_allowed());
    }

    #[test]
    fn set_connection_lost_nominal_to_degraded() {
        let sm = SequenceManager::new();
        sm.set_connection_lost();
        assert_eq!(sm.state(), LedgerState::Degraded);
        assert!(!sm.is_open_allowed());
    }

    #[test]
    fn set_connection_lost_ignores_when_already_critical() {
        let sm = SequenceManager::new();
        sm.set_critical();
        sm.set_connection_lost();
        assert_eq!(sm.state(), LedgerState::Critical);
    }

    #[test]
    fn wallet_update_restores_from_degraded() {
        let sm = SequenceManager::new();
        sm.set_connection_lost();
        assert_eq!(sm.state(), LedgerState::Degraded);
        sm.on_wallet_update_received();
        assert_eq!(sm.state(), LedgerState::Nominal);
        assert!(sm.is_open_allowed());
    }

    #[test]
    fn wallet_update_restores_from_critical() {
        let sm = SequenceManager::new();
        sm.set_critical();
        sm.on_wallet_update_received();
        assert_eq!(sm.state(), LedgerState::Nominal);
    }

    #[test]
    fn reset_nominal_restores_open() {
        let sm = SequenceManager::new();
        sm.set_degraded();
        assert!(!sm.is_open_allowed());
        sm.reset_nominal();
        assert!(sm.is_open_allowed());
        assert_eq!(sm.state(), LedgerState::Nominal);
    }
}
