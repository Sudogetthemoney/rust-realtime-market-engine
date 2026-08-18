//! §4 Circuit Breaker, leverage.
//! Порог daily_pct_limit задаётся в процентах со знаком: -3.0 = сработать при просадке 3%.
//! High-water mark: считаем просадку от максимума сессии, чтобы избежать ложных срабатываний
//! при колебаниях totalEquity (MTM позиций).

pub mod sweeper;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::RwLock;

pub struct CircuitBreaker {
    session_equity: f64,
    high_water: RwLock<f64>,
    triggered: AtomicBool,
    daily_pct_limit: f64,
}

impl CircuitBreaker {
    pub fn new(session_equity: f64, daily_pct_limit: f64) -> Self {
        Self {
            session_equity,
            high_water: RwLock::new(session_equity),
            triggered: AtomicBool::new(false),
            daily_pct_limit,
        }
    }

    pub fn triggered(&self) -> bool {
        self.triggered.load(Ordering::Relaxed)
    }

    pub fn initial_equity(&self) -> f64 {
        self.session_equity
    }

    /// Возвращает true если сработал (надо остановиться и закрыть позиции).
    /// Просадка считается от high-water mark (максимум equity за сессию), а не от initial,
    /// чтобы избежать ложных срабатываний при колебаниях MTM.
    /// daily_pct_limit >= 0 отключает CB (никогда не срабатывает).
    pub fn update(&self, current_equity: f64) -> bool {
        if self.triggered.load(Ordering::Relaxed) {
            return true;
        }
        if self.daily_pct_limit >= 0.0 {
            return false; // CB отключён (DAILY_CIRCUIT_BREAKER_PCT=0)
        }
        if self.session_equity <= 0.0 {
            return false;
        }
        // Обновляем high-water: максимум из того, что видели
        let reference = {
            let mut hw = match self.high_water.write() {
                Ok(g) => g,
                Err(poisoned) => {
                    tracing::warn!(
                        target: "risk",
                        "[CIRCUIT_BREAKER_RWLOCK_POISONED] component=high_water action=use_poisoned_state function=update"
                    );
                    poisoned.into_inner()
                }
            };
            *hw = (*hw).max(current_equity);
            *hw
        };
        let pct = (current_equity - reference) / reference * 100.0;
        if pct <= self.daily_pct_limit {
            tracing::error!(
                "Circuit Breaker: drawdown={:.2}% <= limit={:.2}% (current={:.2} high_water={:.2})",
                pct,
                self.daily_pct_limit,
                current_equity,
                reference
            );
            self.triggered.store(true, Ordering::Relaxed);
            true
        } else {
            false
        }
    }
}

#[inline]
pub fn max_leverage(is_btc_eth: bool, btc_eth_max: i32, alts_max: i32) -> i32 {
    if is_btc_eth {
        btc_eth_max
    } else {
        alts_max
    }
}
