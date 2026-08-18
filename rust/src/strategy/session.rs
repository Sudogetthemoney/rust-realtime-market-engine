//! P6-5: UTC session bucket + size multiplier + Asian session strategy toggles.

use crate::config::Config;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TradingSession {
    Asian,
    European,
    Us,
    Evening,
}

pub fn current_session(hour_utc: u8) -> TradingSession {
    match hour_utc {
        0..=7 => TradingSession::Asian,
        8..=12 => TradingSession::European,
        13..=20 => TradingSession::Us,
        _ => TradingSession::Evening,
    }
}

pub fn session_size_multiplier(session: TradingSession, config: &Config) -> f64 {
    match session {
        TradingSession::Asian => config.session_size_asian,
        TradingSession::European => config.session_size_eu,
        TradingSession::Us => config.session_size_us,
        TradingSession::Evening => config.session_size_evening,
    }
    .max(0.0)
}

pub fn session_strategy_allowed(strategy: &str, session: TradingSession, config: &Config) -> bool {
    match session {
        TradingSession::Asian => {
            let mom_blocked =
                strategy.contains("MOMENTUM") && config.session_asian_disable_momentum;
            !mom_blocked
        }
        _ => true,
    }
}
