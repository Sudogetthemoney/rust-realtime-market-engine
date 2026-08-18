//! Выбор режима исполнения: Maker (лимит в стакан) или IOC (Limit IOC) в зависимости от режима и ликвидности.

/// Режим исполнения входа.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionMode {
    /// Лимитный ордер в стакан (GTC), ожидание исполнения или отмена по таймауту.
    Maker,
    /// Limit IOC: исполнить по лимиту сразу или отменить (без taker-комиссии маркета).
    IOC,
}

/// Выбирает режим входа: Maker или IOC.
/// - regime_high_vol: высокая волатильность (ATR) → предпочтение IOC.
/// - force_ioc: принудительный IOC (например, после latency kill-switch).
/// - depth_ok: глубина стакана достаточна для Maker.
/// - impact_ok: оценка проскальзывания в норме.
/// - use_maker: стратегия разрешает Maker (например, ABSORPTION).
/// - impact_force_ioc: конфиг — при плохом impact принудительно IOC.
/// Возвращает None, если вход не разрешён (например, depth/impact плохие и force_ioc=false).
pub fn choose_execution_mode(
    regime_high_vol: bool,
    force_ioc: bool,
    depth_ok: bool,
    impact_ok: bool,
    use_maker: bool,
    impact_force_ioc: bool,
) -> Option<ExecutionMode> {
    if force_ioc || regime_high_vol || impact_force_ioc || !impact_ok {
        return Some(ExecutionMode::IOC);
    }
    if use_maker && depth_ok {
        return Some(ExecutionMode::Maker);
    }
    if depth_ok && impact_ok {
        return Some(ExecutionMode::IOC);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn force_ioc_returns_ioc() {
        let mode = choose_execution_mode(true, true, true, true, true, false);
        assert_eq!(mode, Some(ExecutionMode::IOC));
    }

    #[test]
    fn use_maker_depth_ok_returns_maker() {
        let mode = choose_execution_mode(false, false, true, true, true, false);
        assert_eq!(mode, Some(ExecutionMode::Maker));
    }

    #[test]
    fn regime_high_vol_returns_ioc() {
        let mode = choose_execution_mode(true, false, true, true, true, false);
        assert_eq!(mode, Some(ExecutionMode::IOC));
    }
}
