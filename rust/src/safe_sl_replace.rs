//! Safe SL replace invariants (V3.1).
//!
//! Rejects cancel-first unprotected windows. Prefer in-place `set_trading_stop`.

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SlReplacePlan {
    /// POST trading-stop with new SL only — prior exchange SL remains if request fails.
    InPlaceTradingStop,
    /// Forbidden: cancel old stop before new stop is acknowledged.
    CancelFirstThenSet,
}

pub fn plan_sl_replace(prefer_in_place: bool) -> SlReplacePlan {
    if prefer_in_place {
        SlReplacePlan::InPlaceTradingStop
    } else {
        // V3.1: never elect cancel-first.
        SlReplacePlan::InPlaceTradingStop
    }
}

pub fn is_unprotected_cancel_first(plan: &SlReplacePlan) -> bool {
    matches!(plan, SlReplacePlan::CancelFirstThenSet)
}

/// After a failed update, previous SL must remain the effective protection.
pub fn previous_sl_survives_failed_update(update_ok: bool, previous_sl_active: bool) -> bool {
    if update_ok {
        true
    } else {
        previous_sl_active
    }
}

/// BE stop may fill before TpSlSetResult ack; FSM must not emit a second close.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BeAckRaceState {
    BeUpdateSent,
    BeStopFilledBeforeAck,
    BeAckAfterFlat,
}

pub fn be_ack_after_flat_allows_second_close(state: &BeAckRaceState) -> bool {
    !matches!(
        state,
        BeAckRaceState::BeStopFilledBeforeAck | BeAckRaceState::BeAckAfterFlat
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_cancel_before_set_unprotected_state() {
        let plan = plan_sl_replace(true);
        assert!(!is_unprotected_cancel_first(&plan));
        assert_eq!(plan, SlReplacePlan::InPlaceTradingStop);
    }

    #[test]
    fn old_sl_survives_failed_update() {
        assert!(previous_sl_survives_failed_update(false, true));
        assert!(!previous_sl_survives_failed_update(false, false));
    }

    #[test]
    fn be_stop_fills_before_ack_no_second_close() {
        assert!(!be_ack_after_flat_allows_second_close(
            &BeAckRaceState::BeStopFilledBeforeAck
        ));
        assert!(!be_ack_after_flat_allows_second_close(
            &BeAckRaceState::BeAckAfterFlat
        ));
    }
}
