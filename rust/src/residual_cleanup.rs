//! Post–final-TP dust / residual position cleanup (config-driven).

/// `CloseMarket.reason` for reduce-only market cleanup after the last TP leg (gateway pre-cancels TP/SL).
pub const RESIDUAL_CLOSE_REASON: &str = "after_final_tp_dust";

#[inline]
pub fn last_tp_leg_index(tp_levels_len: usize) -> Option<u8> {
    if tp_levels_len == 0 {
        return None;
    }
    u8::try_from(tp_levels_len.saturating_sub(1)).ok()
}

/// Whether this reduce-fill event marked the final TP step (index `tp_levels.len()-1`).
#[inline]
pub fn is_final_tp_leg_event(tp_leg_fill: Option<u8>, tp_levels_len: usize) -> bool {
    match (tp_leg_fill, last_tp_leg_index(tp_levels_len)) {
        (Some(leg), Some(last)) => leg == last,
        _ => false,
    }
}

/// All configured TP legs are marked done (independent of which event marked the last).
#[inline]
pub fn all_tp_legs_done(tp_done: &[bool], tp_levels_len: usize) -> bool {
    let n = tp_done.len().min(tp_levels_len);
    if n == 0 || tp_levels_len == 0 {
        return false;
    }
    (0..n).all(|i| tp_done.get(i) == Some(&true))
}

/// When `after_final_tp_only` is true: require `tp_leg_fill` for the last leg on this fill.
/// When false: allow if every TP leg is already marked done (covers edge cases where the last leg was marked earlier).
#[inline]
pub fn residual_final_tp_gate_ok(
    after_final_tp_only: bool,
    tp_leg_fill: Option<u8>,
    tp_done: &[bool],
    tp_levels_len: usize,
) -> bool {
    if is_final_tp_leg_event(tp_leg_fill, tp_levels_len) {
        return true;
    }
    !after_final_tp_only && all_tp_legs_done(tp_done, tp_levels_len)
}

#[inline]
pub fn residual_is_dust(
    remaining_qty: f64,
    original_qty: f64,
    remaining_notional_usdt: f64,
    max_notional_usdt: f64,
    max_qty_fraction: f64,
) -> bool {
    if !(remaining_qty.is_finite()
        && original_qty.is_finite()
        && remaining_notional_usdt.is_finite()
        && max_notional_usdt.is_finite()
        && max_qty_fraction.is_finite())
    {
        return false;
    }
    if remaining_qty <= 1e-12 || original_qty <= 1e-12 {
        return false;
    }
    let notional_ok = remaining_notional_usdt <= max_notional_usdt && max_notional_usdt > 0.0;
    let thresh_qty = original_qty * max_qty_fraction;
    let qty_ok = remaining_qty <= thresh_qty && max_qty_fraction > 0.0;
    notional_ok || qty_ok
}

/// Heuristic: residual CloseMarket failed — drop local strategy state and cleanup protections on exchange.
#[inline]
pub fn exchange_close_failed_reason_indicates_dust_give_up(reason: &str) -> bool {
    let r = reason.to_ascii_lowercase();
    r.contains("close_unverified")
        || r.contains("qty")
        || r.contains("quantity")
        || r.contains("notional")
        || r.contains("lot")
        || r.contains("min")
        || r.contains("10001")
        || r.contains("retcode")
}

#[cfg(test)]
mod residual_tests {
    use super::*;

    #[test]
    fn residual_dust_small_notional_example() {
        let original_qty = 10000.0;
        let remaining_qty = 0.1;
        let price = 1.2;
        let remaining_notional = remaining_qty * price;
        assert!(residual_is_dust(
            remaining_qty,
            original_qty,
            remaining_notional,
            2.0,
            0.005,
        ));
    }

    #[test]
    fn residual_cleanup_skipped_when_not_final_tp_with_after_final_tp_only() {
        assert!(!residual_final_tp_gate_ok(
            true,
            Some(0),
            &[true, false, false],
            3
        ));
    }

    #[test]
    fn residual_not_dust_large_remainder() {
        let original_qty = 10000.0;
        let remaining_qty = 100.0;
        let price = 1.2;
        let remaining_notional = remaining_qty * price;
        assert!(!residual_is_dust(
            remaining_qty,
            original_qty,
            remaining_notional,
            2.0,
            0.005,
        ));
    }

    #[test]
    fn residual_final_tp_gate_requires_last_leg_when_after_final_tp_only() {
        assert!(residual_final_tp_gate_ok(
            true,
            Some(2),
            &[true, true, false],
            3
        ));
        assert!(!residual_final_tp_gate_ok(
            true,
            Some(1),
            &[true, true, true],
            3
        ));
    }

    #[test]
    fn residual_close_reason_is_reduce_only_path_constant() {
        assert_eq!(RESIDUAL_CLOSE_REASON, "after_final_tp_dust");
    }

    #[test]
    fn residual_after_final_tp_only_false_allows_all_done_without_this_fill_being_last_leg() {
        assert!(residual_final_tp_gate_ok(
            false,
            None,
            &[true, true, true],
            3
        ));
    }

    #[test]
    fn residual_give_up_matches_close_unverified() {
        assert!(exchange_close_failed_reason_indicates_dust_give_up(
            "close_unverified"
        ));
    }

    /// Pending SL/BE retry flags cleared when position is dropped (mirrors `OpenPosition` cleanup).
    #[derive(Clone, Default)]
    struct MockResidualPosState {
        pub pending_sl_update_is_be: bool,
        pub pending_sl_update_is_smart_trail: bool,
        pub retry_sl_protection_kind: Option<u8>,
        pub pending_sl_protection_kind: Option<u8>,
        pub be_next_retry_ms: u64,
    }

    fn clear_mock_residual_pending(mock: &mut MockResidualPosState) {
        mock.pending_sl_update_is_be = false;
        mock.pending_sl_update_is_smart_trail = false;
        mock.retry_sl_protection_kind = None;
        mock.pending_sl_protection_kind = None;
        mock.be_next_retry_ms = 0;
    }

    #[test]
    fn residual_mock_pending_protection_cleared_after_cleanup() {
        let mut m = MockResidualPosState {
            pending_sl_update_is_be: true,
            pending_sl_update_is_smart_trail: false,
            retry_sl_protection_kind: Some(1),
            pending_sl_protection_kind: Some(2),
            be_next_retry_ms: 99,
        };
        clear_mock_residual_pending(&mut m);
        assert!(!m.pending_sl_update_is_be);
        assert!(m.retry_sl_protection_kind.is_none());
        assert!(m.pending_sl_protection_kind.is_none());
        assert_eq!(m.be_next_retry_ms, 0);
    }

    #[test]
    fn residual_ignored_marks_exchange_min_qty_style_reason() {
        assert!(exchange_close_failed_reason_indicates_dust_give_up(
            "Qty invalid retCode=10001"
        ));
    }
}
