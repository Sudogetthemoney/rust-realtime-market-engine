//! P0 research-integrity trade accounting — pure helpers (no strategy thresholds).
//!
//! Canonical rules:
//! - Aggregate ALL matching closed-PnL rows; never treat the first row as the full trade.
//! - R-multiples use immutable initial risk (entry − initial SL), never current/BE SL.
//! - Dust classification requires tiny residual qty AND tiny notional.
//! - TP leg attribution is exact orderId match only.

#![allow(dead_code)]

/// Lifecycle accounting state for a single trade.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TradeAccountingState {
    Open,
    PartialClosed,
    AccountingPending,
    Finalized,
}

/// Exit reason codes used for research ledgers / Telegram labels.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitReasonCode {
    TpLadderFull,
    InitialSl,
    BeStop,
    AtrTrailStop,
    EmergencyExit,
    ManualClose,
    DustClose,
    ExternalReconciled,
}

/// One Bybit closed-PnL ledger row (NET closedPnl already).
#[derive(Debug, Clone)]
pub struct ClosedPnlRow {
    pub order_id: String,
    pub closed_qty: f64,
    pub avg_entry_price: f64,
    pub avg_exit_price: f64,
    pub closed_pnl: f64,
    pub create_type: String,
    pub stop_order_type: String,
    pub order_type: String,
}

/// Frozen accounting snapshot for a lifecycle.
#[derive(Debug, Clone)]
pub struct TradeAccountingSnapshot {
    pub lifecycle_id: String,
    pub entry_qty: f64,
    pub entry_vwap: f64,
    pub exit_qty_total: f64,
    pub exit_vwap: f64,
    pub gross_price_pnl: f64,
    pub entry_fees: f64,
    pub exit_fees: f64,
    pub funding: f64,
    pub net_closed_pnl: f64,
    pub exchange_closed_pnl_sum: f64,
    pub state: TradeAccountingState,
    pub exit_reason: Option<ExitReasonCode>,
    pub initial_entry_px: f64,
    pub initial_risk_sl: f64,
    pub initial_risk_px: f64,
}

const ENTRY_PX_REL_TOL: f64 = 1e-6;
const ABSURD_RETURN_PCT: f64 = 1000.0;

/// Position flat AND exit qty reconciles to entry qty within `qty_tol`.
pub fn is_trade_finalizable(
    position_qty: f64,
    exit_qty_total: f64,
    entry_qty: f64,
    qty_tol: f64,
) -> bool {
    if !position_qty.is_finite() || !exit_qty_total.is_finite() || !entry_qty.is_finite() {
        return false;
    }
    if position_qty.abs() > qty_tol {
        return false;
    }
    (exit_qty_total - entry_qty).abs() <= qty_tol
}

fn entry_px_matches(row_entry: f64, entry_px: f64) -> bool {
    if !row_entry.is_finite() || !entry_px.is_finite() || entry_px <= 0.0 {
        return false;
    }
    let rel = (row_entry - entry_px).abs() / entry_px.abs().max(1e-12);
    rel <= ENTRY_PX_REL_TOL || (row_entry - entry_px).abs() <= 1e-9
}

/// Sum matching closed-PnL rows for one entry. Never treat a single partial as the full trade.
pub fn aggregate_closed_pnl_rows(
    rows: &[ClosedPnlRow],
    entry_px: f64,
    entry_qty: f64,
) -> (f64, f64, f64, bool) {
    let mut net = 0.0;
    let mut exit_notional = 0.0;
    let mut exit_qty = 0.0;
    for r in rows {
        if !entry_px_matches(r.avg_entry_price, entry_px) {
            continue;
        }
        if !r.closed_qty.is_finite() || r.closed_qty <= 0.0 {
            continue;
        }
        net += r.closed_pnl;
        exit_notional += r.avg_exit_price * r.closed_qty;
        exit_qty += r.closed_qty;
    }
    let exit_vwap = if exit_qty > 0.0 {
        exit_notional / exit_qty
    } else {
        0.0
    };
    let qty_tol = (entry_qty.abs() * 1e-6).max(1e-8);
    let qty_reconciled = entry_qty.is_finite()
        && entry_qty > 0.0
        && (exit_qty - entry_qty).abs() <= qty_tol;
    (net, exit_vwap, exit_qty, qty_reconciled)
}

/// Net return % of entry notional. Rejects non-finite / absurd magnitudes.
pub fn net_return_pct(net_pnl: f64, entry_vwap: f64, entry_qty: f64) -> Option<f64> {
    if !net_pnl.is_finite() || !entry_vwap.is_finite() || !entry_qty.is_finite() {
        return None;
    }
    let notional = entry_vwap * entry_qty;
    if !notional.is_finite() || notional <= 0.0 {
        return None;
    }
    let pct = net_pnl / notional * 100.0;
    if !pct.is_finite() || pct.abs() > ABSURD_RETURN_PCT {
        return None;
    }
    Some(pct)
}

/// R-multiple vs immutable initial risk distance. NEVER uses current/BE SL.
pub fn price_r_multiple(
    direction_long: bool,
    exec_px: f64,
    entry_px: f64,
    initial_risk_px: f64,
) -> Option<f64> {
    if !exec_px.is_finite() || !entry_px.is_finite() || !initial_risk_px.is_finite() {
        return None;
    }
    if initial_risk_px <= 0.0 {
        return None;
    }
    let move_px = if direction_long {
        exec_px - entry_px
    } else {
        entry_px - exec_px
    };
    let r = move_px / initial_risk_px;
    if r.is_finite() {
        Some(r)
    } else {
        None
    }
}

/// Immutable initial risk distance = |entry − initial_sl|.
pub fn immutable_initial_risk_px(entry: f64, initial_sl: f64) -> f64 {
    (entry - initial_sl).abs()
}

/// True only for tiny exchange dust residuals (qty vs step/min AND notional cap).
pub fn is_exchange_dust_residual(
    qty: f64,
    qty_step: f64,
    min_qty: f64,
    notional_usdt: f64,
    max_dust_notional: f64,
) -> bool {
    if !qty.is_finite() || qty < 0.0 {
        return false;
    }
    if !notional_usdt.is_finite() || notional_usdt < 0.0 {
        return false;
    }
    if notional_usdt >= max_dust_notional {
        return false;
    }
    let step_ok = qty_step.is_finite() && qty_step > 0.0 && qty <= qty_step * 1.5;
    let min_ok = min_qty.is_finite() && min_qty > 0.0 && qty < min_qty;
    (step_ok || min_ok) && qty > 0.0
}

fn residual_is_dust_qty(residual_qty: f64, qty_step: f64, min_qty: f64) -> bool {
    if !residual_qty.is_finite() || residual_qty <= 0.0 {
        return false;
    }
    let step_ok = qty_step.is_finite() && qty_step > 0.0 && residual_qty <= qty_step * 1.5;
    let min_ok = min_qty.is_finite() && min_qty > 0.0 && residual_qty < min_qty;
    step_ok || min_ok
}

/// Classify exit reason from exchange create/stop metadata (+ dust / BE flags).
pub fn classify_exit_reason(
    create_type: &str,
    stop_order_type: &str,
    be_confirmed: bool,
    is_dust_path: bool,
    residual_qty: f64,
    qty_step: f64,
    min_qty: f64,
) -> ExitReasonCode {
    let ct = create_type.trim();
    let sot = stop_order_type.trim();

    if is_dust_path && residual_is_dust_qty(residual_qty, qty_step, min_qty) {
        // Large remainders must NOT become DustClose even if path flag is set.
        return ExitReasonCode::DustClose;
    }

    let ct_l = ct.to_ascii_lowercase();
    let sot_l = sot.to_ascii_lowercase();

    if ct_l.contains("stoploss") || sot_l == "stoploss" || sot_l == "stop" {
        return if be_confirmed {
            ExitReasonCode::BeStop
        } else {
            ExitReasonCode::InitialSl
        };
    }

    if ct_l.contains("trailing") || sot_l.contains("trailing") {
        return ExitReasonCode::AtrTrailStop;
    }

    if ct_l.contains("takeprofit") || sot_l.contains("takeprofit") || sot_l == "partialtakeprofit" {
        return ExitReasonCode::TpLadderFull;
    }

    if ct_l.contains("emergency") || sot_l.contains("emergency") {
        return ExitReasonCode::EmergencyExit;
    }

    if ct == "CreateByUser" || ct_l.contains("user") {
        // Reduce-only user close after TP ladder is treated as ladder completion.
        return ExitReasonCode::TpLadderFull;
    }

    if ct_l.contains("reconcile") || ct_l.contains("external") {
        return ExitReasonCode::ExternalReconciled;
    }

    ExitReasonCode::ManualClose
}

/// Exact orderId match against optional TP leg ids. No price inference.
pub fn match_tp_leg_by_order_id(
    fill_order_id: &str,
    tp_leg_order_ids: &[Option<&str>],
) -> Option<usize> {
    if fill_order_id.is_empty() {
        return None;
    }
    tp_leg_order_ids.iter().position(|opt| match opt {
        Some(id) => *id == fill_order_id,
        None => false,
    })
}

fn tick_decimals(tick: f64) -> usize {
    if !tick.is_finite() || tick <= 0.0 {
        return 8;
    }
    if tick >= 1.0 {
        return 0;
    }
    let mut p = 1i64;
    for i in 0..=12 {
        if (tick * (p as f64) - 1.0).abs() < 1e-9 {
            return i;
        }
        if p > i64::MAX / 10 {
            break;
        }
        p *= 10;
    }
    (-tick.log10()).ceil().clamp(0.0, 12.0) as usize
}

/// Format price with enough decimals for `tick` (ARB 0.00001 distinguishes 0.07966 vs 0.0797).
pub fn format_price_tick_aware(px: f64, tick: f64) -> String {
    if !px.is_finite() {
        return "nan".to_string();
    }
    if !tick.is_finite() || tick <= 0.0 {
        return format!("{px}");
    }
    let n = (px / tick).round();
    let snapped = n * tick;
    let decimals = tick_decimals(tick);
    format!("{snapped:.decimals$}")
}

/// Telegram / ledger label for an exit reason code.
pub fn exit_reason_telegram_label(code: ExitReasonCode) -> &'static str {
    match code {
        ExitReasonCode::TpLadderFull => "TP_LADDER_FULL",
        ExitReasonCode::InitialSl => "INITIAL_SL",
        ExitReasonCode::BeStop => "BE_STOP",
        ExitReasonCode::AtrTrailStop => "ATR_TRAIL_STOP",
        ExitReasonCode::EmergencyExit => "EMERGENCY_EXIT",
        ExitReasonCode::ManualClose => "MANUAL_CLOSE",
        ExitReasonCode::DustClose => "DUST_CLOSE",
        ExitReasonCode::ExternalReconciled => "EXTERNAL_RECONCILED",
    }
}

/// True for Momentum V3 limit-pullback strategy kind strings.
pub fn strategy_kind_is_v3(s: &str) -> bool {
    s.trim() == "MOMENTUM_V3_LIMIT_PULLBACK"
}

/// Closed Telegram / ledger emit gate: emit at most once.
pub fn should_emit_closed_once(already_emitted: bool) -> bool {
    !already_emitted
}

/// Build a snapshot from closed-PnL rows. Unreconciled qty → AccountingPending
/// (partial sum stored, but state is not Finalized).
pub fn accounting_from_rows(
    lifecycle_id: &str,
    rows: &[ClosedPnlRow],
    entry_qty: f64,
    entry_vwap: f64,
    entry_fees: f64,
    exit_fees: f64,
    funding: f64,
    initial_entry_px: f64,
    initial_risk_sl: f64,
    exit_reason: Option<ExitReasonCode>,
    position_qty: f64,
    qty_tol: f64,
) -> TradeAccountingSnapshot {
    let (net, exit_vwap, exit_qty, qty_reconciled) =
        aggregate_closed_pnl_rows(rows, entry_vwap, entry_qty);
    let initial_risk_px = immutable_initial_risk_px(initial_entry_px, initial_risk_sl);
    let gross_price_pnl = if exit_qty > 0.0 && entry_vwap.is_finite() {
        // Direction-agnostic price PnL proxy using signed (exit − entry) * qty
        // when side is unknown at this layer; research uses exchange net as truth.
        (exit_vwap - entry_vwap) * exit_qty
    } else {
        0.0
    };

    let finalizable =
        is_trade_finalizable(position_qty, exit_qty, entry_qty, qty_tol) && qty_reconciled;

    let flat = position_qty.abs() <= qty_tol;
    let state = if finalizable {
        TradeAccountingState::Finalized
    } else if exit_qty > 0.0 && flat && !qty_reconciled {
        // Flat on exchange but closed-PnL rows incomplete → pending (do not invent final).
        TradeAccountingState::AccountingPending
    } else if exit_qty > 0.0 {
        TradeAccountingState::PartialClosed
    } else {
        TradeAccountingState::Open
    };

    TradeAccountingSnapshot {
        lifecycle_id: lifecycle_id.to_string(),
        entry_qty,
        entry_vwap,
        exit_qty_total: exit_qty,
        exit_vwap,
        gross_price_pnl,
        entry_fees,
        exit_fees,
        funding,
        // Store exchange sum even when pending; do not invent a "complete" final PnL.
        net_closed_pnl: net,
        exchange_closed_pnl_sum: net,
        state,
        exit_reason: if state == TradeAccountingState::Finalized {
            exit_reason
        } else {
            None
        },
        initial_entry_px,
        initial_risk_sl,
        initial_risk_px,
    }
}

/// Session win/loss from finalized net sign (research integrity).
pub fn session_outcome_from_net(net_closed_pnl: f64) -> Option<&'static str> {
    if !net_closed_pnl.is_finite() {
        return None;
    }
    if net_closed_pnl > 0.0 {
        Some("win")
    } else if net_closed_pnl < 0.0 {
        Some("loss")
    } else {
        Some("scratch")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(
        order_id: &str,
        qty: f64,
        entry: f64,
        exit: f64,
        pnl: f64,
        create_type: &str,
    ) -> ClosedPnlRow {
        ClosedPnlRow {
            order_id: order_id.to_string(),
            closed_qty: qty,
            avg_entry_price: entry,
            avg_exit_price: exit,
            closed_pnl: pnl,
            create_type: create_type.to_string(),
            stop_order_type: String::new(),
            order_type: "Limit".to_string(),
        }
    }

    #[test]
    fn near_two_partial_rows_aggregate_to_minus_1_1804() {
        let rows = [
            row(
                "fb335a10",
                1042.1,
                1.6306,
                1.6323,
                1.09151638,
                "CreateByUser",
            ),
            row(
                "25f0ec6e",
                2023.1,
                1.6306,
                1.6307,
                -2.27195143,
                "CreateByStopLoss",
            ),
        ];
        let (net, exit_vwap, exit_qty, qty_reconciled) =
            aggregate_closed_pnl_rows(&rows, 1.6306, 3065.2);
        assert!(
            (net - (-1.18043505)).abs() < 1e-8,
            "net={net}"
        );
        assert!((exit_qty - 3065.2).abs() < 1e-6);
        assert!(qty_reconciled);
        assert!((exit_vwap - 1.6312439645047632).abs() < 1e-9);
    }

    #[test]
    fn apt_two_partial_rows_aggregate_to_minus_0_9261() {
        let rows = [
            row(
                "6705b093",
                2782.77,
                0.6103,
                0.6111,
                1.54644095,
                "CreateByUser",
            ),
            row(
                "587c3b0f",
                5401.87,
                0.6103,
                0.6103,
                -2.47257096,
                "CreateByStopLoss",
            ),
        ];
        let (net, _vwap, exit_qty, qty_reconciled) =
            aggregate_closed_pnl_rows(&rows, 0.6103, 8184.64);
        assert!(
            (net - (-0.92613001)).abs() < 1e-8,
            "net={net}"
        );
        assert!((exit_qty - 8184.64).abs() < 1e-4);
        assert!(qty_reconciled);
    }

    #[test]
    fn partial_tp_cannot_finalize_trade() {
        let rows = [row(
            "only_first",
            1042.1,
            1.6306,
            1.6323,
            1.09151638,
            "CreateByUser",
        )];
        let (net, _, exit_qty, qty_reconciled) =
            aggregate_closed_pnl_rows(&rows, 1.6306, 3065.2);
        assert!(!qty_reconciled);
        assert!(exit_qty < 3065.2);
        assert!(net > 0.0); // partial profit alone is NOT the trade
        assert!(!is_trade_finalizable(0.0, exit_qty, 3065.2, 1e-4));
        let snap = accounting_from_rows(
            "near-partial",
            &rows,
            3065.2,
            1.6306,
            0.0,
            0.0,
            0.0,
            1.6306,
            1.6290,
            Some(ExitReasonCode::TpLadderFull),
            2023.1, // still open remainder
            1e-4,
        );
        assert_ne!(snap.state, TradeAccountingState::Finalized);
        assert!(matches!(
            snap.state,
            TradeAccountingState::AccountingPending | TradeAccountingState::PartialClosed
        ));
    }

    #[test]
    fn flat_after_be_stop_is_finalizable() {
        let entry_qty = 100.0;
        let exit_qty = 100.0;
        assert!(is_trade_finalizable(0.0, exit_qty, entry_qty, 1e-6));
        let reason = classify_exit_reason(
            "CreateByStopLoss",
            "StopLoss",
            true,
            false,
            0.0,
            0.1,
            0.1,
        );
        assert_eq!(reason, ExitReasonCode::BeStop);
        assert_eq!(exit_reason_telegram_label(reason), "BE_STOP");
    }

    #[test]
    fn delayed_accounting_pending_then_final() {
        let partial = [row(
            "r1",
            40.0,
            10.0,
            10.1,
            0.5,
            "CreateByUser",
        )];
        let pending = accounting_from_rows(
            "lc-1",
            &partial,
            100.0,
            10.0,
            0.0,
            0.0,
            0.0,
            10.0,
            9.9,
            None,
            0.0, // flat but qty not reconciled yet (exchange lag)
            1e-6,
        );
        assert_eq!(pending.state, TradeAccountingState::AccountingPending);
        assert!(pending.exit_reason.is_none());

        let full = [
            row("r1", 40.0, 10.0, 10.1, 0.5, "CreateByUser"),
            row("r2", 60.0, 10.0, 9.95, -0.8, "CreateByStopLoss"),
        ];
        let done = accounting_from_rows(
            "lc-1",
            &full,
            100.0,
            10.0,
            0.01,
            0.02,
            0.0,
            10.0,
            9.9,
            Some(ExitReasonCode::InitialSl),
            0.0,
            1e-6,
        );
        assert_eq!(done.state, TradeAccountingState::Finalized);
        assert_eq!(done.exit_reason, Some(ExitReasonCode::InitialSl));
        assert!((done.net_closed_pnl - (-0.3)).abs() < 1e-12);
    }

    #[test]
    fn duplicate_ws_rest_closed_emits_once() {
        assert!(should_emit_closed_once(false));
        assert!(!should_emit_closed_once(true));
    }

    #[test]
    fn immutable_initial_risk_r_apt_old() {
        let entry = 0.6026;
        let sl = 0.6014;
        let exec = 0.6040;
        let risk = immutable_initial_risk_px(entry, sl);
        assert!((risk - 0.0012).abs() < 1e-12);
        let r = price_r_multiple(true, exec, entry, risk).unwrap();
        assert!(
            (r - 1.1666666666666667).abs() < 1e-9,
            "r={r} (must be ~1.17R, not ~14R)"
        );
        // Sanity: using a wrongly-tight BE SL of 0.0001 would explode R — we never do that.
        let wrong = price_r_multiple(true, exec, entry, 0.0001).unwrap();
        assert!(wrong > 10.0);
        assert!(r < 2.0);
    }

    #[test]
    fn immutable_initial_risk_r_avax() {
        let entry = 6.523;
        let sl = 6.510;
        let exec = 6.538;
        let risk = immutable_initial_risk_px(entry, sl);
        assert!((risk - 0.013).abs() < 1e-12);
        let r = price_r_multiple(true, exec, entry, risk).unwrap();
        assert!((r - (0.015 / 0.013)).abs() < 1e-9, "r={r}");
        assert!((r - 1.1538461538461537).abs() < 1e-9);
    }

    #[test]
    fn return_pct_apt_current() {
        let net = -0.92613001;
        let entry_vwap = 0.6103;
        let entry_qty = 8184.64;
        let notional = entry_vwap * entry_qty;
        assert!(
            (notional - 4995.0_f64).abs() < 1.0,
            "notional={notional} expected ~4995"
        );
        let pct = net_return_pct(net, entry_vwap, entry_qty).unwrap();
        assert!(
            (pct - (-0.0185408_f64)).abs() < 1e-4,
            "pct={pct} must be ~-0.0185%, never huge"
        );
        assert!(pct.abs() < 1.0);
        assert!(net_return_pct(1e9, 0.01, 0.01).is_none()); // absurd
    }

    #[test]
    fn exit_vwap_near_across_both_closes() {
        let rows = [
            row("a", 1042.1, 1.6306, 1.6323, 1.09151638, "CreateByUser"),
            row(
                "b",
                2023.1,
                1.6306,
                1.6307,
                -2.27195143,
                "CreateByStopLoss",
            ),
        ];
        let (_, exit_vwap, exit_qty, _) = aggregate_closed_pnl_rows(&rows, 1.6306, 3065.2);
        let expected =
            (1.6323 * 1042.1 + 1.6307 * 2023.1) / (1042.1 + 2023.1);
        assert!((exit_vwap - expected).abs() < 1e-12);
        assert!((exit_qty - 3065.2).abs() < 1e-9);
    }

    #[test]
    fn dust_false_classification_apt_5401() {
        let qty = 5401.87;
        let qty_step = 0.01;
        let min_qty = 0.01;
        let px = 0.6103;
        let notional = qty * px;
        assert!(
            !is_exchange_dust_residual(qty, qty_step, min_qty, notional, 5.0),
            "5401.87 APT must NOT be dust"
        );
        let reason = classify_exit_reason(
            "CreateByStopLoss",
            "StopLoss",
            false,
            true, // even if path wrongly flagged
            qty,
            qty_step,
            min_qty,
        );
        // Large residual on dust path must not become DustClose.
        assert_eq!(reason, ExitReasonCode::InitialSl);
        assert_ne!(reason, ExitReasonCode::DustClose);

        // Tiny residual truly is dust.
        assert!(is_exchange_dust_residual(0.01, 0.01, 0.01, 0.006, 5.0));
        assert_eq!(
            classify_exit_reason("CreateByUser", "", false, true, 0.01, 0.01, 0.01),
            ExitReasonCode::DustClose
        );
    }

    #[test]
    fn session_stats_use_finalized_net() {
        let nets = [-1.18043505, -0.92613001, 9.68660807, 3.02174104];
        let mut wins = 0usize;
        let mut losses = 0usize;
        for n in nets {
            match session_outcome_from_net(n) {
                Some("win") => wins += 1,
                Some("loss") => losses += 1,
                _ => {}
            }
        }
        assert_eq!(wins, 2);
        assert_eq!(losses, 2);
        // Never classify from first partial alone when finalized net is negative.
        let first_partial_only = 1.09151638;
        assert_eq!(session_outcome_from_net(first_partial_only), Some("win"));
        let finalized = -1.18043505;
        assert_eq!(session_outcome_from_net(finalized), Some("loss"));
    }

    #[test]
    fn tp_leg_order_id_match() {
        let legs = [Some("tp0-aaa"), None, Some("tp2-ccc")];
        assert_eq!(match_tp_leg_by_order_id("tp0-aaa", &legs), Some(0));
        assert_eq!(match_tp_leg_by_order_id("tp2-ccc", &legs), Some(2));
        assert_eq!(match_tp_leg_by_order_id("unknown", &legs), None);
        assert_eq!(match_tp_leg_by_order_id("", &legs), None);
    }

    #[test]
    fn tick_aware_arb_formatting() {
        let tick = 0.00001;
        let a = format_price_tick_aware(0.07966, tick);
        let b = format_price_tick_aware(0.0797, tick);
        assert_eq!(a, "0.07966");
        assert_eq!(b, "0.07970");
        assert_ne!(a, b);
        assert!(strategy_kind_is_v3("MOMENTUM_V3_LIMIT_PULLBACK"));
        assert!(!strategy_kind_is_v3("MOMENTUM_V2"));
        assert_eq!(
            exit_reason_telegram_label(ExitReasonCode::InitialSl),
            "INITIAL_SL"
        );
    }
}
