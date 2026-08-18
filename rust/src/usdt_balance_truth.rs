//! USDT wallet truth reconciliation (Decimal) — P0 accounting integrity.
//!
//! SoT for trade outcome: exchange `closedPnl` sum (already NET after fees).
//! Do **not** subtract fees from `closedPnl` again.
//!
//! Wallet SoT: UNIFIED coin `walletBalance` (not `totalEquity`).
//! `totalEquity` is informational only (mark-to-market / USD conversion drift).

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::str::FromStr;

/// API / display precision for FLAT and residual PASS (USDT) — 0.0001.
pub fn usdt_api_eps() -> Decimal {
    Decimal::new(1, 4)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TradeNetVerdict {
    Win,
    Loss,
    Flat,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WalletReconStatus {
    Pass,
    Fail,
    NotApplicable,
}

/// START/END USDT coin snapshot.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsdtWalletSnapshot {
    pub wallet_balance: Decimal,
    /// Informational only — never use as SoT for wallet_delta.
    pub total_equity: Decimal,
    pub cash_balance: Option<Decimal>,
    pub server_time_ms: Option<u64>,
    pub response_sha256: String,
    pub account_type: String,
    pub coin: String,
}

/// One Bybit transaction-log row (subset used for recon).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransactionLogRow {
    pub change: Decimal,
    pub cash_balance: Decimal,
    pub transaction_time_ms: u64,
    pub tx_type: String,
    pub symbol: String,
    pub funding: Decimal,
    pub fee: Decimal,
    pub cash_flow: Decimal,
}

/// Inputs for session / lifecycle reconciliation.
#[derive(Debug, Clone, Default)]
pub struct UsdtReconInputs {
    pub usdt_wallet_start: Decimal,
    pub usdt_wallet_end: Decimal,
    pub transaction_changes: Vec<Decimal>,
    pub gross_price_pnl: Decimal,
    pub maker_fees: Decimal,
    pub taker_fees: Decimal,
    /// Signed funding: receipt > 0, payment < 0.
    pub funding: Decimal,
    /// Sum of exchange closedPnl rows (already NET). Do not deduct fees again.
    pub closed_pnl_rows: Vec<Decimal>,
    pub non_trade_cash_flows: Decimal,
    pub concurrent_other_positions: bool,
    pub external_transfer: bool,
    pub bonus_borrow_interest: bool,
    pub start_balance_reconstructed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsdtReconReport {
    pub gross: Decimal,
    pub maker_fees: Decimal,
    pub taker_fees: Decimal,
    pub funding: Decimal,
    pub execution_net: Decimal,
    pub closed_pnl_net: Decimal,
    pub exchange_net: Decimal,
    pub wallet_delta: Decimal,
    pub transaction_delta: Decimal,
    pub non_trade_cash_flows: Decimal,
    pub residual_wallet_vs_tx: Decimal,
    pub residual_wallet_vs_exchange: Decimal,
    pub residual_execution_vs_closed: Decimal,
    pub per_trade_wallet_delta_attributable: bool,
    pub start_balance_reconstructed_from_transaction_log: bool,
    pub trade_verdict: TradeNetVerdict,
    pub usdt_balance_reconciliation: WalletReconStatus,
    pub session_balance_reconciliation: WalletReconStatus,
}

pub fn parse_decimal(s: &str) -> Option<Decimal> {
    let t = s.trim();
    if t.is_empty() {
        return None;
    }
    Decimal::from_str(t).ok()
}

pub fn response_sha256_hex(raw: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(raw);
    hex::encode(h.finalize())
}

/// Parse UNIFIED wallet-balance JSON body → USDT snapshot.
/// Prefers coin.walletBalance; totalEquity is informational.
pub fn parse_usdt_wallet_snapshot_from_json(
    v: &serde_json::Value,
    raw_body: &[u8],
) -> Result<UsdtWalletSnapshot, String> {
    let list = v
        .get("result")
        .and_then(|r| r.get("list"))
        .and_then(|l| l.as_array())
        .ok_or_else(|| "wallet-balance: missing result.list".to_string())?;
    let acc = list
        .first()
        .ok_or_else(|| "wallet-balance: empty list".to_string())?;
    let total_equity = acc
        .get("totalEquity")
        .and_then(|x| x.as_str())
        .and_then(parse_decimal)
        .unwrap_or(Decimal::ZERO);
    let server_time_ms = v
        .get("time")
        .and_then(|t| {
            t.as_u64()
                .or_else(|| t.as_str().and_then(|s| s.parse().ok()))
        })
        .or_else(|| {
            v.get("result")
                .and_then(|r| r.get("time"))
                .and_then(|t| t.as_u64().or_else(|| t.as_str().and_then(|s| s.parse().ok())))
        });
    let coins = acc
        .get("coin")
        .and_then(|c| c.as_array())
        .ok_or_else(|| "wallet-balance: missing coin[]".to_string())?;
    let usdt = coins
        .iter()
        .find(|c| c.get("coin").and_then(|x| x.as_str()) == Some("USDT"))
        .ok_or_else(|| "wallet-balance: USDT coin not found".to_string())?;
    let wallet_balance = usdt
        .get("walletBalance")
        .and_then(|x| x.as_str())
        .and_then(parse_decimal)
        .ok_or_else(|| "wallet-balance: USDT.walletBalance missing/invalid".to_string())?;
    let cash_balance = usdt
        .get("cashBalance")
        .and_then(|x| x.as_str())
        .and_then(parse_decimal);
    Ok(UsdtWalletSnapshot {
        wallet_balance,
        total_equity,
        cash_balance,
        server_time_ms,
        response_sha256: response_sha256_hex(raw_body),
        account_type: "UNIFIED".to_string(),
        coin: "USDT".to_string(),
    })
}

/// Reconstruct starting wallet when START snapshot was not taken:
/// `balance_before = cashBalance - change` on the first transaction-log row.
pub fn reconstruct_start_wallet_from_tx_row(row: &TransactionLogRow) -> Decimal {
    row.cash_balance - row.change
}

pub fn trade_net_verdict(exchange_net: Decimal) -> TradeNetVerdict {
    let eps = usdt_api_eps();
    if exchange_net > eps {
        TradeNetVerdict::Win
    } else if exchange_net < -eps {
        TradeNetVerdict::Loss
    } else {
        TradeNetVerdict::Flat
    }
}

fn abs_le_eps(v: Decimal) -> bool {
    v.abs() <= usdt_api_eps()
}

/// Core Decimal reconciliation. Does not mutate strategy thresholds.
pub fn reconcile_usdt_session(inp: &UsdtReconInputs) -> UsdtReconReport {
    let wallet_delta = inp.usdt_wallet_end - inp.usdt_wallet_start;
    let transaction_delta: Decimal = inp.transaction_changes.iter().copied().sum();
    let maker = inp.maker_fees;
    let taker = inp.taker_fees;
    let funding = inp.funding;
    let gross = inp.gross_price_pnl;
    // execution_net = gross − Σ execFee + Σ funding
    let execution_net = gross - maker - taker + funding;
    let closed_pnl_net: Decimal = inp.closed_pnl_rows.iter().copied().sum();
    // Exchange SoT for trade: closedPnl already NET — do not re-subtract fees.
    let exchange_net = closed_pnl_net;
    let non_trade = inp.non_trade_cash_flows;

    let residual_wallet_vs_tx = wallet_delta - transaction_delta;
    let residual_wallet_vs_exchange = wallet_delta - (exchange_net + non_trade);
    let residual_execution_vs_closed = execution_net - closed_pnl_net;

    let contaminated = inp.concurrent_other_positions
        || inp.external_transfer
        || inp.bonus_borrow_interest;
    let per_trade_attr = !contaminated;

    let trade_verdict = trade_net_verdict(exchange_net);

    let session_ok = abs_le_eps(residual_wallet_vs_tx)
        && (contaminated || abs_le_eps(residual_wallet_vs_exchange));
    let session_status = if session_ok {
        WalletReconStatus::Pass
    } else {
        WalletReconStatus::Fail
    };

    let trade_wallet_status = if !per_trade_attr {
        WalletReconStatus::NotApplicable
    } else if abs_le_eps(residual_wallet_vs_exchange) && abs_le_eps(residual_wallet_vs_tx) {
        WalletReconStatus::Pass
    } else {
        WalletReconStatus::Fail
    };

    UsdtReconReport {
        gross,
        maker_fees: maker,
        taker_fees: taker,
        funding,
        execution_net,
        closed_pnl_net,
        exchange_net,
        wallet_delta,
        transaction_delta,
        non_trade_cash_flows: non_trade,
        residual_wallet_vs_tx,
        residual_wallet_vs_exchange,
        residual_execution_vs_closed,
        per_trade_wallet_delta_attributable: per_trade_attr,
        start_balance_reconstructed_from_transaction_log: inp.start_balance_reconstructed,
        trade_verdict,
        usdt_balance_reconciliation: trade_wallet_status,
        session_balance_reconciliation: session_status,
    }
}

/// Compact Telegram lines for CLOSED (Gross / Fees / Funding / NET / USDT recon).
pub fn format_closed_usdt_recon_lines(r: &UsdtReconReport) -> String {
    let fees = r.maker_fees + r.taker_fees;
    let recon = match r.usdt_balance_reconciliation {
        WalletReconStatus::Pass => "PASS",
        WalletReconStatus::Fail => "FAIL",
        WalletReconStatus::NotApplicable => "N/A (session-only)",
    };
    let attr = if r.per_trade_wallet_delta_attributable {
        "YES"
    } else {
        "NO"
    };
    let start_note = if r.start_balance_reconstructed_from_transaction_log {
        " START_BALANCE_RECONSTRUCTED_FROM_TRANSACTION_LOG=YES"
    } else {
        ""
    };
    format!(
        "Gross: {:+} USDT\n\
         Fees: maker={:+} taker={:+} (Σ={:+}) USDT\n\
         Funding: {:+} USDT\n\
         NET: {:+} USDT (exchange closedPnl)\n\
         USDT balance reconciliation: {}\n\
         wallet_delta={:+} | PER_TRADE_WALLET_DELTA_ATTRIBUTABLE={}{}",
        r.gross,
        r.maker_fees,
        r.taker_fees,
        fees,
        r.funding,
        r.exchange_net,
        recon,
        r.wallet_delta,
        attr,
        start_note
    )
}

/// Classify transaction-log type as non-trade cash flow (transfer/deposit/withdraw/bonus/…).
pub fn tx_type_is_non_trade(tx_type: &str) -> bool {
    let t = tx_type.trim().to_ascii_uppercase();
    matches!(
        t.as_str(),
        "TRANSFER"
            | "TRANSFER_IN"
            | "TRANSFER_OUT"
            | "DEPOSIT"
            | "WITHDRAW"
            | "WITHDRAWAL"
            | "BONUS"
            | "AIRDROP"
            | "BORROW"
            | "REPAY"
            | "INTEREST"
            | "CASH_PAYMENT"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn base_ok() -> UsdtReconInputs {
        UsdtReconInputs {
            usdt_wallet_start: dec!(1000),
            usdt_wallet_end: dec!(1001.5),
            transaction_changes: vec![dec!(1.5)],
            gross_price_pnl: dec!(2.0),
            maker_fees: dec!(0.2),
            taker_fees: dec!(0.3),
            funding: dec!(0.0),
            closed_pnl_rows: vec![dec!(1.5)], // already NET = 2.0 - 0.5
            non_trade_cash_flows: dec!(0),
            concurrent_other_positions: false,
            external_transfer: false,
            bonus_borrow_interest: false,
            start_balance_reconstructed: false,
        }
    }

    #[test]
    fn gross_positive_net_negative_after_fees() {
        let mut inp = base_ok();
        inp.gross_price_pnl = dec!(0.40);
        inp.maker_fees = dec!(0.25);
        inp.taker_fees = dec!(0.25);
        inp.funding = dec!(0);
        inp.closed_pnl_rows = vec![dec!(-0.10)];
        inp.usdt_wallet_end = inp.usdt_wallet_start + dec!(-0.10);
        inp.transaction_changes = vec![dec!(-0.10)];
        let r = reconcile_usdt_session(&inp);
        assert_eq!(r.trade_verdict, TradeNetVerdict::Loss);
        assert!(r.gross > Decimal::ZERO);
        assert!(r.exchange_net < Decimal::ZERO);
        assert_eq!(r.execution_net, dec!(-0.10));
    }

    #[test]
    fn partial_tp_plus_final_sl_sums_closed_pnl_rows() {
        let mut inp = base_ok();
        // TP legs positive, final SL negative; closedPnl already NET per row.
        inp.closed_pnl_rows = vec![dec!(1.0), dec!(0.8), dec!(-2.5)];
        inp.gross_price_pnl = dec!(0); // not used for verdict
        let r = reconcile_usdt_session(&inp);
        assert_eq!(r.closed_pnl_net, dec!(-0.7));
        assert_eq!(r.exchange_net, dec!(-0.7));
        assert_eq!(r.trade_verdict, TradeNetVerdict::Loss);
        // Must not double-subtract fees from closedPnl:
        assert_eq!(r.exchange_net, r.closed_pnl_net);
    }

    #[test]
    fn funding_payment_and_receipt() {
        let mut pay = base_ok();
        pay.funding = dec!(-0.05);
        pay.closed_pnl_rows = vec![dec!(1.45)];
        pay.gross_price_pnl = dec!(2.0);
        pay.maker_fees = dec!(0.25);
        pay.taker_fees = dec!(0.25);
        // execution_net = 2 - 0.5 - 0.05 = 1.45
        let r_pay = reconcile_usdt_session(&pay);
        assert_eq!(r_pay.execution_net, dec!(1.45));
        assert_eq!(r_pay.funding, dec!(-0.05));

        let mut recv = pay;
        recv.funding = dec!(0.05);
        recv.closed_pnl_rows = vec![dec!(1.55)];
        let r_recv = reconcile_usdt_session(&recv);
        assert_eq!(r_recv.execution_net, dec!(1.55));
        assert_eq!(r_recv.trade_verdict, TradeNetVerdict::Win);
    }

    #[test]
    fn concurrent_symbols_blocks_per_trade_wallet_attribution() {
        let mut inp = base_ok();
        inp.concurrent_other_positions = true;
        let r = reconcile_usdt_session(&inp);
        assert!(!r.per_trade_wallet_delta_attributable);
        assert_eq!(
            r.usdt_balance_reconciliation,
            WalletReconStatus::NotApplicable
        );
        // Session recon still evaluated
        assert_eq!(r.session_balance_reconciliation, WalletReconStatus::Pass);
    }

    #[test]
    fn external_transfer_marks_non_attributable() {
        let mut inp = base_ok();
        inp.external_transfer = true;
        inp.non_trade_cash_flows = dec!(100);
        inp.usdt_wallet_end = dec!(1101.5);
        inp.transaction_changes = vec![dec!(1.5), dec!(100)];
        let r = reconcile_usdt_session(&inp);
        assert!(!r.per_trade_wallet_delta_attributable);
        assert_eq!(
            r.usdt_balance_reconciliation,
            WalletReconStatus::NotApplicable
        );
        assert_eq!(r.session_balance_reconciliation, WalletReconStatus::Pass);
    }

    #[test]
    fn total_equity_drift_ignored_for_wallet_delta() {
        // wallet unchanged path: only equity would drift — we never use totalEquity in math
        let snap_json = serde_json::json!({
            "retCode": 0,
            "time": 1_700_000_000_000u64,
            "result": {
                "list": [{
                    "totalEquity": "9999.99",
                    "coin": [{
                        "coin": "USDT",
                        "walletBalance": "1000.00",
                        "cashBalance": "1000.00",
                        "equity": "1005.55"
                    }]
                }]
            }
        });
        let raw = snap_json.to_string();
        let snap = parse_usdt_wallet_snapshot_from_json(&snap_json, raw.as_bytes()).unwrap();
        assert_eq!(snap.wallet_balance, dec!(1000.00));
        assert_eq!(snap.total_equity, dec!(9999.99));
        // delta uses wallet only
        let inp = UsdtReconInputs {
            usdt_wallet_start: snap.wallet_balance,
            usdt_wallet_end: snap.wallet_balance,
            transaction_changes: vec![dec!(0)],
            closed_pnl_rows: vec![dec!(0)],
            ..Default::default()
        };
        let r = reconcile_usdt_session(&inp);
        assert_eq!(r.wallet_delta, Decimal::ZERO);
        assert_eq!(r.trade_verdict, TradeNetVerdict::Flat);
    }

    #[test]
    fn duplicate_closed_pnl_rows_sum_all() {
        // TZ: sum ALL rows; duplicates inflate — residual vs execution should catch
        let mut inp = base_ok();
        inp.closed_pnl_rows = vec![dec!(1.5), dec!(1.5)]; // duplicate
        inp.gross_price_pnl = dec!(2.0);
        inp.maker_fees = dec!(0.25);
        inp.taker_fees = dec!(0.25);
        let r = reconcile_usdt_session(&inp);
        assert_eq!(r.closed_pnl_net, dec!(3.0));
        assert_ne!(r.residual_execution_vs_closed, Decimal::ZERO);
    }

    #[test]
    fn restart_outbox_recovery_same_net_idempotent_math() {
        // Replaying the same closedPnl vector must yield identical report fields.
        let inp = base_ok();
        let a = reconcile_usdt_session(&inp);
        let b = reconcile_usdt_session(&inp);
        assert_eq!(a.exchange_net, b.exchange_net);
        assert_eq!(a.wallet_delta, b.wallet_delta);
        assert_eq!(a.trade_verdict, b.trade_verdict);
    }

    #[test]
    fn reconstructed_start_balance_from_transaction_log() {
        let row = TransactionLogRow {
            change: dec!(-1.25),
            cash_balance: dec!(998.75),
            transaction_time_ms: 1,
            tx_type: "TRADE".into(),
            symbol: "NEARUSDT".into(),
            funding: Decimal::ZERO,
            fee: dec!(0.1),
            cash_flow: dec!(-1.25),
        };
        // balance_before = cashBalance - change = 998.75 - (-1.25) = 1000
        let start = reconstruct_start_wallet_from_tx_row(&row);
        assert_eq!(start, dec!(1000));
        let mut inp = base_ok();
        inp.usdt_wallet_start = start;
        inp.start_balance_reconstructed = true;
        let r = reconcile_usdt_session(&inp);
        assert!(r.start_balance_reconstructed_from_transaction_log);
        let lines = format_closed_usdt_recon_lines(&r);
        assert!(lines.contains("START_BALANCE_RECONSTRUCTED_FROM_TRANSACTION_LOG=YES"));
        assert!(lines.contains("Gross:"));
        assert!(lines.contains("NET:"));
        assert!(lines.contains("USDT balance reconciliation:"));
    }

    #[test]
    fn flat_within_api_eps() {
        let mut inp = base_ok();
        inp.closed_pnl_rows = vec![dec!(0.00005)];
        inp.usdt_wallet_end = inp.usdt_wallet_start + dec!(0.00005);
        inp.transaction_changes = vec![dec!(0.00005)];
        inp.gross_price_pnl = dec!(0.00005);
        inp.maker_fees = Decimal::ZERO;
        inp.taker_fees = Decimal::ZERO;
        let r = reconcile_usdt_session(&inp);
        assert_eq!(r.trade_verdict, TradeNetVerdict::Flat);
    }

    #[test]
    fn bonus_borrow_interest_flag() {
        let mut inp = base_ok();
        inp.bonus_borrow_interest = true;
        let r = reconcile_usdt_session(&inp);
        assert!(!r.per_trade_wallet_delta_attributable);
    }

    #[test]
    fn tx_type_non_trade_classifier() {
        assert!(tx_type_is_non_trade("TRANSFER"));
        assert!(tx_type_is_non_trade("deposit"));
        assert!(tx_type_is_non_trade("INTEREST"));
        assert!(!tx_type_is_non_trade("TRADE"));
        assert!(!tx_type_is_non_trade("SETTLEMENT"));
    }

    #[test]
    fn response_sha_stable() {
        let a = response_sha256_hex(b"{\"ok\":1}");
        let b = response_sha256_hex(b"{\"ok\":1}");
        assert_eq!(a, b);
        assert_eq!(a.len(), 64);
    }
}
