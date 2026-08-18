//! P0: TTL cancel vs late fill race — canonical FSM policy (no thresholds).
//!
//! States: PLACED → CANCEL_REQUESTED → CANCELLED_ZERO_FILL | PARTIALLY_FILLED | FILLED
//!
//! Rules (TZ TTL_REQUOTE_FILL_RACE_P0_CLOSURE):
//! 1. CANCEL_REQUESTED must not release reservation.
//! 2. CANCELLED_ZERO_FILL only after terminal cancel + cumExecQty=0 + empty exec recon + Δpos=0.
//! 3. Any fill (incl. late after local TTL) claims lifecycle, confirms exposure, blocks requote.
//! 4. Partial: confirm executed qty; release only unfilled remainder.
//! 5. Tombstone old orderId — late WS/REST fill must not be ignored.
//! 6. EXPOSURE_RELEASED after any execQty>0 is forbidden.

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Process-wide late-fill tombstone (gateway TTL cancel + late WS/REST claim).
/// Durable across process restart via JSONL path (`NS_LATE_FILL_TOMBSTONE_PATH` or default).
pub fn global_late_fill_tombstone() -> &'static LateFillTombstone {
    static TOMB: OnceLock<LateFillTombstone> = OnceLock::new();
    TOMB.get_or_init(|| {
        let ttl = Duration::from_secs(900);
        let path = std::env::var("NS_LATE_FILL_TOMBSTONE_PATH")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("artifacts/late_fill_tombstone.jsonl"));
        LateFillTombstone::with_persist(ttl, Some(path))
    })
}

/// Immutable planned_sl remembered at V3 place for protection watchdog.
pub fn remember_planned_sl(symbol: &str, planned_sl: f64) {
    if !(planned_sl.is_finite() && planned_sl > 0.0) {
        return;
    }
    if let Ok(mut g) = planned_sl_cache().lock() {
        g.insert(symbol.to_string(), planned_sl);
    }
}

pub fn planned_sl_for(symbol: &str) -> Option<f64> {
    planned_sl_cache()
        .lock()
        .ok()
        .and_then(|g| g.get(symbol).copied())
}

pub fn clear_planned_sl(symbol: &str) {
    if let Ok(mut g) = planned_sl_cache().lock() {
        g.remove(symbol);
    }
}

fn planned_sl_cache() -> &'static Mutex<HashMap<String, f64>> {
    static CACHE: OnceLock<Mutex<HashMap<String, f64>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Order-session FSM after place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum V3OrderFsmState {
    Placed,
    CancelRequested,
    CancelledZeroFill,
    PartiallyFilled,
    Filled,
}

/// Exchange-truth snapshot used for cancel reconcile.
#[derive(Debug, Clone, PartialEq)]
pub struct OrderTerminalTruth {
    pub order_status: String,
    pub cum_exec_qty: f64,
    pub avg_price: Option<f64>,
    pub leaves_qty: f64,
    /// True if private WS / REST execution list has ≥1 Trade for this orderId.
    pub execution_recon_nonempty: bool,
    /// Absolute position size delta attributable to this order (exchange).
    pub position_delta_abs: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub enum CancelReconcileOutcome {
    /// Keep reservation; treat as fill (full or partial).
    ClaimFill {
        fill_price: f64,
        fill_qty: f64,
        partial: bool,
    },
    /// Safe to release reservation and optionally requote.
    CancelledZeroFill,
    /// Not yet terminal — do not release; retry / fail-closed.
    StillOpenOrUnknown,
}

/// Pure decision: after CANCEL_REQUESTED + cancel HTTP, what next?
pub fn reconcile_after_cancel_requested(truth: &OrderTerminalTruth) -> CancelReconcileOutcome {
    let st = truth.order_status.to_ascii_lowercase();
    let cum = if truth.cum_exec_qty.is_finite() {
        truth.cum_exec_qty.max(0.0)
    } else {
        0.0
    };

    // Any positive executed qty → claim fill (never release / requote).
    if cum > 1e-12
        || truth.execution_recon_nonempty
        || truth.position_delta_abs > 1e-12
        || st == "filled"
        || st == "partiallyfilled"
        || st == "partially_filled"
    {
        let partial = st.contains("partial") || (cum > 1e-12 && truth.leaves_qty > 1e-12);
        let px = truth.avg_price.filter(|p| p.is_finite() && *p > 0.0).unwrap_or(0.0);
        return CancelReconcileOutcome::ClaimFill {
            fill_price: px,
            fill_qty: cum.max(truth.position_delta_abs),
            partial,
        };
    }

    let canceled = matches!(
        st.as_str(),
        "canceled" | "cancelled" | "deactivated" | "rejected"
    );
    if canceled
        && cum <= 1e-12
        && !truth.execution_recon_nonempty
        && truth.position_delta_abs <= 1e-12
    {
        return CancelReconcileOutcome::CancelledZeroFill;
    }

    CancelReconcileOutcome::StillOpenOrUnknown
}

/// May we emit EXPOSURE_RELEASED / release reservation?
pub fn may_release_reservation(state: V3OrderFsmState, cum_exec_qty: f64) -> bool {
    if cum_exec_qty > 1e-12 {
        return false;
    }
    matches!(
        state,
        V3OrderFsmState::CancelledZeroFill
    )
}

/// May we start a requote place after this terminal?
pub fn may_requote_after(outcome: &CancelReconcileOutcome) -> bool {
    matches!(outcome, CancelReconcileOutcome::CancelledZeroFill)
}

/// Transition helper.
pub fn on_cancel_requested(prev: V3OrderFsmState) -> Option<V3OrderFsmState> {
    match prev {
        V3OrderFsmState::Placed => Some(V3OrderFsmState::CancelRequested),
        _ => None,
    }
}

pub fn apply_reconcile(
    state: V3OrderFsmState,
    outcome: &CancelReconcileOutcome,
) -> V3OrderFsmState {
    match (state, outcome) {
        (V3OrderFsmState::CancelRequested, CancelReconcileOutcome::ClaimFill { partial: true, .. }) => {
            V3OrderFsmState::PartiallyFilled
        }
        (V3OrderFsmState::CancelRequested, CancelReconcileOutcome::ClaimFill { partial: false, .. }) => {
            V3OrderFsmState::Filled
        }
        (V3OrderFsmState::CancelRequested, CancelReconcileOutcome::CancelledZeroFill) => {
            V3OrderFsmState::CancelledZeroFill
        }
        (s, _) => s,
    }
}

fn unix_ms_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Late-fill tombstone: orderIds that were locally terminated; late WS/REST must still claim.
/// When `persist_path` is set, entries survive process restart (SystemTime expiry, JSONL).
#[derive(Debug)]
pub struct LateFillTombstone {
    /// order_id → expires_unix_ms
    inner: Mutex<HashMap<String, u64>>,
    ttl: Duration,
    persist_path: Option<PathBuf>,
}

impl Default for LateFillTombstone {
    fn default() -> Self {
        Self::new(Duration::from_secs(900))
    }
}

impl LateFillTombstone {
    /// In-memory only (tests that do not need restart durability).
    pub fn new(ttl: Duration) -> Self {
        Self::with_persist(ttl, None)
    }

    pub fn with_persist(ttl: Duration, persist_path: Option<PathBuf>) -> Self {
        let t = Self {
            inner: Mutex::new(HashMap::new()),
            ttl,
            persist_path,
        };
        if let Some(ref p) = t.persist_path {
            t.load_from_disk(p);
        }
        t
    }

    fn load_from_disk(&self, path: &Path) {
        let Ok(f) = fs::File::open(path) else {
            return;
        };
        let now = unix_ms_now();
        let mut map = HashMap::new();
        for line in std::io::BufReader::new(f).lines().flatten() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(line) {
                let oid = v.get("order_id").and_then(|x| x.as_str()).unwrap_or("");
                let exp = v
                    .get("expires_unix_ms")
                    .and_then(|x| x.as_u64())
                    .unwrap_or(0);
                if !oid.is_empty() && exp > now {
                    map.insert(oid.to_string(), exp);
                }
            }
        }
        if let Ok(mut g) = self.inner.lock() {
            *g = map;
        }
    }

    fn rewrite_disk(&self, map: &HashMap<String, u64>) {
        let Some(ref path) = self.persist_path else {
            return;
        };
        if let Some(parent) = path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let tmp = path.with_extension("jsonl.tmp");
        let Ok(mut f) = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)
        else {
            return;
        };
        let now = unix_ms_now();
        for (oid, exp) in map.iter() {
            if *exp <= now {
                continue;
            }
            let _ = writeln!(
                f,
                "{{\"order_id\":\"{}\",\"expires_unix_ms\":{}}}",
                oid.replace('\"', ""),
                exp
            );
        }
        let _ = f.flush();
        let _ = fs::rename(&tmp, path);
    }

    pub fn insert(&self, order_id: &str) {
        let exp = unix_ms_now().saturating_add(self.ttl.as_millis() as u64);
        if let Ok(mut g) = self.inner.lock() {
            g.insert(order_id.to_string(), exp);
            self.rewrite_disk(&g);
        }
    }

    pub fn contains(&self, order_id: &str) -> bool {
        let Ok(mut g) = self.inner.lock() else {
            return false;
        };
        let now = unix_ms_now();
        g.retain(|_, exp| *exp > now);
        let hit = g.contains_key(order_id);
        // Opportunistic compact persist
        if self.persist_path.is_some() {
            self.rewrite_disk(&g);
        }
        hit
    }

    /// Late fill against tombstone must NOT be ignored.
    pub fn late_fill_must_claim(&self, order_id: &str) -> bool {
        self.contains(order_id)
    }
}

/// Watchdog decision when exchange position size > 0.
#[derive(Debug, Clone, PartialEq)]
pub enum ProtectionWatchdogAction {
    OkCovered,
    /// Drain entries + restore planned_sl if placeable.
    RestorePlannedSl { planned_sl: f64 },
    /// Drain + reduceOnly market close (planned_sl missing/crossed/rejected).
    FailClosedMarketClose,
}

pub fn protection_watchdog_decide(
    position_size: f64,
    active_stop_covers_full_qty: bool,
    planned_sl: Option<f64>,
    planned_sl_placeable: bool,
) -> ProtectionWatchdogAction {
    if !(position_size.is_finite() && position_size.abs() > 1e-12) {
        return ProtectionWatchdogAction::OkCovered;
    }
    if active_stop_covers_full_qty {
        return ProtectionWatchdogAction::OkCovered;
    }
    match planned_sl {
        Some(sl) if planned_sl_placeable && sl.is_finite() => {
            ProtectionWatchdogAction::RestorePlannedSl { planned_sl: sl }
        }
        _ => ProtectionWatchdogAction::FailClosedMarketClose,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn truth(status: &str, cum: f64, leaves: f64, exec: bool, pos_d: f64, px: f64) -> OrderTerminalTruth {
        OrderTerminalTruth {
            order_status: status.into(),
            cum_exec_qty: cum,
            avg_price: Some(px),
            leaves_qty: leaves,
            execution_recon_nonempty: exec,
            position_delta_abs: pos_d,
        }
    }

    #[test]
    fn a_fill_before_cancel_request_claims() {
        // A. fill before cancel request — status already Filled
        let o = reconcile_after_cancel_requested(&truth("Filled", 65.0, 0.0, true, 65.0, 76.82));
        assert!(matches!(o, CancelReconcileOutcome::ClaimFill { partial: false, .. }));
        assert!(!may_requote_after(&o));
        assert!(!may_release_reservation(V3OrderFsmState::Filled, 65.0));
    }

    #[test]
    fn b_fill_during_cancel_rest_claims() {
        // B. cancel REST in flight but cum already >0
        let o = reconcile_after_cancel_requested(&truth("New", 65.0, 0.0, false, 0.0, 76.82));
        assert!(matches!(o, CancelReconcileOutcome::ClaimFill { .. }));
    }

    #[test]
    fn c_cancel_ack_then_late_ws_fill_via_exec_recon() {
        // C. status canceled locally but execution recon nonempty → claim
        let o = reconcile_after_cancel_requested(&truth("Cancelled", 0.0, 0.0, true, 0.0, 0.0));
        assert!(matches!(o, CancelReconcileOutcome::ClaimFill { .. }));
    }

    #[test]
    fn d_rest_fill_before_ws() {
        let o = reconcile_after_cancel_requested(&truth("Filled", 65.0, 0.0, false, 0.0, 76.82));
        assert!(matches!(o, CancelReconcileOutcome::ClaimFill { fill_qty, .. } if (fill_qty-65.0).abs()<1e-9));
    }

    #[test]
    fn e_ws_fill_before_rest_via_position_delta() {
        let o = reconcile_after_cancel_requested(&truth("New", 0.0, 65.0, false, 65.0, 76.82));
        assert!(matches!(o, CancelReconcileOutcome::ClaimFill { .. }));
    }

    #[test]
    fn f_partial_fill_cancel_remainder() {
        let o = reconcile_after_cancel_requested(&truth("PartiallyFilled", 20.0, 45.0, true, 20.0, 76.82));
        match o {
            CancelReconcileOutcome::ClaimFill { partial, fill_qty, .. } => {
                assert!(partial);
                assert!((fill_qty - 20.0).abs() < 1e-9);
            }
            _ => panic!("expected partial claim"),
        }
        assert!(!may_requote_after(&o));
    }

    #[test]
    fn g_duplicate_claim_idempotent_qty() {
        let o1 = reconcile_after_cancel_requested(&truth("Filled", 65.0, 0.0, true, 65.0, 76.82));
        let o2 = reconcile_after_cancel_requested(&truth("Filled", 65.0, 0.0, true, 65.0, 76.82));
        assert_eq!(o1, o2);
    }

    #[test]
    fn h_tombstone_forces_late_fill_claim() {
        let t = LateFillTombstone::new(Duration::from_secs(600));
        t.insert("oid-1");
        assert!(t.late_fill_must_claim("oid-1"));
        assert!(!t.late_fill_must_claim("oid-other"));
    }

    /// TOMBSTONE_RESTART_RECOVERY_TEST: durable JSONL survives drop + reload (process restart).
    #[test]
    fn tombstone_restart_recovery_test() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("late_fill_tombstone.jsonl");
        {
            let t = LateFillTombstone::with_persist(Duration::from_secs(600), Some(path.clone()));
            t.insert("oid-restart-1");
            assert!(t.late_fill_must_claim("oid-restart-1"));
        }
        // Simulate new process: fresh instance, same path.
        let t2 = LateFillTombstone::with_persist(Duration::from_secs(600), Some(path));
        assert!(
            t2.late_fill_must_claim("oid-restart-1"),
            "TOMBSTONE_RESTART_RECOVERY_TEST durable claim"
        );
        assert!(!t2.late_fill_must_claim("oid-never-seen"));
    }

    #[test]
    fn i_watchdog_detects_position_without_sl() {
        let a = protection_watchdog_decide(65.0, false, Some(76.99), true);
        assert_eq!(a, ProtectionWatchdogAction::RestorePlannedSl { planned_sl: 76.99 });
        let b = protection_watchdog_decide(65.0, false, Some(76.99), false);
        assert_eq!(b, ProtectionWatchdogAction::FailClosedMarketClose);
        let c = protection_watchdog_decide(65.0, true, None, false);
        assert_eq!(c, ProtectionWatchdogAction::OkCovered);
    }

    #[test]
    fn j_cancel_requested_never_releases() {
        assert!(!may_release_reservation(V3OrderFsmState::CancelRequested, 0.0));
        assert!(!may_release_reservation(V3OrderFsmState::CancelRequested, 1.0));
        assert!(may_release_reservation(V3OrderFsmState::CancelledZeroFill, 0.0));
        assert!(!may_release_reservation(V3OrderFsmState::CancelledZeroFill, 1.0));
    }

    #[test]
    fn k_two_symbols_independent_tombstones() {
        let t = LateFillTombstone::new(Duration::from_secs(60));
        t.insert("sol-oid");
        t.insert("eth-oid");
        assert!(t.late_fill_must_claim("sol-oid"));
        assert!(t.late_fill_must_claim("eth-oid"));
    }

    #[test]
    fn cancelled_zero_fill_only_when_clean() {
        let o = reconcile_after_cancel_requested(&truth("Cancelled", 0.0, 0.0, false, 0.0, 0.0));
        assert_eq!(o, CancelReconcileOutcome::CancelledZeroFill);
        assert!(may_requote_after(&o));
        assert!(may_release_reservation(V3OrderFsmState::CancelledZeroFill, 0.0));
    }

    #[test]
    fn fsm_transitions() {
        assert_eq!(
            on_cancel_requested(V3OrderFsmState::Placed),
            Some(V3OrderFsmState::CancelRequested)
        );
        let claim = CancelReconcileOutcome::ClaimFill {
            fill_price: 1.0,
            fill_qty: 1.0,
            partial: false,
        };
        assert_eq!(
            apply_reconcile(V3OrderFsmState::CancelRequested, &claim),
            V3OrderFsmState::Filled
        );
    }

    #[test]
    fn exposure_released_after_fill_forbidden() {
        assert!(!may_release_reservation(V3OrderFsmState::Filled, 65.0));
        assert!(!may_release_reservation(V3OrderFsmState::PartiallyFilled, 20.0));
        assert!(!may_release_reservation(V3OrderFsmState::Placed, 1.0));
    }

    #[test]
    fn phase4_contract_assertions() {
        let fill = CancelReconcileOutcome::ClaimFill {
            fill_price: 76.82,
            fill_qty: 65.0,
            partial: false,
        };
        assert!(!may_requote_after(&fill), "REQUOTE_AFTER_ANY_FILL=0");
        assert!(
            !may_release_reservation(V3OrderFsmState::Filled, 65.0),
            "RESERVATION_RELEASE_AFTER_FILL=0"
        );
        assert!(
            !may_release_reservation(V3OrderFsmState::CancelRequested, 0.0),
            "CANCEL_REQUESTED must not release"
        );
        let zero = CancelReconcileOutcome::CancelledZeroFill;
        assert!(may_requote_after(&zero));
        assert!(may_release_reservation(V3OrderFsmState::CancelledZeroFill, 0.0));
        assert_eq!(
            protection_watchdog_decide(1.0, false, None, false),
            ProtectionWatchdogAction::FailClosedMarketClose,
            "PROTECTION_WATCHDOG_FAIL_CLOSED=YES"
        );
        // J: planned_sl retained for watchdog restore across fill→SL gap.
        remember_planned_sl("SOL/USDT:USDT", 76.99);
        assert_eq!(planned_sl_for("SOL/USDT:USDT"), Some(76.99));
        clear_planned_sl("SOL/USDT:USDT");
    }
}
