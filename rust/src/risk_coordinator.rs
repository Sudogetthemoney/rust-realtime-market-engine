//! RiskCoordinator (4.x): наблюдатель экспозиции и Shadow Ledger; единственный писатель `emergency_only`
//! в `RiskGate` (кроме тестовых хуков). Все включения/снятия идут через `RiskEmergencyHandle` → канал → этот цикл.
//! Логи `[RISK_COORDINATOR]` при смене `emergency_only: false ↔ true`; VPIN cooldown и watchdog — в Tokio-цикле
//! (не `std::thread` в стратегии), чтобы release не терялся.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwap;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

use crate::audit::emergency_truncation::{EmergencyRegimeAuditRecord, EmergencyTruncationAuditor};
use crate::config::Config;
use crate::risk_gate::RiskGate;
use crate::shadow_ledger::ShadowLedger;
use crate::state_persistence::SentinelSnapshot;

/// Интервал цикла по умолчанию (сек), если `run_risk_coordinator_loop(..., interval_sec)` передан `0`.
pub const DEFAULT_INTERVAL_SEC: u64 = 5;

/// Если `emergency_only` остаётся true дольше этого времени с момента последней активации — принудительный сброс.
pub const WATCHDOG_FORCE_RELEASE_AFTER_MS: u64 = 300_000;

#[derive(Debug, Clone)]
pub enum EmergencyCommand {
    Set {
        value: bool,
        reason: &'static str,
    },
    /// VPIN: включить (если ещё нет) и снять по дедлайну; повтор продлевает дедлайн.
    VpinCooldown {
        duration_secs: u64,
    },
}

/// Клонировать дёшево; отправка из любого потока (Strategy sync, Gateway, main).
#[derive(Clone)]
pub struct RiskEmergencyHandle {
    inner: Arc<RiskEmergencyInner>,
}

struct RiskEmergencyInner {
    tx: UnboundedSender<EmergencyCommand>,
    /// Пока true — `trigger_vpin_cooldown` не шлёт в канал (шторм из N символов). Сброс в координаторе при release VPIN.
    vpin_cooldown_sent: AtomicBool,
}

impl RiskEmergencyHandle {
    pub fn set_emergency_only(&self, value: bool, reason: &'static str) {
        let _ = self.inner.tx.send(EmergencyCommand::Set { value, reason });
    }

    /// Один вызов на «волну» токсичности: дальнейшие вызовы из других символов/тиков игнорируются до сброса.
    /// `true`, если команда ушла в координатор (первый триггер волны до release).
    pub fn trigger_vpin_cooldown(&self, duration_secs: u64) -> bool {
        if self
            .inner
            .vpin_cooldown_sent
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return false;
        }
        let _ = self
            .inner
            .tx
            .send(EmergencyCommand::VpinCooldown { duration_secs });
        true
    }

    /// Вызывается из `run_risk_coordinator_loop` при снятии VPIN cooldown — снова разрешить команду из стратегии.
    pub fn reset_vpin_cooldown_suppress(&self) {
        self.inner
            .vpin_cooldown_sent
            .store(false, Ordering::Release);
    }
}

pub fn risk_emergency_channel() -> (RiskEmergencyHandle, UnboundedReceiver<EmergencyCommand>) {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    (
        RiskEmergencyHandle {
            inner: Arc::new(RiskEmergencyInner {
                tx,
                vpin_cooldown_sent: AtomicBool::new(false),
            }),
        },
        rx,
    )
}

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

struct CoordinatorEmergencyState {
    /// Wall-clock ms последнего перехода false → true (для длительности в логе и watchdog).
    since_ms: Option<u64>,
    vpin_deadline_ms: Option<u64>,
    prev_shadow_breach: bool,
    prev_exposure_breach: bool,
    /// P5.2: wall-clock последней **успешной** смены `emergency_only` (для debounce shadow/exposure).
    last_emergency_flip_wall_ms: Option<u64>,
    active_reason: Option<&'static str>,
    active_blocked_start: u64,
    affected_symbols: Vec<String>,
}

impl CoordinatorEmergencyState {
    fn new() -> Self {
        Self {
            since_ms: None,
            vpin_deadline_ms: None,
            prev_shadow_breach: false,
            prev_exposure_breach: false,
            last_emergency_flip_wall_ms: None,
            active_reason: None,
            active_blocked_start: 0,
            affected_symbols: Vec::new(),
        }
    }
}

fn apply_emergency_transition(
    risk_gate: &RiskGate,
    st: &mut CoordinatorEmergencyState,
    value: bool,
    reason: &'static str,
    debounce_interval_ms: u64,
    debounce_applies: bool,
) {
    let was = risk_gate.is_emergency_only();
    if was == value {
        return;
    }
    let now = now_epoch_ms();
    if debounce_applies && debounce_interval_ms > 0 {
        if let Some(lf) = st.last_emergency_flip_wall_ms {
            if now.saturating_sub(lf) < debounce_interval_ms {
                tracing::warn!(
                    "[RISK_COORDINATOR] emergency_only flip suppressed (debounce {}ms, reason={} target={})",
                    debounce_interval_ms,
                    reason,
                    value
                );
                return;
            }
        }
    }
    risk_gate.set_emergency_only_atomic(value, if value { Some(reason) } else { None });
    st.last_emergency_flip_wall_ms = Some(now);
    if value {
        st.since_ms = Some(now);
        st.active_reason = Some(reason);
        st.active_blocked_start = risk_gate.emergency_only_blocked_entries_count();
        tracing::info!(
            "[RISK_COORDINATOR] emergency_only: false -> true (reason={})",
            reason
        );
        RiskGate::maybe_alert_emergency_only_activated();
    } else {
        let dur_s = st
            .since_ms
            .map(|s| now.saturating_sub(s) / 1000)
            .unwrap_or(0);
        tracing::info!(
            "[RISK_COORDINATOR] emergency_only: true -> false (reason={}) — EmergencyOnly released after {}s",
            reason, dur_s
        );
        st.since_ms = None;
        st.vpin_deadline_ms = None;
        st.active_reason = None;
    }
}

fn emit_emergency_regime_audit(
    auditor: Option<&Arc<EmergencyTruncationAuditor>>,
    risk_gate: &RiskGate,
    st: &CoordinatorEmergencyState,
    release_reason: &'static str,
) {
    let Some(auditor) = auditor else {
        return;
    };
    let now = now_epoch_ms();
    let start = st.since_ms.unwrap_or(now);
    let blocked_now = risk_gate.emergency_only_blocked_entries_count();
    let rec = EmergencyRegimeAuditRecord {
        ts_ms: start,
        cause: normalize_emergency_cause(st.active_reason.unwrap_or("unknown")).to_string(),
        affected_symbols: st.affected_symbols.clone(),
        duration_ms: now.saturating_sub(start),
        release_reason: release_reason.to_string(),
        risk_gate_before: true,
        risk_gate_after: false,
        entries_blocked_during_lock: blocked_now.saturating_sub(st.active_blocked_start),
    };
    auditor.append_regime(rec);
}

fn normalize_emergency_cause(reason: &str) -> &'static str {
    let r = reason.to_ascii_lowercase();
    if r.contains("vpin") {
        "VPIN"
    } else if r.contains("feed") || r.contains("data_age") {
        "feed_stale"
    } else if r.contains("exposure") {
        "exposure"
    } else if r.contains("ptrm") || r.contains("loss") {
        "PTRM"
    } else if r.contains("queue") {
        "queue"
    } else if r.contains("ofi") {
        "OFI"
    } else {
        "unknown"
    }
}

fn handle_emergency_command(
    risk_gate: &RiskGate,
    st: &mut CoordinatorEmergencyState,
    cmd: EmergencyCommand,
    suppress_handle: &RiskEmergencyHandle,
    auditor: Option<&Arc<EmergencyTruncationAuditor>>,
) {
    match cmd {
        EmergencyCommand::Set { value, reason } => {
            let was_em = risk_gate.is_emergency_only();
            if !value && was_em {
                emit_emergency_regime_audit(auditor, risk_gate, st, reason);
            }
            apply_emergency_transition(risk_gate, st, value, reason, 0, false);
            if !value && was_em {
                suppress_handle.reset_vpin_cooldown_suppress();
            }
        }
        EmergencyCommand::VpinCooldown { duration_secs } => {
            // Мин. 15 с: иначе при 0/1 в конфиге — EmergencyOnly мигает раз в секунду → спам MARKET CALM / TG.
            let secs = duration_secs.max(15).min(300);
            let now = now_epoch_ms();
            let proposed = now.saturating_add(secs.saturating_mul(1000));
            // Уже в окне VPIN cooldown — только продлить дедлайн, без повторного лога/шторма.
            if let Some(dl) = st.vpin_deadline_ms {
                if now < dl {
                    st.vpin_deadline_ms = Some(dl.max(proposed));
                    if !risk_gate.is_emergency_only() {
                        apply_emergency_transition(risk_gate, st, true, "vpin", 0, false);
                    }
                    return;
                }
            }
            st.vpin_deadline_ms = Some(
                st.vpin_deadline_ms
                    .map(|x| x.max(proposed))
                    .unwrap_or(proposed),
            );
            if !risk_gate.is_emergency_only() {
                apply_emergency_transition(risk_gate, st, true, "vpin", 0, false);
            }
            tracing::info!(
                "[VPIN] EmergencyOnly activated for {}s cooldown (deadline coordinated)",
                secs
            );
        }
    }
}

/// Раз в `interval_sec` (или `DEFAULT_INTERVAL_SEC`, если передан `0`): hot-reload config, ShadowLedger,
/// экспозиция по sentinel_positions; команды с `rx_emergency`; VPIN дедлайн; watchdog >300s.
pub async fn run_risk_coordinator_loop(
    sentinel_positions: Arc<
        tokio::sync::RwLock<std::collections::HashMap<String, SentinelSnapshot>>,
    >,
    risk_gate: Arc<RiskGate>,
    config_swap: Arc<ArcSwap<Config>>,
    shadow_ledger: Option<Arc<ShadowLedger>>,
    interval_sec: u64,
    mut rx_emergency: UnboundedReceiver<EmergencyCommand>,
    risk_emergency_handle: RiskEmergencyHandle,
    emergency_truncation_auditor: Option<Arc<EmergencyTruncationAuditor>>,
) {
    let sec = if interval_sec > 0 {
        interval_sec
    } else {
        DEFAULT_INTERVAL_SEC
    };
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(sec));
    let mut st = CoordinatorEmergencyState::new();

    loop {
        tokio::select! {
            biased;
            cmd = rx_emergency.recv() => {
                match cmd {
                    Some(c) => handle_emergency_command(
                        risk_gate.as_ref(),
                        &mut st,
                        c,
                        &risk_emergency_handle,
                        emergency_truncation_auditor.as_ref(),
                    ),
                    None => tracing::warn!("[RISK_COORDINATOR] emergency channel closed — continuing periodic loop only"),
                }
            }
            _ = interval.tick() => {
                let config = config_swap.load_full();
                let debounce_ms = config
                    .risk_gate_min_transition_interval_sec
                    .saturating_mul(1000);

                if let Some(ref shadow) = shadow_ledger {
                    let available = shadow.available();
                    let min_available = config.app.sentinel.min_available_margin_usdt;
                    let shadow_breach = available <= min_available;
                    if shadow_breach != st.prev_shadow_breach {
                        if shadow_breach {
                            tracing::warn!(
                                "[RISK_COORDINATOR] ShadowLedger: available={:.2} <= min_available={:.2} — emergency_only",
                                available,
                                min_available
                            );
                            apply_emergency_transition(
                                risk_gate.as_ref(),
                                &mut st,
                                true,
                                "shadow_ledger",
                                debounce_ms,
                                debounce_ms > 0,
                            );
                        } else {
                            tracing::info!(
                                "[RISK_COORDINATOR] ShadowLedger: available={:.2} > min_available={:.2} (recovered)",
                                available,
                                min_available
                            );
                        }
                        st.prev_shadow_breach = shadow_breach;
                    } else if shadow_breach {
                        apply_emergency_transition(
                            risk_gate.as_ref(),
                            &mut st,
                            true,
                            "shadow_ledger",
                            debounce_ms,
                            debounce_ms > 0,
                        );
                    }
                }

                let guard = sentinel_positions.read().await;
                st.affected_symbols = guard.keys().cloned().collect();
                let exposure: f64 = guard
                    .values()
                    .map(|s| s.entry_price * s.contracts)
                    .sum();
                drop(guard);

                // Drift watchdog (task FIX MOMENTUM_V2 EXPOSURE LEAK AFTER TP/SL
                // ZERO-POSITION RACE): если `RiskGate.total_exposure_usdt` расходится
                // с суммой локальных sentinel-позиций — это остаточная утечка после
                // пропущенного reduce-only fill / rare не-reconciled zero-position.
                // Корректируем RiskGate вниз до локальной суммы. Не трогаем биржу.
                // Epsilon защищает от false-positive (ct_val≠1, float-ошибки).
                let riskgate_exposure = risk_gate.total_exposure_usdt();
                let drift_eps = (riskgate_exposure * 0.01).max(10.0);
                if riskgate_exposure > exposure + drift_eps {
                    if let Some((before, after)) =
                        risk_gate.correct_exposure_down_to(exposure)
                    {
                        let delta = before - after;
                        tracing::warn!(
                            target: "alerts",
                            "[EXPOSURE_RECONCILE_DRIFT] riskgate_exposure_before={:.2} local_positions_exposure={:.2} delta={:.2} corrected=true (riskgate={:.2} after)",
                            before,
                            exposure,
                            delta,
                            after
                        );
                    } else {
                        tracing::info!(
                            "[EXPOSURE_RECONCILE_DRIFT] riskgate_exposure_before={:.2} local_positions_exposure={:.2} delta={:.2} corrected=false (no-op under write lock)",
                            riskgate_exposure,
                            exposure,
                            riskgate_exposure - exposure,
                        );
                    }
                }

                let limit = config.app.sentinel.max_exposure_usdt;
                let exposure_breach = limit > 0.0 && exposure > limit;
                if exposure_breach != st.prev_exposure_breach {
                    if exposure_breach {
                        tracing::warn!(
                            "[RISK_COORDINATOR] Exposure {:.0} > limit {:.0} — emergency_only",
                            exposure,
                            limit
                        );
                        apply_emergency_transition(
                            risk_gate.as_ref(),
                            &mut st,
                            true,
                            "exposure_limit",
                            debounce_ms,
                            debounce_ms > 0,
                        );
                    } else {
                        tracing::info!(
                            "[RISK_COORDINATOR] Exposure {:.0} within limit {:.0}",
                            exposure,
                            limit
                        );
                    }
                    st.prev_exposure_breach = exposure_breach;
                } else if exposure_breach {
                    apply_emergency_transition(
                        risk_gate.as_ref(),
                        &mut st,
                        true,
                        "exposure_limit",
                        debounce_ms,
                        debounce_ms > 0,
                    );
                }

                let now = now_epoch_ms();
                if let Some(dl) = st.vpin_deadline_ms {
                    if now >= dl {
                        st.vpin_deadline_ms = None;
                        risk_emergency_handle.reset_vpin_cooldown_suppress();
                        if risk_gate.is_emergency_only() {
                            emit_emergency_regime_audit(
                                emergency_truncation_auditor.as_ref(),
                                risk_gate.as_ref(),
                                &st,
                                "vpin_cooldown",
                            );
                            apply_emergency_transition(
                                risk_gate.as_ref(),
                                &mut st,
                                false,
                                "vpin_cooldown",
                                0,
                                false,
                            );
                        }
                    }
                }

                if risk_gate.is_emergency_only() {
                    if let Some(since) = st.since_ms {
                        if now.saturating_sub(since) > WATCHDOG_FORCE_RELEASE_AFTER_MS {
                            tracing::warn!(
                                "[RISK_WATCHDOG] EmergencyOnly stale >300s — force release"
                            );
                            emit_emergency_regime_audit(
                                emergency_truncation_auditor.as_ref(),
                                risk_gate.as_ref(),
                                &st,
                                "watchdog_stale",
                            );
                            apply_emergency_transition(
                                risk_gate.as_ref(),
                                &mut st,
                                false,
                                "watchdog_stale",
                                0,
                                false,
                            );
                            risk_emergency_handle.reset_vpin_cooldown_suppress();
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn risk_coordinator_default_interval() {
        assert_eq!(DEFAULT_INTERVAL_SEC, 5);
    }

    #[test]
    fn risk_coordinator_exposure_proxy() {
        let snap = SentinelSnapshot {
            symbol: "BTC/USDT:USDT".into(),
            direction_long: true,
            entry_price: 50000.0,
            contracts: 0.1,
            sl_price: 49000.0,
            tp_levels: vec![],
            tp_done: vec![],
            be_sl_sent: false,
            be_sl_exchange_confirmed: false,
            max_unrealized_pnl_pct: 0.0,
            max_adverse_pnl_pct: 0.0,
            entry_ts_ms: 0,
            strategy: "ABSORPTION".into(),
            entry_context_obi: 0.0,
            entry_context_vpin: 0.0,
            confidence_score: 0,
            sl_update_count: 0,
            order_link_id: String::new(),
            regime_at_open: String::new(),
            planned_entry_price: 50000.0,
            entry_was_maker: false,
            tp_sl_confirmed: true,
            entry_mid_price: 0.0,
            entry_microprice: 0.0,
            contracts_opened_max: 0.1,
            close_market_wall_ms: 0,
            initial_sl_price: 0.0,
            v3_post_tp0_sl_stage_done: false,
            v3_tp1_profit_lock_done: false,
        };
        let exposure = snap.entry_price * snap.contracts;
        assert_eq!(exposure, 5000.0);
    }

    #[test]
    fn risk_coordinator_limit_check() {
        let limit = 10_000.0;
        let exposure_ok = 9_000.0;
        let exposure_over = 11_000.0;
        assert!(exposure_ok <= limit);
        assert!(exposure_over > limit);
    }

    /// Pure policy helper (tests/shape mirrored — без tokio-runtime): ровно та же
    /// математика, что и в `run_risk_coordinator_loop` tick handler для
    /// `[EXPOSURE_RECONCILE_DRIFT]`.
    fn exposure_drift_should_correct(riskgate_exposure: f64, local_exposure: f64) -> bool {
        let eps = (riskgate_exposure * 0.01).max(10.0);
        riskgate_exposure > local_exposure + eps
    }

    #[test]
    fn drift_watchdog_corrects_when_riskgate_above_local() {
        let g = RiskGate::new(10_000.0, 5, 0.0, 20_000.0);
        g.add_exposure(5_000.0);
        assert!(exposure_drift_should_correct(
            g.total_exposure_usdt(),
            2_000.0
        ));
        let corr = g.correct_exposure_down_to(2_000.0);
        assert_eq!(corr, Some((5_000.0, 2_000.0)));
    }

    #[test]
    fn drift_watchdog_noop_when_values_match() {
        let g = RiskGate::new(10_000.0, 5, 0.0, 20_000.0);
        g.add_exposure(1_234.0);
        assert!(!exposure_drift_should_correct(
            g.total_exposure_usdt(),
            1_234.0
        ));
    }

    #[test]
    fn drift_watchdog_ignores_tiny_gap_within_epsilon() {
        // Epsilon = max(riskgate*1%, 10). При rg=5000 это 50. Разрыв 5 USDT
        // внутри epsilon → коррекция не должна срабатывать.
        let g = RiskGate::new(10_000.0, 5, 0.0, 20_000.0);
        g.add_exposure(5_000.0);
        assert!(!exposure_drift_should_correct(
            g.total_exposure_usdt(),
            4_995.0
        ));
        assert!(!exposure_drift_should_correct(
            g.total_exposure_usdt(),
            4_950.5
        ));
    }

    #[test]
    fn drift_watchdog_ignores_when_riskgate_below_local() {
        let g = RiskGate::new(10_000.0, 5, 0.0, 20_000.0);
        g.add_exposure(1_000.0);
        assert!(!exposure_drift_should_correct(
            g.total_exposure_usdt(),
            3_000.0
        ));
        assert_eq!(g.correct_exposure_down_to(3_000.0), None);
        assert!((g.total_exposure_usdt() - 1_000.0).abs() < 1e-9);
    }
}
