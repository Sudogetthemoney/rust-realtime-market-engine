//! Sentinel 3.0: Gateway Thread — приём OrderCommand, проверка latency kill-switch, исполнение через ExchangeClient.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::atr_cache::AtrCache;
use crate::bybit;
use crate::config::Config;
use crate::config::MomentumV3LimitPriceMode;
use crate::execution_dedup::FillEventDedup;
use crate::order_rtt_tracker::OrderRttTracker;
use crate::risk_coordinator::RiskEmergencyHandle;
use crate::risk_gate::RiskGate;
use crate::sequence_manager::SequenceManager;
use crate::shadow_ledger::ShadowLedger;

use crate::strategy::momentum_v3_no_trade_diag::V3NoTradeDiagInner;

/// Карта ожидания WS-подтверждения IOC fill.
/// Ключ: `orderLinkId` (известен до отправки REST-запроса).
/// Значение: oneshot для `(fill_price, exec_qty_delta, cum_exec_qty)` — `cum` совпадает с ключом дедупа WS.
/// Private WS при исполнении ордера кладёт данные в канал → IOC handler продолжает без REST polling.
pub type IocFillWaiters = dashmap::DashMap<String, tokio::sync::oneshot::Sender<(f64, f64, f64)>>;

#[inline]
fn gateway_wall_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// REST-снимок позиции перед Open*: блокируем и дубль в ту же сторону (иначе Bybit принимает второй ордер → двойной сайз).
fn veto_reason_if_existing_position_blocks_open(
    existing_res: Result<Option<(String, f64, String)>, String>,
    direction_long: bool,
) -> Option<String> {
    match existing_res {
        Ok(Some((side, contracts, _))) => {
            if !contracts.is_finite() || contracts.abs() < 1e-9 {
                return None;
            }
            let same_long = direction_long && side.eq_ignore_ascii_case("long");
            let same_short = !direction_long && side.eq_ignore_ascii_case("short");
            if same_long || same_short {
                return Some(format!(
                    "position already open: {} size={:.6}",
                    side, contracts
                ));
            }
            let opposite = (direction_long && side.eq_ignore_ascii_case("short"))
                || (!direction_long && side.eq_ignore_ascii_case("long"));
            if opposite {
                return Some(format!("opposite position exists: {}", side));
            }
            None
        }
        Ok(None) => None,
        Err(e) => {
            tracing::warn!(
                "[SENTINEL_GW] get_position_for_symbol before open failed: {} — proceed (no veto)",
                e
            );
            None
        }
    }
}

#[inline]
fn tpsl_err_is_skip_zero_confirmed(msg: &str) -> bool {
    msg.contains(bybit::TPSL_SKIP_ZERO_POSITION_CONFIRMED)
}

/// Округление вниз до шага объёма (qty_step / lot_sz). Exact integer step units — no f64 floor trap.
fn floor_to_step(qty: f64, step: f64) -> f64 {
    crate::qty_step_units::floor_to_step_exact(qty, step)
}

#[inline]
fn round_price_to_tick(px: f64, tick: f64) -> f64 {
    if !px.is_finite() || tick <= 0.0 {
        return px;
    }
    (px / tick).round() * tick
}

/// After tick snap, TP legs must remain strictly monotonic (LONG: TP0<TP1<TP2 above entry).
fn log_momentum_v3_tp_ladder_invalid_if_needed(
    symbol: &str,
    direction_long: bool,
    entry_px: f64,
    tp_prices: &[f64],
    tick_sz: f64,
    sl_pct: f64,
) {
    if tp_prices.len() < 3 {
        return;
    }
    let t0 = round_price_to_tick(tp_prices[0], tick_sz);
    let t1 = round_price_to_tick(tp_prices[1], tick_sz);
    let t2 = round_price_to_tick(tp_prices[2], tick_sz);
    let monotonic = if direction_long {
        t0 > entry_px && t1 > t0 && t2 > t1
    } else {
        t0 < entry_px && t1 < t0 && t2 < t1
    };
    let collapsed_ticks = t0 == t1 || t1 == t2 || t0 == t2;
    if monotonic && !collapsed_ticks {
        return;
    }
    let reason = if collapsed_ticks {
        "collapsed_after_tick_rounding"
    } else {
        "non_monotonic"
    };
    tracing::warn!(
        target: "strategy",
        "[MOMENTUM_V3_TP_LADDER_INVALID] symbol={} reason={} entry={:.8} sl_pct={:.6} tick_size={:.8} tp0_raw={:.8} tp1_raw={:.8} tp2_raw={:.8} tp0_snap={:.8} tp1_snap={:.8} tp2_snap={:.8}",
        symbol,
        reason,
        entry_px,
        sl_pct,
        tick_sz,
        tp_prices[0],
        tp_prices[1],
        tp_prices[2],
        t0,
        t1,
        t2,
    );
}

#[inline]
fn classify_momentum_v3_limit_outcome(skip_detail: &str) -> &'static str {
    if skip_detail.contains("postonly") || skip_detail.contains("post_only") {
        return "post_only_reject";
    }
    if skip_detail.contains("ttl") {
        return "expired_unfilled";
    }
    if skip_detail.contains("runaway")
        || skip_detail.contains("zone")
        || skip_detail.contains("spread")
        || skip_detail == "no_fill_session_none"
    {
        return "cancelled";
    }
    if skip_detail.contains("requote")
        || skip_detail.contains("unsafe")
        || skip_detail.contains("no_improvement")
    {
        return "requoted";
    }
    "unknown"
}

async fn log_momentum_v3_limit_outcome(
    client: &Arc<dyn crate::exchange::ExchangeClient + Send + Sync>,
    symbol: &str,
    side_long: bool,
    limit_px: f64,
    ttl_ms: u64,
    placed_wall_ms: u64,
    order_id: &str,
    outcome: &'static str,
    skip_detail: &str,
) {
    let (bid, ask) = match client.fetch_ticker(symbol).await {
        Ok((b, a, _)) => (b, a),
        Err(_) => (f64::NAN, f64::NAN),
    };
    let age_ms = gateway_wall_ms().saturating_sub(placed_wall_ms);
    tracing::info!(
        target: "strategy",
        "[MOMENTUM_V3_LIMIT_OUTCOME] reason={} symbol={} side={} limit_price={:.8} best_bid={:.8} best_ask={:.8} ttl_ms={} age_ms={} order_id={} detail={}",
        outcome,
        symbol,
        if side_long { "LONG" } else { "SHORT" },
        limit_px,
        bid,
        ask,
        ttl_ms,
        age_ms,
        order_id,
        skip_detail,
    );
}

/// Лестница reduce-only TP на бирже. Если tp0/tp1 после `floor` не проходят `qty_step` / `min_sz`,
/// схлопываем все ноги в **один** лимит по цене **VWA** (веса из `tp_close_pcts`), чтобы не плодить
/// `[SENTINEL_TP_SKIP]` на малых позициях (например 0.01 ETH при шаге 0.01).
fn sentinel_tp_ladder_plan(
    fill_sz: f64,
    tp_prices: &[f64],
    tp_close_pcts: &[f64],
    qty_step: f64,
    min_sz: f64,
    tick_sz: f64,
) -> Vec<(f64, f64, Option<usize>)> {
    let n = tp_prices.len().min(tp_close_pcts.len()).min(3);
    if n == 0 || fill_sz <= 0.0 || !fill_sz.is_finite() {
        return Vec::new();
    }
    // Exact step-unit allocation: non-last = floor(units*pct), last absorbs remainder.
    // NEAR: 3065.2 / 0.1 → 30652 units → 1042.1 + 1011.5 + 1011.6 (no f64 floor trap).
    let tp_qtys =
        crate::qty_step_units::allocate_tp_leg_qtys(fill_sz, &tp_close_pcts[..n], qty_step);
    let need_merge = (0..n.saturating_sub(1)).any(|i| {
        tp_qtys
            .get(i)
            .map(|q| *q < qty_step || *q < min_sz)
            .unwrap_or(true)
    });
    if !need_merge {
        let mut out = Vec::new();
        for i in 0..n {
            let q = tp_qtys[i];
            let p = tp_prices[i];
            if q >= qty_step && q >= min_sz {
                out.push((p, q, Some(i)));
            }
        }
        return out;
    }
    let sp: f64 = tp_close_pcts.iter().take(n).sum();
    if sp <= 1e-18 {
        return Vec::new();
    }
    let mut w = 0.0_f64;
    for i in 0..n {
        w += tp_prices[i] * tp_close_pcts[i];
    }
    w /= sp;
    let w = round_price_to_tick(w, tick_sz);
    let q = floor_to_step(fill_sz, qty_step);
    tracing::info!(
        target: "strategy",
        "[SENTINEL_TP_MERGE] fill_sz={:.6} → single reduce-only @ px={} qty={} (qty_step={} min_sz={} legs={})",
        fill_sz,
        w,
        q,
        qty_step,
        min_sz,
        n
    );
    if q >= qty_step && q >= min_sz {
        return vec![(w, q, None)];
    }
    Vec::new()
}

/// Параллельное выставление лестницы reduce-only TP-ордеров.
/// Возвращает (price, qty) только для именованных (не MERGED) успешно выставленных ног,
/// плюс `tp_leg_order_ids[0..3]` для exact TP HIT identity (orderId → leg).
async fn place_tps_parallel(
    symbol: &str,
    client: Arc<dyn crate::exchange::ExchangeClient + Send + Sync>,
    plan: Vec<(f64, f64, Option<usize>)>,
    close_side: &str,
) -> (
    Vec<(f64, f64)>,
    [crate::sentinel_types::OrderIdBuf; 3],
    Option<String>,
) {
    use futures_util::future::join_all;
    let sym = symbol.to_string();
    let side = close_side.to_string();
    let futures: Vec<_> = plan
        .into_iter()
        .map(|(price, qty, leg)| {
            let client = client.clone();
            let sym = sym.clone();
            let side = side.clone();
            async move {
                let _ = crate::order_rate_limiter::gateway_acquire(
                    crate::order_rate_limiter::MutationClass::Tp,
                );
                let res = client
                    .place_limit_order_reduce_only(&sym, &side, qty, price)
                    .await;
                (price, qty, leg, res)
            }
        })
        .collect();
    let results = join_all(futures).await;
    let mut tp_placed = Vec::new();
    let mut leg_oids = [
        crate::sentinel_types::order_id_buf(""),
        crate::sentinel_types::order_id_buf(""),
        crate::sentinel_types::order_id_buf(""),
    ];
    let mut first_err: Option<String> = None;
    for (price, qty, leg, result) in results {
        let tag = leg
            .map(|i| format!("tp{}", i))
            .unwrap_or_else(|| "MERGED".to_string());
        match result {
            Ok(oid) => {
                tracing::info!(
                    "[SENTINEL_TP_OK] {} {}={} qty={} order_id={:?}",
                    sym,
                    tag,
                    price,
                    qty,
                    oid
                );
                if let Some(i) = leg {
                    tp_placed.push((price, qty));
                    if i < 3 {
                        if let Some(ref s) = oid {
                            leg_oids[i] = crate::sentinel_types::order_id_buf(s.as_str());
                        }
                    }
                }
            }
            Err(e) => {
                if first_err.is_none() {
                    first_err = Some(e.clone());
                }
                tracing::warn!(
                    "[SENTINEL_TP_ERR] {} {}={} qty={} error: {}",
                    sym,
                    tag,
                    price,
                    qty,
                    e
                );
            }
        }
    }
    (tp_placed, leg_oids, first_err)
}

/// TP после fill открытия: **MOMENTUM_V2** и **MOMENTUM_V3_LIMIT_PULLBACK** по `tp_ratios` из команды
/// (`momentum_v2_tp*_r` / adaptive), а не по `absorption_tp*_atr_mult`.
fn tp_prices_for_open_fill(
    fill_px: f64,
    direction_long: bool,
    sl_pct: f64,
    tp_ratios: &[f64],
    strategy_name: &str,
    atr: f64,
    fill_sz: f64,
    ct_val: f64,
    config: &Config,
) -> Vec<f64> {
    if strategy_name == "MOMENTUM_V2" || strategy_name == "MOMENTUM_V3_LIMIT_PULLBACK" {
        tracing::debug!(
            target: "strategy",
            "[SENTINEL_TP_M2_R] symbol_strategy={} fill={:.8} sl_pct_cmd={:.5} tp_ratios={:?}",
            strategy_name,
            fill_px,
            sl_pct,
            tp_ratios
        );
        return engine::calc_tp_prices(
            fill_px,
            sl_pct,
            tp_ratios,
            direction_long,
            config.exchange_fee_total,
            config.be_extra_tick_pct,
        );
    }
    if atr > 0.0 {
        let (tp0_m, tp1_m, tp2_m) = match strategy_name {
            "VACUUM" => (
                config.vacuum_tp0_atr_mult,
                config.vacuum_tp1_atr_mult,
                config.vacuum_tp2_atr_mult,
            ),
            _ => (
                config.absorption_tp0_atr_mult,
                config.absorption_tp1_atr_mult,
                config.absorption_tp2_atr_mult,
            ),
        };
        return engine::calc_tp_prices_atr(
            fill_px,
            direction_long,
            atr,
            sl_pct,
            config.app.sentinel.sl_atr_mult,
            tp0_m,
            tp1_m,
            tp2_m,
            config.exchange_fee_total,
            config.be_extra_tick_pct,
            config.app.sentinel.min_tp_usdt,
            ct_val,
            fill_sz,
        );
    }
    tracing::warn!(
        "[SENTINEL_TP_FALLBACK] {} ATR=0, using R-ratio ladder",
        strategy_name
    );
    engine::calc_tp_prices(
        fill_px,
        sl_pct,
        tp_ratios,
        direction_long,
        config.exchange_fee_total,
        config.be_extra_tick_pct,
    )
}

/// R для текста уведомления: |TP − entry| / |entry − SL| по фактическим ценам после fill.
/// Не смешивать с `tp_ratios` в `OrderCommand` — при `tp0_r=0` лестница всё равно может быть
/// подтянута `calc_tp_prices` / BE-guard, а в TG тогда ошибочно печаталось «R=0.0».
#[inline]
fn effective_tp_r_for_notify(fill_px: f64, sl_px: f64, tp_px: f64, direction_long: bool) -> f64 {
    let risk = (fill_px - sl_px).abs();
    if !risk.is_finite() || risk < 1e-12 {
        return 0.0;
    }
    let reward = if direction_long {
        tp_px - fill_px
    } else {
        fill_px - tp_px
    };
    if !reward.is_finite() || reward <= 0.0 {
        return 0.0;
    }
    reward / risk
}

/// 110007/InsufficientAB: 1) попытка сразу, 2) через 500 ms — 95%, 3) через 2000 ms — 80%, затем `[ORDER_ABORT]`.
async fn place_open_with_margin_backoff<F, Fut>(
    symbol: &str,
    initial_contracts: f64,
    min_sz: f64,
    lot_sz: f64,
    order_rtt: Option<&Arc<OrderRttTracker>>,
    mut place: F,
) -> Result<Option<String>, String>
where
    F: FnMut(f64) -> Fut,
    Fut: std::future::Future<Output = Result<Option<String>, String>>,
{
    let mut t1 = gateway_wall_ms();
    let http_t0 = std::time::Instant::now();
    let mut r = place(initial_contracts).await;
    let http_ms = http_t0.elapsed().as_millis() as u64;
    if let (Some(rt), Ok(Some(ref oid))) = (order_rtt, &r) {
        if !oid.is_empty() {
            rt.record_sent(oid.as_str(), t1);
            rt.record_http_rtt_ms(symbol, oid.as_str(), http_ms);
        }
    }
    if r.is_ok() {
        return r;
    }
    let e0 = r.as_ref().err().map(|s| s.as_str()).unwrap_or("");
    if !bybit::is_margin_balance_error(e0) {
        return r;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let c1 = (initial_contracts * 0.95 / lot_sz).floor() * lot_sz;
    let c1 = c1.max(min_sz);
    t1 = gateway_wall_ms();
    let http_t1 = std::time::Instant::now();
    r = place(c1).await;
    let http_ms1 = http_t1.elapsed().as_millis() as u64;
    if let (Some(rt), Ok(Some(ref oid))) = (order_rtt, &r) {
        if !oid.is_empty() {
            rt.record_sent(oid.as_str(), t1);
            rt.record_http_rtt_ms(symbol, oid.as_str(), http_ms1);
        }
    }
    if r.is_ok() {
        return r;
    }
    let e1 = r.as_ref().err().map(|s| s.as_str()).unwrap_or("");
    if !bybit::is_margin_balance_error(e1) {
        return r;
    }
    tokio::time::sleep(Duration::from_millis(2000)).await;
    let c2 = (initial_contracts * 0.80 / lot_sz).floor() * lot_sz;
    let c2 = c2.max(min_sz);
    t1 = gateway_wall_ms();
    let http_t2 = std::time::Instant::now();
    r = place(c2).await;
    let http_ms2 = http_t2.elapsed().as_millis() as u64;
    if let (Some(rt), Ok(Some(ref oid))) = (order_rtt, &r) {
        if !oid.is_empty() {
            rt.record_sent(oid.as_str(), t1);
            rt.record_http_rtt_ms(symbol, oid.as_str(), http_ms2);
        }
    }
    if r.is_ok() {
        return r;
    }
    let e2 = r.as_ref().err().map(|s| s.as_str()).unwrap_or("");
    if bybit::is_margin_balance_error(e2) {
        tracing::error!(
            target: "alerts",
            "[ORDER_ABORT] reason=insufficient_balance retries=3 symbol={}",
            symbol
        );
        return Err(format!("insufficient_balance after margin retries: {}", e2));
    }
    r
}

/// Позиция уже закрыта (TP/SL), а `UpdateSl` ещё в очереди — Bybit отвечает 10001 / zero position.
fn bybit_err_is_zero_position_race(msg: &str) -> bool {
    let m = msg.to_lowercase();
    m.contains("10001") && m.contains("zero") && m.contains("position")
}
use crate::core::NotificationManager;
use crate::engine;
use crate::exchange::ExchangeClient;
use crate::sentinel_types::{
    close_fill_order_id, exit_reason_buf, gateway_reason_buf, order_id_buf, skip_reason_buf,
    symbol_buf, GatewayResult, MakerFillEvent, MomentumV3FillMeta, MomentumV3GatewayFunnelSnap,
    OrderCommand, SymbolBuf,
};
use crate::slippage_tracker::{SlippageRecord, SlippageTracker};
use crate::strategy::momentum_v3;

fn order_symbol(cmd: &OrderCommand) -> &str {
    match cmd {
        OrderCommand::OpenMarket { symbol, .. } => symbol.as_str(),
        OrderCommand::OpenLimitIOC { symbol, .. } => symbol.as_str(),
        OrderCommand::OpenMaker { symbol, .. } => symbol.as_str(),
        OrderCommand::MomentumV3LimitPullback { symbol, .. } => symbol.as_str(),
        OrderCommand::CloseMarket { symbol, .. } => symbol.as_str(),
        OrderCommand::SymbolTradingProtectionsCleanup { symbol, .. } => symbol.as_str(),
        OrderCommand::CancelOrder { symbol, .. } => symbol.as_str(),
        OrderCommand::UpdateSl { symbol, .. } => symbol.as_str(),
        OrderCommand::SmartExitCancelTpLimits { symbol, .. } => symbol.as_str(),
        OrderCommand::SmartExitChasePlace { symbol, .. } => symbol.as_str(),
        OrderCommand::SmartExitChaseAmend { symbol, .. } => symbol.as_str(),
    }
}

fn order_sent_at_ms(cmd: &OrderCommand) -> u64 {
    match cmd {
        OrderCommand::OpenMarket { sent_at_ms, .. } => *sent_at_ms,
        OrderCommand::OpenLimitIOC { sent_at_ms, .. } => *sent_at_ms,
        OrderCommand::OpenMaker { sent_at_ms, .. } => *sent_at_ms,
        OrderCommand::MomentumV3LimitPullback { sent_at_ms, .. } => *sent_at_ms,
        OrderCommand::CloseMarket { sent_at_ms, .. } => *sent_at_ms,
        OrderCommand::SymbolTradingProtectionsCleanup { sent_at_ms, .. } => *sent_at_ms,
        OrderCommand::CancelOrder { sent_at_ms, .. } => *sent_at_ms,
        OrderCommand::UpdateSl { sent_at_ms, .. } => *sent_at_ms,
        OrderCommand::SmartExitCancelTpLimits { sent_at_ms, .. } => *sent_at_ms,
        OrderCommand::SmartExitChasePlace { sent_at_ms, .. } => *sent_at_ms,
        OrderCommand::SmartExitChaseAmend { sent_at_ms, .. } => *sent_at_ms,
    }
}

/// Мс от `sent_at_ms` команды до текущего момента (для TG: signal → fill).
#[inline]
fn elapsed_since_sent_ms(sent_at_ms: u64) -> u64 {
    let now = chrono::Utc::now().timestamp_millis().max(0) as u64;
    now.saturating_sub(sent_at_ms)
}

fn is_open_command(cmd: &OrderCommand) -> bool {
    matches!(
        cmd,
        OrderCommand::OpenMarket { .. }
            | OrderCommand::OpenLimitIOC { .. }
            | OrderCommand::OpenMaker { .. }
            | OrderCommand::MomentumV3LimitPullback { .. }
    )
}

#[derive(Clone, Copy)]
struct V3PullbackGatewayDiag<'a> {
    symbol: &'a str,
    side: &'static str,
    order_link_id: &'a str,
    limit_price: f64,
    qty: f64,
}

fn v3_pullback_gateway_diag(cmd: &OrderCommand) -> Option<V3PullbackGatewayDiag<'_>> {
    match cmd {
        OrderCommand::MomentumV3LimitPullback {
            symbol,
            direction_long,
            contracts,
            limit_price,
            order_link_id,
            ..
        } => Some(V3PullbackGatewayDiag {
            symbol: symbol.as_str(),
            side: if *direction_long { "LONG" } else { "SHORT" },
            order_link_id: order_link_id.as_str(),
            limit_price: *limit_price,
            qty: *contracts,
        }),
        _ => None,
    }
}

fn momentum_v3_gateway_log_command_skipped(
    d: V3PullbackGatewayDiag<'_>,
    reason: &str,
    active_position_count: usize,
    pending_order_count: usize,
    has_open_position_for_symbol: bool,
    has_pending_for_symbol: bool,
    gateway_state: &str,
    veto_detail: Option<&str>,
) {
    if let Some(vd) = veto_detail {
        tracing::warn!(
            target: "strategy",
            "[MOMENTUM_V3_GATEWAY_COMMAND_SKIPPED] symbol={} side={} order_link_id={} limit_price={:.8} qty={:.6} reason={} active_position_count={} pending_order_count={} has_open_position_for_symbol={} has_pending_for_symbol={} gateway_state={} veto_detail={}",
            d.symbol,
            d.side,
            d.order_link_id,
            d.limit_price,
            d.qty,
            reason,
            active_position_count,
            pending_order_count,
            has_open_position_for_symbol,
            has_pending_for_symbol,
            gateway_state,
            vd,
        );
    } else {
        tracing::warn!(
            target: "strategy",
            "[MOMENTUM_V3_GATEWAY_COMMAND_SKIPPED] symbol={} side={} order_link_id={} limit_price={:.8} qty={:.6} reason={} active_position_count={} pending_order_count={} has_open_position_for_symbol={} has_pending_for_symbol={} gateway_state={}",
            d.symbol,
            d.side,
            d.order_link_id,
            d.limit_price,
            d.qty,
            reason,
            active_position_count,
            pending_order_count,
            has_open_position_for_symbol,
            has_pending_for_symbol,
            gateway_state,
        );
    }
}

async fn momentum_v3_gateway_emit_skipped_after_recv(
    cmd: &OrderCommand,
    reason: &str,
    client: &Arc<dyn ExchangeClient + Send + Sync>,
    risk_gate: Option<&Arc<RiskGate>>,
    shadow_ledger: Option<&Arc<ShadowLedger>>,
    sequence_manager: Option<&Arc<SequenceManager>>,
) {
    let Some(d) = v3_pullback_gateway_diag(cmd) else {
        return;
    };
    let pos_chk = client.get_position_for_symbol(d.symbol).await;
    let has_open = match &pos_chk {
        Ok(Some((_, contracts, _))) => contracts.abs() >= 1e-9,
        _ => false,
    };
    let pending_order_count = shadow_ledger
        .map(|s| s.pending_reserve_entry_count())
        .unwrap_or(0);
    let has_pending_for_symbol = shadow_ledger
        .map(|s| s.has_pending_reserve_for_symbol(d.symbol))
        .unwrap_or(false);
    let active_position_count = risk_gate.map(|g| g.positions_count()).unwrap_or(0);
    let gateway_state = sequence_manager
        .map(|sm| format!("{:?}", sm.state()))
        .unwrap_or_else(|| "none".to_string());
    momentum_v3_gateway_log_command_skipped(
        d,
        reason,
        active_position_count,
        pending_order_count,
        has_open,
        has_pending_for_symbol,
        gateway_state.as_str(),
        None,
    );
}

#[inline]
fn gateway_result_symbol(res: &GatewayResult) -> &str {
    match res {
        GatewayResult::Filled { symbol, .. } => symbol.as_str(),
        GatewayResult::Skipped { symbol, .. } => symbol.as_str(),
        GatewayResult::Cancelled { symbol, .. } => symbol.as_str(),
        GatewayResult::Error { symbol, .. } => symbol.as_str(),
        GatewayResult::PositionClosed { symbol, .. } => symbol.as_str(),
        GatewayResult::TpSlSetResult { symbol, .. } => symbol.as_str(),
        GatewayResult::MomentumV3LimitPlaced { symbol, .. } => symbol.as_str(),
        GatewayResult::SmartExitTpCancelled { symbol, .. } => symbol.as_str(),
        GatewayResult::SmartExitChasePlaced { symbol, .. } => symbol.as_str(),
        GatewayResult::SmartExitChaseAmendOk { symbol, .. } => symbol.as_str(),
        GatewayResult::SmartExitChaseAmendFailed { symbol, .. } => symbol.as_str(),
    }
}

/// P0-2/P0-3: дедуп `Filled` + ограниченная блокировка на канале результатов.
pub fn push_gateway_result(
    tx: &flume::Sender<GatewayResult>,
    res: GatewayResult,
    dedup: &FillEventDedup,
    timeout_ms: u64,
    risk_emergency: Option<&RiskEmergencyHandle>,
) {
    if let GatewayResult::Filled {
        ref order_id,
        fill_size_cum,
        ..
    } = res
    {
        if !order_id.is_empty() {
            let key = crate::execution_dedup::fill_dedup_key(order_id.as_str(), fill_size_cum);
            if dedup.is_duplicate(&key) {
                tracing::warn!(target: "alerts", "[EXEC_DEDUP] duplicate fill ignored key={}", key);
                return;
            }
        }
    }
    if timeout_ms == 0 {
        match tx.send(res) {
            Ok(()) => {}
            Err(e) => {
                let sym = gateway_result_symbol(&e.0);
                tracing::error!(
                    target: "alerts",
                    "[GATEWAY_RESULT_SEND_FAILED] symbol={} err={}",
                    sym,
                    e
                );
            }
        }
        return;
    }
    match tx.send_timeout(res, Duration::from_millis(timeout_ms)) {
        Ok(()) => {}
        Err(flume::SendTimeoutError::Timeout(r)) => {
            tracing::error!(
                target: "alerts",
                "[GATEWAY_RESULT_TIMEOUT] send blocked {}ms — emergency_only",
                timeout_ms
            );
            if let Some(h) = risk_emergency {
                h.set_emergency_only(true, "gateway_result_timeout");
            }
            let sym_owned = gateway_result_symbol(&r).to_string();
            match tx.try_send(r) {
                Ok(()) => {}
                Err(te) => {
                    tracing::error!(
                        target: "alerts",
                        "[GATEWAY_RESULT_RECOVERY_TRY_SEND_FAILED] symbol={} err={}",
                        sym_owned,
                        te
                    );
                }
            }
        }
        Err(flume::SendTimeoutError::Disconnected(r)) => {
            let sym = gateway_result_symbol(&r);
            tracing::error!(
                target: "alerts",
                "[GATEWAY_RESULT_SEND_DISCONNECTED] symbol={} reason=result_channel_disconnected",
                sym
            );
        }
    }
}

/// P0-3: private WS — `try_send` на канал результатов; при серии `Full` → `emergency_only`.
/// `true` если `Filled` ушёл в канал strategy (для `mark_seen` дедупа после доставки).
pub fn push_gateway_result_ws_try(
    tx: &flume::Sender<GatewayResult>,
    res: GatewayResult,
    risk_emergency: Option<&RiskEmergencyHandle>,
    ws_drop_streak: &mut u32,
    panic_threshold: u32,
    exec_id: &str,
    symbol: &str,
) -> bool {
    match tx.try_send(res) {
        Ok(()) => {
            *ws_drop_streak = 0;
            true
        }
        Err(flume::TrySendError::Full(_)) => {
            tracing::error!(
                target: "alerts",
                "[WS_RESULT_DROP] result channel full — financial Filled lost symbol={} execId={}",
                symbol,
                exec_id
            );
            *ws_drop_streak = ws_drop_streak.saturating_add(1);
            if panic_threshold > 0 && *ws_drop_streak >= panic_threshold {
                tracing::error!(
                    target: "alerts",
                    "[WS_RESULT_DROP] {} consecutive drops — emergency_only",
                    panic_threshold
                );
                if let Some(h) = risk_emergency {
                    h.set_emergency_only(true, "ws_result_drop_streak");
                }
                *ws_drop_streak = 0;
            }
            false
        }
        Err(flume::TrySendError::Disconnected(_)) => false,
    }
}

/// V3.2: UpdateSl executed off the main gateway actor so unrelated-symbol HTTP
/// (e.g. HBAR entry+TPSL) cannot block protective SL updates on ADA.
async fn execute_update_sl_command(
    cmd: OrderCommand,
    client: Arc<dyn ExchangeClient + Send + Sync>,
    config: Arc<Config>,
) -> Option<GatewayResult> {
    let OrderCommand::UpdateSl {
        symbol,
        direction_long,
        entry_price,
        new_sl_price,
        peak_price_debug,
        ..
    } = cmd
    else {
        return None;
    };
    let _plan = crate::safe_sl_replace::plan_sl_replace(true);
    debug_assert!(!crate::safe_sl_replace::is_unprotected_cancel_first(&_plan));
    let sl_pct_fallback = config
        .app
        .sentinel
        .absorption_sl_pct
        .max(config.app.sentinel.vacuum_sl_pct)
        .max(0.1);
    tracing::warn!(
        target: "strategy",
        "[SL_DEBUG] symbol={} entry={:.6} direction={} sl_in={:.6} peak_price={:.6} mode=in_place_trading_stop",
        symbol.as_str(),
        entry_price,
        if direction_long { "LONG" } else { "SHORT" },
        new_sl_price,
        peak_price_debug
    );
    let sl_from_update = engine::update_trading_stop_sl_price(
        entry_price,
        new_sl_price,
        sl_pct_fallback,
        direction_long,
    );
    let _ = crate::order_rate_limiter::gateway_acquire(
        crate::order_rate_limiter::MutationClass::ProtectiveSl,
    );
    let ts_res = client
        .set_trading_stop(
            symbol.as_str(),
            None,
            Some(sl_from_update),
            Some(direction_long),
        )
        .await;
    let (ok, detail) = match &ts_res {
        Ok(()) => {
            tracing::info!(
                "[SENTINEL_SL_OK] {} new_sl={} (UpdateSl BE trading-stop in-place)",
                symbol,
                sl_from_update
            );
            (true, gateway_reason_buf(""))
        }
        Err(e) => {
            let es = e.to_string();
            if bybit_err_is_zero_position_race(&es) {
                tracing::info!(
                    "[SENTINEL_SL_SKIP] {} UpdateSl ignored — zero position (BE stop filled before ack / already flat)",
                    symbol
                );
                (true, gateway_reason_buf("zero_position_race"))
            } else {
                tracing::error!(
                    "[SENTINEL_SL_ERR] {} {:?} (previous SL left intact — no cancel-first)",
                    symbol,
                    e
                );
                (false, gateway_reason_buf(&e))
            }
        }
    };
    Some(GatewayResult::TpSlSetResult {
        symbol,
        ok,
        detail,
        tp_leg_order_ids: [
            order_id_buf(""),
            order_id_buf(""),
            order_id_buf(""),
        ],
    })
}

/// Запуск Gateway Thread: приём OrderCommand, проверка latency kill-switch, исполнение ордеров.
/// P5: уведомление о выходе — Strategy → Notification Worker (`tx_notify`), не Gateway.
/// rx_cancel_maker — Cancel-on-Invalid: Strategy шлёт symbol, если Maker-сигнал ABSORPTION перестал быть валидным (OBI/velocity).
pub async fn run_gateway_thread(
    rx: flume::Receiver<OrderCommand>,
    tx_result: flume::Sender<GatewayResult>,
    client: Arc<dyn ExchangeClient + Send + Sync>,
    config: Arc<Config>,
    notifications: Option<Arc<NotificationManager>>,
    slippage_tracker: Option<Arc<SlippageTracker>>,
    atr_cache: Option<Arc<AtrCache>>,
    rx_cancel_maker: flume::Receiver<SymbolBuf>,
    risk_gate: Option<Arc<RiskGate>>,
    risk_emergency: Option<RiskEmergencyHandle>,
    shadow_ledger: Option<Arc<ShadowLedger>>,
    sequence_manager: Option<Arc<SequenceManager>>,
    fill_event_dedup: Arc<FillEventDedup>,
    rx_maker_fill: Option<flume::Receiver<MakerFillEvent>>,
    order_rtt: Option<Arc<OrderRttTracker>>,
    ioc_fill_waiters: Option<Arc<IocFillWaiters>>,
    v3_no_trade_diag: Option<Arc<V3NoTradeDiagInner>>,
    graceful_shutdown: Option<Arc<crate::graceful_shutdown::GracefulShutdown>>,
) {
    if let Some(core) = config.thread_affinity_gateway_core {
        crate::thread_affinity::pin_current_thread_to_core(core);
    }
    let v3_nd = v3_no_trade_diag;
    let killswitch_ms = config.app.sentinel.latency_killswitch_ms;
    let gw_timeout_ms = config.gateway_result_send_timeout_ms;
    let send_res = |r: GatewayResult| {
        push_gateway_result(
            &tx_result,
            r,
            fill_event_dedup.as_ref(),
            gw_timeout_ms,
            risk_emergency.as_ref(),
        );
    };
    let hol_registry = crate::gateway_hol_fix::LifecycleRegistry::new();
    let hol_dispatch = crate::gateway_hol_fix::NonblockingHolDispatcher::new(hol_registry.clone());
    let cancel_router = crate::gateway_hol_fix::CancelMakerRouter::new();
    loop {
        // Drain cancel-maker without blocking command progress across symbols.
        while let Ok(sym) = rx_cancel_maker.try_recv() {
            cancel_router.route(&sym);
        }

        // Phase-2 shutdown: after exchange flat, stop accepting commands and join HOL workers.
        if graceful_shutdown
            .as_ref()
            .is_some_and(|sd| sd.is_workers_stopping())
        {
            tracing::warn!(
                target: "strategy",
                "[HOL_SHUTDOWN] workers_stopping=true active_lifecycle_tasks={} active_handles={}",
                hol_registry.active_task_count(),
                hol_dispatch.active_handles()
            );
            hol_dispatch.request_shutdown();
            hol_dispatch.join_all().await;
            break;
        }

        let cmd = tokio::select! {
            biased;
            _ = async {
                let Some(ref sd) = graceful_shutdown else {
                    std::future::pending::<()>().await;
                    return;
                };
                loop {
                    if sd.is_workers_stopping() {
                        return;
                    }
                    sd.notify.notified().await;
                }
            } => {
                tracing::warn!(
                    target: "strategy",
                    "[HOL_SHUTDOWN] notify workers_stopping active_lifecycle_tasks={}",
                    hol_registry.active_task_count()
                );
                hol_dispatch.request_shutdown();
                hol_dispatch.join_all().await;
                break;
            }
            recv = rx.recv_async() => match recv {
            Ok(c) => c,
            Err(_) => {
                tracing::error!(
                    target: "strategy",
                    "[MOMENTUM_V3_GATEWAY_RX_CLOSED] reason=order_command_receiver_disconnected"
                );
                hol_dispatch.request_shutdown();
                hol_dispatch.join_all().await;
                tracing::info!(
                    target: "strategy",
                    "[HOL_SHUTDOWN] active_lifecycle_tasks={}",
                    hol_registry.active_task_count()
                );
                break;
            }
        },
        };
        let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
        let sent_at = order_sent_at_ms(&cmd);
        let age_ms = now_ms.saturating_sub(sent_at);
        if killswitch_ms > 0 && age_ms > killswitch_ms {
            let sym_log = order_symbol(&cmd);
            tracing::warn!(
                "[LATENCY_KILLSWITCH] {} age_ms={} > {}ms — не исполняем",
                sym_log,
                age_ms,
                killswitch_ms
            );
            if let Some(ref n) = notifications {
                let _ = n
                    .send_warning_dedup(
                        "sentinel_latency_killswitch",
                        &format!(
                            "Sentinel: команда устарела (age {}ms > {}ms), ордер не исполнен. Symbol: {}",
                            age_ms, killswitch_ms, sym_log
                        ),
                        60,
                    )
                    .await;
            }
            momentum_v3_gateway_emit_skipped_after_recv(
                &cmd,
                "latency_killswitch",
                &client,
                risk_gate.as_ref(),
                shadow_ledger.as_ref(),
                sequence_manager.as_ref(),
            )
            .await;
            send_res(GatewayResult::Error {
                symbol: symbol_buf(sym_log),
                reason: gateway_reason_buf(&format!(
                    "latency_killswitch: age_ms={} > {}ms",
                    age_ms, killswitch_ms
                )),
            });
            continue;
        }

        // V3.2 HOL: never await long IO on the global recv task.
        // Dispatch entire command lifecycle to a managed per-symbol worker.
        {
            let symbol_key = order_symbol(&cmd).to_string();
            let (setup_id, open_order_hint) = match &cmd {
                OrderCommand::MomentumV3LimitPullback {
                    v3_setup_id,
                    order_link_id,
                    ..
                } => (
                    v3_setup_id.as_str().to_string(),
                    order_link_id.as_str().to_string(),
                ),
                _ => ("cmd".to_string(), "na".to_string()),
            };
            let life = match &cmd {
                OrderCommand::MomentumV3LimitPullback { .. }
                | OrderCommand::OpenMarket { .. }
                | OrderCommand::OpenMaker { .. }
                | OrderCommand::OpenLimitIOC { .. } => hol_registry.bump_generation(
                    &symbol_key,
                    &setup_id,
                    &open_order_hint,
                ),
                OrderCommand::UpdateSl { .. }
                | OrderCommand::CancelOrder { .. }
                | OrderCommand::SmartExitCancelTpLimits { .. }
                | OrderCommand::SmartExitChasePlace { .. }
                | OrderCommand::SmartExitChaseAmend { .. }
                | OrderCommand::SymbolTradingProtectionsCleanup { .. } => hol_registry
                    .current_lifecycle(&symbol_key)
                    .unwrap_or_else(|| {
                        hol_registry.bump_generation(&symbol_key, &setup_id, &open_order_hint)
                    }),
                _ => hol_registry
                    .current_lifecycle(&symbol_key)
                    .unwrap_or_else(|| {
                        hol_registry.bump_generation(&symbol_key, &setup_id, &open_order_hint)
                    }),
            };

            let client = client.clone();
            let config = config.clone();
            let notifications = notifications.clone();
            let slippage_tracker = slippage_tracker.clone();
            let atr_cache = atr_cache.clone();
            let risk_gate = risk_gate.clone();
            let risk_gate_bp = risk_gate.clone();
            let risk_emergency = risk_emergency.clone();
            let shadow_ledger = shadow_ledger.clone();
            let sequence_manager = sequence_manager.clone();
            let fill_event_dedup = fill_event_dedup.clone();
            let order_rtt = order_rtt.clone();
            let ioc_fill_waiters = ioc_fill_waiters.clone();
            let v3_nd = v3_nd.clone();
            let tx_result = tx_result.clone();
            let cancel_router = cancel_router.clone();
            let rx_maker_fill = rx_maker_fill.clone();
            let gw_timeout_ms = gw_timeout_ms;
            let cancel_rx_for_symbol = cancel_router.take_rx(&symbol_key);
            let hol_registry_task = hol_registry.clone();

            hol_dispatch.dispatch_async(life.clone(), move || {
                let life = life;
                let hol_registry = hol_registry_task;
                async move {
                if !hol_registry.may_mutate(&life) {
                    tracing::warn!(
                        target: "strategy",
                        "[HOL_STALE_SKIP_BEFORE_RUN] symbol={} generation={}",
                        life.symbol,
                        life.generation
                    );
                    return;
                }
                process_one_gateway_command(
                    cmd,
                    client,
                    config,
                    notifications,
                    slippage_tracker,
                    atr_cache,
                    risk_gate,
                    risk_emergency,
                    shadow_ledger,
                    sequence_manager,
                    fill_event_dedup,
                    order_rtt,
                    ioc_fill_waiters,
                    v3_nd,
                    tx_result,
                    gw_timeout_ms,
                    rx_maker_fill,
                    cancel_rx_for_symbol,
                    life,
                    hol_registry,
                )
                .await;
            }});
            if let Some(ref rg) = risk_gate_bp {
                if rg.is_backpressure_reduce_only()
                    && rx.len() < crate::risk_gate::BACKPRESSURE_CLEAR_THRESHOLD
                {
                    rg.set_backpressure_reduce_only(false);
                }
            }
            continue;
        }

    }
}

fn abort_open_if_entries_draining(
    risk_gate: &Option<Arc<RiskGate>>,
    risk_reserved_notional: &mut f64,
    shadow_ledger: &Option<Arc<ShadowLedger>>,
    open_notional: f64,
) -> bool {
    let block = risk_gate
        .as_ref()
        .map(|g| !g.entry_place_allowed())
        .unwrap_or(false);
    if !block {
        return false;
    }
    tracing::warn!(
        target: "strategy",
        "[ENTRIES_DRAIN_ABORT_PLACE] reserved={:.4} — no new entry HTTP after drain",
        *risk_reserved_notional
    );
    if *risk_reserved_notional > 0.0 {
        if let Some(rg) = risk_gate {
            rg.release_reserved_exposure(*risk_reserved_notional);
        }
        *risk_reserved_notional = 0.0;
    }
    if open_notional > 0.0 {
        if let Some(sh) = shadow_ledger {
            sh.release(open_notional);
        }
    }
    true
}

/// Process a single OrderCommand off the global HOL recv loop (per-symbol serial worker).
async fn process_one_gateway_command(
    cmd: OrderCommand,
    client: Arc<dyn ExchangeClient + Send + Sync>,
    config: Arc<Config>,
    notifications: Option<Arc<NotificationManager>>,
    slippage_tracker: Option<Arc<SlippageTracker>>,
    atr_cache: Option<Arc<AtrCache>>,
    risk_gate: Option<Arc<RiskGate>>,
    risk_emergency: Option<RiskEmergencyHandle>,
    shadow_ledger: Option<Arc<ShadowLedger>>,
    sequence_manager: Option<Arc<SequenceManager>>,
    fill_event_dedup: Arc<FillEventDedup>,
    order_rtt: Option<Arc<OrderRttTracker>>,
    ioc_fill_waiters: Option<Arc<IocFillWaiters>>,
    v3_nd: Option<Arc<V3NoTradeDiagInner>>,
    tx_result: flume::Sender<GatewayResult>,
    gw_timeout_ms: u64,
    rx_maker_fill: Option<flume::Receiver<MakerFillEvent>>,
    rx_cancel_maker: flume::Receiver<crate::sentinel_types::SymbolBuf>,
    life: crate::gateway_hol_fix::LifecycleId,
    hol_registry: Arc<crate::gateway_hol_fix::LifecycleRegistry>,
) {
    let send_res = |r: GatewayResult| {
        push_gateway_result(
            &tx_result,
            r,
            fill_event_dedup.as_ref(),
            gw_timeout_ms,
            risk_emergency.as_ref(),
        );
    };
    let mut open_notional = 0.0f64;
    let mut risk_reserved_notional = 0.0f64;
    let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
    let sent_at = order_sent_at_ms(&cmd);
        if is_open_command(&cmd) {
            // V3 FAIL_CLOSED TP contract: before exposure reservation / HTTP place.
            if let OrderCommand::MomentumV3LimitPullback {
                symbol,
                direction_long,
                limit_price,
                sl_pct,
                tp_ratios,
                tick_size,
                v3_setup_id,
                ..
            } = &cmd
            {
                // Defense in depth: block reservation/HTTP even if strategy check was bypassed.
                // Do not bump PASS counters here (strategy already counted on the happy path).
                if let Err(skip) = crate::v3_tp_contract::evaluate_v3_tp_contract(
                    *limit_price,
                    *sl_pct,
                    tp_ratios.as_slice(),
                    *direction_long,
                    config.exchange_fee_total,
                    config.be_extra_tick_pct,
                    *tick_size,
                ) {
                    crate::v3_tp_contract::log_v3_tp_contract_skip(
                        symbol.as_str(),
                        *direction_long,
                        &skip,
                        v3_setup_id.as_str(),
                    );
                    momentum_v3_gateway_emit_skipped_after_recv(
                        &cmd,
                        "v3_tp_contract_skip",
                        &client,
                        risk_gate.as_ref(),
                        shadow_ledger.as_ref(),
                        sequence_manager.as_ref(),
                    )
                    .await;
                    send_res(GatewayResult::Error {
                        symbol: symbol.clone(),
                        reason: gateway_reason_buf("v3_tp_contract_skip"),
                    });
                    return;
                }
            }
            // Notional для check_before_open: из команды (pre-calculated в Strategy, без await) или fallback через API.
            let notional = match &cmd {
                OrderCommand::OpenMarket { .. } => 0.0,
                OrderCommand::OpenMaker {
                    notional_usdt,
                    symbol,
                    contracts,
                    entry_price,
                    ..
                } => {
                    if let Some(n) = notional_usdt {
                        *n
                    } else {
                        client
                            .get_instrument_info_cached(symbol.as_str())
                            .await
                            .ok()
                            .map(|(ct_val, _, _, _, _, _, _)| *contracts * *entry_price * ct_val)
                            .unwrap_or(0.0)
                    }
                }
                OrderCommand::OpenLimitIOC {
                    notional_usdt,
                    symbol,
                    contracts,
                    limit_price,
                    ..
                } => {
                    if let Some(n) = notional_usdt {
                        *n
                    } else {
                        client
                            .get_instrument_info_cached(symbol.as_str())
                            .await
                            .ok()
                            .map(|(ct_val, _, _, _, _, _, _)| *contracts * *limit_price * ct_val)
                            .unwrap_or(0.0)
                    }
                }
                OrderCommand::MomentumV3LimitPullback {
                    notional_usdt,
                    symbol,
                    contracts,
                    limit_price,
                    ..
                } => {
                    if let Some(n) = notional_usdt {
                        *n
                    } else {
                        client
                            .get_instrument_info_cached(symbol.as_str())
                            .await
                            .ok()
                            .map(|(ct_val, _, _, _, _, _, _)| *contracts * *limit_price * ct_val)
                            .unwrap_or(0.0)
                    }
                }
                _ => 0.0,
            };
            if let Some(ref rg) = risk_gate {
                if let Err(reason) = rg.try_reserve_exposure(notional) {
                    let sym = order_symbol(&cmd);
                    tracing::warn!(
                        "[RISK_GATE] {} blocked: {} (notional={:.0})",
                        sym,
                        reason.as_str(),
                        notional
                    );
                    let skip_rs = format!("risk_gate:{}", reason.as_str());
                    momentum_v3_gateway_emit_skipped_after_recv(
                        &cmd,
                        skip_rs.as_str(),
                        &client,
                        risk_gate.as_ref(),
                        shadow_ledger.as_ref(),
                        sequence_manager.as_ref(),
                    )
                    .await;
                    send_res(GatewayResult::Error {
                        symbol: symbol_buf(sym),
                        reason: gateway_reason_buf(&format!("risk_gate: {}", reason.as_str())),
                    });
                    return;
                }
                risk_reserved_notional = notional.max(0.0);
            }
            if let Some(ref shadow) = shadow_ledger {
                if notional > 0.0 && !shadow.reserve(notional) {
                    let sym = order_symbol(&cmd);
                    tracing::warn!(
                        "[SHADOW_LEDGER] {} blocked: insufficient shadow balance (notional={:.0})",
                        sym,
                        notional
                    );
                    if risk_reserved_notional > 0.0 {
                        if let Some(ref rg) = risk_gate {
                            rg.release_reserved_exposure(risk_reserved_notional);
                        }
                        risk_reserved_notional = 0.0;
                    }
                    momentum_v3_gateway_emit_skipped_after_recv(
                        &cmd,
                        "shadow_ledger_insufficient_balance",
                        &client,
                        risk_gate.as_ref(),
                        shadow_ledger.as_ref(),
                        sequence_manager.as_ref(),
                    )
                    .await;
                    send_res(GatewayResult::Error {
                        symbol: symbol_buf(sym),
                        reason: gateway_reason_buf("shadow_ledger: insufficient balance"),
                    });
                    return;
                }
            }
            open_notional = notional;
        }
        if let Some(ref sm) = sequence_manager {
            sm.next_sent_seq();
        }

        // P11: TpSlSetResult после Filled на открытие — иначе позиции ещё нет, tp_sl_confirmed теряется.
        let mut tpsl_after_fill: Option<GatewayResult> = None;
        let result = match &cmd {
            OrderCommand::OpenMarket {
                symbol,
                direction_long,
                contracts,
                sl_pct,
                sl_price: _,
                tp_ratios,
                tp_close_pcts,
                strategy_name,
                leverage,
                order_link_id,
                sent_at_ms: _,
                entry_context,
            } => {
                let pos_chk = client.get_position_for_symbol(symbol.as_str()).await;
                if let Some(reason) =
                    veto_reason_if_existing_position_blocks_open(pos_chk, *direction_long)
                {
                    tracing::warn!(
                        "[SENTINEL_SKIP] {} — open veto: {}",
                        symbol.as_str(),
                        reason
                    );
                    send_res(GatewayResult::Error {
                        symbol: symbol.clone(),
                        reason: gateway_reason_buf(&reason),
                    });
                    return;
                }
                let mut contracts = *contracts;
                if let Ok((_, min_sz, lot_sz, _, max_mkt_order_qty, _, _)) =
                    client.get_instrument_info_cached(symbol.as_str()).await
                {
                    if max_mkt_order_qty > 0.0 {
                        contracts = contracts.min(max_mkt_order_qty);
                        contracts = (contracts / lot_sz).floor() * lot_sz;
                        contracts = contracts.max(min_sz);
                    }
                }
                let (_, min_sz, lot_sz, _, _, _, _) = client
                    .get_instrument_info_cached(symbol.as_str())
                    .await
                    .unwrap_or((1.0, 0.001, 0.001, 0.0, 0.0, 0.0, 0.0));
                // TP/SL reduce-only: must be opposite side (Bybit 110017 if same side)
                let close_side = if *direction_long { "Sell" } else { "Buy" };
                if let Some(ref sm) = sequence_manager {
                    if !sm.is_open_allowed() {
                        send_res(GatewayResult::Error {
                            symbol: symbol.clone(),
                            reason: gateway_reason_buf(&format!(
                                "ledger_state: {:?} — open blocked",
                                sm.state()
                            )),
                        });
                        return;
                    }
                }
                let olid_mkt = order_link_id.clone();
                let dir_long_mkt = *direction_long;
                if abort_open_if_entries_draining(
                    &risk_gate,
                    &mut risk_reserved_notional,
                    &shadow_ledger,
                    open_notional,
                ) {
                    send_res(GatewayResult::Error {
                        symbol: symbol.clone(),
                        reason: gateway_reason_buf("entries_drain"),
                    });
                    return;
                }
                let place_result_mkt = place_open_with_margin_backoff(
                    symbol.as_str(),
                    contracts,
                    min_sz,
                    lot_sz,
                    order_rtt.as_ref(),
                    |qty| {
                        let c = client.clone();
                        let sym = symbol.clone();
                        let ol = olid_mkt.clone();
                        let side = if dir_long_mkt { "Buy" } else { "Sell" };
                        async move {
                            c.place_market_order(sym.as_str(), side, qty, None, Some(ol.as_str()))
                                .await
                        }
                    },
                )
                .await;
                match place_result_mkt {
                    Ok(Some(order_id)) => {
                        match client
                            .verify_order_filled_with_timeout(
                                symbol.as_str(),
                                &order_id,
                                5,
                                None,
                                true,
                            )
                            .await
                        {
                            Ok((_, fill_px, fill_sz, _)) => {
                                // Strategy должна получить Filled(open) до лимитных TP: иначе private WS
                                // может прислать исполнение TP раньше, pending_opens снимется по символу,
                                // reduce-fill ошибочно пойдёт как вход → нет TP_LEG / SL в БУ.
                                send_res(GatewayResult::Filled {
                                    symbol: symbol.clone(),
                                    fill_price: fill_px,
                                    fill_size_delta: fill_sz,
                                    fill_size_cum: fill_sz,
                                    order_id: order_id_buf(&order_id),
                                    v3_fill_meta: None,
                                    exec_truth: None,
                                });
                                let skip_predictive_tp = strategy_name.as_str()
                                    == "PREDICTIVE_FLASH"
                                    && config.app.predictive_flash.skip_exchange_tp;
                                let atr = atr_cache
                                    .as_ref()
                                    .and_then(|c| {
                                        c.get_fresh(
                                            symbol.as_str(),
                                            config.app.sentinel.atr_max_age_ms,
                                        )
                                    })
                                    .unwrap_or(0.0);
                                let sl_from_fill = engine::ensure_stop_loss_on_correct_side_atr(
                                    fill_px,
                                    *sl_pct,
                                    *direction_long,
                                    atr,
                                    config.app.sentinel.sl_atr_mult,
                                );
                                let inst = client.get_instrument_info_cached(symbol.as_str()).await;
                                let (ct_val, min_sz, qty_step, tick_sz) = inst
                                    .map(|(ct, min, lot, _, _, tick, _)| {
                                        let t = if tick > 0.0 { tick } else { 0.01 };
                                        (ct, min, lot.max(0.001), t)
                                    })
                                    .unwrap_or((1.0, 0.001, 0.001, 0.01));
                                let tp_prices = tp_prices_for_open_fill(
                                    fill_px,
                                    *direction_long,
                                    *sl_pct,
                                    tp_ratios.as_slice(),
                                    strategy_name.as_str(),
                                    atr,
                                    fill_sz,
                                    ct_val,
                                    &config,
                                );
                                tracing::info!(
                                    "[SENTINEL_OPEN] {} {} contracts={:.4} entry={} sl={} (from fill)",
                                    symbol,
                                    if *direction_long { "long" } else { "short" },
                                    fill_sz,
                                    fill_px,
                                    sl_from_fill
                                );
                                let empty_leg_oids = [
                                    crate::sentinel_types::order_id_buf(""),
                                    crate::sentinel_types::order_id_buf(""),
                                    crate::sentinel_types::order_id_buf(""),
                                ];
                                let (tp_placed_mkt, leg_oids, ts_res) = if skip_predictive_tp {
                                    tracing::info!(
                                        target: "strategy",
                                        "[PREDICTIVE_DEFER_TP] {} — exchange TP ladder skipped (OBI trail)",
                                        symbol.as_str()
                                    );
                                    let ts = client
                                        .set_trading_stop(
                                            symbol.as_str(),
                                            None,
                                            Some(sl_from_fill),
                                            Some(*direction_long),
                                        )
                                        .await;
                                    (Vec::new(), empty_leg_oids, ts)
                                } else {
                                    let plan = sentinel_tp_ladder_plan(
                                        fill_sz,
                                        tp_prices.as_slice(),
                                        tp_close_pcts.as_slice(),
                                        qty_step,
                                        min_sz,
                                        tick_sz,
                                    );
                                    let tp0 = tp_prices.get(0).copied().unwrap_or(0.0);
                                    let tp1 = tp_prices.get(1).copied().unwrap_or(0.0);
                                    let tp2 = tp_prices.get(2).copied().unwrap_or(0.0);
                                    tracing::info!(
                                        "[SENTINEL_TP] {} tp0={} tp1={} tp2={}",
                                        symbol,
                                        tp0,
                                        tp1,
                                        tp2
                                    );
                                    // TP-лестница и SL выставляются параллельно.
                                    let ((placed, leg_oids, _tp_parallel_err), ts) = tokio::join!(
                                        place_tps_parallel(
                                            symbol.as_str(),
                                            client.clone(),
                                            plan,
                                            close_side,
                                        ),
                                        client.set_trading_stop(
                                            symbol.as_str(),
                                            None,
                                            Some(sl_from_fill),
                                            Some(*direction_long),
                                        )
                                    );
                                    (placed, leg_oids, ts)
                                };
                                tpsl_after_fill = Some(GatewayResult::TpSlSetResult {
                                    symbol: symbol.clone(),
                                    ok: ts_res.is_ok(),
                                    detail: gateway_reason_buf(
                                        ts_res.as_ref().err().map(|s| s.as_str()).unwrap_or(""),
                                    ),
                                    tp_leg_order_ids: leg_oids,
                                });
                                match ts_res {
                                    Ok(()) => tracing::info!(
                                        "[SENTINEL_SL_OK] {} sl={} (trading-stop)",
                                        symbol,
                                        sl_from_fill
                                    ),
                                    Err(e) => {
                                        let es = e.as_str();
                                        if tpsl_err_is_skip_zero_confirmed(es) {
                                            tracing::info!(
                                                target: "strategy",
                                                "[SL_SET_ERR] {} after fill: {} — zero_position_precheck_skip",
                                                symbol,
                                                e
                                            );
                                        } else {
                                            tracing::error!(
                                                "[SL_SET_ERR] {} after fill: {}",
                                                symbol,
                                                e
                                            );
                                            if let Some(ref n) = notifications {
                                                let _ = n
                                                    .send_warning_dedup(
                                                        "sl_not_set_after_fill",
                                                        &format!(
                                                            "⚠️ SL NOT SET for {} after fill — manual action required",
                                                            symbol.as_str()
                                                        ),
                                                        300,
                                                    )
                                                    .await;
                                            }
                                        }
                                    }
                                }
                                if let Some(ref n) = notifications {
                                    let side = if *direction_long { "long" } else { "short" };
                                    let tp_levels_notify: Vec<(f64, f64, f64)> =
                                        if skip_predictive_tp {
                                            vec![]
                                        } else {
                                            tp_prices
                                                .iter()
                                                .zip(tp_close_pcts.iter())
                                                .map(|(&p, &c)| {
                                                    (
                                                        p,
                                                        effective_tp_r_for_notify(
                                                            fill_px,
                                                            sl_from_fill,
                                                            p,
                                                            *direction_long,
                                                        ),
                                                        c,
                                                    )
                                                })
                                                .collect()
                                        };
                                    n.notify_open_filled_p7(
                                        config.app.sentinel.notify_entry_detailed,
                                        symbol.as_str(),
                                        side,
                                        *direction_long,
                                        fill_px,
                                        fill_px,
                                        fill_sz,
                                        ct_val,
                                        *leverage,
                                        strategy_name.as_str(),
                                        sl_from_fill,
                                        &tp_levels_notify,
                                        elapsed_since_sent_ms(sent_at),
                                        entry_context,
                                        "MARKET",
                                    )
                                    .await;
                                }
                                if let Some(ref rg) = risk_gate {
                                    if risk_reserved_notional > 0.0 {
                                        rg.confirm_reserved_exposure(risk_reserved_notional, fill_sz * fill_px * ct_val);
                                        risk_reserved_notional = 0.0;
                                    } else {
                                        rg.add_exposure(fill_sz * fill_px * ct_val);
                                    }
                                }
                                spawn_tp_position_monitor(
                                    symbol.clone(),
                                    fill_sz,
                                    tp_placed_mkt,
                                    client.clone(),
                                    tx_result.clone(),
                                    30,
                                    order_id.clone(),
                                );
                                None
                            }
                            Err(e) => Some(GatewayResult::Error {
                                symbol: symbol.clone(),
                                reason: gateway_reason_buf(&e),
                            }),
                        }
                    }
                    Ok(None) => Some(GatewayResult::Error {
                        symbol: symbol.clone(),
                        reason: gateway_reason_buf("place_market_order returned no order_id"),
                    }),
                    Err(e) => Some(GatewayResult::Error {
                        symbol: symbol.clone(),
                        reason: gateway_reason_buf(&e),
                    }),
                }
            }
            OrderCommand::OpenLimitIOC {
                symbol,
                direction_long,
                contracts,
                limit_price,
                sl_pct,
                tp_ratios,
                tp_close_pcts,
                strategy_name,
                leverage,
                signal_price,
                order_link_id,
                sent_at_ms: _,
                notional_usdt: _,
                entry_context,
            } => {
                let pos_chk_ioc = client.get_position_for_symbol(symbol.as_str()).await;
                if let Some(reason) =
                    veto_reason_if_existing_position_blocks_open(pos_chk_ioc, *direction_long)
                {
                    tracing::warn!(
                        "[SENTINEL_SKIP] {} — open veto: {}",
                        symbol.as_str(),
                        reason
                    );
                    send_res(GatewayResult::Error {
                        symbol: symbol.clone(),
                        reason: gateway_reason_buf(&reason),
                    });
                    return;
                }
                let mut contracts = *contracts;
                let lim_px = *limit_price;
                let (ct_val, min_sz, lot_sz, _, max_mkt_order_qty, _, exch_min_notional) = client
                    .get_instrument_info_cached(symbol.as_str())
                    .await
                    .unwrap_or((1.0, 0.001, 0.001, 0.0, 0.0, 0.0, 5.0));
                if max_mkt_order_qty > 0.0 {
                    contracts = contracts.min(max_mkt_order_qty);
                    contracts = floor_to_step(contracts, lot_sz);
                    contracts = contracts.max(min_sz);
                }
                // Bybit retCode=110094 если qty*price*ct_val < min order value (часто 5 USDT).
                let min_order_value_usdt = exch_min_notional.max(5.0);
                if lim_px > 1e-12 && ct_val > 1e-12 && lot_sz > 1e-12 && min_order_value_usdt > 0.0
                {
                    let order_nv = contracts * lim_px * ct_val;
                    if order_nv + 1e-9 < min_order_value_usdt {
                        let need_qty = min_order_value_usdt / (lim_px * ct_val);
                        contracts = (need_qty / lot_sz).ceil() * lot_sz;
                        if lot_sz >= 1.0 {
                            contracts = contracts.ceil();
                        }
                        contracts = contracts.max(min_sz);
                        if max_mkt_order_qty > 0.0 {
                            contracts = contracts.min(max_mkt_order_qty);
                            contracts = floor_to_step(contracts, lot_sz);
                            contracts = contracts.max(min_sz);
                        }
                        tracing::warn!(
                            target: "strategy",
                            "[MIN_NOTIONAL_BUMP_IOC] {} contracts adjusted so order≈{:.2} USDT (floor {:.2})",
                            symbol.as_str(),
                            contracts * lim_px * ct_val,
                            min_order_value_usdt
                        );
                    }
                }
                let close_side = if *direction_long { "Sell" } else { "Buy" };
                let timeout_secs = (config.app.sentinel.ioc_timeout_ms / 1000).max(1).min(10);
                if let Some(ref sm) = sequence_manager {
                    if !sm.is_open_allowed() {
                        send_res(GatewayResult::Error {
                            symbol: symbol.clone(),
                            reason: gateway_reason_buf(&format!(
                                "ledger_state: {:?} — open blocked",
                                sm.state()
                            )),
                        });
                        return;
                    }
                }
                // Регистрируем WS-ожидание ДО размещения ордера — orderLinkId известен заранее.
                // Private WS при исполнении сигналит в канал → bypass REST polling (~1s → ~50ms).
                let (ws_ioc_rx, ws_ioc_key) = if let Some(ref w) = ioc_fill_waiters {
                    let (tx, rx) = tokio::sync::oneshot::channel::<(f64, f64, f64)>();
                    let key = order_link_id.as_str().to_string();
                    w.insert(key.clone(), tx);
                    (Some(rx), Some(key))
                } else {
                    (None, None)
                };
                let olid_ioc = order_link_id.clone();
                let dir_long_ioc = *direction_long;
                if abort_open_if_entries_draining(
                    &risk_gate,
                    &mut risk_reserved_notional,
                    &shadow_ledger,
                    open_notional,
                ) {
                    send_res(GatewayResult::Error {
                        symbol: symbol.clone(),
                        reason: gateway_reason_buf("entries_drain"),
                    });
                    return;
                }
                let place_result_ioc = place_open_with_margin_backoff(
                    symbol.as_str(),
                    contracts,
                    min_sz,
                    lot_sz,
                    order_rtt.as_ref(),
                    |qty| {
                        let c = client.clone();
                        let sym = symbol.clone();
                        let ol = olid_ioc.clone();
                        let side = if dir_long_ioc { "Buy" } else { "Sell" };
                        async move {
                            c.place_limit_order_ioc(
                                sym.as_str(),
                                side,
                                qty,
                                lim_px,
                                Some(ol.as_str()),
                            )
                            .await
                        }
                    },
                )
                .await;
                match place_result_ioc {
                    Ok(Some(order_id)) => {
                        // WS fast-fill path: ждём execution event от приватного WS ≤ 2s.
                        // Если WS молчит — REST fallback (обрыв WS, slow demo endpoint).
                        let fill_verify = if let Some(rx_ws) = ws_ioc_rx {
                            match tokio::time::timeout(std::time::Duration::from_secs(2), rx_ws)
                                .await
                            {
                                Ok(Ok((px, delta, cum))) => {
                                    tracing::debug!(
                                        target: "strategy",
                                        "[IOC_WS_FAST] {} order_id={} px={:.4} delta={:.4} cum={:.4}",
                                        symbol.as_str(),
                                        order_id,
                                        px,
                                        delta,
                                        cum
                                    );
                                    Ok(("filled".to_string(), px, delta, cum, None::<f64>))
                                }
                                _ => {
                                    // WS не ответил → cleanup + REST
                                    if let (Some(ref k), Some(ref w)) =
                                        (&ws_ioc_key, &ioc_fill_waiters)
                                    {
                                        w.remove(k.as_str());
                                    }
                                    tracing::debug!(
                                        target: "strategy",
                                        "[IOC_WS_TIMEOUT_REST] {} → REST fallback",
                                        symbol.as_str()
                                    );
                                    client
                                        .verify_order_filled_with_timeout(
                                            symbol.as_str(),
                                            &order_id,
                                            timeout_secs,
                                            Some(&rx_cancel_maker),
                                            false,
                                        )
                                        .await
                                        .map(|(s, px, sz, fee)| (s, px, sz, sz, fee))
                                }
                            }
                        } else {
                            client
                                .verify_order_filled_with_timeout(
                                    symbol.as_str(),
                                    &order_id,
                                    timeout_secs,
                                    Some(&rx_cancel_maker),
                                    false,
                                )
                                .await
                                .map(|(s, px, sz, fee)| (s, px, sz, sz, fee))
                        };
                        match fill_verify {
                            Ok((_, fill_px, fill_delta, fill_cum, _)) => {
                                let fill_sz = fill_delta;
                                send_res(GatewayResult::Filled {
                                    symbol: symbol.clone(),
                                    fill_price: fill_px,
                                    fill_size_delta: fill_delta,
                                    fill_size_cum: fill_cum,
                                    order_id: order_id_buf(&order_id),
                                    v3_fill_meta: None,
                                    exec_truth: None,
                                });
                                let skip_predictive_tp = strategy_name.as_str()
                                    == "PREDICTIVE_FLASH"
                                    && config.app.predictive_flash.skip_exchange_tp;
                                let atr = atr_cache
                                    .as_ref()
                                    .and_then(|c| {
                                        c.get_fresh(
                                            symbol.as_str(),
                                            config.app.sentinel.atr_max_age_ms,
                                        )
                                    })
                                    .unwrap_or(0.0);
                                let sl_from_fill = engine::ensure_stop_loss_on_correct_side_atr(
                                    fill_px,
                                    *sl_pct,
                                    *direction_long,
                                    atr,
                                    config.app.sentinel.sl_atr_mult,
                                );
                                if strategy_name.as_str() == "MOMENTUM_V2" {
                                    let d_sl_fill_pct =
                                        (fill_px - sl_from_fill).abs() / fill_px.max(1e-12) * 100.0;
                                    tracing::info!(
                                        target: "ev_gate",
                                        "[EV_GATE_FILL] symbol={} sl_pct_cmd={:.5} d_sl_fill_pct={:.5} d_sl_ev_pct={:.5} ev_snapshot={} atr={:.8} sl_atr_mult={:.2}",
                                        symbol.as_str(),
                                        *sl_pct,
                                        d_sl_fill_pct,
                                        entry_context.m2_d_sl_ev_pct,
                                        entry_context.m2_ev_snapshot_valid,
                                        atr,
                                        config.app.sentinel.sl_atr_mult,
                                    );
                                }
                                let inst = client.get_instrument_info_cached(symbol.as_str()).await;
                                let (ct_val, min_sz, qty_step, tick_sz) = inst
                                    .map(|(ct, min, lot, _, _, tick, _)| {
                                        let t = if tick > 0.0 { tick } else { 0.01 };
                                        (ct, min, lot.max(0.001), t)
                                    })
                                    .unwrap_or((1.0, 0.001, 0.001, 0.01));
                                let tp_prices = tp_prices_for_open_fill(
                                    fill_px,
                                    *direction_long,
                                    *sl_pct,
                                    tp_ratios.as_slice(),
                                    strategy_name.as_str(),
                                    atr,
                                    fill_sz,
                                    ct_val,
                                    &config,
                                );
                                tracing::info!(
                                    "[SENTINEL_OPEN] {} {} contracts={:.4} entry={} sl={} (IOC fill)",
                                    symbol,
                                    if *direction_long { "long" } else { "short" },
                                    fill_sz,
                                    fill_px,
                                    sl_from_fill
                                );
                                // tp_placed: (price, qty) — только успешно выставленные ноги
                                // для мониторинга исполнений через REST (защита от потери WS-события).
                                let empty_leg_oids = [
                                    crate::sentinel_types::order_id_buf(""),
                                    crate::sentinel_types::order_id_buf(""),
                                    crate::sentinel_types::order_id_buf(""),
                                ];
                                let (tp_placed, leg_oids, ts_res) = if skip_predictive_tp {
                                    tracing::info!(
                                        target: "strategy",
                                        "[PREDICTIVE_DEFER_TP] {} — exchange TP ladder skipped (OBI trail)",
                                        symbol.as_str()
                                    );
                                    let ts = client
                                        .set_trading_stop(
                                            symbol.as_str(),
                                            None,
                                            Some(sl_from_fill),
                                            Some(*direction_long),
                                        )
                                        .await;
                                    (Vec::new(), empty_leg_oids, ts)
                                } else {
                                    let plan = sentinel_tp_ladder_plan(
                                        fill_sz,
                                        tp_prices.as_slice(),
                                        tp_close_pcts.as_slice(),
                                        qty_step,
                                        min_sz,
                                        tick_sz,
                                    );
                                    let tp0 = tp_prices.get(0).copied().unwrap_or(0.0);
                                    let tp1 = tp_prices.get(1).copied().unwrap_or(0.0);
                                    let tp2 = tp_prices.get(2).copied().unwrap_or(0.0);
                                    tracing::info!(
                                        "[SENTINEL_TP] {} tp0={} tp1={} tp2={}",
                                        symbol,
                                        tp0,
                                        tp1,
                                        tp2
                                    );
                                    // TP-лестница и SL выставляются параллельно.
                                    let ((placed, leg_oids, _tp_parallel_err), ts) = tokio::join!(
                                        place_tps_parallel(
                                            symbol.as_str(),
                                            client.clone(),
                                            plan,
                                            close_side,
                                        ),
                                        client.set_trading_stop(
                                            symbol.as_str(),
                                            None,
                                            Some(sl_from_fill),
                                            Some(*direction_long),
                                        )
                                    );
                                    (placed, leg_oids, ts)
                                };
                                tpsl_after_fill = Some(GatewayResult::TpSlSetResult {
                                    symbol: symbol.clone(),
                                    ok: ts_res.is_ok(),
                                    detail: gateway_reason_buf(
                                        ts_res.as_ref().err().map(|s| s.as_str()).unwrap_or(""),
                                    ),
                                    tp_leg_order_ids: leg_oids,
                                });
                                match ts_res {
                                    Ok(()) => tracing::info!(
                                        "[SENTINEL_SL_OK] {} sl={} (IOC trading-stop)",
                                        symbol,
                                        sl_from_fill
                                    ),
                                    Err(e) => {
                                        let es = e.as_str();
                                        if tpsl_err_is_skip_zero_confirmed(es) {
                                            tracing::info!(
                                                target: "strategy",
                                                "[SL_SET_ERR] {} after IOC fill: {} — zero_position_precheck_skip",
                                                symbol,
                                                e
                                            );
                                        } else {
                                            tracing::error!(
                                                "[SL_SET_ERR] {} after IOC fill: {}",
                                                symbol,
                                                e
                                            );
                                            if let Some(ref n) = notifications {
                                                let _ = n
                                                    .send_warning_dedup(
                                                        "sl_not_set_after_fill",
                                                        &format!(
                                                            "⚠️ SL NOT SET for {} after fill — manual action required",
                                                            symbol.as_str()
                                                        ),
                                                        300,
                                                    )
                                                    .await;
                                            }
                                        }
                                    }
                                }
                                if let Some(ref n) = notifications {
                                    let side_str = if *direction_long { "long" } else { "short" };
                                    let tp_levels_notify: Vec<(f64, f64, f64)> =
                                        if skip_predictive_tp {
                                            vec![]
                                        } else {
                                            tp_prices
                                                .iter()
                                                .zip(tp_close_pcts.iter())
                                                .map(|(&p, &c)| {
                                                    (
                                                        p,
                                                        effective_tp_r_for_notify(
                                                            fill_px,
                                                            sl_from_fill,
                                                            p,
                                                            *direction_long,
                                                        ),
                                                        c,
                                                    )
                                                })
                                                .collect()
                                        };
                                    n.notify_open_filled_p7(
                                        config.app.sentinel.notify_entry_detailed,
                                        symbol.as_str(),
                                        side_str,
                                        *direction_long,
                                        *signal_price,
                                        fill_px,
                                        fill_sz,
                                        ct_val,
                                        *leverage,
                                        strategy_name.as_str(),
                                        sl_from_fill,
                                        &tp_levels_notify,
                                        elapsed_since_sent_ms(sent_at),
                                        entry_context,
                                        "IOC",
                                    )
                                    .await;
                                }
                                if let Some(ref t) = slippage_tracker {
                                    t.record(SlippageRecord {
                                        symbol: symbol.as_str().to_string(),
                                        strategy: strategy_name.as_str().to_string(),
                                        signal_price: *signal_price,
                                        fill_price: fill_px,
                                        direction_long: *direction_long,
                                        ts_ms: now_ms,
                                    });
                                }
                                if let Some(ref rg) = risk_gate {
                                    if risk_reserved_notional > 0.0 {
                                        rg.confirm_reserved_exposure(risk_reserved_notional, fill_sz * fill_px * ct_val);
                                        risk_reserved_notional = 0.0;
                                    } else {
                                        rg.add_exposure(fill_sz * fill_px * ct_val);
                                    }
                                }
                                // Запускаем фоновый мониторинг TP: если private WS потеряет
                                // исполнение лимитного TP (обрыв/реконнект), REST-проверка
                                // каждые 30 с обнаружит уменьшение позиции и пришлёт синтетический
                                // Filled → стратегия выставит BE SL.
                                spawn_tp_position_monitor(
                                    symbol.clone(),
                                    fill_sz,
                                    tp_placed,
                                    client.clone(),
                                    tx_result.clone(),
                                    30,
                                    order_id.clone(),
                                );
                                None
                            }
                            Err(_) => {
                                let _ = crate::order_rate_limiter::gateway_acquire(
                                    crate::order_rate_limiter::MutationClass::Cancel,
                                );
                                let _ = client.cancel_order(symbol.as_str(), &order_id).await;
                                if let Some(ref t) = slippage_tracker {
                                    t.record_skip(now_ms);
                                }
                                if *direction_long {
                                    tracing::info!(
                                        "[SENTINEL_IOC_SKIP] symbol={} direction=LONG ask={} limit={} reason=no_fill",
                                        symbol, signal_price, limit_price
                                    );
                                } else {
                                    tracing::info!(
                                        "[SENTINEL_IOC_SKIP] symbol={} direction=SHORT bid={} limit={} reason=no_fill",
                                        symbol, signal_price, limit_price
                                    );
                                }
                                Some(GatewayResult::Skipped {
                                    symbol: symbol.clone(),
                                    reason: skip_reason_buf("ioc_no_fill"),
                                    momentum_v3_funnel: None,
                                })
                            }
                        }
                    }
                    Ok(None) => {
                        if let Some(ref t) = slippage_tracker {
                            t.record_skip(now_ms);
                        }
                        Some(GatewayResult::Skipped {
                            symbol: symbol.clone(),
                            reason: skip_reason_buf("ioc_no_order_id"),
                            momentum_v3_funnel: None,
                        })
                    }
                    Err(e) => Some(GatewayResult::Error {
                        symbol: symbol.clone(),
                        reason: gateway_reason_buf(&e),
                    }),
                }
            }
            OrderCommand::OpenMaker {
                symbol,
                direction_long,
                contracts,
                entry_price,
                sl_price: _,
                sl_pct,
                tp_ratios,
                tp_close_pcts,
                tp_levels: _tp_levels,
                strategy_name,
                leverage,
                timeout_ms,
                order_link_id,
                sent_at_ms: _,
                notional_usdt: _,
                entry_context,
            } => {
                let pos_chk_mk = client.get_position_for_symbol(symbol.as_str()).await;
                if let Some(reason) =
                    veto_reason_if_existing_position_blocks_open(pos_chk_mk, *direction_long)
                {
                    tracing::warn!(
                        "[SENTINEL_SKIP] {} — open veto: {}",
                        symbol.as_str(),
                        reason
                    );
                    send_res(GatewayResult::Error {
                        symbol: symbol.clone(),
                        reason: gateway_reason_buf(&reason),
                    });
                    return;
                }
                let mut contracts = *contracts;
                if let Ok((_, min_sz, lot_sz, max_order_qty, _, _, _)) =
                    client.get_instrument_info_cached(symbol.as_str()).await
                {
                    if max_order_qty > 0.0 {
                        contracts = contracts.min(max_order_qty);
                        contracts = (contracts / lot_sz).floor() * lot_sz;
                        contracts = contracts.max(min_sz);
                    }
                }
                let (_, min_sz, lot_sz, _, _, _, _) = client
                    .get_instrument_info_cached(symbol.as_str())
                    .await
                    .unwrap_or((1.0, 0.001, 0.001, 0.0, 0.0, 0.0, 0.0));
                // TP/SL reduce-only: opposite side (Bybit 110017 if same side)
                let close_side = if *direction_long { "Sell" } else { "Buy" };
                if let Some(ref sm) = sequence_manager {
                    if !sm.is_open_allowed() {
                        send_res(GatewayResult::Error {
                            symbol: symbol.clone(),
                            reason: gateway_reason_buf(&format!(
                                "ledger_state: {:?} — open blocked",
                                sm.state()
                            )),
                        });
                        return;
                    }
                }
                let olid_mk = order_link_id.clone();
                let ent_px = *entry_price;
                let dir_long_mk = *direction_long;
                if abort_open_if_entries_draining(
                    &risk_gate,
                    &mut risk_reserved_notional,
                    &shadow_ledger,
                    open_notional,
                ) {
                    send_res(GatewayResult::Error {
                        symbol: symbol.clone(),
                        reason: gateway_reason_buf("entries_drain"),
                    });
                    return;
                }
                let place_result_maker = place_open_with_margin_backoff(
                    symbol.as_str(),
                    contracts,
                    min_sz,
                    lot_sz,
                    order_rtt.as_ref(),
                    |qty| {
                        let c = client.clone();
                        let sym = symbol.clone();
                        let ol = olid_mk.clone();
                        let side = if dir_long_mk { "Buy" } else { "Sell" };
                        async move {
                            c.place_limit_order(sym.as_str(), side, qty, ent_px, Some(ol.as_str()))
                                .await
                        }
                    },
                )
                .await;
                match place_result_maker {
                    Ok(Some(order_id)) => {
                        if let Some(ref shadow) = shadow_ledger {
                            shadow.register_pending(
                                &order_id,
                                open_notional,
                                now_ms,
                                symbol.as_str(),
                            );
                        }
                        let verify_timeout_secs = (*timeout_ms / 1000).max(1).min(120);
                        let deadline = Instant::now() + Duration::from_secs(verify_timeout_secs);
                        let mut fill_result: Option<(f64, f64, Option<f64>)> = None;
                        let mut cancelled_by_strategy = false;
                        let rest_poll_maker =
                            !(config.gateway_use_ws_as_primary && config.gateway_use_ws_maker_fill);
                        'maker_wait: while Instant::now() < deadline {
                            if config.gateway_use_ws_maker_fill {
                                if let Some(ref rx_m) = rx_maker_fill {
                                    while let Ok(ev) = rx_m.try_recv() {
                                        if ev.symbol.as_str() != symbol.as_str() {
                                            continue;
                                        }
                                        let link_ok = ev
                                            .order_link_id
                                            .as_ref()
                                            .map(|l| l.as_str() == order_link_id.as_str())
                                            .unwrap_or(false);
                                        if ev.order_id.as_str() == order_id.as_str() || link_ok {
                                            tracing::info!(
                                                "[WS_MAKER_FILL] {} order_id={} price={:.6} qty={:.6} (cum)",
                                                symbol.as_str(),
                                                order_id,
                                                ev.fill_price,
                                                ev.cum_qty
                                            );
                                            fill_result = Some((ev.fill_price, ev.cum_qty, None));
                                            break 'maker_wait;
                                        }
                                    }
                                }
                            }
                            if rest_poll_maker {
                                if let Ok((state, fill_px_opt, fill_sz, fee)) =
                                    client.fetch_order(symbol.as_str(), &order_id).await
                                {
                                    if state == "filled" || state == "partially_filled" {
                                        let fill_px = fill_px_opt.unwrap_or(*entry_price);
                                        fill_result = Some((fill_px, fill_sz, fee));
                                        if state == "partially_filled" {
                                            let _ = client
                                                .cancel_order(symbol.as_str(), &order_id)
                                                .await;
                                        }
                                        break;
                                    }
                                    if state == "canceled" {
                                        if let Some(ref shadow) = shadow_ledger {
                                            shadow.remove_pending(&order_id);
                                        }
                                        send_res(GatewayResult::Cancelled {
                                            symbol: symbol.clone(),
                                            order_id: order_id_buf(&order_id),
                                        });
                                        cancelled_by_strategy = true;
                                        break;
                                    }
                                }
                            }
                            if rx_cancel_maker.try_recv().ok().as_ref().map(|s| s.as_str())
                                == Some(symbol.as_str())
                            {
                                if let Some(ref shadow) = shadow_ledger {
                                    shadow.remove_pending(&order_id);
                                }
                                let _ = crate::order_rate_limiter::gateway_acquire(
                                    crate::order_rate_limiter::MutationClass::Cancel,
                                );
                                let _ = client.cancel_order(symbol.as_str(), &order_id).await;
                                send_res(GatewayResult::Cancelled {
                                    symbol: symbol.clone(),
                                    order_id: order_id_buf(&order_id),
                                });
                                cancelled_by_strategy = true;
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(500)).await;
                        }
                        let result = if let Some((fill_px, fill_sz, _fee)) = fill_result {
                            if let Some(ref shadow) = shadow_ledger {
                                shadow.remove_pending(&order_id);
                            }
                            send_res(GatewayResult::Filled {
                                symbol: symbol.clone(),
                                fill_price: fill_px,
                                fill_size_delta: fill_sz,
                                fill_size_cum: fill_sz,
                                order_id: order_id_buf(&order_id),
                                v3_fill_meta: None,
                                exec_truth: None,
                            });
                            {
                                let skip_predictive_tp = strategy_name.as_str()
                                    == "PREDICTIVE_FLASH"
                                    && config.app.predictive_flash.skip_exchange_tp;
                                // TP и SL считаем от fill_px, а не от entry_price/gap_center (особенно для Absorption SHORT)
                                let atr = atr_cache
                                    .as_ref()
                                    .and_then(|c| {
                                        c.get_fresh(
                                            symbol.as_str(),
                                            config.app.sentinel.atr_max_age_ms,
                                        )
                                    })
                                    .unwrap_or(0.0);
                                let sl_from_fill = engine::ensure_stop_loss_on_correct_side_atr(
                                    fill_px,
                                    *sl_pct,
                                    *direction_long,
                                    atr,
                                    config.app.sentinel.sl_atr_mult,
                                );
                                let inst = client.get_instrument_info_cached(symbol.as_str()).await;
                                let (ct_val, min_sz, qty_step, tick_sz) = inst
                                    .map(|(ct, min, lot, _, _, tick, _)| {
                                        let t = if tick > 0.0 { tick } else { 0.01 };
                                        (ct, min, lot.max(0.001), t)
                                    })
                                    .unwrap_or((1.0, 0.001, 0.001, 0.01));
                                let tp_prices = tp_prices_for_open_fill(
                                    fill_px,
                                    *direction_long,
                                    *sl_pct,
                                    tp_ratios.as_slice(),
                                    strategy_name.as_str(),
                                    atr,
                                    fill_sz,
                                    ct_val,
                                    &config,
                                );
                                if skip_predictive_tp {
                                    tracing::info!(
                                        target: "strategy",
                                        "[PREDICTIVE_DEFER_TP] {} — exchange TP ladder skipped (OBI trail)",
                                        symbol.as_str()
                                    );
                                } else {
                                    let plan = sentinel_tp_ladder_plan(
                                        fill_sz,
                                        tp_prices.as_slice(),
                                        tp_close_pcts.as_slice(),
                                        qty_step,
                                        min_sz,
                                        tick_sz,
                                    );
                                    for (price, qty, leg) in plan {
                                        let tag = leg
                                            .map(|i| format!("tp{}", i))
                                            .unwrap_or_else(|| "MERGED".to_string());
                                        match client
                                            .place_limit_order_reduce_only(
                                                symbol.as_str(),
                                                close_side,
                                                qty,
                                                price,
                                            )
                                            .await
                                        {
                                            Ok(oid) => {
                                                tracing::info!(
                                                "[SENTINEL_TP_OK] {} {}={} qty={} order_id={:?}",
                                                symbol, tag, price, qty, oid
                                            )
                                            }
                                            Err(e) => tracing::warn!(
                                                "[SENTINEL_TP_ERR] {} {}={} qty={} error: {}",
                                                symbol,
                                                tag,
                                                price,
                                                qty,
                                                e
                                            ),
                                        }
                                    }
                                    let tp0 = tp_prices.get(0).copied().unwrap_or(0.0);
                                    let tp1 = tp_prices.get(1).copied().unwrap_or(0.0);
                                    let tp2 = tp_prices.get(2).copied().unwrap_or(0.0);
                                    tracing::info!(
                                        "[SENTINEL_TP] {} tp0={} tp1={} tp2={}",
                                        symbol,
                                        tp0,
                                        tp1,
                                        tp2
                                    );
                                }
                                tracing::info!(
                                    "[SENTINEL_OPEN] {} {} contracts={:.4} entry={} sl={} (from fill)",
                                    symbol,
                                    if *direction_long { "long" } else { "short" },
                                    fill_sz,
                                    fill_px,
                                    sl_from_fill
                                );
                                let ts_res = client
                                    .set_trading_stop(
                                        symbol.as_str(),
                                        None,
                                        Some(sl_from_fill),
                                        Some(*direction_long),
                                    )
                                    .await;
                                tpsl_after_fill = Some(GatewayResult::TpSlSetResult {
                                    symbol: symbol.clone(),
                                    ok: ts_res.is_ok(),
                                    detail: gateway_reason_buf(
                                        ts_res.as_ref().err().map(|s| s.as_str()).unwrap_or(""),
                                    ),
                                    tp_leg_order_ids: [
                                        crate::sentinel_types::order_id_buf(""),
                                        crate::sentinel_types::order_id_buf(""),
                                        crate::sentinel_types::order_id_buf(""),
                                    ],
                                });
                                match ts_res {
                                    Ok(()) => tracing::info!(
                                        "[SENTINEL_SL_OK] {} sl={} (maker trading-stop)",
                                        symbol,
                                        sl_from_fill
                                    ),
                                    Err(e) => {
                                        let es = e.as_str();
                                        if tpsl_err_is_skip_zero_confirmed(es) {
                                            tracing::info!(
                                                target: "strategy",
                                                "[SL_SET_ERR] {} after maker fill: {} — zero_position_precheck_skip",
                                                symbol,
                                                e
                                            );
                                        } else {
                                            tracing::error!(
                                                "[SL_SET_ERR] {} after maker fill: {}",
                                                symbol,
                                                e
                                            );
                                            if let Some(ref n) = notifications {
                                                let _ = n
                                                    .send_warning_dedup(
                                                        "sl_not_set_after_fill",
                                                        &format!(
                                                            "⚠️ SL NOT SET for {} after fill — manual action required",
                                                            symbol.as_str()
                                                        ),
                                                        300,
                                                    )
                                                    .await;
                                            }
                                        }
                                    }
                                }
                                if let Some(ref n) = notifications {
                                    let side = if *direction_long { "long" } else { "short" };
                                    let tp_levels_notify: Vec<(f64, f64, f64)> =
                                        if skip_predictive_tp {
                                            vec![]
                                        } else {
                                            tp_prices
                                                .iter()
                                                .zip(tp_close_pcts.iter())
                                                .map(|(&p, &c)| {
                                                    (
                                                        p,
                                                        effective_tp_r_for_notify(
                                                            fill_px,
                                                            sl_from_fill,
                                                            p,
                                                            *direction_long,
                                                        ),
                                                        c,
                                                    )
                                                })
                                                .collect()
                                        };
                                    n.notify_open_filled_p7(
                                        config.app.sentinel.notify_entry_detailed,
                                        symbol.as_str(),
                                        side,
                                        *direction_long,
                                        *entry_price,
                                        fill_px,
                                        fill_sz,
                                        ct_val,
                                        *leverage,
                                        strategy_name.as_str(),
                                        sl_from_fill,
                                        &tp_levels_notify,
                                        elapsed_since_sent_ms(sent_at),
                                        entry_context,
                                        "MAKER",
                                    )
                                    .await;
                                }
                                if let Some(ref rg) = risk_gate {
                                    if risk_reserved_notional > 0.0 {
                                        rg.confirm_reserved_exposure(risk_reserved_notional, fill_sz * fill_px * ct_val);
                                        risk_reserved_notional = 0.0;
                                    } else {
                                        rg.add_exposure(fill_sz * fill_px * ct_val);
                                    }
                                }
                            }
                            None
                        } else if !cancelled_by_strategy {
                            if let Some(ref shadow) = shadow_ledger {
                                shadow.remove_pending(&order_id);
                            }
                            let _ = client.cancel_order(symbol.as_str(), &order_id).await;
                            Some(GatewayResult::Skipped {
                                symbol: symbol.clone(),
                                reason: skip_reason_buf("maker timeout or cancelled"),
                                momentum_v3_funnel: None,
                            })
                        } else {
                            None
                        };
                        result
                    }
                    Ok(None) => Some(GatewayResult::Error {
                        symbol: symbol.clone(),
                        reason: gateway_reason_buf("place_limit_order returned no order_id"),
                    }),
                    Err(e) => Some(GatewayResult::Error {
                        symbol: symbol.clone(),
                        reason: gateway_reason_buf(&e),
                    }),
                }
            }
            OrderCommand::MomentumV3LimitPullback {
                symbol,
                direction_long,
                contracts,
                limit_price,
                sl_pct,
                tp_ratios,
                tp_close_pcts,
                strategy_name,
                leverage,
                signal_price,
                order_link_id,
                sent_at_ms: _,
                notional_usdt: _,
                entry_context,
                ttl_ms,
                cancel_runaway_bps,
                cancel_spread_widen_bps,
                baseline_spread_bps,
                mid_at_place,
                zone_low,
                zone_high,
                tick_size,
                max_requotes,
                requote_min_improvement_bps,
                limit_price_mode_wire,
                signal_ref_ms: _,
                shadow_tp0_px: _,
                shadow_sl_px,
                entry_fee_bps_est: _,
                breakout_ref_price: _,
                ioc_reference_price,
                zone_tolerance_bps,
                zone_invalidation_bps,
                zone_signal_deadline_ms,
                pullback_extreme_px,
                v3_setup_id,
            } => {
                let v3_sid = v3_setup_id.as_str();
                let gw_state_str = sequence_manager
                    .as_ref()
                    .map(|sm| format!("{:?}", sm.state()))
                    .unwrap_or_else(|| "none".to_string());
                let active_position_count =
                    risk_gate.as_ref().map(|g| g.positions_count()).unwrap_or(0);
                let pending_order_count = shadow_ledger
                    .as_ref()
                    .map(|s| s.pending_reserve_entry_count())
                    .unwrap_or(0);
                let has_pending_for_symbol = shadow_ledger
                    .as_ref()
                    .map(|s| s.has_pending_reserve_for_symbol(symbol.as_str()))
                    .unwrap_or(false);

                let pos_chk_v3 = client.get_position_for_symbol(symbol.as_str()).await;
                let has_open_position_for_symbol = match &pos_chk_v3 {
                    Ok(Some((_, c, _))) => c.abs() >= 1e-9,
                    _ => false,
                };

                let d = V3PullbackGatewayDiag {
                    symbol: symbol.as_str(),
                    side: if *direction_long { "LONG" } else { "SHORT" },
                    order_link_id: order_link_id.as_str(),
                    limit_price: *limit_price,
                    qty: *contracts,
                };

                tracing::info!(
                    target: "strategy",
                    "[MOMENTUM_V3_GATEWAY_COMMAND_RECEIVED] symbol={} side={} command_variant=MomentumV3LimitPullback order_link_id={} setup_id={} limit_price={:.8} qty={:.6} post_only=true ttl_ms={} max_requotes={} active_position_count={} pending_order_count={} has_open_position_for_symbol={} has_pending_for_symbol={} gateway_state={}",
                    d.symbol,
                    d.side,
                    d.order_link_id,
                    v3_sid,
                    d.limit_price,
                    d.qty,
                    *ttl_ms,
                    *max_requotes,
                    active_position_count,
                    pending_order_count,
                    has_open_position_for_symbol,
                    has_pending_for_symbol,
                    gw_state_str,
                );
                if let Some(reason) =
                    veto_reason_if_existing_position_blocks_open(pos_chk_v3, *direction_long)
                {
                    tracing::warn!(
                        target: "strategy",
                        "[MOMENTUM_V3_GATEWAY_PLACE_SKIPPED] symbol={} side={} reason=veto_existing_position:{}",
                        symbol.as_str(),
                        if *direction_long { "LONG" } else { "SHORT" },
                        reason
                    );
                    momentum_v3_gateway_log_command_skipped(
                        d,
                        "existing_position_or_pending",
                        active_position_count,
                        pending_order_count,
                        has_open_position_for_symbol,
                        has_pending_for_symbol,
                        gw_state_str.as_str(),
                        Some(reason.as_str()),
                    );
                    tracing::warn!(
                        "[SENTINEL_SKIP] {} — open veto: {}",
                        symbol.as_str(),
                        reason
                    );
                    send_res(GatewayResult::Error {
                        symbol: symbol.clone(),
                        reason: gateway_reason_buf(&reason),
                    });
                    return;
                }
                let mut contracts = *contracts;
                if let Ok((_, min_sz, lot_sz, max_order_qty, _, _, _)) =
                    client.get_instrument_info_cached(symbol.as_str()).await
                {
                    if max_order_qty > 0.0 {
                        contracts = contracts.min(max_order_qty);
                        contracts = (contracts / lot_sz).floor() * lot_sz;
                        contracts = contracts.max(min_sz);
                    }
                }
                let (_, min_sz, lot_sz, _, _, _, _) = client
                    .get_instrument_info_cached(symbol.as_str())
                    .await
                    .unwrap_or((1.0, 0.001, 0.001, 0.0, 0.0, 0.0, 0.0));
                let close_side = if *direction_long { "Sell" } else { "Buy" };
                if let Some(ref sm) = sequence_manager {
                    if !sm.is_open_allowed() {
                        let gw_st = format!("{:?}", sm.state());
                        tracing::warn!(
                            target: "strategy",
                            "[MOMENTUM_V3_GATEWAY_PLACE_SKIPPED] symbol={} side={} reason=sequence_manager_ledger_not_open_allowed state={:?}",
                            symbol.as_str(),
                            if *direction_long { "LONG" } else { "SHORT" },
                            sm.state()
                        );
                        momentum_v3_gateway_log_command_skipped(
                            d,
                            "sequence_manager_ledger_not_open_allowed",
                            active_position_count,
                            pending_order_count,
                            has_open_position_for_symbol,
                            has_pending_for_symbol,
                            gw_st.as_str(),
                            None,
                        );
                        send_res(GatewayResult::Error {
                            symbol: symbol.clone(),
                            reason: gateway_reason_buf(&format!(
                                "ledger_state: {:?} — open blocked",
                                sm.state()
                            )),
                        });
                        return;
                    }
                }
                let olid_v3 = order_link_id.clone();
                let dir_long_v3 = *direction_long;
                let zone_low_v = *zone_low;
                let zone_high_v = *zone_high;
                let tick_v = tick_size.max(1e-12);
                let tol_bps = *zone_tolerance_bps;
                let inv_bps = *zone_invalidation_bps;
                let zone_deadline_ms = *zone_signal_deadline_ms;
                let ioc_ref_px = *ioc_reference_price;
                let signal_mid_px = *mid_at_place;
                let mode = MomentumV3LimitPriceMode::from_wire(*limit_price_mode_wire)
                    .unwrap_or(MomentumV3LimitPriceMode::AutoSide);
                let pullback_x = *pullback_extreme_px;
                let max_rq = *max_requotes;
                let min_imp_bps = *requote_min_improvement_bps;

                let mut lim_active = *limit_price;
                let mut orders_placed_count: u32 = 0;
                let mut last_success_limit = *limit_price;
                let mut v3_fn = MomentumV3GatewayFunnelSnap::default();
                let ttl_clamped_v3 = (*ttl_ms).clamp(500, 120_000);
                let mut last_v3_order_id = String::new();
                let mut last_v3_placed_wall_ms: u64 = 0;
                let mut v3_gateway_fill_sent = false;

                #[allow(unused_assignments)]
                let mut session_out: Option<Option<GatewayResult>> = None;

                'v3_sess: loop {
                    let lim_px = lim_active;
                    tracing::info!(
                        target: "strategy",
                        "[MOMENTUM_V3_GATEWAY_PLACE_ATTEMPT] symbol={} side={} limit_price={:.8} qty={:.6} post_only=true order_link_id={}",
                        symbol.as_str(),
                        if dir_long_v3 { "LONG" } else { "SHORT" },
                        lim_px,
                        contracts,
                        olid_v3.as_str(),
                    );
                    if abort_open_if_entries_draining(
                        &risk_gate,
                        &mut risk_reserved_notional,
                        &shadow_ledger,
                        open_notional,
                    ) {
                        send_res(GatewayResult::Error {
                            symbol: symbol.clone(),
                            reason: gateway_reason_buf("entries_drain"),
                        });
                        return;
                    }
                    let place_v3 = place_open_with_margin_backoff(
                        symbol.as_str(),
                        contracts,
                        min_sz,
                        lot_sz,
                        order_rtt.as_ref(),
                        |qty| {
                            let c = client.clone();
                            let sym = symbol.clone();
                            let ol = olid_v3.clone();
                            let side = if dir_long_v3 { "Buy" } else { "Sell" };
                            let px = lim_px;
                            async move {
                                c.place_limit_order_post_only(
                                    sym.as_str(),
                                    side,
                                    qty,
                                    px,
                                    Some(ol.as_str()),
                                )
                                .await
                            }
                        },
                    )
                    .await;

                    match place_v3 {
                        Err(e) => {
                            if let Some(ref d) = v3_nd {
                                d.block_gateway_reject.fetch_add(1, Ordering::Relaxed);
                            }
                            let low = e.to_lowercase();
                            let post_rej = low.contains("post")
                                || low.contains("cross")
                                || low.contains("110093");
                            tracing::info!(
                                target: "strategy",
                                "[MOMENTUM_V3_GATEWAY_PLACE_RESULT] symbol={} side={} ok=false order_id= ret_code=0 ret_msg={} reject_reason={}",
                                symbol.as_str(),
                                if dir_long_v3 { "LONG" } else { "SHORT" },
                                e,
                                if post_rej { "post_only_or_cross" } else { "exchange_error" }
                            );
                            if post_rej {
                                tracing::warn!(
                                    target: "strategy",
                                    "[POST_ONLY_REJECTED] symbol={} side={} limit_price={:.8} detail={} — no taker/IOC/Market fallback",
                                    symbol.as_str(),
                                    if dir_long_v3 { "LONG" } else { "SHORT" },
                                    lim_px,
                                    e
                                );
                                if orders_placed_count == 0 {
                                    tracing::info!(
                                        target: "strategy",
                                        "[MOMENTUM_V3_LIMIT_REJECTED] {} {}",
                                        symbol.as_str(),
                                        e
                                    );
                                    session_out = Some(Some(GatewayResult::Skipped {
                                        symbol: symbol.clone(),
                                        reason: skip_reason_buf("v3_postonly_reject"),
                                        momentum_v3_funnel: Some(v3_fn.clone()),
                                    }));
                                } else {
                                    tracing::info!(
                                        target: "strategy",
                                        "[MOMENTUM_V3_REQUOTE_REJECTED] symbol={} side={} reason=post_only ret_code= ret_msg={} old_limit={:.8} new_limit={:.8}",
                                        symbol.as_str(),
                                        if dir_long_v3 { "LONG" } else { "SHORT" },
                                        e,
                                        last_success_limit,
                                        lim_px,
                                    );
                                    v3_fn.requote_rejected =
                                        v3_fn.requote_rejected.saturating_add(1);
                                    session_out = Some(Some(GatewayResult::Skipped {
                                        symbol: symbol.clone(),
                                        reason: skip_reason_buf("v3_requote_postonly"),
                                        momentum_v3_funnel: Some(v3_fn.clone()),
                                    }));
                                }
                            } else {
                                session_out = Some(Some(GatewayResult::Error {
                                    symbol: symbol.clone(),
                                    reason: gateway_reason_buf(&e),
                                }));
                            }
                            break 'v3_sess;
                        }
                        Ok(None) => {
                            if let Some(ref d) = v3_nd {
                                d.block_gateway_reject.fetch_add(1, Ordering::Relaxed);
                            }
                            let rs = if orders_placed_count == 0 {
                                "v3_no_order_id"
                            } else {
                                "v3_requote_no_oid"
                            };
                            tracing::info!(
                                target: "strategy",
                                "[MOMENTUM_V3_GATEWAY_PLACE_RESULT] symbol={} side={} ok=false order_id= ret_code=0 ret_msg=no_order_id_from_exchange reject_reason={}",
                                symbol.as_str(),
                                if dir_long_v3 { "LONG" } else { "SHORT" },
                                rs
                            );
                            session_out = Some(Some(GatewayResult::Skipped {
                                symbol: symbol.clone(),
                                reason: skip_reason_buf(rs),
                                momentum_v3_funnel: Some(v3_fn.clone()),
                            }));
                            break 'v3_sess;
                        }
                        Ok(Some(order_id)) => {
                            tracing::info!(
                                target: "strategy",
                                "[MOMENTUM_V3_GATEWAY_PLACE_RESULT] symbol={} side={} ok=true order_id={} ret_code=0 ret_msg=ok reject_reason=none",
                                symbol.as_str(),
                                if dir_long_v3 { "LONG" } else { "SHORT" },
                                order_id
                            );
                            orders_placed_count = orders_placed_count.saturating_add(1);
                            last_success_limit = lim_px;
                            let placed_wall_ms = gateway_wall_ms();
                            let intended_limit_placed = lim_px;
                            let requotes_used_meta =
                                orders_placed_count.saturating_sub(1).min(255) as u8;
                            if let Some(ref shadow) = shadow_ledger {
                                shadow.register_pending_meta(
                                    &order_id,
                                    open_notional,
                                    now_ms,
                                    symbol.as_str(),
                                    Some("MOMENTUM_V3_LIMIT_PULLBACK"),
                                    Some(v3_sid),
                                );
                            }
                            tracing::info!(
                                target: "strategy",
                                "[MOMENTUM_V3_EXPOSURE_RESERVED] symbol={} order_id={} notional_usdt={:.4} limit_px={:.8} orders_placed_count={}",
                                symbol.as_str(),
                                order_id,
                                open_notional,
                                lim_px,
                                orders_placed_count,
                            );
                            tracing::info!(
                                target: "strategy",
                                "[MOMENTUM_V3_LIMIT_PLACED] {} oid={} px={:.8} setup_id={}",
                                symbol.as_str(),
                                order_id,
                                lim_px,
                                v3_sid,
                            );
                            crate::v3_ttl_fill_race::remember_planned_sl(
                                symbol.as_str(),
                                *shadow_sl_px,
                            );
                            send_res(GatewayResult::MomentumV3LimitPlaced {
                                symbol: symbol.clone(),
                                setup_id: v3_setup_id.clone(),
                                order_id: order_id_buf(&order_id),
                            });
                            last_v3_order_id.clone_from(&order_id);
                            last_v3_placed_wall_ms = placed_wall_ms;
                            if orders_placed_count >= 2 {
                                v3_fn.requote_accepted = v3_fn.requote_accepted.saturating_add(1);
                                tracing::info!(
                                    target: "strategy",
                                    "[MOMENTUM_V3_REQUOTE_ACCEPTED] symbol={} side={} order_id={} new_limit={:.8} requotes_used={}",
                                    symbol.as_str(),
                                    if dir_long_v3 { "LONG" } else { "SHORT" },
                                    order_id,
                                    lim_px,
                                    requotes_used_meta,
                                );
                            }
                            let deadline = Instant::now() + Duration::from_millis(ttl_clamped_v3);
                            let mut fill_result: Option<(f64, f64, Option<f64>)> = None;
                            let mut cancelled_by_strategy = false;
                            let mut skip_reason: Option<&'static str> = None;
                            let rest_poll_maker = !(config.gateway_use_ws_as_primary
                                && config.gateway_use_ws_maker_fill);
                            'v3_wait: while Instant::now() < deadline {
                                if config.gateway_use_ws_maker_fill {
                                    if let Some(ref rx_m) = rx_maker_fill {
                                        while let Ok(ev) = rx_m.try_recv() {
                                            if ev.symbol.as_str() != symbol.as_str() {
                                                continue;
                                            }
                                            let link_ok = ev
                                                .order_link_id
                                                .as_ref()
                                                .map(|l| l.as_str() == order_link_id.as_str())
                                                .unwrap_or(false);
                                            if ev.order_id.as_str() == order_id.as_str() || link_ok
                                            {
                                                fill_result =
                                                    Some((ev.fill_price, ev.cum_qty, None));
                                                break 'v3_wait;
                                            }
                                        }
                                    }
                                }
                                if rest_poll_maker {
                                    if let Ok((state, fill_px_opt, fill_sz, fee)) =
                                        client.fetch_order(symbol.as_str(), &order_id).await
                                    {
                                        if state == "filled" || state == "partially_filled" {
                                            let fill_px = fill_px_opt.unwrap_or(lim_px);
                                            fill_result = Some((fill_px, fill_sz, fee));
                                            if state == "partially_filled" {
                                                tracing::info!(
                                                    target: "strategy",
                                                    "[MOMENTUM_V3_LIMIT_PARTIAL] {} qty={:.6}",
                                                    symbol.as_str(),
                                                    fill_sz
                                                );
                                                let _ = client
                                                    .cancel_order(symbol.as_str(), &order_id)
                                                    .await;
                                            }
                                            break 'v3_wait;
                                        }
                                        if state == "canceled" {
                                            // Late fill may still be present as cumExecQty after cancel ack.
                                            if fill_sz > 1e-12 {
                                                let fill_px = fill_px_opt.unwrap_or(lim_px);
                                                fill_result = Some((fill_px, fill_sz, fee));
                                                break 'v3_wait;
                                            }
                                            if let Some(ref shadow) = shadow_ledger {
                                                shadow.remove_pending(&order_id);
                                            }
                                            send_res(GatewayResult::Cancelled {
                                                symbol: symbol.clone(),
                                                order_id: order_id_buf(&order_id),
                                            });
                                            cancelled_by_strategy = true;
                                            break 'v3_wait;
                                        }
                                    }
                                }
                                if let Ok((bid, ask, _)) =
                                    client.fetch_ticker(symbol.as_str()).await
                                {
                                    let sp = momentum_v3::spread_bps(bid, ask);
                                    let mid = (bid + ask) / 2.0;
                                    if let Err(zr) = momentum_v3::validate_v3_pullback_zone(
                                        dir_long_v3,
                                        mid,
                                        lim_px,
                                        zone_low_v,
                                        zone_high_v,
                                        tol_bps,
                                        inv_bps,
                                        gateway_wall_ms(),
                                        zone_deadline_ms,
                                        sp,
                                        *baseline_spread_bps,
                                        *cancel_spread_widen_bps,
                                    ) {
                                        tracing::info!(
                                            target: "strategy",
                                            "[MOMENTUM_V3_ZONE_INVALIDATED] symbol={} side={} mid={:.8} zone_low={:.8} zone_high={:.8} reason={}",
                                            symbol.as_str(),
                                            if dir_long_v3 { "LONG" } else { "SHORT" },
                                            mid,
                                            zone_low_v,
                                            zone_high_v,
                                            zr.as_log_reason(),
                                        );
                                        v3_fn.zone_invalidated =
                                            v3_fn.zone_invalidated.saturating_add(1);
                                        skip_reason = Some(zr.as_skip_reason());
                                        break 'v3_wait;
                                    }
                                    if *cancel_runaway_bps > 0.0 && *mid_at_place > 0.0 && mid > 0.0
                                    {
                                        let thr = *mid_at_place * (*cancel_runaway_bps) * 1e-4;
                                        let away = if dir_long_v3 {
                                            mid - *mid_at_place
                                        } else {
                                            *mid_at_place - mid
                                        };
                                        if away > thr {
                                            tracing::info!(
                                                target: "strategy",
                                                "[MOMENTUM_V3_LIMIT_CANCELLED] {} reason=runaway",
                                                symbol.as_str()
                                            );
                                            skip_reason = Some("v3_runaway");
                                            break 'v3_wait;
                                        }
                                    }
                                }
                                if rx_cancel_maker.try_recv().ok().as_ref().map(|s| s.as_str())
                                    == Some(symbol.as_str())
                                {
                                    crate::v3_ttl_fill_race::global_late_fill_tombstone()
                                        .insert(&order_id);
                                    tracing::info!(
                                        target: "strategy",
                                        "[MOMENTUM_V3_CANCEL_REQUESTED] symbol={} order_id={} reason=strategy_cancel",
                                        symbol.as_str(),
                                        order_id,
                                    );
                                    let _ = crate::order_rate_limiter::gateway_acquire(
                                        crate::order_rate_limiter::MutationClass::Cancel,
                                    );
                                    let _ = client.cancel_order(symbol.as_str(), &order_id).await;
                                    // Reconcile before any reservation release.
                                    let mut claimed: Option<(f64, f64, Option<f64>)> = None;
                                    for _ in 0..6 {
                                        if config.gateway_use_ws_maker_fill {
                                            if let Some(ref rx_m) = rx_maker_fill {
                                                while let Ok(ev) = rx_m.try_recv() {
                                                    let link_ok = ev
                                                        .order_link_id
                                                        .as_ref()
                                                        .map(|l| l.as_str() == order_link_id.as_str())
                                                        .unwrap_or(false);
                                                    if ev.order_id.as_str() == order_id.as_str()
                                                        || link_ok
                                                    {
                                                        claimed = Some((
                                                            ev.fill_price,
                                                            ev.cum_qty,
                                                            None,
                                                        ));
                                                    }
                                                }
                                            }
                                        }
                                        if claimed.is_some() {
                                            break;
                                        }
                                        if let Ok((state, fill_px_opt, fill_sz, fee)) =
                                            client.fetch_order(symbol.as_str(), &order_id).await
                                        {
                                            let truth =
                                                crate::v3_ttl_fill_race::OrderTerminalTruth {
                                                    order_status: state.clone(),
                                                    cum_exec_qty: fill_sz,
                                                    avg_price: fill_px_opt,
                                                    leaves_qty: 0.0,
                                                    execution_recon_nonempty: fill_sz > 1e-12,
                                                    position_delta_abs: 0.0,
                                                };
                                            match crate::v3_ttl_fill_race::reconcile_after_cancel_requested(
                                                &truth,
                                            ) {
                                                crate::v3_ttl_fill_race::CancelReconcileOutcome::ClaimFill {
                                                    fill_price,
                                                    fill_qty,
                                                    ..
                                                } => {
                                                    let px = if fill_price > 0.0 {
                                                        fill_price
                                                    } else {
                                                        fill_px_opt.unwrap_or(lim_px)
                                                    };
                                                    claimed = Some((px, fill_qty.max(fill_sz), fee));
                                                    break;
                                                }
                                                crate::v3_ttl_fill_race::CancelReconcileOutcome::CancelledZeroFill => {
                                                    break;
                                                }
                                                crate::v3_ttl_fill_race::CancelReconcileOutcome::StillOpenOrUnknown => {}
                                            }
                                        }
                                        tokio::time::sleep(Duration::from_millis(150)).await;
                                    }
                                    if let Some(c) = claimed {
                                        fill_result = Some(c);
                                        break 'v3_wait;
                                    }
                                    if let Some(ref shadow) = shadow_ledger {
                                        shadow.remove_pending(&order_id);
                                    }
                                    tracing::info!(
                                        target: "strategy",
                                        "[MOMENTUM_V3_EXPOSURE_RELEASED] {} reason=strategy_cancel",
                                        symbol.as_str()
                                    );
                                    send_res(GatewayResult::Cancelled {
                                        symbol: symbol.clone(),
                                        order_id: order_id_buf(&order_id),
                                    });
                                    cancelled_by_strategy = true;
                                    break 'v3_wait;
                                }
                                tokio::time::sleep(Duration::from_millis(400)).await;
                            }

                            // P0 TTL/zone exit: CANCEL_REQUESTED → reconcile before release/requote.
                            let mut ttl_cancelled_zero = false;
                            if fill_result.is_none() && !cancelled_by_strategy {
                                crate::v3_ttl_fill_race::global_late_fill_tombstone()
                                    .insert(&order_id);
                                tracing::info!(
                                    target: "strategy",
                                    "[MOMENTUM_V3_CANCEL_REQUESTED] symbol={} order_id={} reason={} fsm=CANCEL_REQUESTED",
                                    symbol.as_str(),
                                    order_id,
                                    skip_reason.unwrap_or("v3_ttl"),
                                );
                                let _ = crate::order_rate_limiter::gateway_acquire(
                                    crate::order_rate_limiter::MutationClass::Cancel,
                                );
                                let _ = client.cancel_order(symbol.as_str(), &order_id).await;

                                let mut outcome =
                                    crate::v3_ttl_fill_race::CancelReconcileOutcome::StillOpenOrUnknown;
                                for _ in 0..10 {
                                    if config.gateway_use_ws_maker_fill {
                                        if let Some(ref rx_m) = rx_maker_fill {
                                            while let Ok(ev) = rx_m.try_recv() {
                                                let link_ok = ev
                                                    .order_link_id
                                                    .as_ref()
                                                    .map(|l| {
                                                        l.as_str() == order_link_id.as_str()
                                                    })
                                                    .unwrap_or(false);
                                                if ev.order_id.as_str() == order_id.as_str()
                                                    || link_ok
                                                {
                                                    fill_result =
                                                        Some((ev.fill_price, ev.cum_qty, None));
                                                    outcome = crate::v3_ttl_fill_race::CancelReconcileOutcome::ClaimFill {
                                                        fill_price: ev.fill_price,
                                                        fill_qty: ev.cum_qty,
                                                        partial: false,
                                                    };
                                                }
                                            }
                                        }
                                    }
                                    if matches!(
                                        outcome,
                                        crate::v3_ttl_fill_race::CancelReconcileOutcome::ClaimFill { .. }
                                    ) {
                                        break;
                                    }

                                    let mut pos_delta = 0.0;
                                    if let Ok(Some((side, contracts, _))) =
                                        client.get_position_for_symbol(symbol.as_str()).await
                                    {
                                        let same = (dir_long_v3
                                            && side.eq_ignore_ascii_case("long"))
                                            || (!dir_long_v3
                                                && side.eq_ignore_ascii_case("short"));
                                        if same {
                                            pos_delta = contracts.abs();
                                        }
                                    }

                                    if let Ok((state, fill_px_opt, fill_sz, fee)) =
                                        client.fetch_order(symbol.as_str(), &order_id).await
                                    {
                                        let truth =
                                            crate::v3_ttl_fill_race::OrderTerminalTruth {
                                                order_status: state,
                                                cum_exec_qty: fill_sz,
                                                avg_price: fill_px_opt,
                                                leaves_qty: 0.0,
                                                execution_recon_nonempty: fill_sz > 1e-12,
                                                position_delta_abs: pos_delta,
                                            };
                                        outcome = crate::v3_ttl_fill_race::reconcile_after_cancel_requested(
                                            &truth,
                                        );
                                        match &outcome {
                                            crate::v3_ttl_fill_race::CancelReconcileOutcome::ClaimFill {
                                                fill_price,
                                                fill_qty,
                                                ..
                                            } => {
                                                let px = if *fill_price > 0.0 {
                                                    *fill_price
                                                } else {
                                                    fill_px_opt.unwrap_or(lim_px)
                                                };
                                                fill_result =
                                                    Some((px, (*fill_qty).max(fill_sz), fee));
                                                break;
                                            }
                                            crate::v3_ttl_fill_race::CancelReconcileOutcome::CancelledZeroFill => {
                                                ttl_cancelled_zero = true;
                                                break;
                                            }
                                            crate::v3_ttl_fill_race::CancelReconcileOutcome::StillOpenOrUnknown => {}
                                        }
                                    } else if pos_delta > 1e-12 {
                                        // REST order missing but position exists → claim fill.
                                        fill_result = Some((lim_px, pos_delta, None));
                                        outcome = crate::v3_ttl_fill_race::CancelReconcileOutcome::ClaimFill {
                                            fill_price: lim_px,
                                            fill_qty: pos_delta,
                                            partial: false,
                                        };
                                        break;
                                    }
                                    tokio::time::sleep(Duration::from_millis(150)).await;
                                }

                                if fill_result.is_none()
                                    && !ttl_cancelled_zero
                                    && matches!(
                                        outcome,
                                        crate::v3_ttl_fill_race::CancelReconcileOutcome::StillOpenOrUnknown
                                    )
                                {
                                    // Fail-closed: do not release/requote without terminal zero-fill proof.
                                    tracing::error!(
                                        target: "strategy",
                                        "[MOMENTUM_V3_CANCEL_RECONCILE_UNKNOWN] symbol={} order_id={} — no release/requote until flat or fill claim",
                                        symbol.as_str(),
                                        order_id,
                                    );
                                    if let Ok(Some((_, contracts, _))) =
                                        client.get_position_for_symbol(symbol.as_str()).await
                                    {
                                        if contracts.abs() > 1e-12 {
                                            fill_result = Some((lim_px, contracts.abs(), None));
                                        }
                                    }
                                    if fill_result.is_none() {
                                        // Position flat after cancel attempts: allow CANCELLED_ZERO_FILL.
                                        ttl_cancelled_zero = true;
                                    }
                                }
                            }

                            if let Some((fill_px, fill_sz, _fee)) = fill_result {
                                if let Some(ref shadow) = shadow_ledger {
                                    shadow.remove_pending(&order_id);
                                }
                                let inst = client.get_instrument_info_cached(symbol.as_str()).await;
                                let ct_val = inst
                                    .map(|(ct, _, _, _, _, _, _)| ct)
                                    .unwrap_or(1.0)
                                    .max(1e-12);
                                let filled_notional = fill_sz * fill_px * ct_val;
                                if filled_notional + 1e-9 < open_notional {
                                    if let Some(ref shadow) = shadow_ledger {
                                        shadow.release(open_notional - filled_notional);
                                    }
                                }
                                let q_wait = gateway_wall_ms().saturating_sub(placed_wall_ms);
                                let impr_mid = momentum_v3::fill_improvement_bps_vs_mid(
                                    dir_long_v3,
                                    signal_mid_px,
                                    fill_px,
                                );
                                let impr_ioc = momentum_v3::fill_improvement_bps_vs_ioc(
                                    dir_long_v3,
                                    ioc_ref_px,
                                    fill_px,
                                );
                                let liq_label = "unknown"; // exchange isMaker not known yet on gateway REST path
                                tracing::info!(
                                    target: "strategy",
                                    "[MOMENTUM_V3_FILL_QUALITY] symbol={} side={} setup_id={} signal_mid={:.8} intended_limit={:.8} fill_price={:.8} improvement_bps_vs_signal={:.4} improvement_bps_vs_ioc_ref={:.4} queue_wait_ms={} requotes_used={} liquidity={} note=pending_exchange_isMaker",
                                    symbol.as_str(),
                                    if dir_long_v3 { "LONG" } else { "SHORT" },
                                    v3_sid,
                                    signal_mid_px,
                                    intended_limit_placed,
                                    fill_px,
                                    impr_mid,
                                    impr_ioc,
                                    q_wait,
                                    requotes_used_meta,
                                    liq_label,
                                );
                                tracing::info!(
                                    target: "strategy",
                                    "[MOMENTUM_V3_LIMIT_FILLED] {} px={:.8} qty={:.6}",
                                    symbol.as_str(),
                                    fill_px,
                                    fill_sz
                                );
                                v3_gateway_fill_sent = true;
                                let entry_exec_ms =
                                    chrono::Utc::now().timestamp_millis().max(0) as u64;
                                tracing::info!(
                                    target: "strategy",
                                    "[ENTRY_EXEC] symbol={} order_id={} fill={:.8} qty={:.6} strategy={}",
                                    symbol.as_str(),
                                    order_id,
                                    fill_px,
                                    fill_sz,
                                    strategy_name.as_str()
                                );
                                send_res(GatewayResult::Filled {
                                    symbol: symbol.clone(),
                                    fill_price: fill_px,
                                    fill_size_delta: fill_sz,
                                    fill_size_cum: fill_sz,
                                    order_id: order_id_buf(&order_id),
                                    v3_fill_meta: Some(MomentumV3FillMeta {
                                        requotes_used: requotes_used_meta,
                                        intended_limit_price: intended_limit_placed,
                                        signal_mid_price: signal_mid_px,
                                        ioc_reference_price: ioc_ref_px,
                                        improvement_bps_vs_signal_mid: impr_mid,
                                        improvement_bps_vs_ioc_ref: impr_ioc,
                                        queue_wait_ms: q_wait,
                                        was_post_only: true,
                                        liquidity: liq_label.to_string(),
                                    }),
                                    exec_truth: None,
                                });
                                {
                                    let skip_predictive_tp = strategy_name.as_str()
                                        == "PREDICTIVE_FLASH"
                                        && config.app.predictive_flash.skip_exchange_tp;
                                    let atr = atr_cache
                                        .as_ref()
                                        .and_then(|c| {
                                            c.get_fresh(
                                                symbol.as_str(),
                                                config.app.sentinel.atr_max_age_ms,
                                            )
                                        })
                                        .unwrap_or(0.0);
                                    let inst =
                                        client.get_instrument_info_cached(symbol.as_str()).await;
                                    let (ct_val2, min_sz_tp, qty_step, tick_sz) = inst
                                        .map(|(ct, min, lot, _, _, tick, _)| {
                                            (ct, min, lot.max(0.001), tick)
                                        })
                                        .unwrap_or((1.0, 0.001, 0.001, 0.0));

                                    // V3.2: planned_sl is authoritative; no ATR widen.
                                    let sl_opt = if strategy_name.as_str()
                                        == "MOMENTUM_V3_LIMIT_PULLBACK"
                                    {
                                        let planned = *shadow_sl_px;
                                        match crate::v3_2_execution_risk_integrity::v3_initial_sl_from_planned(
                                            planned,
                                            fill_px,
                                            *direction_long,
                                            tick_sz,
                                        ) {
                                            Ok(sl) => {
                                                tracing::info!(
                                                    target: "strategy",
                                                    "[V3_INITIAL_SL_SOT] symbol={} planned_sl={:.8} exchange_sl={:.8} fill={:.8} tick={:.8} atr={:.8} atr_widen_suppressed=true",
                                                    symbol.as_str(),
                                                    planned,
                                                    sl,
                                                    fill_px,
                                                    tick_sz,
                                                    atr
                                                );
                                                Some(sl)
                                            }
                                            Err(e) => {
                                                tracing::error!(
                                                    target: "strategy",
                                                    "[V3_INITIAL_SL_FAIL_CLOSED] symbol={} planned_sl={:.8} fill={:.8} reason={}",
                                                    symbol.as_str(),
                                                    planned,
                                                    fill_px,
                                                    e
                                                );
                                                None
                                            }
                                        }
                                    } else {
                                        Some(engine::ensure_stop_loss_on_correct_side_atr(
                                            fill_px,
                                            *sl_pct,
                                            *direction_long,
                                            atr,
                                            config.app.sentinel.sl_atr_mult,
                                        ))
                                    };

                                    let mut tp_placed: Vec<(f64, f64)> = Vec::new();
                                    let mut tp_leg_oids_v3 = [
                                        crate::sentinel_types::order_id_buf(""),
                                        crate::sentinel_types::order_id_buf(""),
                                        crate::sentinel_types::order_id_buf(""),
                                    ];
                                    let ts_res: Result<(), String>;

                                    if let Some(sl) = sl_opt {
                                        let sl_from_fill = sl;
                                        let tp_prices = tp_prices_for_open_fill(
                                            fill_px,
                                            *direction_long,
                                            *sl_pct,
                                            tp_ratios.as_slice(),
                                            strategy_name.as_str(),
                                            atr,
                                            fill_sz,
                                            ct_val2,
                                            &config,
                                        );
                                        if strategy_name.as_str() == "MOMENTUM_V3_LIMIT_PULLBACK" {
                                            log_momentum_v3_tp_ladder_invalid_if_needed(
                                                symbol.as_str(),
                                                *direction_long,
                                                fill_px,
                                                tp_prices.as_slice(),
                                                tick_sz.max(1e-12),
                                                *sl_pct,
                                            );
                                        }

                                        tracing::info!(
                                            target: "strategy",
                                            "[INITIAL_SL_DISPATCH] symbol={} sl={:.8}",
                                            symbol.as_str(),
                                            sl_from_fill
                                        );
                                        if !hol_registry.may_mutate(&life) {
                                            tracing::warn!(
                                                target: "strategy",
                                                "[HOL_STALE_SKIP_INITIAL_SL] symbol={} generation={} — refuse mutate new position",
                                                symbol.as_str(),
                                                life.generation
                                            );
                                            ts_res = Err("hol_stale_lifecycle".to_string());
                                        } else {
                                        let _ = crate::order_rate_limiter::gateway_acquire(
                                            crate::order_rate_limiter::MutationClass::ProtectiveSl,
                                        );
                                        ts_res = client
                                            .set_trading_stop(
                                                symbol.as_str(),
                                                None,
                                                Some(sl_from_fill),
                                                Some(*direction_long),
                                            )
                                            .await;
                                        }

                                        if ts_res.is_ok() {
                                            let sl_ack_ms =
                                                chrono::Utc::now().timestamp_millis().max(0) as u64;
                                            tracing::info!(
                                                target: "strategy",
                                                "[INITIAL_SL_ACK] symbol={} sl={:.8}",
                                                symbol.as_str(),
                                                sl_from_fill
                                            );
                                            tracing::info!(
                                                target: "strategy",
                                                "[INITIAL_SL_EXCHANGE_EVENT] symbol={} sl={:.8} source=trading_stop_ack",
                                                symbol.as_str(),
                                                sl_from_fill
                                            );
                                            tracing::info!(
                                                target: "strategy",
                                                "[INITIAL_SL_LATENCY_MS] symbol={} entry_to_sl_ack_ms={}",
                                                symbol.as_str(),
                                                sl_ack_ms.saturating_sub(entry_exec_ms)
                                            );
                                            tracing::info!(
                                                "[SENTINEL_SL_OK] {} sl={} (V3 trading-stop)",
                                                symbol,
                                                sl_from_fill
                                            );
                                            if !skip_predictive_tp {
                                                tracing::info!(
                                                    target: "strategy",
                                                    "[TP_DISPATCH_ALLOWED] symbol={} after_initial_sl_ack=true",
                                                    symbol.as_str()
                                                );
                                                let plan = sentinel_tp_ladder_plan(
                                                    fill_sz,
                                                    tp_prices.as_slice(),
                                                    tp_close_pcts.as_slice(),
                                                    qty_step,
                                                    min_sz_tp,
                                                    tick_sz.max(1e-12),
                                                );
                                                let tp0 = tp_prices.get(0).copied().unwrap_or(0.0);
                                                let tp1 = tp_prices.get(1).copied().unwrap_or(0.0);
                                                let tp2 = tp_prices.get(2).copied().unwrap_or(0.0);
                                                tracing::info!(
                                                    "[SENTINEL_TP] {} tp0={} tp1={} tp2={} (V3)",
                                                    symbol,
                                                    tp0,
                                                    tp1,
                                                    tp2
                                                );
                                                let (placed, leg_oids, tp_ladder_err) =
                                                    place_tps_parallel(
                                                        symbol.as_str(),
                                                        client.clone(),
                                                        plan.clone(),
                                                        close_side,
                                                    )
                                                    .await;
                                                tp_placed = placed;
                                                tp_leg_oids_v3 = leg_oids;
                                                if strategy_name.as_str()
                                                    == "MOMENTUM_V3_LIMIT_PULLBACK"
                                                {
                                                    let mut lq0 = 0.0_f64;
                                                    let mut lq1 = 0.0_f64;
                                                    let mut lq2 = 0.0_f64;
                                                    for (_px, q, leg) in &plan {
                                                        match leg {
                                                            Some(0) => lq0 = *q,
                                                            Some(1) => lq1 = *q,
                                                            Some(2) => lq2 = *q,
                                                            _ => {}
                                                        }
                                                    }
                                                    if plan.is_empty() {
                                                        tracing::info!(
                                                            target: "strategy",
                                                            "[MOMENTUM_V3_TP_LADDER_FAILED] symbol={} reason=empty_plan ret_code=0 ret_msg=no_levels_after_sentinel_tp_ladder_plan",
                                                            symbol.as_str(),
                                                        );
                                                    } else if let Some(ref err_msg) = tp_ladder_err {
                                                        tracing::info!(
                                                            target: "strategy",
                                                            "[MOMENTUM_V3_TP_LADDER_FAILED] symbol={} side={} reason=reduce_only_place_err ret_code=0 ret_msg={}",
                                                            symbol.as_str(),
                                                            if *direction_long { "LONG" } else { "SHORT" },
                                                            err_msg,
                                                        );
                                                    } else {
                                                        tracing::info!(
                                                            target: "strategy",
                                                            "[MOMENTUM_V3_TP_LADDER_PLACED] symbol={} side={} entry={:.8} qty_total={:.6} tp0={:.8} tp1={:.8} tp2={:.8} leg0_qty={:.6} leg1_qty={:.6} leg2_qty={:.6} reduce_only=true n_plan_rows={}",
                                                            symbol.as_str(),
                                                            if *direction_long { "LONG" } else { "SHORT" },
                                                            fill_px,
                                                            fill_sz,
                                                            tp0,
                                                            tp1,
                                                            tp2,
                                                            lq0,
                                                            lq1,
                                                            lq2,
                                                            plan.len(),
                                                        );
                                                    }
                                                }
                                            } else if strategy_name.as_str()
                                                == "MOMENTUM_V3_LIMIT_PULLBACK"
                                            {
                                                tracing::info!(
                                                    target: "strategy",
                                                    "[MOMENTUM_V3_TP_LADDER_FAILED] symbol={} reason=predictive_skip_exchange_tp ret_code=0 ret_msg=config_skip_exchange_tp",
                                                    symbol.as_str(),
                                                );
                                                tracing::info!(
                                                    target: "strategy",
                                                    "[PREDICTIVE_DEFER_TP] {} — exchange TP ladder skipped",
                                                    symbol.as_str()
                                                );
                                            }
                                        } else {
                                            let e = ts_res.as_ref().err().map(|s| s.as_str()).unwrap_or("");
                                            tracing::error!(
                                                target: "strategy",
                                                "[INITIAL_SL_ACK_FAIL] symbol={} err={} — TP suppressed",
                                                symbol.as_str(),
                                                e
                                            );
                                            if let Some(ref g) = risk_gate {
                                                g.set_emergency_only_atomic(
                                                    true,
                                                    Some("v3_initial_sl_ack_fail"),
                                                );
                                            }
                                            if tpsl_err_is_skip_zero_confirmed(e) {
                                                tracing::info!(
                                                    target: "strategy",
                                                    "[SL_SET_ERR] {} after V3 fill: {} — zero_position_precheck_skip",
                                                    symbol,
                                                    e
                                                );
                                            } else {
                                                tracing::error!(
                                                    "[SL_SET_ERR] {} after V3 fill: {}",
                                                    symbol,
                                                    e
                                                );
                                            }
                                        }

                                        if let Some(ref n) = notifications {
                                            let side =
                                                if *direction_long { "long" } else { "short" };
                                            let tp_levels_notify: Vec<(f64, f64, f64)> =
                                                if skip_predictive_tp || ts_res.is_err() {
                                                    vec![]
                                                } else {
                                                    tp_prices
                                                        .iter()
                                                        .zip(tp_close_pcts.iter())
                                                        .map(|(&p, &c)| {
                                                            (
                                                                p,
                                                                effective_tp_r_for_notify(
                                                                    fill_px,
                                                                    sl_from_fill,
                                                                    p,
                                                                    *direction_long,
                                                                ),
                                                                c,
                                                            )
                                                        })
                                                        .collect()
                                                };
                                            n.notify_open_filled_p7(
                                                config.app.sentinel.notify_entry_detailed,
                                                symbol.as_str(),
                                                side,
                                                *direction_long,
                                                *signal_price,
                                                fill_px,
                                                fill_sz,
                                                ct_val2,
                                                *leverage,
                                                strategy_name.as_str(),
                                                sl_from_fill,
                                                &tp_levels_notify,
                                                elapsed_since_sent_ms(sent_at),
                                                entry_context,
                                                "POST_ONLY",
                                            )
                                            .await;
                                        }
                                    } else {
                                        // Fail closed: flatten + emergency_only; no TP.
                                        let close_side =
                                            if *direction_long { "Sell" } else { "Buy" };
                                        match client
                                            .place_market_order(
                                                symbol.as_str(),
                                                close_side,
                                                fill_sz,
                                                None,
                                                None,
                                            )
                                            .await
                                        {
                                            Ok(_) => tracing::warn!(
                                                target: "strategy",
                                                "[V3_INITIAL_SL_FAIL_CLOSED_FLATTEN] symbol={} qty={:.6}",
                                                symbol.as_str(),
                                                fill_sz
                                            ),
                                            Err(e) => tracing::error!(
                                                target: "strategy",
                                                "[V3_INITIAL_SL_FAIL_CLOSED_FLATTEN_ERR] symbol={} err={}",
                                                symbol.as_str(),
                                                e
                                            ),
                                        }
                                        if let Some(ref g) = risk_gate {
                                            g.set_emergency_only_atomic(
                                                true,
                                                Some("v3_initial_sl_fail_closed"),
                                            );
                                        }
                                        ts_res = Err("v3_initial_sl_fail_closed".to_string());
                                    }

                                    tpsl_after_fill = Some(GatewayResult::TpSlSetResult {
                                        symbol: symbol.clone(),
                                        ok: ts_res.is_ok(),
                                        detail: gateway_reason_buf(
                                            ts_res.as_ref().err().map(|s| s.as_str()).unwrap_or(""),
                                        ),
                                        tp_leg_order_ids: tp_leg_oids_v3,
                                    });
                                    if let Some(ref t) = slippage_tracker {
                                        t.record(SlippageRecord {
                                            symbol: symbol.as_str().to_string(),
                                            strategy: strategy_name.as_str().to_string(),
                                            signal_price: *signal_price,
                                            fill_price: fill_px,
                                            direction_long: *direction_long,
                                            ts_ms: now_ms,
                                        });
                                    }
                                    if let Some(ref rg) = risk_gate {
                                        if risk_reserved_notional > 0.0 {
                                        rg.confirm_reserved_exposure(risk_reserved_notional, fill_sz * fill_px * ct_val2);
                                        risk_reserved_notional = 0.0;
                                    } else {
                                        rg.add_exposure(fill_sz * fill_px * ct_val2);
                                    }
                                    }
                                    spawn_tp_position_monitor(
                                        symbol.clone(),
                                        fill_sz,
                                        tp_placed,
                                        client.clone(),
                                        tx_result.clone(),
                                        30,
                                        order_id.clone(),
                                    );
                                }
                                session_out = Some(None);
                                break 'v3_sess;
                            }

                            if cancelled_by_strategy {
                                session_out = Some(None);
                                break 'v3_sess;
                            }

                            if !ttl_cancelled_zero {
                                // Fill path already handled, or unknown already skipped.
                                if session_out.is_some() {
                                    break 'v3_sess;
                                }
                                session_out = Some(None);
                                break 'v3_sess;
                            }

                            if let Some(ref shadow) = shadow_ledger {
                                shadow.remove_pending(&order_id);
                            }
                            let rel_reason = skip_reason.unwrap_or("v3_ttl");
                            tracing::info!(
                                target: "strategy",
                                "[MOMENTUM_V3_EXPOSURE_RELEASED] symbol={} order_id={} reason={} fsm=CANCELLED_ZERO_FILL",
                                symbol.as_str(),
                                order_id,
                                rel_reason,
                            );

                            if let Some(sr) = skip_reason {
                                session_out = Some(Some(GatewayResult::Skipped {
                                    symbol: symbol.clone(),
                                    reason: skip_reason_buf(sr),
                                    momentum_v3_funnel: Some(v3_fn.clone()),
                                }));
                                break 'v3_sess;
                            }

                            let (bid_rq, ask_rq) = match client.fetch_ticker(symbol.as_str()).await
                            {
                                Ok((b, a, _)) => (b, a),
                                Err(_) => {
                                    session_out = Some(Some(GatewayResult::Skipped {
                                        symbol: symbol.clone(),
                                        reason: skip_reason_buf("v3_requote_ticker"),
                                        momentum_v3_funnel: Some(v3_fn.clone()),
                                    }));
                                    break 'v3_sess;
                                }
                            };
                            let mid_rq = (bid_rq + ask_rq) / 2.0;
                            let sp_rq = momentum_v3::spread_bps(bid_rq, ask_rq);
                            if let Err(zr) = momentum_v3::validate_v3_pullback_zone(
                                dir_long_v3,
                                mid_rq,
                                lim_px,
                                zone_low_v,
                                zone_high_v,
                                tol_bps,
                                inv_bps,
                                gateway_wall_ms(),
                                zone_deadline_ms,
                                sp_rq,
                                *baseline_spread_bps,
                                *cancel_spread_widen_bps,
                            ) {
                                tracing::info!(
                                    target: "strategy",
                                    "[MOMENTUM_V3_ZONE_INVALIDATED] symbol={} side={} mid={:.8} zone_low={:.8} zone_high={:.8} reason={}",
                                    symbol.as_str(),
                                    if dir_long_v3 { "LONG" } else { "SHORT" },
                                    mid_rq,
                                    zone_low_v,
                                    zone_high_v,
                                    zr.as_log_reason(),
                                );
                                v3_fn.zone_invalidated = v3_fn.zone_invalidated.saturating_add(1);
                                session_out = Some(Some(GatewayResult::Skipped {
                                    symbol: symbol.clone(),
                                    reason: skip_reason_buf(zr.as_skip_reason()),
                                    momentum_v3_funnel: Some(v3_fn.clone()),
                                }));
                                break 'v3_sess;
                            }
                            if *cancel_runaway_bps > 0.0 && *mid_at_place > 0.0 && mid_rq > 0.0 {
                                let thr = *mid_at_place * (*cancel_runaway_bps) * 1e-4;
                                let away = if dir_long_v3 {
                                    mid_rq - *mid_at_place
                                } else {
                                    *mid_at_place - mid_rq
                                };
                                if away > thr {
                                    session_out = Some(Some(GatewayResult::Skipped {
                                        symbol: symbol.clone(),
                                        reason: skip_reason_buf("v3_runaway"),
                                        momentum_v3_funnel: Some(v3_fn.clone()),
                                    }));
                                    break 'v3_sess;
                                }
                            }

                            let completed_requotes = orders_placed_count.saturating_sub(1);
                            if completed_requotes >= (*max_requotes as u32) {
                                let ttl_rs = if completed_requotes > 0 {
                                    "v3_ttl_after_requote"
                                } else {
                                    "v3_ttl"
                                };
                                session_out = Some(Some(GatewayResult::Skipped {
                                    symbol: symbol.clone(),
                                    reason: skip_reason_buf(ttl_rs),
                                    momentum_v3_funnel: Some(v3_fn.clone()),
                                }));
                                break 'v3_sess;
                            }

                            let v3_rq_decision = momentum_v3::compute_v3_passive_limit_price(
                                symbol.as_str(),
                                dir_long_v3,
                                mode,
                                zone_low_v,
                                zone_high_v,
                                bid_rq,
                                ask_rq,
                                tick_v,
                                pullback_x,
                                tol_bps,
                            );
                            let (new_lim, safe_new) = match v3_rq_decision {
                                momentum_v3::PassiveLimitDecision::Place {
                                    adjusted_price, ..
                                } => (adjusted_price, true),
                                momentum_v3::PassiveLimitDecision::Skip { .. } => (f64::NAN, false),
                            };
                            if !safe_new {
                                tracing::info!(
                                    target: "strategy",
                                    "[MOMENTUM_V3_REQUOTE_REJECTED] symbol={} side={} reason=maker_unsafe ret_code= ret_msg= old_limit={:.8} new_limit={:.8}",
                                    symbol.as_str(),
                                    if dir_long_v3 { "LONG" } else { "SHORT" },
                                    lim_px,
                                    new_lim,
                                );
                                v3_fn.requote_rejected = v3_fn.requote_rejected.saturating_add(1);
                                session_out = Some(Some(GatewayResult::Skipped {
                                    symbol: symbol.clone(),
                                    reason: skip_reason_buf("v3_requote_unsafe"),
                                    momentum_v3_funnel: Some(v3_fn.clone()),
                                }));
                                break 'v3_sess;
                            }
                            if let Err(zr2) = momentum_v3::validate_v3_pullback_zone(
                                dir_long_v3,
                                mid_rq,
                                new_lim,
                                zone_low_v,
                                zone_high_v,
                                tol_bps,
                                inv_bps,
                                gateway_wall_ms(),
                                zone_deadline_ms,
                                sp_rq,
                                *baseline_spread_bps,
                                *cancel_spread_widen_bps,
                            ) {
                                tracing::info!(
                                    target: "strategy",
                                    "[MOMENTUM_V3_ZONE_INVALIDATED] symbol={} side={} mid={:.8} zone_low={:.8} zone_high={:.8} reason={}",
                                    symbol.as_str(),
                                    if dir_long_v3 { "LONG" } else { "SHORT" },
                                    mid_rq,
                                    zone_low_v,
                                    zone_high_v,
                                    zr2.as_log_reason(),
                                );
                                v3_fn.zone_invalidated = v3_fn.zone_invalidated.saturating_add(1);
                                session_out = Some(Some(GatewayResult::Skipped {
                                    symbol: symbol.clone(),
                                    reason: skip_reason_buf(zr2.as_skip_reason()),
                                    momentum_v3_funnel: Some(v3_fn.clone()),
                                }));
                                break 'v3_sess;
                            }

                            let impr =
                                momentum_v3::requote_improvement_bps(dir_long_v3, lim_px, new_lim);
                            if impr + 1e-9 < min_imp_bps {
                                tracing::info!(
                                    target: "strategy",
                                    "[MOMENTUM_V3_REQUOTE_REJECTED] symbol={} side={} reason=no_improvement ret_code= ret_msg= old_limit={:.8} new_limit={:.8}",
                                    symbol.as_str(),
                                    if dir_long_v3 { "LONG" } else { "SHORT" },
                                    lim_px,
                                    new_lim,
                                );
                                v3_fn.requote_rejected = v3_fn.requote_rejected.saturating_add(1);
                                session_out = Some(Some(GatewayResult::Skipped {
                                    symbol: symbol.clone(),
                                    reason: skip_reason_buf("v3_requote_no_improvement"),
                                    momentum_v3_funnel: Some(v3_fn.clone()),
                                }));
                                break 'v3_sess;
                            }

                            tracing::info!(
                                target: "strategy",
                                "[MOMENTUM_V3_REQUOTE_REQUESTED] symbol={} side={} old_limit={:.8} new_limit={:.8} requotes_used={} max_requotes={} improvement_bps={:.4} zone_low={:.8} zone_high={:.8} best_bid={:.8} best_ask={:.8} spread_bps={:.4}",
                                symbol.as_str(),
                                if dir_long_v3 { "LONG" } else { "SHORT" },
                                lim_px,
                                new_lim,
                                orders_placed_count.saturating_sub(1),
                                max_rq,
                                impr,
                                zone_low_v,
                                zone_high_v,
                                bid_rq,
                                ask_rq,
                                sp_rq,
                            );
                            v3_fn.requote_requested = v3_fn.requote_requested.saturating_add(1);

                            lim_active = new_lim;

                            continue 'v3_sess;
                        }
                    }
                }

                if orders_placed_count > 0 && !v3_gateway_fill_sent {
                    let (outcome, detail_owned): (&'static str, String) = match &session_out {
                        Some(Some(GatewayResult::Skipped { reason, .. })) => {
                            let rs = reason.as_str();
                            (classify_momentum_v3_limit_outcome(rs), rs.to_string())
                        }
                        Some(Some(GatewayResult::Error { reason, .. })) => {
                            let rs = reason.as_str();
                            ("unknown", rs.to_string())
                        }
                        Some(None) => ("cancelled", "no_fill_session_none".to_string()),
                        None => ("unknown", "v3_internal".to_string()),
                        Some(Some(_)) => {
                            ("unknown", "unexpected_gateway_result_variant".to_string())
                        }
                    };
                    log_momentum_v3_limit_outcome(
                        &client,
                        symbol.as_str(),
                        dir_long_v3,
                        last_success_limit,
                        ttl_clamped_v3,
                        last_v3_placed_wall_ms,
                        last_v3_order_id.as_str(),
                        outcome,
                        detail_owned.as_str(),
                    )
                    .await;
                }

                match session_out {
                    Some(None) => None,
                    Some(Some(g)) => Some(g),
                    None => Some(GatewayResult::Skipped {
                        symbol: symbol.clone(),
                        reason: skip_reason_buf("v3_internal"),
                        momentum_v3_funnel: Some(v3_fn),
                    }),
                }
            }

            OrderCommand::CloseMarket {
                symbol,
                direction_long,
                contracts,
                entry_price,
                reason,
                strategy_name,
                order_link_id,
                sent_at_ms: _,
                exit_audit,
            } => {
                let reason_str = reason.as_str();
                if reason_str == crate::residual_cleanup::RESIDUAL_CLOSE_REASON {
                    if let Err(e) = client.cancel_all_orders(symbol.as_str()).await {
                        tracing::warn!(
                            "[RESIDUAL_PRE_CLEANUP] {} cancel_all_orders before residual close: {}",
                            symbol.as_str(),
                            e
                        );
                    } else {
                        tracing::info!(
                            "[RESIDUAL_PRE_CLEANUP] {} cancel_all_orders OK before residual close",
                            symbol.as_str()
                        );
                    }
                    match client
                        .clear_trading_stop_tp_sl(symbol.as_str(), Some(*direction_long))
                        .await
                    {
                        Ok(()) => tracing::info!(
                            "[RESIDUAL_PRE_CLEANUP] {} trading-stop TP/SL cleared before residual close",
                            symbol.as_str()
                        ),
                        Err(e) => tracing::warn!(
                            "[RESIDUAL_PRE_CLEANUP] {} clear_trading_stop_tp_sl: {}",
                            symbol.as_str(),
                            e
                        ),
                    }
                }
                // P1-3: после market close проверяем остаток позиции (partial fill / отмена) — иначе не шлём PositionClosed.
                let (_, min_sz, _, _, _, _, _) = client
                    .get_instrument_info_cached(symbol.as_str())
                    .await
                    .unwrap_or((1.0, 0.001, 0.001, 0.0, 0.0, 0.0, 0.0));
                let verify_ms = config.app.sentinel.close_verify_timeout_ms;
                let max_retries = config.app.sentinel.close_max_retries.max(1);
                let verify_secs = (verify_ms / 1000).max(1).min(10);
                let mut fill_px: f64 = 0.0;
                let mut fill_sz: f64 = 0.0;
                let mut last_order_id: Option<String> = None;
                let mut verified = false;
                // Была ли на бирже позиция > min_sz (реальный вызов close_position_order).
                let mut saw_exchange_open_position = false;

                for attempt in 1..=max_retries {
                    let pos = client.get_position_for_symbol(symbol.as_str()).await;
                    match pos {
                        Ok(None) => {
                            tracing::info!(
                                "[CLOSE_VERIFIED] symbol={} fully closed (no position) attempt {}",
                                symbol.as_str(),
                                attempt
                            );
                            verified = true;
                            break;
                        }
                        Ok(Some((_, sz, _))) if sz <= min_sz => {
                            tracing::info!(
                                "[CLOSE_VERIFIED] symbol={} sz={:.6} <= min_sz attempt {}",
                                symbol.as_str(),
                                sz,
                                attempt
                            );
                            verified = true;
                            break;
                        }
                        Ok(Some((side, sz, mgn))) => {
                            saw_exchange_open_position = true;
                            let close_link = if attempt == 1 {
                                Some(order_link_id.as_str())
                            } else {
                                None
                            };
                            if attempt > 1 {
                                tracing::warn!(
                                    "[PARTIAL_CLOSE_RETRY] symbol={} remaining={:.6} attempt={}/{}",
                                    symbol.as_str(),
                                    sz,
                                    attempt,
                                    max_retries
                                );
                            }
                            let t1_close = gateway_wall_ms();
                            match client
                                .close_position_order(
                                    symbol.as_str(),
                                    &side,
                                    sz,
                                    Some(mgn.as_str()),
                                    close_link,
                                )
                                .await
                            {
                                Ok(Some(oid)) => {
                                    if let Some(ref rt) = order_rtt {
                                        if !oid.is_empty() {
                                            rt.record_sent(oid.as_str(), t1_close);
                                        }
                                    }
                                    last_order_id = Some(oid.clone());
                                    if let Ok((_, px, q, _)) = client
                                        .verify_order_filled_with_timeout(
                                            symbol.as_str(),
                                            &oid,
                                            verify_secs,
                                            None,
                                            true,
                                        )
                                        .await
                                    {
                                        if q > 0.0 {
                                            fill_px = px;
                                            fill_sz = q;
                                        }
                                    }
                                }
                                Ok(None) => {}
                                Err(e) => {
                                    tracing::warn!(
                                        "[CLOSE_RETRY] attempt={} symbol={} err={}",
                                        attempt,
                                        symbol.as_str(),
                                        e
                                    );
                                }
                            }
                        }
                        Err(e) => {
                            tracing::error!(
                                "[CLOSE_VERIFY_ERROR] symbol={} get_position failed: {}",
                                symbol.as_str(),
                                e
                            );
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(verify_ms)).await;
                }

                if !verified {
                    match client.get_position_for_symbol(symbol.as_str()).await {
                        Ok(None) => verified = true,
                        Ok(Some((_, sz, _))) if sz <= min_sz => verified = true,
                        Ok(Some((_, rem, _))) => {
                            tracing::error!(
                                "[CLOSE_NOT_VERIFIED] symbol={} position may still be open remaining={:.6}",
                                symbol.as_str(),
                                rem
                            );
                        }
                        Err(e) => tracing::error!(
                            "[CLOSE_NOT_VERIFIED] symbol={} final get_position failed: {}",
                            symbol.as_str(),
                            e
                        ),
                    }
                }

                if !verified {
                    if let Some(ref n) = notifications {
                        n.send_warning_dedup(
                            "close_unverified",
                            &format!(
                                "🚨 CLOSE UNVERIFIED: {} — manual check required (Reconciler)",
                                symbol.as_str()
                            ),
                            60,
                        )
                        .await;
                    }
                    send_res(GatewayResult::Error {
                        symbol: symbol.clone(),
                        reason: gateway_reason_buf("close_unverified"),
                    });
                    None
                } else if !saw_exchange_open_position && last_order_id.is_none() && fill_sz <= 1e-12
                {
                    // Биржа уже пуста до любого close_order: не шлём синтетический Filled/PositionClosed
                    // (иначе Telegram «CLOSED» с estimated и фиктивным PnL при рассинхроне).
                    tracing::info!(
                        "[CLOSE_ALREADY_FLAT] symbol={} reason={} — exchange had no position; clearing accounting only",
                        symbol.as_str(),
                        reason.as_str()
                    );
                    let ct_val = client
                        .get_instrument_info_cached(symbol.as_str())
                        .await
                        .ok()
                        .map(|(ct, _, _, _, _, _, _)| ct)
                        .unwrap_or(1.0);
                    let notional_reconcile = *contracts * entry_price.max(1e-12) * ct_val;
                    if let Some(ref shadow) = shadow_ledger {
                        if notional_reconcile > 0.0 {
                            shadow.release(notional_reconcile);
                            tracing::debug!(
                                "[SHADOW_LEDGER] close_already_flat {} release notional={:.2}",
                                symbol.as_str(),
                                notional_reconcile
                            );
                        }
                    }
                    if let Some(ref rg) = risk_gate {
                        if notional_reconcile > 0.0 {
                            rg.subtract_exposure(notional_reconcile);
                            tracing::info!(
                                target: "strategy",
                                "[EXPOSURE] close_already_flat {} subtract notional={:.2}",
                                symbol.as_str(),
                                notional_reconcile
                            );
                        }
                    }
                    // TIME_EXIT vs уже закрытая TP/SL — штатная гонка. TG: не дублируем — Strategy шлёт
                    // нормальный CLOSE через `close_already_flat` + `NotifyExitRequest` (в т.ч. pending-only).
                    send_res(GatewayResult::Error {
                        symbol: symbol.clone(),
                        reason: gateway_reason_buf("close_already_flat"),
                    });
                    None
                } else {
                    if let Err(e) = client.cancel_all_orders(symbol.as_str()).await {
                        tracing::warn!(
                            "[SENTINEL_CLEANUP] {} cancel_all_orders failed after close: {}",
                            symbol,
                            e
                        );
                    } else {
                        tracing::info!(
                            "[SENTINEL_CLEANUP] {} all orders cancelled after {}",
                            symbol,
                            reason
                        );
                    }
                    match client
                        .clear_trading_stop_tp_sl(symbol.as_str(), Some(*direction_long))
                        .await
                    {
                        Ok(()) => tracing::info!(
                            "[SENTINEL_CLEANUP] {} trading-stop TP/SL cleared (Bybit stopLoss/takeProfit=0)",
                            symbol.as_str()
                        ),
                        Err(e) => tracing::warn!(
                            "[SENTINEL_CLEANUP] {} clear_trading_stop_tp_sl: {} — проверьте висящие TP/SL на бирже",
                            symbol.as_str(),
                            e
                        ),
                    }
                    // Синтетический `close_*` в Filled, чтобы Strategy не вычитала экспозицию здесь:
                    // вычитание только в `PositionClosed` с тем же `notional_closed` (см. subtract_exposure ниже).
                    // Реальный `last_order_id` по-прежнему для get_recent_closed_pnl.
                    let (use_px, use_sz, oid_buf) = if fill_sz > 1e-12 {
                        (fill_px, fill_sz, close_fill_order_id(reason.as_str()))
                    } else {
                        (0.0, *contracts, close_fill_order_id(reason.as_str()))
                    };
                    tracing::info!(
                        "[SENTINEL_CLOSE] {} reason={} contracts={:.4} fill_sz={:.4}",
                        symbol,
                        reason,
                        contracts,
                        use_sz
                    );
                    let ct_val = client
                        .get_instrument_info_cached(symbol.as_str())
                        .await
                        .ok()
                        .map(|(ct, _, _, _, _, _, _)| ct)
                        .unwrap_or(1.0);
                    // Цена выхода для нотиона/маржи: при отсутствии fill — entry (иначе notional=0 и shadow не release).
                    let px_exit = if use_px > 1e-12 { use_px } else { *entry_price };
                    let notional_closed = use_sz * px_exit.max(1e-12) * ct_val;
                    let raw_pnl_gross = if *entry_price * use_sz * ct_val <= 0.0 || use_px <= 1e-12
                    {
                        None
                    } else if *direction_long {
                        Some((use_px - *entry_price) * use_sz * ct_val)
                    } else {
                        Some((*entry_price - use_px) * use_sz * ct_val)
                    };
                    // Bybit /v5/position/closed-pnl returns closedPnl = NET (after fees). Prefer over local gross.
                    let pnl_usd = if fill_sz > 1e-12 {
                        match client
                            .get_recent_closed_pnl(symbol.as_str(), last_order_id.as_deref())
                            .await
                        {
                            Ok(Some((net_pnl, _))) => {
                                tracing::debug!(
                                    "[PNL_NET] {} closedPnl={:.2} (Bybit NET after fees)",
                                    symbol.as_str(),
                                    net_pnl
                                );
                                Some(net_pnl)
                            }
                            _ => {
                                if raw_pnl_gross.is_some() {
                                    tracing::debug!(
                                        "[PNL_FALLBACK] {} using gross (closedPnl not yet available)",
                                        symbol.as_str()
                                    );
                                }
                                raw_pnl_gross
                            }
                        }
                    } else {
                        raw_pnl_gross
                    };
                    if let Some(ref shadow) = shadow_ledger {
                        if notional_closed > 0.0 {
                            shadow.release(notional_closed);
                            tracing::debug!(
                                "[SHADOW_LEDGER] PositionClosed {} release notional={:.2}",
                                symbol.as_str(),
                                notional_closed
                            );
                        }
                    }
                    // Экспозиция: add = `add_exposure(fill_sz * fill_px * ct_val)` на Open Filled; subtract здесь
                    // при CloseMarket (тот же notional_closed, что shadow release). TP/SL reduce-only — в Strategy.
                    if let Some(ref rg) = risk_gate {
                        if notional_closed > 0.0 {
                            rg.subtract_exposure(notional_closed);
                            tracing::info!(
                                target: "strategy",
                                "[EXPOSURE] PositionClosed {} subtract notional={:.2} (pairs open add_exposure)",
                                symbol.as_str(),
                                notional_closed
                            );
                        }
                    }
                    send_res(GatewayResult::Filled {
                        symbol: symbol.clone(),
                        fill_price: use_px,
                        fill_size_delta: use_sz,
                        fill_size_cum: use_sz,
                        order_id: oid_buf,
                        v3_fill_meta: None,
                        exec_truth: None,
                    });
                    send_res(GatewayResult::PositionClosed {
                        symbol: symbol.clone(),
                        pnl_usd,
                        notional_usd: notional_closed,
                        exit_reason: exit_reason_buf(reason.as_str()),
                        close_fill_price: use_px,
                        close_fill_size: use_sz,
                        direction_long: *direction_long,
                        strategy_name: strategy_name.clone(),
                        entry_price: *entry_price,
                        exit_audit: exit_audit.clone(),
                    });
                    None
                }
            }
            OrderCommand::SymbolTradingProtectionsCleanup {
                symbol,
                direction_long,
                sent_at_ms: _,
            } => {
                if let Err(e) = client.cancel_all_orders(symbol.as_str()).await {
                    tracing::warn!(
                        "[SYMBOL_PROTECTIONS_CLEANUP] {} cancel_all_orders: {}",
                        symbol.as_str(),
                        e
                    );
                } else {
                    tracing::info!(
                        "[SYMBOL_PROTECTIONS_CLEANUP] {} cancel_all_orders OK",
                        symbol.as_str()
                    );
                }
                match client
                    .clear_trading_stop_tp_sl(symbol.as_str(), Some(*direction_long))
                    .await
                {
                    Ok(()) => tracing::info!(
                        "[SYMBOL_PROTECTIONS_CLEANUP] {} trading-stop TP/SL cleared",
                        symbol.as_str()
                    ),
                    Err(e) => tracing::warn!(
                        "[SYMBOL_PROTECTIONS_CLEANUP] {} clear_trading_stop_tp_sl: {}",
                        symbol.as_str(),
                        e
                    ),
                }
                None
            }
            OrderCommand::CancelOrder {
                symbol,
                order_id,
                sent_at_ms: _,
            } => match client
                .cancel_order(symbol.as_str(), order_id.as_str())
                .await
            {
                Ok(()) => Some(GatewayResult::Cancelled {
                    symbol: symbol.clone(),
                    order_id: order_id.clone(),
                }),
                Err(e) => Some(GatewayResult::Error {
                    symbol: symbol.clone(),
                    reason: gateway_reason_buf(&e),
                }),
            },
            OrderCommand::UpdateSl { .. } => {
                if !hol_registry.may_mutate(&life) {
                    tracing::warn!(
                        target: "strategy",
                        "[HOL_STALE_SKIP_UPDATE_SL] symbol={} generation={}",
                        life.symbol,
                        life.generation
                    );
                    None
                } else {
                    execute_update_sl_command(cmd.clone(), client.clone(), config.clone()).await
                }
            }
            OrderCommand::SmartExitCancelTpLimits {
                symbol,
                sent_at_ms: _,
            } => match client
                .cancel_reduce_only_limit_orders(symbol.as_str())
                .await
            {
                Ok(n) => Some(GatewayResult::SmartExitTpCancelled {
                    symbol: symbol.clone(),
                    cancelled: n,
                }),
                Err(e) => Some(GatewayResult::Error {
                    symbol: symbol.clone(),
                    reason: gateway_reason_buf(&e),
                }),
            },
            OrderCommand::SmartExitChasePlace {
                symbol,
                direction_long,
                contracts,
                limit_price,
                order_link_id,
                sent_at_ms: _,
            } => {
                let side = if *direction_long { "Sell" } else { "Buy" };
                let link = if order_link_id.is_empty() {
                    None
                } else {
                    Some(order_link_id.as_str())
                };
                match client
                    .place_chase_exit_limit(symbol.as_str(), side, *contracts, *limit_price, link)
                    .await
                {
                    Ok(Some(oid)) => Some(GatewayResult::SmartExitChasePlaced {
                        symbol: symbol.clone(),
                        order_id: order_id_buf(&oid),
                    }),
                    Ok(None) => Some(GatewayResult::Error {
                        symbol: symbol.clone(),
                        reason: gateway_reason_buf("chase_place: no order id"),
                    }),
                    Err(e) => Some(GatewayResult::Error {
                        symbol: symbol.clone(),
                        reason: gateway_reason_buf(&e),
                    }),
                }
            }
            OrderCommand::SmartExitChaseAmend {
                symbol,
                order_id,
                new_price,
                sent_at_ms: _,
            } => match client
                .amend_order(symbol.as_str(), order_id.as_str(), *new_price)
                .await
            {
                Ok(()) => Some(GatewayResult::SmartExitChaseAmendOk {
                    symbol: symbol.clone(),
                    order_id: order_id.clone(),
                    applied_price: *new_price,
                }),
                Err(e) => {
                    let es = e.to_string();
                    let low = es.to_lowercase();
                    let likely_gone = low.contains("not found")
                        || low.contains("order does not exist")
                        || low.contains("110001")
                        || low.contains("too late to replace");
                    if likely_gone {
                        tracing::info!(
                            target: "strategy",
                            "[SMART_EXIT] amend {} order_id={} — ордер уже не в книге (часто полный/частичный fill до WS): {}",
                            symbol.as_str(),
                            order_id.as_str(),
                            es
                        );
                    } else {
                        tracing::warn!(
                            "[SMART_EXIT] amend {} order_id={} price={}: {}",
                            symbol.as_str(),
                            order_id.as_str(),
                            new_price,
                            es
                        );
                    }
                    Some(GatewayResult::SmartExitChaseAmendFailed {
                        symbol: symbol.clone(),
                        order_id: order_id.clone(),
                        reason: gateway_reason_buf(&es),
                    })
                }
            },
        };
        if open_notional > 0.0 {
            if let Some(ref shadow) = shadow_ledger {
                match &result {
                    Some(GatewayResult::Filled { .. }) => shadow.confirm_fill(open_notional),
                    Some(GatewayResult::Error { .. })
                    | Some(GatewayResult::Cancelled { .. })
                    | Some(GatewayResult::Skipped { .. }) => shadow.release(open_notional),
                    Some(GatewayResult::TpSlSetResult { .. })
                    | Some(GatewayResult::MomentumV3LimitPlaced { .. })
                    | None
                    | Some(GatewayResult::PositionClosed { .. })
                    | Some(GatewayResult::SmartExitTpCancelled { .. })
                    | Some(GatewayResult::SmartExitChasePlaced { .. })
                    | Some(GatewayResult::SmartExitChaseAmendOk { .. })
                    | Some(GatewayResult::SmartExitChaseAmendFailed { .. }) => {}
                }
            }
        }
        if let Some(r) = result {
            send_res(r);
        }
        if let Some(t) = tpsl_after_fill {
            send_res(t);
        }
        if risk_reserved_notional > 0.0 {
            if let Some(ref rg) = risk_gate {
                rg.release_reserved_exposure(risk_reserved_notional);
            }
            risk_reserved_notional = 0.0;
        }
}

/// Фоновый мониторинг TP-исполнений через REST позиций.
/// Запускается после входа в сделку. Каждые `interval_secs` секунд сверяет фактический
/// размер позиции на бирже с ожидаемым. Если позиция уменьшилась — значит, WS пропустил
/// исполнение TP; отправляем синтетический `GatewayResult::Filled` в стратегию, чтобы
/// она выставила BE SL и обновила состояние TP-ноги.
///
/// Дублирование безопасно: `strategy_thread` защищён `is_fill_for_done_tp()` — повторное
/// вычитание контрактов блокируется, `be_sl_sent` предотвращает двойной BE SL.
pub(crate) fn spawn_tp_position_monitor(
    symbol: SymbolBuf,
    fill_sz: f64,
    tp_info: Vec<(f64, f64)>, // (tp_price, tp_qty) — по leg-индексу
    client: Arc<dyn ExchangeClient + Send + Sync>,
    tx_result: flume::Sender<GatewayResult>,
    interval_secs: u64,
    open_order_id: String,
) {
    if tp_info.is_empty() || fill_sz <= 0.0 {
        return;
    }
    tokio::spawn(async move {
        let mut remaining = fill_sz;
        let mut tp_done_local = vec![false; tp_info.len()];
        let max_iter = (4 * 3600 / interval_secs.max(1)) as usize;

        for _ in 0..max_iter {
            tokio::time::sleep(tokio::time::Duration::from_secs(interval_secs)).await;

            let actual = match client.get_position_for_symbol(symbol.as_str()).await {
                Ok(Some((_, sz, _))) => sz,
                Ok(None) => break,
                Err(e) => {
                    tracing::debug!("[TP_MONITOR_REST_ERR] {} {}", symbol.as_str(), e);
                    continue;
                }
            };

            if actual < 1e-6 {
                break;
            }

            for (i, &(tp_price, tp_qty)) in tp_info.iter().enumerate() {
                if tp_done_local[i] || tp_qty <= 0.0 {
                    continue;
                }
                let expected_after = remaining - tp_qty;
                let delta_from_expected = (actual - expected_after).abs();
                let tol = tp_qty * 0.20;
                if actual < remaining - tp_qty * 0.50 && delta_from_expected < tol {
                    tp_done_local[i] = true;
                    remaining -= tp_qty;

                    // V3.2: shared leg key with WS BE arming — if WS already claimed, no synthetic fill.
                    let claim_key = crate::protection_once::ProtectionOnceGuard::tp0_key(
                        symbol.as_str(),
                        open_order_id.as_str(),
                        i as u8,
                    );
                    let label = crate::v3_2_execution_risk_integrity::rest_tp_recovery_label(
                        crate::protection_once::global_protection_once().already_seen(&claim_key),
                    );
                    if label == crate::v3_2_execution_risk_integrity::REST_RECONCILED_ALREADY_SEEN {
                        tracing::info!(
                            target: "strategy",
                            "[{}] symbol={} leg={} open_order_id={} tp_px={:.8} — WS already processed; no duplicate BE/PnL/TP/Telegram",
                            label,
                            symbol.as_str(),
                            i,
                            open_order_id,
                            tp_price
                        );
                        break;
                    }

                    tracing::warn!(
                        target: "alerts",
                        "[TP_FILL_RECOVERED] {} leg={} tp_px={} tp_qty={} \
                         actual_pos={} expected_after={} — {} synthetic Filled",
                        symbol.as_str(),
                        i,
                        tp_price,
                        tp_qty,
                        actual,
                        expected_after,
                        label
                    );
                    tracing::warn!(
                        target: "strategy",
                        "[REST_TP_RECOVERY] symbol={} leg={} tp_px={:.8} tp_qty={:.6} actual_pos={:.6} detection_source={}",
                        symbol.as_str(),
                        i,
                        tp_price,
                        tp_qty,
                        actual,
                        label
                    );

                    let synth_id = format!("tp{}_recov", i);
                    let res = GatewayResult::Filled {
                        symbol: symbol.clone(),
                        fill_price: tp_price,
                        fill_size_delta: tp_qty,
                        fill_size_cum: tp_qty,
                        order_id: order_id_buf(&synth_id),
                        v3_fill_meta: None,
                        exec_truth: None,
                    };
                    match tx_result.try_send(res) {
                        Ok(()) => {}
                        Err(_) => {
                            tracing::error!(
                                target: "alerts",
                                "[TP_RECOVERY_DROP] {} канал заполнен, восстановление leg={} потеряно",
                                symbol.as_str(),
                                i
                            );
                        }
                    }
                    break;
                }
            }

            if tp_done_local.iter().all(|&d| d) {
                break;
            }
        }
    });
}

#[cfg(test)]
mod sentinel_tp_ladder_tests {
    use super::{round_price_to_tick, sentinel_tp_ladder_plan};

    #[test]
    fn merge_when_early_legs_below_min() {
        let p = vec![2060.0, 2063.0, 2065.0];
        let c = vec![0.34, 0.33, 0.33];
        let plan = sentinel_tp_ladder_plan(0.01, &p, &c, 0.01, 0.01, 0.01);
        assert_eq!(plan.len(), 1, "expected single merged TP");
        assert!(plan[0].2.is_none());
        assert!((plan[0].1 - 0.01).abs() < 1e-9);
    }

    #[test]
    fn three_legs_when_each_slice_meets_min() {
        let p = vec![100.0, 101.0, 102.0];
        let c = vec![0.34, 0.33, 0.33];
        let plan = sentinel_tp_ladder_plan(0.3, &p, &c, 0.01, 0.01, 0.01);
        assert_eq!(plan.len(), 3);
        assert_eq!(plan[0].2, Some(0));
        assert_eq!(plan[1].2, Some(1));
        assert_eq!(plan[2].2, Some(2));
    }

    fn assert_qty_conserved(fill: f64, step: f64, plan: &[(f64, f64, Option<usize>)]) {
        let sum: f64 = plan.iter().map(|(_, q, _)| *q).sum();
        let fill_exec = crate::qty_step_units::floor_to_step_exact(fill, step);
        assert!(
            (sum - fill_exec).abs() < 1e-9,
            "sum={sum} fill_exec={fill_exec} legs={:?}",
            plan.iter().map(|(_, q, _)| *q).collect::<Vec<_>>()
        );
        assert!(
            sum <= fill_exec + 1e-9,
            "no over-allocation: sum={sum} fill_exec={fill_exec}"
        );
        for (_, q, _) in plan {
            assert!(*q >= 0.0 && q.is_finite(), "invalid qty {q}");
            if step > 0.0 {
                let units = crate::qty_step_units::qty_to_step_units(*q, step);
                let back = crate::qty_step_units::step_units_to_qty(units, step);
                assert!((back - *q).abs() < 1e-9, "qty not on step: {q}");
            }
        }
    }

    #[test]
    fn near_qty_conservation_exact_no_f64_floor_trap() {
        let p = vec![1.6323, 1.6339, 1.6356];
        let c = vec![0.34, 0.33, 0.33];
        let fill = 3065.2;
        let step = 0.1;
        // Prove f64 trap still exists in naive floor:
        let naive = (fill as f64 / step).floor() * step;
        assert!((naive - 3065.1).abs() < 1e-9);
        let plan = sentinel_tp_ladder_plan(fill, &p, &c, step, step, 0.0001);
        assert_eq!(plan.len(), 3);
        assert_qty_conserved(fill, step, &plan);
        assert!((plan[0].1 - 1042.1).abs() < 1e-12);
        assert!((plan[1].1 - 1011.5).abs() < 1e-12);
        assert!((plan[2].1 - 1011.6).abs() < 1e-12);
        let sum: f64 = plan.iter().map(|(_, q, _)| *q).sum();
        assert!((sum - 3065.2).abs() < 1e-12);
    }

    #[test]
    fn qty_conservation_arb_short_62754_4_regression() {
        let p = vec![0.07958034, 0.07958034, 0.07958034];
        let c = vec![0.34, 0.33, 0.33];
        let fill = 62754.4;
        let step = 0.1;
        let plan = sentinel_tp_ladder_plan(fill, &p, &c, step, step, 0.00001);
        assert_eq!(plan.len(), 3);
        assert_qty_conserved(fill, step, &plan);
        assert!((plan[0].1 - 21336.4).abs() < 1e-9);
        assert!((plan[1].1 - 20708.9).abs() < 1e-9);
        assert!((plan[2].1 - 20709.1).abs() < 1e-9);
    }

    #[test]
    fn qty_conservation_long_and_short_prices_same_split() {
        let c = vec![0.34, 0.33, 0.33];
        let fill = 100.0;
        let step = 0.01;
        let long_p = vec![101.0, 102.0, 103.0];
        let short_p = vec![99.0, 98.0, 97.0];
        let long_plan = sentinel_tp_ladder_plan(fill, &long_p, &c, step, step, 0.01);
        let short_plan = sentinel_tp_ladder_plan(fill, &short_p, &c, step, step, 0.01);
        assert_eq!(long_plan.len(), 3);
        assert_eq!(short_plan.len(), 3);
        assert_qty_conserved(fill, step, &long_plan);
        assert_qty_conserved(fill, step, &short_plan);
        // Split is side-agnostic: same fill/pcts → same qtys.
        for i in 0..3 {
            assert!((long_plan[i].1 - short_plan[i].1).abs() < 1e-12);
        }
    }

    #[test]
    fn qty_conservation_multiple_qty_steps_no_dust() {
        let p = vec![10.0, 11.0, 12.0];
        let c = vec![0.34, 0.33, 0.33];
        for (fill, step) in [
            (62754.4, 0.1),
            (57.5, 0.1),
            (2.28, 0.01),
            (23.06, 0.01),
            (0.3, 0.01),
            (1000.0, 1.0),
        ] {
            let plan = sentinel_tp_ladder_plan(fill, &p, &c, step, step, 0.01);
            if plan.len() == 3 {
                assert_qty_conserved(fill, step, &plan);
            }
        }
    }

    #[test]
    fn round_price_to_tick_basic() {
        assert!((round_price_to_tick(2062.666, 0.01) - 2062.67).abs() < 1e-9);
    }
}
