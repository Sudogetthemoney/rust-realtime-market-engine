//! Fee-rate source of truth for expected Market StopLoss (taker) fees.
//!
//! Priority:
//! 1. Successful Bybit `GET /v5/account/fee-rate` (account/symbol)
//! 2. Only when `demo=true` + api-demo + linear: embedded execution-derived schedule
//! 3. Otherwise UNAVAILABLE — startup must refuse (no PRICE_BE fee invent)
//!
//! All rate math uses [`Decimal`]. Maker WS `feeRate` never becomes expected taker.

use crate::config::DEFAULT_SYMBOLS_20;
use crate::exchange::ExchangeClient;
use once_cell::sync::Lazy;
use rust_decimal::Decimal;
use serde::Deserialize;
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

const DEMO_SCHEDULE_JSON: &str = include_str!("../resources/demo_fee_schedule_v1.json");

#[derive(Debug, Clone, Deserialize)]
pub struct DemoFeeScheduleV1 {
    pub version: u32,
    pub kind: String,
    pub base: String,
    pub category: String,
    pub maker_rate: String,
    pub taker_rate: String,
    pub n_maker_observations: u64,
    pub n_taker_observations: u64,
    pub observation_period_ms: ObservationPeriod,
    pub symbols_observed_native: Vec<String>,
    pub symbols: Vec<String>,
    pub evidence_manifest_sha256: String,
    #[serde(default)]
    pub built_at_utc: Option<String>,
    #[serde(default)]
    pub notes: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ObservationPeriod {
    pub start: u64,
    pub end: u64,
}

#[derive(Debug, Clone)]
pub struct SymbolFeeRate {
    pub symbol: String,
    pub maker_rate: Decimal,
    pub taker_rate: Decimal,
    pub loaded_at_ms: u64,
    pub source: &'static str,
}

#[derive(Debug, Clone)]
pub struct FeeRateLoadReport {
    pub direct_api_ok: usize,
    pub direct_api_total: usize,
    pub demo_derived_ok: usize,
    pub demo_derived_total: usize,
    pub effective_ok: usize,
    pub effective_total: usize,
    pub source: &'static str,
    pub startup_allowed: bool,
    pub demo_linear_api_unavailable: bool,
    pub missing: Vec<String>,
}

impl FeeRateLoadReport {
    pub fn log_preflight(&self) {
        tracing::info!(
            target: "strategy",
            "[FEE_RATE_PREFLIGHT] DIRECT_FEE_API_COVERAGE={}/{} DEMO_DERIVED_FEE_COVERAGE={}/{} EFFECTIVE_TAKER_FEE_COVERAGE={}/{} FEE_RATE_SOURCE={} startup_allowed={} DEMO_LINEAR_FEE_RATE_API_UNAVAILABLE={}",
            self.direct_api_ok,
            self.direct_api_total,
            self.demo_derived_ok,
            self.demo_derived_total,
            self.effective_ok,
            self.effective_total,
            self.source,
            self.startup_allowed,
            self.demo_linear_api_unavailable
        );
        if self.source == "DEMO_EXECUTION_DERIVED" && self.startup_allowed {
            let sched = embedded_demo_schedule();
            tracing::info!(
                target: "strategy",
                "[FEE_RATE_STARTUP] FEE_RATE_SOURCE=DEMO_EXECUTION_DERIVED MAKER_RATE={} TAKER_RATE={} EVIDENCE_SHA={} EFFECTIVE_COVERAGE={}/{}",
                sched.maker_rate,
                sched.taker_rate,
                sched.evidence_manifest_sha256,
                self.effective_ok,
                self.effective_total
            );
        }
    }
}

#[derive(Debug, Default)]
struct FeeRateCache {
    by_symbol: HashMap<String, SymbolFeeRate>,
    source: &'static str,
    missing: Vec<String>,
}

static CACHE: Lazy<Mutex<FeeRateCache>> = Lazy::new(|| Mutex::new(FeeRateCache::default()));
static COVERAGE_INCOMPLETE: AtomicBool = AtomicBool::new(true);
static FEE_RATE_DRIFT: AtomicBool = AtomicBool::new(false);
static DRIFT_DRAIN_HOOK: Lazy<Mutex<Option<Arc<dyn Fn() + Send + Sync>>>> =
    Lazy::new(|| Mutex::new(None));

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn normalize_symbol_key(symbol: &str) -> String {
    symbol.trim().to_string()
}

/// True if symbol looks like Bybit native linear (`BTCUSDT`), not CCXT (`BTC/USDT:USDT`).
pub fn is_native_linear_symbol(symbol: &str) -> bool {
    let s = symbol.trim();
    !s.is_empty()
        && !s.contains('/')
        && !s.contains(':')
        && s.ends_with("USDT")
        && s.len() > 4
}

/// Reject CCXT-form before signing (client must convert first).
pub fn reject_ccxt_symbol_for_fee_api(symbol: &str) -> Result<(), &'static str> {
    if symbol.contains('/') || symbol.contains(':') {
        Err("FEE_RATE_CLIENT_REQUEST_BUG: CCXT symbol passed to fee-rate API; convert to native first")
    } else {
        Ok(())
    }
}

pub fn embedded_demo_schedule() -> DemoFeeScheduleV1 {
    serde_json::from_str(DEMO_SCHEDULE_JSON).expect("demo_fee_schedule_v1.json must parse")
}

pub fn demo_schedule_evidence_sha256() -> String {
    embedded_demo_schedule().evidence_manifest_sha256
}

pub fn parse_rate_decimal(s: &str) -> Option<Decimal> {
    Decimal::from_str(s.trim()).ok().filter(|d| *d >= Decimal::ZERO)
}

pub fn decimal_to_bps(rate: Decimal) -> Decimal {
    rate * Decimal::from(10_000)
}

pub fn bps_to_f64(bps: Decimal) -> Option<f64> {
    use rust_decimal::prelude::ToPrimitive;
    bps.to_f64().filter(|v| v.is_finite() && *v > 0.0)
}

pub fn fee_rate_coverage_incomplete() -> bool {
    COVERAGE_INCOMPLETE.load(Ordering::Relaxed)
}

pub fn fee_rate_coverage_complete() -> bool {
    !fee_rate_coverage_incomplete()
}

pub fn fee_rate_drift_active() -> bool {
    FEE_RATE_DRIFT.load(Ordering::SeqCst)
}

pub fn register_drift_entries_drain_hook(hook: Arc<dyn Fn() + Send + Sync>) {
    if let Ok(mut g) = DRIFT_DRAIN_HOOK.lock() {
        *g = Some(hook);
    }
}

fn trigger_drift_drain(symbol: &str, observed: Decimal, expected: Decimal) {
    FEE_RATE_DRIFT.store(true, Ordering::SeqCst);
    tracing::error!(
        target: "strategy",
        "[DEMO_FEE_RATE_DRIFT] symbol={} observed={} expected={} — blocking new entries; protect/close existing",
        symbol,
        observed,
        expected
    );
    if let Ok(g) = DRIFT_DRAIN_HOOK.lock() {
        if let Some(ref h) = *g {
            h();
        }
    }
}

pub fn cached_symbol_fee_rate(symbol: &str) -> Option<SymbolFeeRate> {
    let key = normalize_symbol_key(symbol);
    CACHE
        .lock()
        .ok()
        .and_then(|g| g.by_symbol.get(&key).cloned())
}

pub fn cached_taker_fee_bps(symbol: &str) -> Option<f64> {
    cached_symbol_fee_rate(symbol).and_then(|r| bps_to_f64(decimal_to_bps(r.taker_rate)))
}

pub fn cached_maker_fee_bps(symbol: &str) -> Option<f64> {
    cached_symbol_fee_rate(symbol).and_then(|r| bps_to_f64(decimal_to_bps(r.maker_rate)))
}

pub fn missing_symbols() -> Vec<String> {
    CACHE
        .lock()
        .map(|g| g.missing.clone())
        .unwrap_or_default()
}

#[cfg(test)]
pub fn reset_fee_rate_cache_for_test() {
    if let Ok(mut g) = CACHE.lock() {
        *g = FeeRateCache::default();
    }
    COVERAGE_INCOMPLETE.store(true, Ordering::Relaxed);
    // Do NOT clear FEE_RATE_DRIFT here — parallel tests assert drift independently.
}

#[cfg(test)]
pub fn reset_fee_rate_drift_for_test() {
    FEE_RATE_DRIFT.store(false, Ordering::SeqCst);
}

#[cfg(test)]
pub fn insert_test_fee_rate(symbol: &str, maker: Decimal, taker: Decimal, source: &'static str) {
    let key = normalize_symbol_key(symbol);
    let rec = SymbolFeeRate {
        symbol: key.clone(),
        maker_rate: maker,
        taker_rate: taker,
        loaded_at_ms: now_ms(),
        source,
    };
    if let Ok(mut g) = CACHE.lock() {
        g.by_symbol.insert(key, rec);
        g.source = source;
        g.missing.clear();
    }
    COVERAGE_INCOMPLETE.store(false, Ordering::Relaxed);
}

fn store_one(rec: SymbolFeeRate) {
    tracing::info!(
        target: "strategy",
        "[FEE_RATE_SOURCE] source={} symbol={} MAKER_RATE={} TAKER_RATE={} loaded_at={}",
        rec.source,
        rec.symbol,
        rec.maker_rate,
        rec.taker_rate,
        rec.loaded_at_ms
    );
    if let Ok(mut g) = CACHE.lock() {
        g.source = rec.source;
        g.by_symbol.insert(rec.symbol.clone(), rec);
    }
}

fn apply_demo_schedule(symbols: &[String], loaded_at: u64) -> usize {
    let sched = embedded_demo_schedule();
    let maker = parse_rate_decimal(&sched.maker_rate).expect("schedule maker");
    let taker = parse_rate_decimal(&sched.taker_rate).expect("schedule taker");
    let mut ok = 0usize;
    for sym in symbols {
        let key = normalize_symbol_key(sym);
        // Schedule lists CCXT keys; accept either form if present in schedule.symbols
        let covered = sched.symbols.iter().any(|s| s == &key)
            || DEFAULT_SYMBOLS_20.iter().any(|s| *s == key.as_str());
        if !covered {
            continue;
        }
        store_one(SymbolFeeRate {
            symbol: key,
            maker_rate: maker,
            taker_rate: taker,
            loaded_at_ms: loaded_at,
            source: "DEMO_EXECUTION_DERIVED",
        });
        ok += 1;
    }
    ok
}

/// Load fee rates: API first; demo-only embedded schedule fallback; else refuse.
pub async fn load_account_fee_rates(
    client: &dyn ExchangeClient,
    symbols: &[String],
) -> FeeRateLoadReport {
    let loaded_at = now_ms();
    let total = symbols.len();
    let mut direct_ok = 0usize;
    let mut missing = Vec::new();
    let mut api_unavailable_count = 0usize;

    for sym in symbols {
        match client.get_account_fee_rate(sym).await {
            Ok(Some((maker_f, taker_f))) => {
                let maker = Decimal::from_str(&format!("{:.12}", maker_f)).ok();
                let taker = Decimal::from_str(&format!("{:.12}", taker_f)).ok();
                if let (Some(m), Some(t)) = (maker, taker) {
                    if t > Decimal::ZERO {
                        store_one(SymbolFeeRate {
                            symbol: normalize_symbol_key(sym),
                            maker_rate: m,
                            taker_rate: t,
                            loaded_at_ms: loaded_at,
                            source: "account/fee-rate",
                        });
                        direct_ok += 1;
                        continue;
                    }
                }
                missing.push(sym.clone());
                api_unavailable_count += 1;
            }
            Ok(None) => {
                missing.push(sym.clone());
                api_unavailable_count += 1;
            }
            Err(_) => {
                missing.push(sym.clone());
                api_unavailable_count += 1;
            }
        }
    }

    let demo_api_unavailable = client.is_demo() && direct_ok == 0 && api_unavailable_count == total;
    let mut demo_derived_ok = 0usize;
    let mut source: &'static str = if direct_ok == total && total > 0 {
        "account/fee-rate"
    } else {
        "UNAVAILABLE"
    };

    // Demo-only fallback when linear account fee-rate API is unavailable.
    if direct_ok < total && client.is_demo() && demo_api_unavailable {
        demo_derived_ok = apply_demo_schedule(symbols, loaded_at);
        if demo_derived_ok == total {
            source = "DEMO_EXECUTION_DERIVED";
            missing.clear();
        } else {
            source = "UNAVAILABLE";
        }
    } else if direct_ok < total && !client.is_demo() {
        // Fallback forbidden outside demo.
        source = "UNAVAILABLE";
        tracing::error!(
            target: "strategy",
            "[FEE_RATE_FALLBACK_FORBIDDEN] demo=false direct_ok={}/{} — refusing demo schedule",
            direct_ok,
            total
        );
    }

    let effective_ok = if source == "account/fee-rate" {
        direct_ok
    } else if source == "DEMO_EXECUTION_DERIVED" {
        demo_derived_ok
    } else {
        // partial API: count what's in cache
        CACHE
            .lock()
            .map(|g| {
                symbols
                    .iter()
                    .filter(|s| g.by_symbol.contains_key(s.as_str()))
                    .count()
            })
            .unwrap_or(0)
    };

    let startup_allowed = effective_ok == total && total > 0 && source != "UNAVAILABLE";
    COVERAGE_INCOMPLETE.store(!startup_allowed, Ordering::Relaxed);
    if let Ok(mut g) = CACHE.lock() {
        g.source = source;
        g.missing = missing.clone();
    }

    let report = FeeRateLoadReport {
        direct_api_ok: direct_ok,
        direct_api_total: total,
        demo_derived_ok,
        demo_derived_total: if client.is_demo() { total } else { 0 },
        effective_ok,
        effective_total: total,
        source,
        startup_allowed,
        demo_linear_api_unavailable: demo_api_unavailable,
        missing,
    };
    report.log_preflight();
    if !startup_allowed {
        tracing::error!(
            target: "strategy",
            "[FEE_RATE_STARTUP_BLOCKED] EFFECTIVE_TAKER_FEE_COVERAGE={}/{} source={} — PRICE_BE invent forbidden",
            report.effective_ok,
            report.effective_total,
            report.source
        );
    }
    report
}

/// Resolve expected Market StopLoss **taker** bps (pure inputs).
/// Never uses maker rate. Never invents hardcoded 5.5.
#[inline]
pub fn resolve_taker_bps_pure(
    account_or_schedule_taker_bps: Option<Decimal>,
) -> Option<Decimal> {
    account_or_schedule_taker_bps.filter(|b| *b > Decimal::ZERO)
}

/// Runtime resolve for a symbol from cache (API or demo schedule).
pub fn resolve_expected_stop_taker_fee_bps(
    symbol: &str,
    _config_slippage_taker_bps: f64,
) -> Option<f64> {
    // Config slippage is NOT a silent taker SOT (frozen config unchanged; rates from API/schedule).
    let _ = _config_slippage_taker_bps;
    cached_symbol_fee_rate(symbol).and_then(|r| {
        resolve_taker_bps_pure(Some(decimal_to_bps(r.taker_rate))).and_then(bps_to_f64)
    })
}

/// True when a positive observed taker rate differs from expected SOT.
#[inline]
pub fn taker_execution_diverges_from_expected(expected: Decimal, observed: Decimal) -> bool {
    observed > Decimal::ZERO && expected > Decimal::ZERO && observed != expected
}

/// Compare actual taker execution fee rate to frozen schedule/API cache.
/// Maker fills are ignored (never used as expected StopLoss rate).
pub fn observe_taker_execution_rate(
    symbol: &str,
    is_maker: Option<bool>,
    fee_rate_fraction: Option<&str>,
) {
    if is_maker != Some(false) {
        return;
    }
    let Some(obs_s) = fee_rate_fraction else {
        return;
    };
    let Some(observed) = parse_rate_decimal(obs_s) else {
        return;
    };
    if observed <= Decimal::ZERO {
        return; // funding / rebate noise
    }
    let Some(cached) = cached_symbol_fee_rate(symbol) else {
        return;
    };
    if taker_execution_diverges_from_expected(cached.taker_rate, observed) {
        trigger_drift_drain(symbol, observed, cached.taker_rate);
    }
}

/// Test/runtime helper: apply drift policy from explicit expected/observed Decimals.
pub fn apply_taker_drift_policy(symbol: &str, expected: Decimal, observed: Decimal) {
    if taker_execution_diverges_from_expected(expected, observed) {
        trigger_drift_drain(symbol, observed, expected);
    }
}

/// Derived rate from fee/value using Decimal (Trade executions only at call site).
pub fn derived_rate_from_fee_value(exec_fee: &str, exec_value: &str) -> Option<Decimal> {
    let fee = parse_rate_decimal(exec_fee)?; // abs via caller
    let fee = fee.abs();
    let val = Decimal::from_str(exec_value.trim()).ok()?;
    if val <= Decimal::ZERO {
        return None;
    }
    Some(fee / val)
}

pub fn coverage_report(configured: &[&str], loaded: &[&str]) -> (bool, Vec<String>) {
    let loaded_set: std::collections::HashSet<&str> = loaded.iter().copied().collect();
    let missing: Vec<String> = configured
        .iter()
        .filter(|s| !loaded_set.contains(**s))
        .map(|s| (*s).to_string())
        .collect();
    (missing.is_empty() && !configured.is_empty(), missing)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn api_success_priority_over_demo_fallback() {
        reset_fee_rate_cache_for_test();
        insert_test_fee_rate(
            "ETH/USDT:USDT",
            dec!(0.0002),
            dec!(0.0006),
            "account/fee-rate",
        );
        let bps = resolve_expected_stop_taker_fee_bps("ETH/USDT:USDT", 0.0).unwrap();
        assert!((bps - 6.0).abs() < 1e-9, "API taker 6 bps wins over schedule 5.5");
        let sched = embedded_demo_schedule();
        assert_eq!(sched.taker_rate, "0.00055");
    }

    #[test]
    fn demo_10001_enables_embedded_schedule_rates() {
        // Global CACHE is shared across parallel lib tests — serialize apply+resolve.
        static FEE_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _guard = FEE_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let sched = embedded_demo_schedule();
        assert_eq!(sched.kind, "DEMO_EXECUTION_DERIVED");
        assert_eq!(sched.maker_rate, "0.0002");
        assert_eq!(sched.taker_rate, "0.00055");
        assert_eq!(sched.symbols.len(), 20);
        assert_eq!(sched.evidence_manifest_sha256.len(), 64);
        reset_fee_rate_cache_for_test();
        let n = apply_demo_schedule(
            &sched.symbols.iter().cloned().collect::<Vec<_>>(),
            1,
        );
        assert_eq!(n, 20);
        assert_eq!(
            resolve_expected_stop_taker_fee_bps("NEAR/USDT:USDT", 0.0),
            Some(5.5)
        );
    }

    #[test]
    fn malformed_ccxt_symbol_not_masked_as_api_ok() {
        let err = reject_ccxt_symbol_for_fee_api("NEAR/USDT:USDT").unwrap_err();
        assert!(err.contains("FEE_RATE_CLIENT_REQUEST_BUG"));
        assert!(is_native_linear_symbol("NEARUSDT"));
        assert!(!is_native_linear_symbol("NEAR/USDT:USDT"));
    }

    #[test]
    fn fallback_forbidden_outside_demo_logic() {
        // Non-demo path must not apply schedule when API missing — simulated by leaving cache empty.
        reset_fee_rate_cache_for_test();
        assert!(resolve_expected_stop_taker_fee_bps("ETH/USDT:USDT", 0.0).is_none());
        // Applying schedule is only via load_account_fee_rates when is_demo — unit covers apply_demo_schedule
        // is not auto-invoked here.
        assert!(fee_rate_coverage_incomplete());
    }

    #[test]
    fn maker_rate_never_used_as_taker() {
        // Pure: maker rate must not equal / substitute for taker SOT.
        assert!(!taker_execution_diverges_from_expected(dec!(0.00055), dec!(0.00055)));
        assert!(taker_execution_diverges_from_expected(dec!(0.00055), dec!(0.0002)));
        let maker = decimal_to_bps(dec!(0.0002));
        let taker = decimal_to_bps(dec!(0.00055));
        assert!(taker > maker);
    }

    #[test]
    fn near_apt_bch_execution_derived_taker() {
        let sched = embedded_demo_schedule();
        let taker = parse_rate_decimal(&sched.taker_rate).unwrap();
        assert_eq!(taker, dec!(0.00055));
        assert_eq!(bps_to_f64(decimal_to_bps(taker)), Some(5.5));
        for native in ["NEARUSDT", "APTUSDT", "BCHUSDT"] {
            assert!(sched.symbols_observed_native.iter().any(|s| s == native));
        }
    }

    #[test]
    fn drift_blocks_via_flag() {
        reset_fee_rate_drift_for_test();
        let fired = Arc::new(AtomicBool::new(false));
        let f2 = fired.clone();
        register_drift_entries_drain_hook(Arc::new(move || {
            f2.store(true, Ordering::SeqCst);
        }));
        assert!(taker_execution_diverges_from_expected(
            dec!(0.00055),
            dec!(0.00060)
        ));
        apply_taker_drift_policy("ETH/USDT:USDT", dec!(0.00055), dec!(0.00060));
        assert!(fee_rate_drift_active());
        assert!(fired.load(Ordering::SeqCst));
        reset_fee_rate_drift_for_test();
    }

    #[test]
    fn effective_coverage_20_of_20() {
        let sched = embedded_demo_schedule();
        assert_eq!(sched.symbols.len(), 20);
        let loaded: Vec<&str> = sched.symbols.iter().map(|s| s.as_str()).collect();
        let (ok, missing) = coverage_report(DEFAULT_SYMBOLS_20, &loaded);
        assert!(ok);
        assert!(missing.is_empty());
        assert_eq!(DEFAULT_SYMBOLS_20.len(), 20);
    }

    #[test]
    fn manifest_sha_matches_embedded() {
        let sched = embedded_demo_schedule();
        assert_eq!(sched.evidence_manifest_sha256.len(), 64);
        assert_eq!(
            sched.evidence_manifest_sha256,
            demo_schedule_evidence_sha256()
        );
        assert_eq!(
            sched.evidence_manifest_sha256,
            "e70254527494e39c1a91a09233a16e4cb296d257d102718309f7907e2c748a05"
        );
    }

    #[test]
    fn frozen_config_sha_unchanged() {
        // Documented freeze for smoke configs — must not be rewritten by this task.
        const EXPECT: &str = "f7ec51b673ed2292d08054530eb46f3d9049ffdbd26d12098afc74bf25488f9e";
        let p = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../config.local.v3.only.demo.exec.json"
        );
        if !std::path::Path::new(p).exists() {
            // Portfolio edition: private frozen configs are not published.
            return;
        }
        let bytes = std::fs::read(p).expect("frozen config present");
        use sha2::{Digest, Sha256};
        let mut h = Sha256::new();
        h.update(&bytes);
        let got = hex::encode(h.finalize());
        assert_eq!(got, EXPECT);
    }

    #[test]
    fn decimal_derived_rate() {
        let r = derived_rate_from_fee_value("1.055", "1918.18181818").unwrap();
        // ~0.00055
        assert!(r > dec!(0.00054) && r < dec!(0.00056));
    }
}
