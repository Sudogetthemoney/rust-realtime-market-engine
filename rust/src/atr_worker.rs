//! Sentinel 3.0: фоновый воркер ATR — параллельный batch fetch с семафором; RegimeCache по BTC 5m каждые 5 мин.

use std::sync::Arc;
use std::time::Duration;

use futures_util::future::join_all;

use crate::atr_cache::AtrCache;
use crate::config::Config;
use crate::exchange::ExchangeClient;
use crate::lifecycle;
use crate::regime_cache::RegimeCache;

fn calc_sma(closes: &[f64], period: usize) -> f64 {
    if closes.len() < period || period == 0 {
        return 0.0;
    }
    let start = closes.len() - period;
    closes[start..].iter().sum::<f64>() / period as f64
}

/// Один запрос OHLCV (`timeframe`, по умолчанию 5m в конфиге), ATR(14) и SMA(5), SMA(20) для тренд-фильтра.
/// limit=50 — запас для пар с малым числом валидных свечей (parse errors и т.д.).
/// B5: используем только полностью закрытые свечи; решения по сделкам не должны опираться на текущую незакрытую минуту (no look-ahead).
async fn fetch_ohlcv_and_calc_atr(
    client: &(dyn ExchangeClient + Send + Sync),
    symbol: &str,
    timeframe: &str,
    sma_short: usize,
    sma_long: usize,
) -> Result<(f64, f64, f64), String> {
    let candles = client.fetch_ohlcv(symbol, timeframe, 50).await?;
    if candles.len() < 15 {
        tracing::debug!(
            "[ATR_WORKER] {} candles={} (<15 required)",
            symbol,
            candles.len()
        );
        return Ok((0.0, 0.0, 0.0));
    }
    // Синхронная фильтрация: отбрасываем свечу целиком, если любое из h/l/c невалидно
    let mut highs = Vec::with_capacity(candles.len());
    let mut lows = Vec::with_capacity(candles.len());
    let mut closes = Vec::with_capacity(candles.len());
    for r in &candles {
        if let (Some(&h), Some(&l), Some(&c)) = (r.get(2), r.get(3), r.get(4)) {
            if h > 0.0 && l > 0.0 && c > 0.0 {
                highs.push(h);
                lows.push(l);
                closes.push(c);
            }
        }
    }
    if highs.len() < 15 {
        tracing::debug!(
            "[ATR_WORKER] {} valid_candles={} (<15, h/l/c synced)",
            symbol,
            highs.len()
        );
        return Ok((0.0, 0.0, 0.0));
    }
    let atr_val = lifecycle::atr(&highs, &lows, &closes, 14);
    if atr_val <= 0.0 {
        tracing::debug!("[ATR_WORKER] {} atr=0 (flat or calc)", symbol);
    } else {
        tracing::debug!(
            "DEBUG_ATR: {} candles={} h={} l={} c={} atr={:.6}",
            symbol,
            candles.len(),
            highs.len(),
            lows.len(),
            closes.len(),
            atr_val
        );
    }
    let s_short = calc_sma(&closes, sma_short.min(closes.len()));
    let s_long = calc_sma(&closes, sma_long.min(closes.len()));
    Ok((atr_val, s_short, s_long))
}

const REGIME_BTC_SYMBOL: &str = "BTC/USDT:USDT";
const REGIME_INTERVAL_5M_SEC: u64 = 300;
/// После стольких подряд пропусков из‑за pending opens — принудительно обновить ATR и сбросить счётчик.
const ATR_FORCE_AT_CONSECUTIVE_SKIPS: u32 = 3;

/// Раз в `config.app.sentinel.atr_worker_interval_sec` для каждого символа параллельно (с лимитом concurrency)
/// запрашивает OHLCV (`sentinel_atr_ohlcv_timeframe`, дефолт 5m), считает ATR(14), пишет в кэш. Если передан regime_cache — каждые 5 мин обновляет его из BTC 5m kline.
pub async fn run_atr_worker(
    client: Arc<dyn ExchangeClient + Send + Sync>,
    symbols: Vec<String>,
    cache: Arc<AtrCache>,
    config: Arc<Config>,
    regime_cache: Option<Arc<RegimeCache>>,
    gateway_busy: Option<Arc<std::sync::atomic::AtomicBool>>,
) {
    let concurrency = config.app.sentinel.atr_worker_concurrency.max(1).min(10);
    let semaphore = Arc::new(tokio::sync::Semaphore::new(concurrency));
    let mut interval = tokio::time::interval(Duration::from_secs(
        config.app.sentinel.atr_worker_interval_sec,
    ));
    // Первый tick завершается сразу → первый batch OHLCV запускается без задержки 60 сек

    let mut regime_interval = tokio::time::interval(Duration::from_secs(REGIME_INTERVAL_5M_SEC));
    let mut consecutive_gate_skips: u32 = 0;
    // Последний снимок для `[REGIME]` info: не спамить каждые 5 мин при неизменных метриках.
    let mut last_regime_log: Option<(f64, f64, f64)> = None;

    loop {
        tokio::select! {
            _ = interval.tick() => {
                // Strategy кладёт в этот atomic `pending_opens.is_empty()` (историческое имя gateway_busy).
                // true = нет висящих open-команд → ATR можно грузить. false = есть pending → по флагу skip_when_busy откладываем.
                let mut skip_due_pending = false;
                if config.app.sentinel.atr_worker_skip_when_busy {
                    if let Some(ref gb) = gateway_busy {
                        let no_pending = gb.load(std::sync::atomic::Ordering::Relaxed);
                        if !no_pending {
                            skip_due_pending = true;
                        }
                    }
                }
                if skip_due_pending {
                    consecutive_gate_skips = consecutive_gate_skips.saturating_add(1);
                    if consecutive_gate_skips < ATR_FORCE_AT_CONSECUTIVE_SKIPS {
                        tracing::info!(
                            "[ATR_WORKER] pending gateway opens — skipping ATR cycle ({}/{})",
                            consecutive_gate_skips,
                            ATR_FORCE_AT_CONSECUTIVE_SKIPS
                        );
                        continue;
                    }
                    tracing::warn!(
                        "[ATR_WORKER] consecutive_skips={} >= {} — forcing ATR update, counter reset",
                        consecutive_gate_skips,
                        ATR_FORCE_AT_CONSECUTIVE_SKIPS
                    );
                    consecutive_gate_skips = 0;
                } else {
                    consecutive_gate_skips = 0;
                }
        let tf = config.app.sentinel.atr_ohlcv_timeframe.clone();
        let handles: Vec<_> = symbols
            .iter()
            .map(|symbol| {
                let sem = semaphore.clone();
                let client = client.clone();
                let cache = cache.clone();
                let symbol = symbol.clone();
                let tf = tf.clone();
                let sma_short = config.trend_sma_short;
                let sma_long = config.trend_sma_long;
                tokio::spawn(async move {
                    let _permit = match sem.acquire().await {
                        Ok(p) => p,
                        Err(e) => {
                            tracing::warn!(
                                target: "atr_worker",
                                "[ATR_WORKER_SEMAPHORE_CLOSED] action=skip_symbol reason=acquire_failed symbol={} err={:?}",
                                symbol,
                                e
                            );
                            return;
                        }
                    };
                    match fetch_ohlcv_and_calc_atr(client.as_ref(), &symbol, tf.as_str(), sma_short, sma_long).await {
                        Ok((atr, s5, s20)) if atr > 0.0 => {
                            cache.update_with_sma(&symbol, atr, s5, s20);
                            tracing::info!("[ATR_UPDATE] {} atr={:.6}", symbol, atr);
                        }
                        Ok(_) => {}
                        Err(e) => {
                            tracing::warn!("[ATR_WORKER] {} error: {}", symbol, e);
                        }
                    }
                })
            })
            .collect();

        join_all(handles).await;
            }
            _ = regime_interval.tick() => {
                if let Some(ref rc) = regime_cache {
                    match client.fetch_ohlcv(REGIME_BTC_SYMBOL, "5m", 60).await {
                        Ok(candles) => {
                            let closes: Vec<f64> = candles
                                .iter()
                                .filter_map(|r| r.get(4).copied())
                                .filter(|&c| c > 0.0)
                                .collect();
                            if !closes.is_empty() {
                                let short = config.regime_ema_short;
                                let long = config.regime_ema_long;
                                rc.update_from_closes(&closes, short, long);
                                let period = config.regime_er_period.max(1);
                                if let Some(er) = rc.efficiency_ratio(period) {
                                    let regime = rc.trend_regime_er(
                                        period,
                                        config.regime_er_trend_threshold,
                                        config.regime_er_flat_threshold,
                                    );
                                    tracing::debug!(
                                        target: "regime",
                                        "[REGIME_ER] symbol={} er={:.4} regime={:?} period={}",
                                        REGIME_BTC_SYMBOL,
                                        er,
                                        regime,
                                        period
                                    );
                                }
                                // C4: BTC ATR% для расширенного режима (high volatility)
                                if let Ok((atr_btc, _, _)) =
                                    fetch_ohlcv_and_calc_atr(client.as_ref(), REGIME_BTC_SYMBOL, "5m", 5, 20).await
                                {
                                    let last_close = *closes.last().unwrap_or(&0.0);
                                    if last_close > 0.0 && atr_btc > 0.0 {
                                        let btc_atr_pct = (atr_btc / last_close) * 100.0;
                                        rc.set_btc_atr_pct(btc_atr_pct);
                                    }
                                }
                                let es = rc.ema_short();
                                let el = rc.ema_long();
                                let fd = rc.fast_drop_pct();
                                let ref_px = es.max(1.0);
                                let log_worthy = last_regime_log
                                    .map(|(p_es, p_el, p_fd)| {
                                        (es - p_es).abs() / ref_px > 0.0005
                                            || (el - p_el).abs() / ref_px > 0.0005
                                            || (fd - p_fd).abs() > 0.05
                                    })
                                    .unwrap_or(true);
                                if log_worthy {
                                    tracing::info!(
                                        "[REGIME] BTC ema{}={:.1} ema{}={:.1} fast_drop={:.2}%",
                                        short, es, long, el, fd
                                    );
                                    last_regime_log = Some((es, el, fd));
                                }
                            }
                        }
                        Err(e) => {
                            tracing::warn!("[REGIME] fetch_kline error: {}", e);
                        }
                    }
                }
            }
        }
    }
}
