//! Adaptive Order Chasing: держать лимитки в «голове» стакана для максимизации Fill Rate.
//! Микро-цикл 10–20 мс: сканирование open Maker-ордеров, сравнение с BestBid/BestAsk, amend при отставании > N тиков.
//! Safety: Rate Limit (макс. 5 amend/сек на символ), Spread Guard (не переставлять при спреде < комиссии).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::RwLock;
use std::time::{Duration, Instant};

use crate::config::Config;
use crate::exchange::ExchangeClient;

/// Общий снимок лучших цен по символам. Strategy пишет при OrderBookDelta, OrderChaser читает.
#[derive(Clone, Default)]
pub struct BookSnapshot(Arc<RwLock<HashMap<String, (f64, f64)>>>);

impl BookSnapshot {
    pub fn new() -> Self {
        Self(Arc::new(RwLock::new(HashMap::new())))
    }

    /// Установить (best_bid, best_ask) для символа.
    pub fn set(&self, symbol: &str, best_bid: f64, best_ask: f64) {
        if let Ok(mut g) = self.0.write() {
            g.insert(symbol.to_string(), (best_bid, best_ask));
        }
    }

    pub fn remove(&self, symbol: &str) {
        if let Ok(mut g) = self.0.write() {
            g.remove(symbol);
        }
    }

    /// Получить (best_bid, best_ask). None если нет данных или символ неизвестен.
    pub fn get(&self, symbol: &str) -> Option<(f64, f64)> {
        self.0.read().ok().and_then(|g| g.get(symbol).copied())
    }
}

/// Ограничитель: не более N amend в секунду на символ.
struct RateLimitGuard {
    /// symbol -> timestamps последних amend (в пределах последней секунды).
    per_symbol: RwLock<HashMap<String, Vec<Instant>>>,
    max_per_sec: u32,
}

impl RateLimitGuard {
    fn new(max_per_sec: u32) -> Self {
        Self {
            per_symbol: RwLock::new(HashMap::new()),
            max_per_sec,
        }
    }

    fn allow(&self, symbol: &str) -> bool {
        let mut g = match self.per_symbol.write() {
            Ok(g) => g,
            Err(_) => return false,
        };
        let now = Instant::now();
        let list = g.entry(symbol.to_string()).or_default();
        list.retain(|t| now.saturating_duration_since(*t) < Duration::from_secs(1));
        (list.len() as u32) < self.max_per_sec
    }

    fn record(&self, symbol: &str) {
        if let Ok(mut g) = self.per_symbol.write() {
            g.entry(symbol.to_string())
                .or_default()
                .push(Instant::now());
        }
    }
}

/// Адаптивное преследование: переставляет лимитки ближе к лучшей цене, если они ушли глубже N тиков.
pub struct OrderChaser {
    client: Arc<dyn ExchangeClient + Send + Sync>,
    config: Arc<Config>,
    book: Arc<BookSnapshot>,
    symbols: Vec<String>,
    rate_limit: RateLimitGuard,
}

impl OrderChaser {
    pub fn new(
        client: Arc<dyn ExchangeClient + Send + Sync>,
        config: Arc<Config>,
        book: Arc<BookSnapshot>,
        symbols: Vec<String>,
    ) -> Self {
        let max_amend = config.app.sentinel.chaser_max_amend_per_sec;
        Self {
            client,
            config,
            book,
            symbols,
            rate_limit: RateLimitGuard::new(max_amend),
        }
    }

    /// Один проход: для каждого символа проверить Maker-ордера и при необходимости amend.
    async fn tick(&self) {
        let tick_pct = self.config.app.sentinel.chaser_tick_pct;
        let ticks_threshold = self.config.app.sentinel.chaser_ticks_threshold as f64;
        let min_spread_pct = self.config.app.sentinel.chaser_min_spread_pct;

        for symbol in &self.symbols.clone() {
            let (best_bid, best_ask) = match self.book.get(symbol) {
                Some((b, a)) if b > 0.0 && a > 0.0 => (b, a),
                _ => continue,
            };

            let mid = (best_bid + best_ask) * 0.5;
            let spread = best_ask - best_bid;
            if mid <= 0.0 {
                continue;
            }
            if spread / mid < min_spread_pct {
                continue;
            }

            let one_tick = mid * tick_pct;
            let threshold = ticks_threshold * one_tick;

            let orders = match self
                .client
                .get_pending_maker_orders_for_symbol(symbol)
                .await
            {
                Ok(o) => o,
                Err(e) => {
                    tracing::trace!("[CHASER] {} get_pending_maker_orders err: {}", symbol, e);
                    continue;
                }
            };

            for (order_id, order_price, _qty, is_buy) in orders {
                if !self.rate_limit.allow(symbol) {
                    break;
                }

                let (target_price, should_amend) = if is_buy {
                    let deeper = order_price < best_bid - threshold;
                    (best_bid, deeper)
                } else {
                    let deeper = order_price > best_ask + threshold;
                    (best_ask, deeper)
                };

                if !should_amend {
                    continue;
                }

                if let Err(e) = self
                    .client
                    .amend_order(symbol, &order_id, target_price)
                    .await
                {
                    tracing::warn!(
                        "[CHASER] {} amend {} -> {} err: {}",
                        symbol,
                        order_id,
                        target_price,
                        e
                    );
                } else {
                    self.rate_limit.record(symbol);
                    tracing::debug!(
                        "[CHASER] {} amended {} -> {}",
                        symbol,
                        order_id,
                        target_price
                    );
                }
            }
        }
    }

    /// Запуск цикла с интервалом config.app.sentinel.chaser_interval_ms. Выход по cancel.
    pub async fn run_loop(self: Arc<Self>, mut cancel: tokio::sync::watch::Receiver<bool>) {
        let interval = Duration::from_millis(self.config.app.sentinel.chaser_interval_ms);
        let mut interval = tokio::time::interval(interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = interval.tick() => {
                    self.tick().await;
                }
                Ok(()) = cancel.changed() => {
                    if *cancel.borrow() {
                        break;
                    }
                }
            }
        }
        tracing::info!("[CHASER] loop stopped");
    }
}
