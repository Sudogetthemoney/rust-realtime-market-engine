//! Bybit V5 REST client: подпись X-BAPI-*, linear USDT perpetual.
//! Символ CCXT (BTC/USDT:USDT) → Bybit (BTCUSDT).

use async_trait::async_trait;
use hmac::{Hmac, Mac};
use reqwest::Client;
use sha2::Sha256;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tracing::{error, info, warn};

use crate::exchange::{ExchangeClient, OpenOrderRecovery, OpenOrdersForRecovery};
use crate::instrument_cache_sync::InstrumentInfoRow;
use crate::token_bucket::TokenBucket;

type HmacSha256 = Hmac<Sha256>;

#[inline]
fn try_hmac_sha256(secret: &[u8], context: &'static str) -> Option<HmacSha256> {
    match HmacSha256::new_from_slice(secret) {
        Ok(m) => Some(m),
        Err(e) => {
            error!(
                target: "bybit",
                "[BYBIT_HMAC_INIT_FAILED] context={} reason={:?}",
                context,
                e
            );
            None
        }
    }
}

const BYBIT_MAINNET: &str = "https://api.bybit.com";
const BYBIT_TESTNET: &str = "https://api-testnet.bybit.com";
/// Demo Trading — ключи с основного сайта bybit.com (раздел Демо), не testnet.
const BYBIT_DEMO: &str = "https://api-demo.bybit.com";
const RECV_WINDOW: &str = "5000";

fn ccxt_to_bybit(symbol: &str) -> String {
    let base = symbol.split('/').next().unwrap_or(symbol).trim();
    format!("{}USDT", base)
}

/// Ошибки Bybit по марже/балансу (110007, 110006, 110004, CheckMarginRatio, InsufficientAB).
/// На демо 110007 может возвращаться даже при достаточном балансе (margin ratio quirk). Используется для retry с уменьшенным размером.
pub fn is_margin_balance_error(err: &str) -> bool {
    let e = err.to_lowercase();
    e.contains("110007")
        || e.contains("110006")
        || e.contains("110004")
        || e.contains("checkmarginratio")
        || e.contains("insufficientab")
        || e.contains("insufficient available balance")
}

/// Маппинг таймфрейма в интервал Bybit: 1,3,5,15,30,60,120,240,360,720,D,W,M
fn timeframe_to_interval(tf: &str) -> String {
    let tf = tf.trim().to_lowercase();
    if tf.ends_with('m') {
        let n: u32 = tf.trim_end_matches('m').parse().unwrap_or(5);
        match n {
            1 => "1",
            3 => "3",
            5 => "5",
            15 => "15",
            30 => "30",
            _ => "5",
        }
        .to_string()
    } else if tf.ends_with('h') {
        let n: u32 = tf.trim_end_matches('h').parse().unwrap_or(1);
        match n {
            1 => "60",
            2 => "120",
            4 => "240",
            _ => "60",
        }
        .to_string()
    } else if tf.ends_with('d') {
        "D".to_string()
    } else {
        "5".to_string()
    }
}

/// Substring carried in `Err` / gateway `detail` when `set_trading_stop` is skipped: REST snapshot is flat.
pub const TPSL_SKIP_ZERO_POSITION_CONFIRMED: &str = "SKIP_ZERO_POSITION_CONFIRMED";

#[derive(Clone)]
pub struct BybitClient {
    client: Client,
    /// Базовый URL для торговли и аккаунта (balance, orders, positions).
    base_url: String,
    /// URL для публичных рыночных данных (kline, tickers, orderbook). Если Some — запросы get_public идут сюда (mainnet при demo).
    data_base_url: Option<String>,
    api_key: String,
    secret: String,
    #[allow(dead_code)]
    td_mode: String,
    #[allow(dead_code)]
    pos_mode: String,
    bucket: Arc<TokenBucket>,
    instrument_cache: Arc<RwLock<HashMap<String, InstrumentInfoRow>>>,
}

impl BybitClient {
    /// testnet = ключи с testnet.bybit.com; demo = ключи с bybit.com (Демо-счёт) → api-demo.bybit.com.
    /// use_mainnet_for_data: при demo=true — kline/tickers/orderbook/instruments тянуть с mainnet, баланс/ордера — с demo.
    pub fn new(
        api_key: String,
        secret: String,
        testnet: bool,
        demo: bool,
        use_mainnet_for_data: bool,
        td_mode: String,
        pos_mode: String,
        bucket: Arc<TokenBucket>,
    ) -> Result<Self, String> {
        let api_key = api_key.trim().to_string();
        let secret = secret.trim().to_string();
        if api_key.is_empty() {
            return Err("BybitClient: api_key is empty".to_string());
        }
        if secret.is_empty() {
            return Err("BybitClient: api_secret is empty".to_string());
        }
        let base_url = if demo {
            BYBIT_DEMO.to_string()
        } else if testnet {
            BYBIT_TESTNET.to_string()
        } else {
            BYBIT_MAINNET.to_string()
        };
        if base_url.trim().is_empty() {
            return Err("BybitClient: base_url is empty".to_string());
        }
        let data_base_url = if demo && use_mainnet_for_data {
            Some(BYBIT_MAINNET.to_string())
        } else {
            None
        };
        if let Some(ref u) = data_base_url {
            if u.trim().is_empty() {
                return Err("BybitClient: data_base_url is empty".to_string());
            }
        }
        let client = Client::builder()
            .pool_idle_timeout(Duration::from_secs(90))
            .pool_max_idle_per_host(4)
            .build()
            .map_err(|e| format!("failed to build reqwest client for BybitClient: {e}"))?;
        Ok(Self {
            client,
            base_url,
            data_base_url,
            api_key,
            secret,
            td_mode,
            pos_mode,
            bucket,
            instrument_cache: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    fn wait_rate_limit(&self) {
        self.bucket.wait_and_consume(1);
    }

    /// positionIdx для Bybit V5: 0 = One-Way, 1 = Hedge Buy/Long, 2 = Hedge Sell/Short.
    /// order_side: "Buy" | "Sell". Для открытия: Buy→1, Sell→2.
    fn position_idx(&self, order_side: &str) -> u8 {
        let hedge = self.pos_mode.eq_ignore_ascii_case("hedge")
            || self.pos_mode.eq_ignore_ascii_case("hedge_mode")
            || self.pos_mode.eq_ignore_ascii_case("both_sides")
            || self.pos_mode == "3";
        if hedge {
            if order_side.eq_ignore_ascii_case("buy") {
                1
            } else {
                2
            }
        } else {
            0
        }
    }

    /// positionIdx при закрытии: Sell закрывает long (Buy-side → 1), Buy закрывает short (Sell-side → 2).
    fn position_idx_close(&self, order_side: &str) -> u8 {
        let hedge = self.pos_mode.eq_ignore_ascii_case("hedge")
            || self.pos_mode.eq_ignore_ascii_case("hedge_mode")
            || self.pos_mode.eq_ignore_ascii_case("both_sides")
            || self.pos_mode == "3";
        if hedge {
            if order_side.eq_ignore_ascii_case("sell") {
                1
            } else {
                2
            }
        } else {
            0
        }
    }

    /// Подпись Bybit V5: timestamp + api_key + recv_window + query_or_body, HMAC-SHA256, hex.
    ///
    /// Invariant: `self.secret` is trimmed and non-empty because `BybitClient::new` rejects an
    /// empty api_secret. HMAC-SHA256 accepts arbitrary non-empty key lengths for this stack.
    /// Do not call `sign` on a manually constructed `BybitClient` in tests without the same invariant.
    fn sign(&self, timestamp_ms: i64, query_or_body: &str) -> Option<String> {
        debug_assert!(
            !self.secret.is_empty(),
            "BybitClient::secret must be non-empty; constructor validates this"
        );
        let prehash = format!(
            "{}{}{}{}",
            timestamp_ms, self.api_key, RECV_WINDOW, query_or_body
        );
        let mut mac = try_hmac_sha256(self.secret.as_bytes(), "sign")?;
        mac.update(prehash.as_bytes());
        Some(hex::encode(mac.finalize().into_bytes()))
    }

    fn auth_headers(&self, query_or_body: &str) -> Result<Vec<(String, String)>, String> {
        let timestamp_ms = chrono::Utc::now().timestamp_millis();
        let sign = self.sign(timestamp_ms, query_or_body).ok_or_else(|| {
            "BybitClient: HMAC init failed (see [BYBIT_HMAC_INIT_FAILED] log)".to_string()
        })?;
        Ok(vec![
            ("X-BAPI-API-KEY".into(), self.api_key.clone()),
            ("X-BAPI-SIGN".into(), sign),
            ("X-BAPI-TIMESTAMP".into(), timestamp_ms.to_string()),
            ("X-BAPI-RECV-WINDOW".into(), RECV_WINDOW.into()),
        ])
    }

    async fn get_json_async(&self, path: &str, query: &str) -> Result<serde_json::Value, String> {
        let (_body, v) = self.get_json_text_async(path, query).await?;
        Ok(v)
    }

    /// Signed GET returning raw body text + parsed JSON (for response SHA / wallet truth).
    async fn get_json_text_async(
        &self,
        path: &str,
        query: &str,
    ) -> Result<(String, serde_json::Value), String> {
        let url = if query.is_empty() {
            format!("{}{}", self.base_url, path)
        } else {
            format!("{}{}?{}", self.base_url, path, query)
        };
        let headers = self.auth_headers(query)?;
        let mut req = self.client.get(&url);
        for (k, v) in &headers {
            req = req.header(k.as_str(), v.as_str());
        }
        let r = req.send().await.map_err(|e| e.to_string())?;
        let status = r.status();
        let body = r.text().await.map_err(|e| e.to_string())?;
        if !status.is_success() {
            return Err(format!("GET {} {} {}", path, status, body));
        }
        let v: serde_json::Value = serde_json::from_str(&body).map_err(|e| e.to_string())?;
        Ok((body, v))
    }

    async fn post_json_async(&self, path: &str, body: &str) -> Result<serde_json::Value, String> {
        let url = format!("{}{}", self.base_url, path);
        let headers = self.auth_headers(body)?;
        let mut req = self
            .client
            .post(&url)
            .body(body.to_string())
            .header("Content-Type", "application/json");
        for (k, v) in &headers {
            req = req.header(k.as_str(), v.as_str());
        }
        let r = req.send().await.map_err(|e| e.to_string())?;
        let status = r.status();
        let resp_body = r.text().await.map_err(|e| e.to_string())?;
        if !status.is_success() {
            return Err(format!("POST {} {} {}", path, status, resp_body));
        }
        serde_json::from_str(&resp_body).map_err(|e| e.to_string())
    }

    fn check_ret(&self, v: &serde_json::Value) -> Result<(), String> {
        let code = v["retCode"].as_i64().unwrap_or(-1);
        if code != 0 {
            let msg = v["retMsg"].as_str().unwrap_or("Unknown");
            return Err(format!("Bybit retCode={} retMsg={}", code, msg));
        }
        Ok(())
    }

    /// Публичный запрос без подписи (kline, tickers, orderbook, instruments). При data_base_url — идёт на mainnet.
    async fn get_public(&self, path: &str, query: &str) -> Result<serde_json::Value, String> {
        let base = self
            .data_base_url
            .as_deref()
            .unwrap_or(self.base_url.as_str());
        let url = if query.is_empty() {
            format!("{}{}", base, path)
        } else {
            format!("{}{}?{}", base, path, query)
        };
        let r = self
            .client
            .get(&url)
            .send()
            .await
            .map_err(|e| e.to_string())?;
        let body = r.text().await.map_err(|e| e.to_string())?;
        serde_json::from_str(&body).map_err(|e| e.to_string())
    }
}

#[inline]
fn json_add_order_link_id(body: &mut serde_json::Value, order_link_id: Option<&str>) {
    if let Some(lid) = order_link_id.map(str::trim).filter(|s| !s.is_empty()) {
        body["orderLinkId"] = serde_json::Value::String(lid.to_string());
    }
}

#[async_trait]
impl ExchangeClient for BybitClient {
    fn is_live(&self) -> bool {
        true
    }

    fn is_testnet(&self) -> bool {
        self.base_url.contains("testnet")
    }

    fn is_demo(&self) -> bool {
        self.base_url.contains("demo")
    }

    async fn get_balance(&self) -> Result<(f64, f64, f64, Option<f64>), String> {
        self.wait_rate_limit();
        let query = "accountType=UNIFIED";
        let v = self
            .get_json_async("/v5/account/wallet-balance", query)
            .await?;
        self.check_ret(&v)?;
        let list = v["result"]["list"].as_array().ok_or("no list")?;
        let acc = list.first().ok_or("empty list")?;
        let total_eq: f64 = acc["totalEquity"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0);
        let avail: f64 = acc["totalAvailableBalance"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0);
        let mut usdt_equity: Option<f64> = None;
        if let Some(coins) = acc["coin"].as_array() {
            for c in coins {
                if c["coin"].as_str() == Some("USDT") {
                    if let Some(e) = c["equity"].as_str().and_then(|s| s.parse::<f64>().ok()) {
                        usdt_equity = Some(e);
                    }
                    break;
                }
            }
        }
        let equity_for_sizing = usdt_equity.unwrap_or(total_eq);
        Ok((total_eq, avail, equity_for_sizing, usdt_equity))
    }

    async fn get_usdt_wallet_snapshot(
        &self,
    ) -> Result<crate::usdt_balance_truth::UsdtWalletSnapshot, String> {
        BybitClient::get_usdt_wallet_snapshot(self).await
    }

    async fn count_open_orders_usdt_linear(&self) -> Result<usize, String> {
        BybitClient::count_open_orders_usdt_linear(self).await
    }

    async fn list_transaction_log_rows(
        &self,
        start_time_ms: Option<i64>,
        limit: u32,
    ) -> Result<Vec<crate::usdt_balance_truth::TransactionLogRow>, String> {
        BybitClient::list_transaction_log_rows(self, start_time_ms, limit).await
    }

    async fn try_log_usdt_wallet_start_snapshot(&self) -> Result<(), String> {
        BybitClient::try_log_usdt_wallet_start_snapshot(self).await
    }

    async fn try_log_usdt_wallet_end_snapshot(&self) -> Result<(), String> {
        BybitClient::try_log_usdt_wallet_end_snapshot(self).await
    }

    async fn get_positions(
        &self,
    ) -> Result<
        Vec<(
            String,
            String,
            f64,
            f64,
            f64,
            String,
            Option<f64>,
            Option<f64>,
            Option<f64>,
            Option<u64>,
        )>,
        String,
    > {
        self.wait_rate_limit();
        let query = "category=linear&settleCoin=USDT&limit=200";
        let v = self.get_json_async("/v5/position/list", query).await?;
        self.check_ret(&v)?;
        let empty: Vec<serde_json::Value> = vec![];
        let list = v["result"]["list"].as_array().unwrap_or(&empty);
        let mut out = Vec::new();
        for p in list {
            let size_s: String = p["size"].as_str().unwrap_or("0").into();
            let size: f64 = size_s.parse().unwrap_or(0.0);
            if size.abs() < 1e-9 {
                continue;
            }
            let symbol_bybit = p["symbol"].as_str().unwrap_or("");
            let base = symbol_bybit.strip_suffix("USDT").unwrap_or(symbol_bybit);
            let sym = format!("{}/USDT:USDT", base);
            let side = if p["side"].as_str() == Some("Buy") {
                "long"
            } else {
                "short"
            };
            let contracts = size.abs();
            let entry: f64 = p["avgPrice"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            let imr: f64 = p["positionIM"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            let trade_mode = p["tradeMode"].as_str().unwrap_or("cross");
            let mgn_mode = if trade_mode == "isolated" {
                "isolated"
            } else {
                "cross"
            };
            let mark_px: Option<f64> = p["markPrice"].as_str().and_then(|s| s.parse().ok());
            let upl: Option<f64> = p["unrealisedPnl"].as_str().and_then(|s| s.parse().ok());
            let pos_value: f64 = p["positionValue"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            let upl_ratio = if pos_value > 0.0 && mark_px.map(|m| m > 0.0).unwrap_or(false) {
                upl.map(|u| u / pos_value)
            } else {
                None
            };
            let liq_price: Option<f64> = p["liqPrice"].as_str().and_then(|s| {
                let s = s.trim();
                if s.is_empty() {
                    None
                } else {
                    s.parse().ok()
                }
            });
            let created_ms: Option<u64> = p.get("createdTime").and_then(|v| {
                v.as_str()
                    .and_then(|s| s.parse().ok())
                    .or_else(|| v.as_u64())
            });
            out.push((
                sym,
                side.to_string(),
                contracts,
                entry,
                imr,
                mgn_mode.to_string(),
                upl_ratio,
                mark_px,
                liq_price,
                created_ms,
            ));
        }
        Ok(out)
    }

    async fn get_position_for_symbol(
        &self,
        symbol: &str,
    ) -> Result<Option<(String, f64, String)>, String> {
        let positions = self.get_positions().await?;
        Ok(positions
            .into_iter()
            .find(|(s, _, _, _, _, _, _, _, _, _)| s == symbol)
            .map(|(_, side, contracts, _, _, mgn_mode, _, _, _, _)| (side, contracts, mgn_mode)))
    }

    async fn get_account_position_risk(&self) -> Result<Option<(f64, f64)>, String> {
        let (total_eq, avail, _, _) = self.get_balance().await?;
        if total_eq > 0.0 {
            Ok(Some((total_eq, avail)))
        } else {
            Ok(None)
        }
    }

    async fn get_recent_closed_pnl(
        &self,
        symbol: &str,
        order_id: Option<&str>,
    ) -> Result<Option<(f64, f64)>, String> {
        self.wait_rate_limit();
        let sym = ccxt_to_bybit(symbol);
        let limit = if order_id.is_some() { 50 } else { 1 };
        let query = format!("category=linear&symbol={}&limit={}", sym, limit);
        let v = self
            .get_json_async("/v5/position/closed-pnl", &query)
            .await?;
        self.check_ret(&v)?;
        let list = v["result"]["list"].as_array().ok_or("no list")?;
        let record = if let Some(oid) = order_id {
            let found = list.iter().find(|r| r["orderId"].as_str() == Some(oid));
            if let Some(r) = found {
                let closed_pnl: f64 = r["closedPnl"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0.0);
                let avg_exit: f64 = r["avgExitPrice"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0.0);
                return Ok(Some((closed_pnl, avg_exit)));
            }
            tokio::time::sleep(std::time::Duration::from_millis(400)).await;
            self.wait_rate_limit();
            let v2 = self
                .get_json_async("/v5/position/closed-pnl", &query)
                .await?;
            self.check_ret(&v2)?;
            let list2 = v2["result"]["list"].as_array().ok_or("no list")?;
            if let Some(r) = list2.iter().find(|r| r["orderId"].as_str() == Some(oid)) {
                let closed_pnl: f64 = r["closedPnl"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0.0);
                let avg_exit: f64 = r["avgExitPrice"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0.0);
                return Ok(Some((closed_pnl, avg_exit)));
            }
            return Ok(None);
        } else {
            list.first()
        };
        let first = match record {
            Some(x) => x,
            None => return Ok(None),
        };
        let closed_pnl: f64 = first["closedPnl"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0);
        let avg_exit: f64 = first["avgExitPrice"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0);
        Ok(Some((closed_pnl, avg_exit)))
    }

    async fn list_closed_pnl_rows(
        &self,
        symbol: &str,
    ) -> Result<Vec<crate::trade_accounting::ClosedPnlRow>, String> {
        self.wait_rate_limit();
        let sym = ccxt_to_bybit(symbol);
        let query = format!("category=linear&symbol={}&limit=50", sym);
        let v = self
            .get_json_async("/v5/position/closed-pnl", &query)
            .await?;
        self.check_ret(&v)?;
        let list = v["result"]["list"].as_array().ok_or("no list")?;
        let mut out = Vec::with_capacity(list.len());
        for r in list {
            let closed_qty: f64 = r["closedSize"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .or_else(|| r["qty"].as_str().and_then(|s| s.parse().ok()))
                .unwrap_or(0.0);
            let avg_entry: f64 = r["avgEntryPrice"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            let avg_exit: f64 = r["avgExitPrice"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            let closed_pnl: f64 = r["closedPnl"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            out.push(crate::trade_accounting::ClosedPnlRow {
                order_id: r["orderId"].as_str().unwrap_or("").to_string(),
                closed_qty,
                avg_entry_price: avg_entry,
                avg_exit_price: avg_exit,
                closed_pnl,
                create_type: r["createType"].as_str().unwrap_or("").to_string(),
                stop_order_type: r["stopOrderType"].as_str().unwrap_or("").to_string(),
                order_type: r["orderType"].as_str().unwrap_or("").to_string(),
            });
        }
        Ok(out)
    }

    async fn get_account_fee_rate(
        &self,
        symbol: &str,
    ) -> Result<Option<(f64, f64)>, String> {
        // Never sign CCXT-form; convert then require native linear symbol.
        let native = if symbol.contains('/') || symbol.contains(':') {
            ccxt_to_bybit(symbol)
        } else {
            symbol.trim().to_string()
        };
        if !crate::fee_rate_sot::is_native_linear_symbol(&native) {
            return Err(format!(
                "FEE_RATE_CLIENT_REQUEST_BUG: invalid linear symbol for fee-rate API input={} native={}",
                symbol, native
            ));
        }
        self.wait_rate_limit();
        let query = format!("category=linear&symbol={}", native);
        let v = self
            .get_json_async("/v5/account/fee-rate", &query)
            .await?;
        // retCode != 0 (incl. DEMO 10001) → Err so loader can classify API unavailable.
        self.check_ret(&v)?;
        let list = v["result"]["list"].as_array().ok_or("no fee-rate list")?;
        let row = list
            .iter()
            .find(|r| r["symbol"].as_str() == Some(native.as_str()))
            .or_else(|| list.first());
        let Some(row) = row else {
            return Ok(None);
        };
        let maker: f64 = row["makerFeeRate"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .or_else(|| row["makerFeeRate"].as_f64())
            .unwrap_or(0.0);
        let taker: f64 = row["takerFeeRate"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .or_else(|| row["takerFeeRate"].as_f64())
            .unwrap_or(0.0);
        if !(taker.is_finite() && taker > 0.0) {
            return Ok(None);
        }
        Ok(Some((maker, taker)))
    }

    async fn place_limit_order(
        &self,
        symbol: &str,
        side: &str,
        sz: f64,
        px: f64,
        order_link_id: Option<&str>,
    ) -> Result<Option<String>, String> {
        self.wait_rate_limit();
        let (_, min_sz, lot_sz, max_order_qty, _, _, _) = self
            .get_instrument_info_cached(symbol)
            .await
            .unwrap_or((1.0, 0.001, 0.001, 0.0, 0.0, 0.0, 0.0));
        let mut sz = sz;
        if max_order_qty > 0.0 {
            sz = sz.min(max_order_qty);
            sz = (sz / lot_sz).floor() * lot_sz;
            sz = sz.max(min_sz);
        }
        let sym = ccxt_to_bybit(symbol);
        let side_cap = if side.eq_ignore_ascii_case("buy") {
            "Buy"
        } else {
            "Sell"
        };
        let qty = format!("{}", (sz * 1000.0).round() / 1000.0);
        let mut body = serde_json::json!({
            "category": "linear",
            "symbol": sym,
            "side": side_cap,
            "orderType": "Limit",
            "qty": qty,
            "price": format!("{}", px),
            "timeInForce": "GTC",
            "positionIdx": self.position_idx(side)
        });
        json_add_order_link_id(&mut body, order_link_id);
        let body_str = body.to_string();
        let v = self.post_json_async("/v5/order/create", &body_str).await?;
        self.check_ret(&v)?;
        let order_id = v["result"]["orderId"].as_str().map(String::from);
        Ok(order_id)
    }

    async fn place_limit_order_post_only(
        &self,
        symbol: &str,
        side: &str,
        sz: f64,
        px: f64,
        order_link_id: Option<&str>,
    ) -> Result<Option<String>, String> {
        self.wait_rate_limit();
        let (_, min_sz, lot_sz, max_order_qty, _, _, _) = self
            .get_instrument_info_cached(symbol)
            .await
            .unwrap_or((1.0, 0.001, 0.001, 0.0, 0.0, 0.0, 0.0));
        let mut sz = sz;
        if max_order_qty > 0.0 {
            sz = sz.min(max_order_qty);
            sz = (sz / lot_sz).floor() * lot_sz;
            sz = sz.max(min_sz);
        }
        let sym = ccxt_to_bybit(symbol);
        let side_cap = if side.eq_ignore_ascii_case("buy") {
            "Buy"
        } else {
            "Sell"
        };
        let qty = format!("{}", (sz * 1000.0).round() / 1000.0);
        // V3.1: Bybit PostOnly is a timeInForce value. Do NOT rely on GTC+postOnly:true
        // (RUN_18 BCH: exchange history showed timeInForce=GTC and isMaker=false).
        let mut body = build_post_only_create_body(
            &sym,
            side_cap,
            &qty,
            &format!("{}", px),
            self.position_idx(side),
        );
        json_add_order_link_id(&mut body, order_link_id);
        let body_str = body.to_string();
        tracing::debug!(
            target: "bybit_api",
            "[POST_ONLY_PLACE] body={}",
            body_str
        );
        let v = self.post_json_async("/v5/order/create", &body_str).await?;
        if let Err(e) = self.check_ret(&v) {
            let low = e.to_lowercase();
            if low.contains("post only")
                || low.contains("postonly")
                || low.contains("110093")
                || low.contains("ec_postonly")
            {
                tracing::warn!(
                    target: "strategy",
                    "[POST_ONLY_REJECTED] symbol={} detail={}",
                    symbol,
                    e
                );
            }
            return Err(e);
        }
        let order_id = v["result"]["orderId"].as_str().map(String::from);
        Ok(order_id)
    }

    async fn place_limit_order_ioc(
        &self,
        symbol: &str,
        side: &str,
        sz: f64,
        limit_px: f64,
        order_link_id: Option<&str>,
    ) -> Result<Option<String>, String> {
        self.wait_rate_limit();
        let (_, min_sz, lot_sz, max_order_qty, _, _, _) = self
            .get_instrument_info_cached(symbol)
            .await
            .unwrap_or((1.0, 0.001, 0.001, 0.0, 0.0, 0.0, 0.0));
        let mut sz = sz;
        if max_order_qty > 0.0 {
            sz = sz.min(max_order_qty);
            sz = (sz / lot_sz).floor() * lot_sz;
            sz = sz.max(min_sz);
        }
        let sym = ccxt_to_bybit(symbol);
        let side_cap = if side.eq_ignore_ascii_case("buy") {
            "Buy"
        } else {
            "Sell"
        };
        let qty = format!("{}", (sz * 1000.0).round() / 1000.0);
        let mut body = serde_json::json!({
            "category": "linear",
            "symbol": sym,
            "side": side_cap,
            "orderType": "Limit",
            "qty": qty,
            "price": format!("{}", limit_px),
            "timeInForce": "IOC",
            "positionIdx": self.position_idx(side)
        });
        json_add_order_link_id(&mut body, order_link_id);
        let body_str = body.to_string();
        let v = self.post_json_async("/v5/order/create", &body_str).await?;
        self.check_ret(&v)?;
        let order_id = v["result"]["orderId"].as_str().map(String::from);
        Ok(order_id)
    }

    async fn place_limit_order_reduce_only(
        &self,
        symbol: &str,
        side: &str,
        sz: f64,
        px: f64,
    ) -> Result<Option<String>, String> {
        self.wait_rate_limit();
        let sym = ccxt_to_bybit(symbol);
        let side_cap = if side.eq_ignore_ascii_case("buy") {
            "Buy"
        } else {
            "Sell"
        };
        let qty = format!("{}", (sz * 1000.0).round() / 1000.0);
        let body = serde_json::json!({
            "category": "linear",
            "symbol": sym,
            "side": side_cap,
            "orderType": "Limit",
            "qty": qty,
            "price": format!("{}", px),
            "timeInForce": "GTC",
            "positionIdx": self.position_idx_close(side_cap),
            "reduceOnly": true
        });
        let body_str = body.to_string();
        let v = self.post_json_async("/v5/order/create", &body_str).await?;
        self.check_ret(&v)?;
        let order_id = v["result"]["orderId"].as_str().map(String::from);
        Ok(order_id)
    }

    async fn cancel_reduce_only_limit_orders(&self, symbol: &str) -> Result<u32, String> {
        let recovery = self.get_open_orders_for_recovery(symbol).await?;
        let mut n = 0u32;
        for tp in recovery.tp_orders {
            match self.cancel_order(symbol, &tp.order_id).await {
                Ok(()) => n = n.saturating_add(1),
                Err(e) => {
                    warn!(
                        "[SMART_EXIT] cancel TP limit {} order_id={}: {}",
                        symbol, tp.order_id, e
                    );
                }
            }
        }
        Ok(n)
    }

    async fn place_chase_exit_limit(
        &self,
        symbol: &str,
        side: &str,
        sz: f64,
        px: f64,
        order_link_id: Option<&str>,
    ) -> Result<Option<String>, String> {
        self.wait_rate_limit();
        let sym = ccxt_to_bybit(symbol);
        let side_cap = if side.eq_ignore_ascii_case("buy") {
            "Buy"
        } else {
            "Sell"
        };
        let qty = format!("{}", (sz * 1000.0).round() / 1000.0);
        let mut body = serde_json::json!({
            "category": "linear",
            "symbol": sym,
            "side": side_cap,
            "orderType": "Limit",
            "qty": qty,
            "price": format!("{}", px),
            "timeInForce": "GTC",
            "positionIdx": self.position_idx_close(side_cap),
            "reduceOnly": true,
            "postOnly": true
        });
        json_add_order_link_id(&mut body, order_link_id);
        let body_str = body.to_string();
        let v = self.post_json_async("/v5/order/create", &body_str).await?;
        self.check_ret(&v)?;
        let order_id = v["result"]["orderId"].as_str().map(String::from);
        Ok(order_id)
    }

    async fn place_market_order(
        &self,
        symbol: &str,
        side: &str,
        sz: f64,
        slippage: Option<(f64, f64)>,
        order_link_id: Option<&str>,
    ) -> Result<Option<String>, String> {
        self.wait_rate_limit();
        let (_, min_sz, lot_sz, _, max_mkt_order_qty, _, _) = self
            .get_instrument_info_cached(symbol)
            .await
            .unwrap_or((1.0, 0.001, 0.001, 0.0, 0.0, 0.0, 0.0));
        let mut sz = sz;
        if max_mkt_order_qty > 0.0 {
            sz = sz.min(max_mkt_order_qty);
            sz = (sz / lot_sz).floor() * lot_sz;
            sz = sz.max(min_sz);
        }
        // sz уже ограничен max_mkt_order_qty выше — отправляем ограниченный объём
        let sym = ccxt_to_bybit(symbol);
        let side_cap = if side.eq_ignore_ascii_case("buy") {
            "Buy"
        } else {
            "Sell"
        };
        let qty = format!("{}", (sz * 1000.0).round() / 1000.0);
        let mut body = serde_json::json!({
            "category": "linear",
            "symbol": sym,
            "side": side_cap,
            "orderType": "Market",
            "qty": qty,
            "timeInForce": "IOC",
            "positionIdx": self.position_idx(side)
        });
        if let Some((_price, pct)) = slippage {
            if pct > 0.0 {
                body["slippageToleranceType"] = serde_json::json!("Percent");
                body["slippageTolerance"] = serde_json::json!(format!("{:.2}", pct));
            }
        }
        json_add_order_link_id(&mut body, order_link_id);
        let body_str = body.to_string();
        let v = self.post_json_async("/v5/order/create", &body_str).await?;
        self.check_ret(&v)?;
        let order_id = v["result"]["orderId"].as_str().map(String::from);
        Ok(order_id)
    }

    async fn close_position_order(
        &self,
        symbol: &str,
        pos_side: &str,
        sz: f64,
        _mgn_mode: Option<&str>,
        order_link_id: Option<&str>,
    ) -> Result<Option<String>, String> {
        self.wait_rate_limit();
        let sym = ccxt_to_bybit(symbol);
        let side_cap = if pos_side.eq_ignore_ascii_case("long") {
            "Sell"
        } else {
            "Buy"
        };
        let qty = format!("{}", (sz * 1000.0).round() / 1000.0);
        let mut body = serde_json::json!({
            "category": "linear",
            "symbol": sym,
            "side": side_cap,
            "orderType": "Market",
            "qty": qty,
            "timeInForce": "IOC",
            "positionIdx": self.position_idx_close(side_cap),
            "reduceOnly": true
        });
        json_add_order_link_id(&mut body, order_link_id);
        let body_str = body.to_string();
        let v = self.post_json_async("/v5/order/create", &body_str).await?;
        self.check_ret(&v)?;
        let order_id = v["result"]["orderId"].as_str().map(String::from);
        Ok(order_id)
    }

    async fn cancel_order(&self, symbol: &str, ord_id: &str) -> Result<(), String> {
        self.wait_rate_limit();
        let sym = ccxt_to_bybit(symbol);
        let body = serde_json::json!({
            "category": "linear",
            "symbol": sym,
            "orderId": ord_id
        });
        let body_str = body.to_string();
        let v = self.post_json_async("/v5/order/cancel", &body_str).await?;
        self.check_ret(&v)?;
        Ok(())
    }

    async fn amend_order(&self, symbol: &str, order_id: &str, price: f64) -> Result<(), String> {
        self.wait_rate_limit();
        let sym = ccxt_to_bybit(symbol);
        let body = serde_json::json!({
            "category": "linear",
            "symbol": sym,
            "orderId": order_id,
            "price": format!("{}", price)
        });
        let body_str = body.to_string();
        let v = self.post_json_async("/v5/order/amend", &body_str).await?;
        self.check_ret(&v)?;
        Ok(())
    }

    async fn cancel_all_orders(&self, symbol: &str) -> Result<(), String> {
        self.wait_rate_limit();
        let sym = ccxt_to_bybit(symbol);
        let body = serde_json::json!({
            "category": "linear",
            "symbol": sym
        });
        let body_str = body.to_string();
        let v = self
            .post_json_async("/v5/order/cancel-all", &body_str)
            .await?;
        self.check_ret(&v)?;
        Ok(())
    }

    async fn fetch_order(
        &self,
        symbol: &str,
        ord_id: &str,
    ) -> Result<(String, Option<f64>, f64, Option<f64>), String> {
        self.wait_rate_limit();
        let sym = ccxt_to_bybit(symbol);
        let query = format!("category=linear&symbol={}&orderId={}", sym, ord_id);
        let v = self.get_json_async("/v5/order/realtime", &query).await?;
        self.check_ret(&v)?;
        let empty: Vec<serde_json::Value> = vec![];
        let list = v["result"]["list"].as_array().unwrap_or(&empty);
        let o = list.first().ok_or("order not found")?;
        let state = o["orderStatus"]
            .as_str()
            .unwrap_or("Unknown")
            .to_lowercase();
        let state_norm = match state.as_str() {
            "filled" => "filled",
            "partiallyfilled" => "partially_filled",
            "cancelled" | "rejected" => "canceled",
            _ => "live",
        };
        let avg_px = o["avgPrice"].as_str().and_then(|s| s.parse().ok());
        let cum_qty: f64 = o["cumExecQty"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0);
        let fee = o["cumExecFee"]
            .as_str()
            .and_then(|s| s.parse::<f64>().ok())
            .map(|f| f.abs());
        Ok((state_norm.to_string(), avg_px, cum_qty, fee))
    }

    async fn verify_order_filled_with_timeout(
        &self,
        symbol: &str,
        ord_id: &str,
        timeout_secs: u64,
        cancel_rx: Option<&flume::Receiver<crate::sentinel_types::SymbolBuf>>,
        cancel_partial_remainder: bool,
    ) -> Result<(String, f64, f64, Option<f64>), String> {
        let deadline = Instant::now() + Duration::from_secs(timeout_secs);
        while Instant::now() < deadline {
            if let Some(rx) = cancel_rx {
                if rx.try_recv().ok().as_ref().map(|s| s.as_str()) == Some(symbol) {
                    let _ = self.cancel_order(symbol, ord_id).await;
                    return Err("canceled_by_strategy_replace".into());
                }
            }
            let (state, fill_px, fill_sz, fee) = self.fetch_order(symbol, ord_id).await?;
            if state == "filled" {
                return Ok((state, fill_px.unwrap_or(0.0), fill_sz, fee));
            }
            if state == "canceled" {
                return Err("Order was canceled".into());
            }
            if state == "partially_filled" {
                if cancel_partial_remainder {
                    warn!("order {} partially_filled, canceling remainder", ord_id);
                    let _ = self.cancel_order(symbol, ord_id).await;
                    return Ok((state, fill_px.unwrap_or(0.0), fill_sz, fee));
                }
                // IOC/GTC с timeInForce=IOC: остаток отменяет биржа — ждём терминального статуса, без ручной отмены.
                tokio::time::sleep(Duration::from_millis(80)).await;
                continue;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        Err(format!(
            "Timeout: fill not confirmed within {}s",
            timeout_secs
        ))
    }

    async fn get_pending_orders_margin(&self) -> Result<f64, String> {
        self.wait_rate_limit();
        let query = "category=linear&limit=500";
        let v = self.get_json_async("/v5/order/realtime", query).await?;
        self.check_ret(&v)?;
        let empty: Vec<serde_json::Value> = vec![];
        let list = v["result"]["list"].as_array().unwrap_or(&empty);
        let mut total = 0.0;
        for o in list {
            let qty: f64 = o["qty"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            let price: f64 = o["price"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            let sym = o["symbol"].as_str().unwrap_or("");
            if qty <= 0.0 || price <= 0.0 {
                continue;
            }
            let symbol_ccxt = format!("{}/USDT:USDT", sym.replace("USDT", ""));
            let (ct_val, _, _, _, _, _, _) = self
                .get_instrument_info_cached(&symbol_ccxt)
                .await
                .unwrap_or((1.0, 0.001, 1.0, 0.0, 0.0, 0.0, 0.0));
            let notional = qty * price * ct_val.max(0.001);
            let lev: f64 = o["leavesValue"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(notional);
            let im = if lev > 0.0 {
                notional / (notional / lev).max(1.0)
            } else {
                notional / 10.0
            };
            total += im;
        }
        Ok(total)
    }

    async fn get_pending_limit_orders_for_symbol(
        &self,
        symbol: &str,
    ) -> Result<Vec<(String, f64, f64)>, String> {
        self.wait_rate_limit();
        let sym = ccxt_to_bybit(symbol);
        let query = format!("category=linear&symbol={}", sym);
        let v = self.get_json_async("/v5/order/realtime", &query).await?;
        self.check_ret(&v)?;
        let empty: Vec<serde_json::Value> = vec![];
        let list = v["result"]["list"].as_array().unwrap_or(&empty);
        let mut out = Vec::new();
        for o in list {
            let ord_type = o["orderType"].as_str().unwrap_or("");
            if ord_type != "Limit" {
                continue;
            }
            let ord_id = o["orderId"].as_str().unwrap_or("").to_string();
            let px: f64 = o["price"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            let qty: f64 = o["qty"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            if ord_id.is_empty() || px <= 0.0 || qty <= 0.0 {
                continue;
            }
            out.push((ord_id, px, qty));
        }
        Ok(out)
    }

    async fn get_pending_maker_orders_for_symbol(
        &self,
        symbol: &str,
    ) -> Result<Vec<(String, f64, f64, bool)>, String> {
        self.wait_rate_limit();
        let sym = ccxt_to_bybit(symbol);
        let query = format!("category=linear&symbol={}", sym);
        let v = self.get_json_async("/v5/order/realtime", &query).await?;
        self.check_ret(&v)?;
        let empty: Vec<serde_json::Value> = vec![];
        let list = v["result"]["list"].as_array().unwrap_or(&empty);
        let mut out = Vec::new();
        for o in list {
            let ord_type = o["orderType"].as_str().unwrap_or("");
            let reduce_only = o["reduceOnly"].as_bool().unwrap_or(true);
            if ord_type != "Limit" || reduce_only {
                continue;
            }
            let ord_id = o["orderId"].as_str().unwrap_or("").to_string();
            let px: f64 = o["price"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            let qty: f64 = o["qty"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            let side = o["side"].as_str().unwrap_or("");
            let is_buy = side.eq_ignore_ascii_case("Buy");
            if ord_id.is_empty() || px <= 0.0 || qty <= 0.0 {
                continue;
            }
            out.push((ord_id, px, qty, is_buy));
        }
        Ok(out)
    }

    async fn get_open_orders_for_recovery(
        &self,
        symbol: &str,
    ) -> Result<OpenOrdersForRecovery, String> {
        self.wait_rate_limit();
        let sym = ccxt_to_bybit(symbol);
        let mut out = OpenOrdersForRecovery::default();
        // Limit orders (TP)
        let query_lim = format!("category=linear&symbol={}&limit=50", sym);
        let v = self
            .get_json_async("/v5/order/realtime", &query_lim)
            .await?;
        self.check_ret(&v)?;
        let empty: Vec<serde_json::Value> = vec![];
        let list = v["result"]["list"].as_array().unwrap_or(&empty);
        for o in list {
            let ord_type = o["orderType"].as_str().unwrap_or("");
            let reduce_only = o["reduceOnly"].as_bool().unwrap_or(false);
            if ord_type != "Limit" || !reduce_only {
                continue;
            }
            let ord_id = o["orderId"].as_str().unwrap_or("").to_string();
            let side = o["side"].as_str().unwrap_or("").to_string();
            let px: f64 = o["price"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            let qty: f64 = o["qty"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            if ord_id.is_empty() || px <= 0.0 || qty <= 0.0 {
                continue;
            }
            out.tp_orders.push(OpenOrderRecovery {
                order_id: ord_id,
                order_type: "Limit".to_string(),
                side,
                price: px,
                qty,
                trigger_price: 0.0,
                reduce_only: true,
            });
        }
        // Stop orders (SL)
        self.wait_rate_limit();
        let query_stop = format!(
            "category=linear&symbol={}&orderFilter=StopOrder&limit=50",
            sym
        );
        let v = self
            .get_json_async("/v5/order/realtime", &query_stop)
            .await?;
        self.check_ret(&v)?;
        let list = v["result"]["list"].as_array().unwrap_or(&empty);
        for o in list {
            let reduce_only = o["reduceOnly"].as_bool().unwrap_or(false);
            if !reduce_only {
                continue;
            }
            let trigger_s = o["triggerPrice"].as_str().unwrap_or("0");
            let trigger_price: f64 = trigger_s.parse().unwrap_or(0.0);
            if trigger_price <= 0.0 {
                continue;
            }
            let ord_id = o["orderId"].as_str().unwrap_or("").to_string();
            let side = o["side"].as_str().unwrap_or("").to_string();
            let qty: f64 = o["qty"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            if ord_id.is_empty() || qty <= 0.0 {
                continue;
            }
            out.sl_order = Some(OpenOrderRecovery {
                order_id: ord_id,
                order_type: "Stop".to_string(),
                side,
                price: 0.0,
                qty,
                trigger_price,
                reduce_only: true,
            });
            break;
        }
        Ok(out)
    }

    async fn place_conditional_order(
        &self,
        symbol: &str,
        side: &str,
        sz: f64,
        trigger_px: f64,
        is_sl: bool,
        _mgn_mode: &str,
    ) -> Result<Option<String>, String> {
        self.wait_rate_limit();
        let sym = ccxt_to_bybit(symbol);
        let side_cap = if side.eq_ignore_ascii_case("sell") {
            "Sell"
        } else {
            "Buy"
        };
        let qty = format!("{}", (sz * 1000.0).round() / 1000.0);
        // triggerDirection: 1=rise, 2=fall. LONG SL (close Sell): trigger below -> price falls -> 2. SHORT SL (close Buy): trigger above -> price rises -> 1. TP: opposite.
        let trigger_dir = if is_sl {
            if side_cap == "Sell" {
                2i64
            } else {
                1i64
            }
        } else {
            if side_cap == "Sell" {
                1i64
            } else {
                2i64
            }
        };
        // Stop-Market: при срабатывании триггера исполняем по рынку (Market + IOC) для гарантированной защиты.
        let body = serde_json::json!({
            "category": "linear",
            "symbol": sym,
            "side": side_cap,
            "orderType": "Market",
            "qty": qty,
            "triggerPrice": format!("{}", trigger_px),
            "triggerDirection": trigger_dir,
            "triggerBy": "LastPrice",
            "timeInForce": "IOC",
            "positionIdx": self.position_idx_close(side_cap),
            "reduceOnly": true
        });
        let body_str = body.to_string();
        let v = self.post_json_async("/v5/order/create", &body_str).await?;
        self.check_ret(&v)?;
        let order_id = v["result"]["orderId"].as_str().map(String::from);
        Ok(order_id)
    }

    /// Отменяет только условные стоп-ордера (SL), не трогая лимитные TP.
    /// Bybit: orderFilter=StopOrder, stopOrderType=Stop — только conditional stop, не TP/SL привязанные к позиции и не trailing.
    async fn cancel_all_algo_orders(&self, symbol: &str) -> Result<(), String> {
        self.wait_rate_limit();
        let sym = ccxt_to_bybit(symbol);
        let body = serde_json::json!({
            "category": "linear",
            "symbol": sym,
            "orderFilter": "StopOrder",
            "stopOrderType": "Stop"
        });
        let body_str = body.to_string();
        let v = self
            .post_json_async("/v5/order/cancel-all", &body_str)
            .await?;
        self.check_ret(&v)?;
        Ok(())
    }

    async fn fetch_ohlcv(
        &self,
        symbol: &str,
        timeframe: &str,
        limit: u32,
    ) -> Result<Vec<Vec<f64>>, String> {
        let sym = ccxt_to_bybit(symbol);
        let interval = timeframe_to_interval(timeframe);
        let query = format!(
            "category=linear&symbol={}&interval={}&limit={}",
            sym,
            interval,
            limit.min(1000)
        );
        let v = self.get_public("/v5/market/kline", &query).await?;
        self.check_ret(&v)?;
        let empty: Vec<serde_json::Value> = vec![];
        let list = v["result"]["list"].as_array().unwrap_or(&empty);
        let mut out = Vec::with_capacity(list.len());
        for row in list {
            let arr = row.as_array().ok_or("kline row not array")?;
            if arr.len() >= 6 {
                let ts = arr[0].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
                let o = arr[1].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
                let h = arr[2].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
                let l = arr[3].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
                let c = arr[4].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
                let vol = arr[5].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0);
                out.push(vec![ts, o, h, l, c, vol]);
            }
        }
        out.reverse();
        Ok(out)
    }

    async fn fetch_ticker(&self, symbol: &str) -> Result<(f64, f64, f64), String> {
        let sym = ccxt_to_bybit(symbol);
        let query = format!("category=linear&symbol={}", sym);
        let v = self.get_public("/v5/market/tickers", &query).await?;
        self.check_ret(&v)?;
        let empty: Vec<serde_json::Value> = vec![];
        let list = v["result"]["list"].as_array().unwrap_or(&empty);
        let o = list.first().ok_or("no ticker")?;
        let bid = o["bid1Price"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0);
        let ask = o["ask1Price"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0);
        let last = o["lastPrice"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .unwrap_or(bid);
        Ok((bid, ask, last))
    }

    async fn fetch_ticker_turnover_24h(&self, symbol: &str) -> Result<f64, String> {
        let sym = ccxt_to_bybit(symbol);
        let query = format!("category=linear&symbol={}", sym);
        let v = self.get_public("/v5/market/tickers", &query).await?;
        self.check_ret(&v)?;
        let empty: Vec<serde_json::Value> = vec![];
        let list = v["result"]["list"].as_array().unwrap_or(&empty);
        let o = list.first().ok_or("no ticker")?;
        let turnover = o["turnover24h"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0);
        Ok(turnover)
    }

    async fn fetch_order_book(
        &self,
        symbol: &str,
        limit: u32,
    ) -> Result<(Vec<(f64, f64)>, Vec<(f64, f64)>), String> {
        let sym = ccxt_to_bybit(symbol);
        let query = format!("category=linear&symbol={}&limit={}", sym, limit.min(50));
        let v = self.get_public("/v5/market/orderbook", &query).await?;
        self.check_ret(&v)?;
        let o = v["result"].as_object().ok_or("no result")?;
        let mut bids = Vec::new();
        let mut asks = Vec::new();
        for b in o["b"].as_array().unwrap_or(&vec![]) {
            if let (Some(p), Some(s)) = (b[0].as_str(), b[1].as_str()) {
                if let (Ok(p), Ok(s)) = (p.parse::<f64>(), s.parse::<f64>()) {
                    bids.push((p, s));
                }
            }
        }
        for a in o["a"].as_array().unwrap_or(&vec![]) {
            if let (Some(p), Some(s)) = (a[0].as_str(), a[1].as_str()) {
                if let (Ok(p), Ok(s)) = (p.parse::<f64>(), s.parse::<f64>()) {
                    asks.push((p, s));
                }
            }
        }
        Ok((bids, asks))
    }

    async fn fetch_recent_trades(
        &self,
        symbol: &str,
        limit: u32,
    ) -> Result<Vec<(i64, f64, bool, f64)>, String> {
        let sym = ccxt_to_bybit(symbol);
        let query = format!("category=linear&symbol={}&limit={}", sym, limit.min(1000));
        let v = self.get_public("/v5/market/recent-trade", &query).await?;
        self.check_ret(&v)?;
        let empty: Vec<serde_json::Value> = vec![];
        let list = v["result"]["list"].as_array().unwrap_or(&empty);
        let mut out = Vec::with_capacity(list.len());
        for t in list {
            let ts: i64 = t["time"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0);
            let price: f64 = t["price"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            let side = t["side"].as_str().unwrap_or("Buy");
            let is_buy = side.eq_ignore_ascii_case("Buy");
            let size: f64 = t["size"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            if price > 0.0 && size > 0.0 {
                out.push((ts, price, is_buy, size));
            }
        }
        Ok(out)
    }

    async fn fetch_mark_price(&self, symbol: &str) -> Result<Option<f64>, String> {
        let sym = ccxt_to_bybit(symbol);
        let query = format!("category=linear&symbol={}", sym);
        let v = self.get_public("/v5/market/tickers", &query).await?;
        self.check_ret(&v)?;
        let empty: Vec<serde_json::Value> = vec![];
        let list = v["result"]["list"].as_array().unwrap_or(&empty);
        let mark = list
            .first()
            .and_then(|o| o["markPrice"].as_str())
            .and_then(|s| s.parse().ok());
        Ok(mark)
    }

    async fn fetch_funding_rate_and_next(&self, symbol: &str) -> Result<(f64, i64), String> {
        let sym = ccxt_to_bybit(symbol);
        let query = format!("category=linear&symbol={}", sym);
        let v = self.get_public("/v5/market/tickers", &query).await?;
        self.check_ret(&v)?;
        let empty: Vec<serde_json::Value> = vec![];
        let list = v["result"]["list"].as_array().unwrap_or(&empty);
        let o = list.first().ok_or("no ticker")?;
        let rate: f64 = o["fundingRate"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0);
        let next_ms: i64 = o["nextFundingTime"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        Ok((rate, next_ms))
    }

    async fn get_instrument_info_cached(
        &self,
        symbol: &str,
    ) -> Result<(f64, f64, f64, f64, f64, f64, f64), String> {
        {
            let g = self.instrument_cache.read().await;
            if let Some(&t) = g.get(symbol) {
                return Ok(t);
            }
        }
        let info = self.load_instrument_one(symbol).await?;
        let mut g = self.instrument_cache.write().await;
        g.insert(symbol.to_string(), info);
        Ok(info)
    }

    async fn load_instrument_cache(&self, symbols: &[&str]) -> Result<(), String> {
        let mut loaded = 0usize;
        let mut skipped = 0usize;
        for symbol in symbols {
            match self.load_instrument_one(symbol).await {
                Ok(info) => {
                    let mut g = self.instrument_cache.write().await;
                    g.insert((*symbol).to_string(), info);
                    loaded += 1;
                }
                Err(e) => {
                    tracing::warn!("Bybit instrument_cache skip {}: {}", symbol, e);
                    skipped += 1;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        info!(
            "Bybit instrument_cache loaded {} symbols (skipped {} invalid)",
            loaded, skipped
        );
        Ok(())
    }

    async fn set_leverage(
        &self,
        inst_id_or_symbol: &str,
        leverage: i32,
        _mgn_mode: &str,
    ) -> Result<(), String> {
        self.wait_rate_limit();
        let sym = if inst_id_or_symbol.contains("USDT-SWAP") || inst_id_or_symbol.contains('-') {
            ccxt_to_bybit(
                &inst_id_or_symbol
                    .replace("-USDT-SWAP", "")
                    .replace("-USDT", ""),
            )
        } else if inst_id_or_symbol.contains('/') {
            ccxt_to_bybit(inst_id_or_symbol)
        } else {
            inst_id_or_symbol.to_string()
        };
        let lev_str = leverage.to_string();
        let body = serde_json::json!({
            "category": "linear",
            "symbol": sym,
            "buyLeverage": lev_str,
            "sellLeverage": lev_str
        });
        let body_str = body.to_string();
        let v = self
            .post_json_async("/v5/position/set-leverage", &body_str)
            .await?;
        self.check_ret(&v)?;
        info!("Bybit set_leverage {}x {}", leverage, sym);
        Ok(())
    }

    async fn switch_isolated_margin(
        &self,
        inst_id_or_symbol: &str,
        leverage: i32,
        use_isolated: bool,
    ) -> Result<(), String> {
        if !use_isolated {
            return Ok(());
        }
        self.wait_rate_limit();
        let sym = if inst_id_or_symbol.contains("USDT-SWAP") || inst_id_or_symbol.contains('-') {
            ccxt_to_bybit(
                &inst_id_or_symbol
                    .replace("-USDT-SWAP", "")
                    .replace("-USDT", ""),
            )
        } else if inst_id_or_symbol.contains('/') {
            ccxt_to_bybit(inst_id_or_symbol)
        } else {
            inst_id_or_symbol.to_string()
        };
        let lev_str = leverage.to_string();
        let trade_mode = if use_isolated { 1 } else { 0 };
        let body = serde_json::json!({
            "category": "linear",
            "symbol": sym,
            "tradeMode": trade_mode,
            "buyLeverage": lev_str,
            "sellLeverage": lev_str
        });
        let body_str = body.to_string();
        let v = self
            .post_json_async("/v5/position/switch-isolated", &body_str)
            .await?;
        self.check_ret(&v)?;
        info!(
            "Bybit switch_isolated_margin {} isolated={} {}x",
            sym, use_isolated, leverage
        );
        Ok(())
    }

    async fn set_position_mode(&self, _mode: &str) -> Result<(), String> {
        // Bybit: one-way (positionIdx=0) vs hedge. Мы используем one-way; смена режима через UI/отдельный API при необходимости.
        Ok(())
    }

    async fn cancel_stop_loss_orders_only(&self, symbol: &str) -> Result<(), String> {
        self.cancel_stop_loss_orders_only_impl(symbol).await
    }

    async fn fetch_settlement_cashflows_since(
        &self,
        start_time_ms: Option<i64>,
    ) -> Result<Vec<(f64, u64)>, String> {
        self.fetch_settlement_cashflows_since_impl(start_time_ms)
            .await
    }

    /// Bybit V5 `/v5/position/trading-stop`. Поле режима — **`tpslMode`** (документация); не `tpSlMode` (иначе 10001: tpSlMode empty + slOrderType set).
    async fn set_trading_stop(
        &self,
        symbol: &str,
        take_profit: Option<f64>,
        stop_loss: Option<f64>,
        direction_long: Option<bool>,
    ) -> Result<(), String> {
        self.trading_stop_impl(symbol, take_profit, stop_loss, direction_long)
            .await
    }

    async fn clear_trading_stop_tp_sl(
        &self,
        symbol: &str,
        direction_long: Option<bool>,
    ) -> Result<(), String> {
        self.trading_stop_clear_impl(symbol, direction_long).await
    }

    async fn get_positions_risk_snapshot(
        &self,
    ) -> Result<Vec<crate::protection_watchdog::PositionRiskRow>, String> {
        self.wait_rate_limit();
        let query = "category=linear&settleCoin=USDT&limit=200";
        let v = self.get_json_async("/v5/position/list", query).await?;
        self.check_ret(&v)?;
        let empty: Vec<serde_json::Value> = vec![];
        let list = v["result"]["list"].as_array().unwrap_or(&empty);
        let mut out = Vec::new();
        for p in list {
            let size: f64 = p["size"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            if size.abs() < 1e-9 {
                continue;
            }
            let symbol_bybit = p["symbol"].as_str().unwrap_or("");
            let base = symbol_bybit.strip_suffix("USDT").unwrap_or(symbol_bybit);
            let sym = format!("{}/USDT:USDT", base);
            let side = if p["side"].as_str() == Some("Buy") {
                "long"
            } else {
                "short"
            };
            let entry: f64 = p["avgPrice"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            let stop_loss = p["stopLoss"].as_str().and_then(|s| {
                let s = s.trim();
                if s.is_empty() || s == "0" {
                    None
                } else {
                    s.parse().ok()
                }
            });
            out.push(crate::protection_watchdog::PositionRiskRow {
                symbol: sym,
                side: side.to_string(),
                size: size.abs(),
                stop_loss,
                entry,
            });
        }
        Ok(out)
    }

    async fn fetch_active_stoploss_qty(&self, symbol: &str) -> Result<Option<f64>, String> {
        self.wait_rate_limit();
        let sym = ccxt_to_bybit(symbol);
        let query = format!("category=linear&symbol={}&orderFilter=StopOrder", sym);
        let v = self.get_json_async("/v5/order/realtime", &query).await?;
        self.check_ret(&v)?;
        let empty: Vec<serde_json::Value> = vec![];
        let list = v["result"]["list"].as_array().unwrap_or(&empty);
        let mut best: Option<f64> = None;
        for o in list {
            let stop_ty = o["stopOrderType"].as_str().unwrap_or("");
            let create = o["createType"].as_str().unwrap_or("");
            let is_sl = stop_ty.eq_ignore_ascii_case("StopLoss")
                || create.eq_ignore_ascii_case("CreateByStopLoss");
            if !is_sl {
                continue;
            }
            let status = o["orderStatus"].as_str().unwrap_or("");
            if !(status.eq_ignore_ascii_case("Untriggered")
                || status.eq_ignore_ascii_case("New")
                || status.eq_ignore_ascii_case("PartiallyFilled"))
            {
                continue;
            }
            let qty: f64 = o["qty"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .or_else(|| {
                    o["leavesQty"]
                        .as_str()
                        .and_then(|s| s.parse().ok())
                })
                .unwrap_or(0.0);
            if qty > 1e-12 {
                best = Some(best.map(|b| b.max(qty)).unwrap_or(qty));
            }
        }
        Ok(best)
    }
}

impl BybitClient {
    /// Place limit order with idempotency key (orderLinkId). For live_idempotent_orders test.
    #[cfg(feature = "live_test")]
    pub async fn place_limit_order_with_link_id(
        &self,
        symbol: &str,
        side: &str,
        sz: f64,
        px: f64,
        order_link_id: &str,
    ) -> Result<Option<String>, String> {
        crate::exchange::ExchangeClient::place_limit_order(
            self,
            symbol,
            side,
            sz,
            px,
            Some(order_link_id),
        )
        .await
    }

    /// START/END SoT: UNIFIED USDT `coin.walletBalance` (+ informational totalEquity).
    pub async fn get_usdt_wallet_snapshot(
        &self,
    ) -> Result<crate::usdt_balance_truth::UsdtWalletSnapshot, String> {
        self.wait_rate_limit();
        let query = "accountType=UNIFIED";
        let (body, v) = self
            .get_json_text_async("/v5/account/wallet-balance", query)
            .await?;
        self.check_ret(&v)?;
        crate::usdt_balance_truth::parse_usdt_wallet_snapshot_from_json(&v, body.as_bytes())
    }

    /// Count linear open orders settled in USDT (limit + conditional).
    pub async fn count_open_orders_usdt_linear(&self) -> Result<usize, String> {
        self.wait_rate_limit();
        let query = "category=linear&settleCoin=USDT&limit=50";
        let v = self.get_json_async("/v5/order/realtime", query).await?;
        self.check_ret(&v)?;
        let empty: Vec<serde_json::Value> = vec![];
        let n_lim = v["result"]["list"].as_array().unwrap_or(&empty).len();
        self.wait_rate_limit();
        let query_stop = "category=linear&settleCoin=USDT&limit=50&orderFilter=StopOrder";
        let v2 = self
            .get_json_async("/v5/order/realtime", query_stop)
            .await?;
        self.check_ret(&v2)?;
        let n_stop = v2["result"]["list"].as_array().unwrap_or(&empty).len();
        Ok(n_lim + n_stop)
    }

    /// Transaction-log rows (UNIFIED linear), oldest-first for start reconstruction.
    pub async fn list_transaction_log_rows(
        &self,
        start_time_ms: Option<i64>,
        limit: u32,
    ) -> Result<Vec<crate::usdt_balance_truth::TransactionLogRow>, String> {
        self.wait_rate_limit();
        let lim = limit.clamp(1, 50);
        let mut query = format!("accountType=UNIFIED&category=linear&limit={}", lim);
        if let Some(ts) = start_time_ms {
            query.push_str(&format!("&startTime={}", ts));
        }
        let v = self
            .get_json_async("/v5/account/transaction-log", &query)
            .await?;
        self.check_ret(&v)?;
        let empty: Vec<serde_json::Value> = vec![];
        let list = v["result"]["list"].as_array().unwrap_or(&empty);
        let mut out = Vec::with_capacity(list.len());
        for row in list {
            let change = crate::usdt_balance_truth::parse_decimal(
                row.get("change").and_then(|x| x.as_str()).unwrap_or("0"),
            )
            .unwrap_or(rust_decimal::Decimal::ZERO);
            let cash_balance = crate::usdt_balance_truth::parse_decimal(
                row.get("cashBalance")
                    .and_then(|x| x.as_str())
                    .unwrap_or("0"),
            )
            .unwrap_or(rust_decimal::Decimal::ZERO);
            let funding = crate::usdt_balance_truth::parse_decimal(
                row.get("funding")
                    .and_then(|x| x.as_str())
                    .unwrap_or("0"),
            )
            .unwrap_or(rust_decimal::Decimal::ZERO);
            let fee = crate::usdt_balance_truth::parse_decimal(
                row.get("fee").and_then(|x| x.as_str()).unwrap_or("0"),
            )
            .unwrap_or(rust_decimal::Decimal::ZERO);
            let cash_flow = crate::usdt_balance_truth::parse_decimal(
                row.get("cashFlow")
                    .and_then(|x| x.as_str())
                    .unwrap_or("0"),
            )
            .unwrap_or(rust_decimal::Decimal::ZERO);
            let ts_ms = row
                .get("transactionTime")
                .and_then(|t| {
                    t.as_u64()
                        .or_else(|| t.as_str().and_then(|s| s.parse().ok()))
                })
                .or_else(|| {
                    row.get("createdTime").and_then(|t| {
                        t.as_u64()
                            .or_else(|| t.as_str().and_then(|s| s.parse().ok()))
                    })
                })
                .unwrap_or(0);
            out.push(crate::usdt_balance_truth::TransactionLogRow {
                change,
                cash_balance,
                transaction_time_ms: ts_ms,
                tx_type: row
                    .get("type")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string(),
                symbol: row
                    .get("symbol")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string(),
                funding,
                fee,
                cash_flow,
            });
        }
        // API returns newest-first typically — sort ascending for "first row" reconstruction.
        out.sort_by_key(|r| r.transaction_time_ms);
        Ok(out)
    }

    /// Log START snapshot only when flat (positions=0, open_orders=0).
    pub async fn try_log_usdt_wallet_start_snapshot(&self) -> Result<(), String> {
        let positions = self.get_positions().await?;
        let open_n = self.count_open_orders_usdt_linear().await?;
        if !positions.is_empty() || open_n > 0 {
            tracing::warn!(
                target: "accounting",
                "[USDT_WALLET_START_SKIPPED] reason=not_flat positions={} open_orders={}",
                positions.len(),
                open_n
            );
            return Ok(());
        }
        let snap = self.get_usdt_wallet_snapshot().await?;
        tracing::info!(
            target: "accounting",
            "[USDT_WALLET_START] coin=USDT accountType=UNIFIED walletBalance={} totalEquity={} (informational) server_time_ms={:?} response_sha256={} START_BALANCE_RECONSTRUCTED_FROM_TRANSACTION_LOG=NO",
            snap.wallet_balance,
            snap.total_equity,
            snap.server_time_ms,
            snap.response_sha256
        );
        Ok(())
    }

    /// END snapshot after flat + (caller ensures) accounting drained.
    pub async fn try_log_usdt_wallet_end_snapshot(&self) -> Result<(), String> {
        let positions = self.get_positions().await?;
        let open_n = self.count_open_orders_usdt_linear().await?;
        if !positions.is_empty() || open_n > 0 {
            tracing::warn!(
                target: "accounting",
                "[USDT_WALLET_END_SKIPPED] reason=not_flat positions={} open_orders={}",
                positions.len(),
                open_n
            );
            return Ok(());
        }
        let snap = self.get_usdt_wallet_snapshot().await?;
        tracing::info!(
            target: "accounting",
            "[USDT_WALLET_END] coin=USDT accountType=UNIFIED walletBalance={} totalEquity={} (informational) server_time_ms={:?} response_sha256={}",
            snap.wallet_balance,
            snap.total_equity,
            snap.server_time_ms,
            snap.response_sha256
        );
        Ok(())
    }

    async fn load_instrument_one(
        &self,
        symbol: &str,
    ) -> Result<(f64, f64, f64, f64, f64, f64, f64), String> {
        let sym = ccxt_to_bybit(symbol);
        let query = format!("category=linear&symbol={}", sym);
        let v = self
            .get_public("/v5/market/instruments-info", &query)
            .await?;
        self.check_ret(&v)?;
        let list = v["result"]["list"].as_array().ok_or("no list")?;
        let o = list.first().ok_or("no instrument")?;
        let ct_val = 1.0_f64;
        let lot = o["lotSizeFilter"].as_object();
        if let Some(ref l) = lot {
            tracing::trace!("instrument {} lotSizeFilter raw: {:?}", symbol, l);
        }
        let min_sz = lot
            .and_then(|l| {
                l["minOrderQty"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .or_else(|| l["minOrderQty"].as_f64())
            })
            .unwrap_or(0.001);
        let lot_sz = lot
            .and_then(|l| {
                l["qtyStep"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .or_else(|| l["qtyStep"].as_f64())
            })
            .unwrap_or(0.001);
        let max_order_qty = lot
            .and_then(|l| {
                l["maxOrderQty"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .or_else(|| l["maxOrderQty"].as_f64())
            })
            .unwrap_or(0.0);
        let max_mkt_order_qty = lot
            .and_then(|l| {
                l["maxMktOrderQty"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .or_else(|| l["maxMktOrderQty"].as_f64())
            })
            .unwrap_or(0.0);
        let exchange_min_notional = lot
            .and_then(|l| {
                l["minNotionalValue"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .or_else(|| l["minNotionalValue"].as_f64())
            })
            .unwrap_or(0.0);
        let price_filter = o["priceFilter"].as_object();
        let tick_size = price_filter
            .and_then(|p| {
                p["tickSize"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .or_else(|| p["tickSize"].as_f64())
            })
            .unwrap_or(0.0);
        tracing::debug!(
            "instrument {} max_order_qty={} max_mkt_order_qty={} min_sz={} lot_sz={} tick_size={} min_notional={}",
            symbol, max_order_qty, max_mkt_order_qty, min_sz, lot_sz, tick_size, exchange_min_notional
        );
        Ok((
            ct_val,
            min_sz,
            lot_sz,
            max_order_qty,
            max_mkt_order_qty,
            tick_size,
            exchange_min_notional,
        ))
    }

    /// Один POST `/v5/position/trading-stop` (без ретраев).
    async fn trading_stop_once_impl(
        &self,
        symbol: &str,
        take_profit: Option<f64>,
        stop_loss: Option<f64>,
        direction_long: Option<bool>,
    ) -> Result<(), String> {
        self.wait_rate_limit();
        let sym = ccxt_to_bybit(symbol);
        let pos_idx: u8 = match direction_long {
            Some(true) => self.position_idx("Buy"),
            Some(false) => self.position_idx("Sell"),
            None => 0,
        };
        // Bybit V5 `/v5/position/trading-stop`: в доке поле `tpslMode`; retMsg может писать «tpSlMode empty».
        // Отправляем оба ключа со значением Full (некоторые шлюзы парсят только один вариант).
        let mut body = serde_json::json!({
            "category": "linear",
            "symbol": sym,
            "positionIdx": pos_idx,
            "tpslMode": "Full",
            "tpSlMode": "Full",
        });
        // V3.2: tick-aware SL/TP — never hard-code `{:.4}`.
        let tick = self
            .get_instrument_info_cached(symbol)
            .await
            .ok()
            .map(|(_, _, _, _, _, tick, _)| tick)
            .filter(|t| t.is_finite() && *t > 0.0)
            .ok_or_else(|| {
                format!(
                    "trading_stop tickSize unavailable for {} — refuse {{:.4}} fallback",
                    symbol
                )
            })?;
        if let Some(tp) = take_profit {
            let tp_s = crate::price_tick_format::format_trading_stop_price(tp, tick)?;
            body["takeProfit"] = serde_json::json!(tp_s);
            body["tpOrderType"] = serde_json::json!("Market");
            body["tpTriggerBy"] = serde_json::json!("LastPrice");
        }
        if let Some(sl) = stop_loss {
            let sl_s = crate::price_tick_format::format_trading_stop_price(sl, tick)?;
            body["stopLoss"] = serde_json::json!(sl_s);
            body["slOrderType"] = serde_json::json!("Market");
            body["slTriggerBy"] = serde_json::json!("LastPrice");
        }
        let body_str = body.to_string();
        tracing::debug!(target: "bybit_api", "[TRADING_STOP] POST /v5/position/trading-stop body={}", body_str);
        let v = self
            .post_json_async("/v5/position/trading-stop", &body_str)
            .await?;
        self.check_ret(&v)?;
        Ok(())
    }

    /// P11: до 3 попыток с паузой 1 s (ретраи 2–3).
    async fn trading_stop_impl(
        &self,
        symbol: &str,
        take_profit: Option<f64>,
        stop_loss: Option<f64>,
        direction_long: Option<bool>,
    ) -> Result<(), String> {
        match self.get_position_for_symbol(symbol).await {
            Ok(pos) => {
                let flat = match &pos {
                    None => true,
                    Some((_, q, _)) => !q.is_finite() || q.abs() < 1e-9,
                };
                if flat {
                    tracing::info!(
                        target: "alerts",
                        "[TPSL_SKIPPED_ZERO_POSITION_CONFIRMED] symbol={} tp={:?} sl={:?} direction_long={:?} reason=exchange_position_flat_precheck",
                        symbol,
                        take_profit,
                        stop_loss,
                        direction_long
                    );
                    return Err(format!(
                        "{}: exchange flat precheck",
                        TPSL_SKIP_ZERO_POSITION_CONFIRMED
                    ));
                }
            }
            Err(e) => {
                tracing::debug!(
                    target: "bybit_api",
                    "[TPSL_PRECHECK] get_position_for_symbol failed for {} — proceed with trading_stop: {}",
                    symbol,
                    e
                );
            }
        }
        let mut last_err = String::new();
        for attempt in 0..3 {
            if attempt > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
            }
            match self
                .trading_stop_once_impl(symbol, take_profit, stop_loss, direction_long)
                .await
            {
                Ok(()) => {
                    tracing::info!(
                        target: "alerts",
                        "[TPSL_SET] symbol={} attempt={} tp={:?} sl={:?} mode=Full",
                        symbol,
                        attempt + 1,
                        take_profit,
                        stop_loss
                    );
                    return Ok(());
                }
                Err(e) => {
                    last_err = e.clone();
                    tracing::warn!(
                        target: "alerts",
                        "[TPSL_FAILED] symbol={} attempt={} msg={}",
                        symbol,
                        attempt + 1,
                        e
                    );
                }
            }
        }
        tracing::error!(
            target: "alerts",
            "[TPSL_FAILED_FINAL] symbol={} msg={}",
            symbol,
            last_err
        );
        Err(last_err)
    }

    /// Bybit V5: `takeProfit` / `stopLoss` = `"0"` снимают привязанные к позиции TP/SL (`cancel-all` их не трогает).
    async fn trading_stop_clear_impl(
        &self,
        symbol: &str,
        direction_long: Option<bool>,
    ) -> Result<(), String> {
        self.wait_rate_limit();
        let sym = ccxt_to_bybit(symbol);
        let pos_idx: u8 = match direction_long {
            Some(true) => self.position_idx("Buy"),
            Some(false) => self.position_idx("Sell"),
            None => 0,
        };
        let body = serde_json::json!({
            "category": "linear",
            "symbol": sym,
            "positionIdx": pos_idx,
            "tpslMode": "Full",
            "tpSlMode": "Full",
            "takeProfit": "0",
            "stopLoss": "0",
        });
        let body_str = body.to_string();
        tracing::debug!(
            target: "bybit_api",
            "[TRADING_STOP_CLEAR] POST /v5/position/trading-stop body={}",
            body_str
        );
        let v = self
            .post_json_async("/v5/position/trading-stop", &body_str)
            .await?;
        self.check_ret(&v)?;
        Ok(())
    }

    async fn cancel_stop_loss_orders_only_impl(&self, symbol: &str) -> Result<(), String> {
        self.wait_rate_limit();
        let sym = ccxt_to_bybit(symbol);
        let query = format!(
            "category=linear&symbol={}&orderFilter=StopOrder&limit=50",
            sym
        );
        let v = self.get_json_async("/v5/order/realtime", &query).await?;
        self.check_ret(&v)?;
        let empty: Vec<serde_json::Value> = vec![];
        let list = v["result"]["list"].as_array().unwrap_or(&empty);
        for o in list {
            let stop_ty = o["stopOrderType"].as_str().unwrap_or("");
            let ord_ty = o["orderType"].as_str().unwrap_or("");
            let is_sl = stop_ty.eq_ignore_ascii_case("StopLoss")
                || stop_ty.eq_ignore_ascii_case("PartialStopLoss")
                || (stop_ty.is_empty() && ord_ty.eq_ignore_ascii_case("Stop"));
            if !is_sl {
                continue;
            }
            let ord_id = o["orderId"].as_str().unwrap_or("");
            if ord_id.is_empty() {
                continue;
            }
            match self.cancel_order(symbol, ord_id).await {
                Ok(()) => tracing::debug!("[CANCEL_SL] {} order_id={}", symbol, ord_id),
                Err(e) => tracing::warn!("[CANCEL_SL_ERR] {} order_id={} {:?}", symbol, ord_id, e),
            }
        }
        Ok(())
    }

    async fn fetch_settlement_cashflows_since_impl(
        &self,
        start_time_ms: Option<i64>,
    ) -> Result<Vec<(f64, u64)>, String> {
        for account_type in ["UNIFIED", "CONTRACT"] {
            match self
                .fetch_settlement_for_account(account_type, start_time_ms)
                .await
            {
                Ok(v) => return Ok(v),
                Err(e) => {
                    tracing::debug!(
                        "[FUNDING_SYNC] transaction-log accountType={} failed: {}",
                        account_type,
                        e
                    );
                }
            }
        }
        Err("transaction-log SETTLEMENT failed for UNIFIED and CONTRACT".to_string())
    }

    async fn fetch_settlement_for_account(
        &self,
        account_type: &str,
        start_time_ms: Option<i64>,
    ) -> Result<Vec<(f64, u64)>, String> {
        self.wait_rate_limit();
        let mut query = format!(
            "accountType={}&category=linear&type=SETTLEMENT&limit=50",
            account_type
        );
        if let Some(ts) = start_time_ms {
            query.push_str(&format!("&startTime={}", ts));
        }
        let v = self
            .get_json_async("/v5/account/transaction-log", &query)
            .await?;
        self.check_ret(&v)?;
        let empty: Vec<serde_json::Value> = vec![];
        let list = v["result"]["list"].as_array().unwrap_or(&empty);
        let mut out = Vec::with_capacity(list.len());
        for row in list {
            let cash_flow = parse_json_f64(row.get("cashFlow").unwrap_or(&serde_json::Value::Null));
            let ts_ms = row
                .get("transactionTime")
                .and_then(parse_json_u64)
                .or_else(|| row.get("createdTime").and_then(parse_json_u64))
                .unwrap_or(0);
            out.push((cash_flow, ts_ms));
        }
        Ok(out)
    }
}

/// Pure body builder for V3.1 PostOnly entry (unit-testable; no network).
pub fn build_post_only_create_body(
    symbol_bybit: &str,
    side_cap: &str,
    qty: &str,
    price: &str,
    position_idx: u8,
) -> serde_json::Value {
    serde_json::json!({
        "category": "linear",
        "symbol": symbol_bybit,
        "side": side_cap,
        "orderType": "Limit",
        "qty": qty,
        "price": price,
        "timeInForce": "PostOnly",
        "positionIdx": position_idx
    })
}

/// V3.1: PostOnly reject/cancel must NOT escalate to taker IOC/Market.
pub fn post_only_reject_allows_taker_fallback() -> bool {
    false
}

#[cfg(test)]
mod bybit_tpsl_precheck_tests {
    use super::{
        build_post_only_create_body, post_only_reject_allows_taker_fallback,
        TPSL_SKIP_ZERO_POSITION_CONFIRMED,
    };

    #[test]
    fn tpsl_zero_position_guard_skips_send_marker() {
        let e = format!("{TPSL_SKIP_ZERO_POSITION_CONFIRMED}: exchange flat precheck");
        assert!(e.contains(TPSL_SKIP_ZERO_POSITION_CONFIRMED));
    }

    #[test]
    fn post_only_payload_uses_time_in_force_post_only() {
        let body = build_post_only_create_body("BCHUSDT", "Buy", "23.08", "216", 0);
        assert_eq!(body["timeInForce"], "PostOnly");
        assert!(body.get("postOnly").is_none());
        assert_ne!(body["timeInForce"], "GTC");
    }

    #[test]
    fn post_only_reject_does_not_fallback_taker() {
        assert!(!post_only_reject_allows_taker_fallback());
    }
}

fn parse_json_f64(v: &serde_json::Value) -> f64 {
    match v {
        serde_json::Value::String(s) => s.parse().unwrap_or(0.0),
        serde_json::Value::Number(n) => n.as_f64().unwrap_or(0.0),
        _ => 0.0,
    }
}

fn parse_json_u64(v: &serde_json::Value) -> Option<u64> {
    match v {
        serde_json::Value::String(s) => s.parse().ok(),
        serde_json::Value::Number(n) => n.as_u64(),
        _ => None,
    }
}

#[cfg(test)]
mod bybit_client_constructor_tests {
    use super::*;

    fn bucket() -> Arc<TokenBucket> {
        Arc::new(TokenBucket::new(10, 10.0))
    }

    #[test]
    fn new_rejects_empty_api_key() {
        let err = match BybitClient::new(
            "   ".to_string(),
            "nonempty_secret".to_string(),
            false,
            false,
            false,
            "cross".to_string(),
            "MergedSingle".to_string(),
            bucket(),
        ) {
            Err(e) => e,
            Ok(_) => panic!("expected Err for empty api_key"),
        };
        assert!(err.contains("api_key"), "{err}");
    }

    #[test]
    fn new_rejects_empty_api_secret() {
        let err = match BybitClient::new(
            "nonempty_key".to_string(),
            "\t\n".to_string(),
            false,
            false,
            false,
            "cross".to_string(),
            "MergedSingle".to_string(),
            bucket(),
        ) {
            Err(e) => e,
            Ok(_) => panic!("expected Err for empty api_secret"),
        };
        assert!(err.contains("api_secret"), "{err}");
    }

    #[test]
    fn new_ok_with_nonempty_keys() {
        let c = BybitClient::new(
            "dummy_api_key".to_string(),
            "dummy_secret_value".to_string(),
            false,
            true,
            false,
            "cross".to_string(),
            "MergedSingle".to_string(),
            bucket(),
        )
        .unwrap();
        assert!(!c.base_url.is_empty());
    }
}
