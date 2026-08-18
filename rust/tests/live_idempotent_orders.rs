//! Runtime safety: idempotency — тот же client_order_id не создаёт второй ордер.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const SYMBOL: &str = "BTC/USDT:USDT";

#[tokio::test]
async fn test_idempotent_orders_same_link_id() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );

    let (bid, _, _) = tokio::time::timeout(Duration::from_secs(10), client.fetch_ticker(SYMBOL))
        .await
        .unwrap()
        .unwrap();
    let (_, min_sz, _, _, _, _, _) = client.get_instrument_info_cached(SYMBOL).await.unwrap();
    let price = (bid * 0.5).max(0.01);
    let size = min_sz.max(0.001);
    let link_id = format!(
        "live-idem-{}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );

    let order_id1 = tokio::time::timeout(
        Duration::from_secs(10),
        client.place_limit_order_with_link_id(SYMBOL, "Buy", size, price, &link_id),
    )
    .await
    .unwrap()
    .unwrap()
    .expect("first place ok");

    let second: Result<Result<Option<String>, String>, _> = tokio::time::timeout(
        Duration::from_secs(10),
        client.place_limit_order_with_link_id(SYMBOL, "Buy", size, price, &link_id),
    )
    .await;

    match second {
        Ok(Ok(Some(ref id2))) => {
            assert_eq!(
                id2, &order_id1,
                "exchange must not create second order: same orderId"
            );
        }
        Ok(Err(ref e)) => {
            assert!(
                e.to_lowercase().contains("order")
                    || e.contains("link")
                    || e.contains("exist")
                    || e.contains("duplicate"),
                "expected duplicate/link error: {}",
                e
            );
        }
        Ok(Ok(None)) => panic!("second place returned None"),
        Err(_) => panic!("timeout on second place"),
    }

    client.cancel_order(SYMBOL, &order_id1).await.ok();
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] idempotent_orders: same link_id -> no second order");
    }
}
