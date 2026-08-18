//! Live: подписка position (private WS). Open order → position event. size > 0, entry_price > 0.
//! Упрощённо: проверяем get_position_for_symbol после place IOC (position update через REST). Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";

#[tokio::test]
async fn test_position_after_order() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );

    let (_bid, ask, _) = tokio::time::timeout(Duration::from_secs(10), client.fetch_ticker(SYMBOL))
        .await
        .unwrap()
        .unwrap();
    let (_, _, _, _, min_sz, _, _) = client.get_instrument_info_cached(SYMBOL).await.unwrap();
    let size = min_sz.max(0.001);
    let _order_id = client
        .place_limit_order_ioc(SYMBOL, "Buy", size, ask, None)
        .await
        .unwrap()
        .unwrap();

    for _ in 0..10 {
        let pos = client.get_position_for_symbol(SYMBOL).await.ok().flatten();
        if let Some((_side, sz, _mgn)) = pos {
            if sz > 0.0 {
                let list = client.get_positions().await.unwrap();
                let p = list
                    .into_iter()
                    .find(|(s, _, _, _, _, _, _, _, _)| s.contains("BTC"));
                if let Some((_, _, size_f, entry, _, _, _, _, _)) = p {
                    assert!(size_f > 0.0, "size > 0");
                    assert!(entry > 0.0, "entry_price > 0");
                }
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("position not updated within 5s");
}
