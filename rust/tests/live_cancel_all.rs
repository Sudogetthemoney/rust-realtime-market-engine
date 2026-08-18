//! Live: place order, cancel_all_orders. Проверка open_orders == 0. Только с --features live_test.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_helpers::require_api_ok;
use std::time::Duration;

const SYMBOL: &str = "BTC/USDT:USDT";

#[tokio::test]
async fn test_cancel_all_safety() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    neuro_surgeon_core::live_test_guard::ensure_testnet();
    let client = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client.as_ref()).await;
    assert!(
        client.is_testnet() || client.is_demo(),
        "Must use demo or testnet"
    );

    let (bid, _, _) = client.fetch_ticker(SYMBOL).await.unwrap();
    let (_, _, _, _, min_sz, _, _) = client.get_instrument_info_cached(SYMBOL).await.unwrap();
    let place_result = tokio::time::timeout(
        Duration::from_secs(10),
        client.place_limit_order(SYMBOL, "Buy", min_sz.max(0.001, None), bid * 0.5),
    )
    .await
    .map_err(|_| "timeout".to_string())
    .and_then(|r| r);

    let order_placed = match &place_result {
        Ok(Some(_)) => true,
        Err(e)
            if e.contains("110007")
                || e.contains("InsufficientAB")
                || e.contains("CheckMarginRatio") =>
        {
            eprintln!(
                "[SKIP] test_cancel_all_safety: 110007 CheckMarginRatio/InsufficientAB — на демо биржа может отказывать по margin ratio даже при балансе (закрой позиции по {} или уменьши плечо)",
                SYMBOL
            );
            false
        }
        Err(e) => panic!("place_limit_order failed: {}", e),
        Ok(None) => panic!("place_limit_order returned None"),
    };

    if order_placed {
        client.cancel_all_orders(SYMBOL).await.unwrap();
    } else {
        client.cancel_all_orders(SYMBOL).await.ok();
    }

    let open = client
        .get_pending_limit_orders_for_symbol(SYMBOL)
        .await
        .unwrap();
    assert!(
        open.is_empty(),
        "open_orders == 0 after cancel_all (или ордер не был выставлен из‑за 110007)"
    );
}
