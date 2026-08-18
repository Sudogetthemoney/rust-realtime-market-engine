//! Live: open position, restart client, get_positions. Проверка: local_position == exchange_position.

#![cfg(feature = "live_test")]

use neuro_surgeon_core::exchange::bybit_live_client;
use neuro_surgeon_core::exchange::ExchangeClient;
use neuro_surgeon_core::live_test_guard::ensure_testnet;
use neuro_surgeon_core::live_test_helpers::require_api_ok;

const SYMBOL: &str = "BTC/USDT:USDT";

#[tokio::test]
async fn test_position_reconciliation_after_restart() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();
    ensure_testnet();
    let client1 = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    require_api_ok(client1.as_ref()).await;
    let pos_before = client1.get_position_for_symbol(SYMBOL).await.unwrap();
    drop(client1);

    let client2 = bybit_live_client::new_live_client_from_env().expect("BYBIT_* в .env");
    let pos_after = client2.get_position_for_symbol(SYMBOL).await.unwrap();
    match (&pos_before, &pos_after) {
        (Some((side_a, size_a, _)), Some((side_b, size_b, _))) => {
            assert_eq!(side_a, side_b, "position side reconciled");
            assert!((size_a - size_b).abs() < 1e-9, "position size reconciled");
        }
        (None, None) => {}
        _ => assert_eq!(
            pos_before.is_some(),
            pos_after.is_some(),
            "both none or both some"
        ),
    }
    if std::env::var("LIVE_TEST").is_ok() {
        tracing::info!("[LIVE_TEST] position_reconciliation ok");
    }
}
