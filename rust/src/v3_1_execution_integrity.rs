//! V3.1 execution-integrity regression suite (cross-cutting).

#[cfg(test)]
mod v3_1_execution_integrity {
    use crate::fee_bps::{fee_usdt_to_bps, liquidity_from_is_maker, percent_to_bps};
    use crate::markout_instrumentation::instrumentation_affects_orders;
    use crate::protection_once::ProtectionOnceGuard;
    use crate::safe_sl_replace::{
        be_ack_after_flat_allows_second_close, is_unprotected_cancel_first, plan_sl_replace,
        previous_sl_survives_failed_update, BeAckRaceState,
    };
    use sha2::{Digest, Sha256};

    #[test]
    fn percent_and_fee_bps_regression() {
        assert!((percent_to_bps(0.055) - 5.5).abs() < 1e-12);
        assert!((percent_to_bps(0.02) - 2.0).abs() < 1e-12);
        assert!((fee_usdt_to_bps(2.741904, 4985.28).unwrap() - 5.5).abs() < 1e-9);
        assert!((fee_usdt_to_bps(1.8113502, 3293.364).unwrap() - 5.5).abs() < 1e-9);
    }

    #[test]
    fn limit_is_maker_false_recorded_as_taker() {
        assert_eq!(liquidity_from_is_maker(Some(false)), "taker");
    }

    #[test]
    fn tp_ws_protection_once_and_dedup() {
        let g = ProtectionOnceGuard::new();
        let k = ProtectionOnceGuard::tp0_key("ADA/USDT:USDT", "entry-1", 0);
        assert!(g.try_claim(&k));
        assert!(!g.try_claim(&k));
    }

    #[test]
    fn rest_recovery_does_not_double_trigger_tp0_protection() {
        let g = ProtectionOnceGuard::new();
        let open = "6ce79fa4-a9bc-4418-8d83-e61bbf92f5bf";
        let ws = ProtectionOnceGuard::tp0_key("ADA/USDT:USDT", open, 0);
        let rest = ProtectionOnceGuard::tp0_key("ADA/USDT:USDT", open, 0);
        assert!(g.try_claim(&ws));
        assert!(
            !g.try_claim(&rest),
            "REST recovery must not re-arm after WS"
        );
    }

    #[test]
    fn order_id_setup_mapping_stable_via_open_order_id() {
        let a = ProtectionOnceGuard::tp0_key("NEAR/USDT:USDT", "oid-a", 0);
        let b = ProtectionOnceGuard::tp0_key("NEAR/USDT:USDT", "oid-b", 0);
        assert_ne!(a, b);
    }

    #[test]
    fn rtt_sample_actually_recorded() {
        use crate::order_rtt_tracker::OrderRttTracker;
        let t = OrderRttTracker::new();
        t.record_http_rtt_ms("BCH/USDT:USDT", "oid", 17);
        assert_eq!(t.stats_snapshot().samples, 1);
        assert!(t.stats_snapshot().max_ms >= 17);
    }

    #[test]
    fn old_sl_remains_valid_during_failed_in_place_update() {
        assert!(previous_sl_survives_failed_update(false, true));
        assert!(!is_unprotected_cancel_first(&plan_sl_replace(true)));
    }

    #[test]
    fn safe_sl_and_be_race_invariants() {
        assert!(!is_unprotected_cancel_first(&plan_sl_replace(true)));
        assert!(previous_sl_survives_failed_update(false, true));
        assert!(!be_ack_after_flat_allows_second_close(
            &BeAckRaceState::BeStopFilledBeforeAck
        ));
    }

    #[test]
    fn markout_does_not_affect_orders() {
        assert!(!instrumentation_affects_orders());
    }

    #[test]
    fn endpoint_matrix_demo_testnet_and_fail_closed() {
        use crate::endpoint_matrix::{assert_demo_topology, resolve_endpoint_matrix, EndpointMatrixError};
        let demo = resolve_endpoint_matrix(true, false).unwrap();
        assert!(assert_demo_topology(&demo));
        assert_eq!(demo.private_ws, "wss://stream-demo.bybit.com/v5/private");
        assert_eq!(demo.rest_trading, "https://api-demo.bybit.com");
        let tn = resolve_endpoint_matrix(false, true).unwrap();
        assert_eq!(tn.rest_trading, "https://api-testnet.bybit.com");
        assert_eq!(tn.private_ws, "wss://stream-testnet.bybit.com/v5/private");
        assert_eq!(
            resolve_endpoint_matrix(true, true),
            Err(EndpointMatrixError::DemoAndTestnetBothTrue)
        );
    }

    #[test]
    fn frozen_strategy_thresholds_unchanged_fingerprint() {
        const FROZEN_CONFIG_SHA: &str =
            "f7ec51b673ed2292d08054530eb46f3d9049ffdbd26d12098afc74bf25488f9e";
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../config.local.v3.only.demo.exec.json");
        if !path.exists() {
            // Portfolio edition: private frozen configs are not published.
            return;
        }
        let bytes = std::fs::read(&path).expect("read frozen config");
        let digest = Sha256::digest(&bytes);
        let hex = digest.iter().map(|b| format!("{b:02x}")).collect::<String>();
        assert_eq!(
            hex, FROZEN_CONFIG_SHA,
            "V3.1 must not change frozen strategy thresholds/config"
        );
    }
}
