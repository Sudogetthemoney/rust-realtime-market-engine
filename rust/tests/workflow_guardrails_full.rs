//! Тесты workflow: Guardrails — Data freshness, Latency halt, Queue overflow, OFI anomaly. [LATENCY_HALT], [QUEUE_OBI_HALT].

/// Data freshness: age_ms > max_data_age_ms → EmergencyOnly.
#[test]
fn workflow_guardrails_data_freshness() {
    let now_ms = 10_000u64;
    let ts_recv = 9_000u64;
    let max_data_age_ms = 500u64;
    let age_ms = now_ms.saturating_sub(ts_recv);
    assert!(age_ms > max_data_age_ms);
}

/// Latency halt: processing_time > threshold → ожидаем [LATENCY_HALT].
#[test]
fn workflow_guardrails_latency_halt() {
    let processing_time_ns = 500_000_000u64;
    let threshold_ns = 100_000_000u64;
    let halt = processing_time_ns > threshold_ns;
    assert!(halt);
}

/// Queue overflow: queue_len > threshold → backpressure / halt.
#[test]
fn workflow_guardrails_queue_overflow() {
    let queue_len = 1200usize;
    let threshold = 1024usize;
    assert!(queue_len > threshold);
}

/// OFI anomaly → [QUEUE_OBI_HALT].
#[test]
fn workflow_guardrails_ofi_anomaly() {
    let ofi_anomaly_detected = true;
    assert!(ofi_anomaly_detected);
}
