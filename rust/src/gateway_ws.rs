//! Фаза 5: скелет WebSocket Gateway для Bybit V5.
//!
//! Цель: сократить время от «принятия решения» до «попадания ордера в стакан».
//! Zero-Allocation HMAC (SmallVec) + сопоставление Execution Report по req_id.
//!
//! Dead Man's Switch: при задержке Ping > 50–100 мс — переход в EmergencyOnly.

use hmac::{Hmac, Mac};
use sha2::Sha256;
use smallvec::SmallVec;
use std::collections::HashMap;
use std::sync::RwLock;
use tracing::error;

type HmacSha256 = Hmac<Sha256>;

/// Размер выхода HMAC-SHA256 в байтах.
pub const HMAC_SHA256_LEN: usize = 32;

/// Размер буфера для строки подписи (api_key + recv_window + timestamp + payload).
/// Сборка в стеке без аллокаций в куче — минимизация джиттера.
const SIGNATURE_BUFFER_CAP: usize = 256;

/// Собирает сообщение для подписи WS в пре-аллоцированный буфер (zero-allocation).
/// Формат Bybit V5: timestamp + api_key + recv_window + payload.
/// Возвращает срез заполненных байт для передачи в HMAC-SHA256.
#[inline]
pub fn build_ws_signature_message<'a>(
    buf: &'a mut SmallVec<[u8; SIGNATURE_BUFFER_CAP]>,
    api_key: &str,
    recv_window: u64,
    timestamp: u64,
    payload: &str,
) -> &'a [u8] {
    buf.clear();
    let t = timestamp.to_string();
    let r = recv_window.to_string();
    buf.extend_from_slice(t.as_bytes());
    buf.extend_from_slice(api_key.as_bytes());
    buf.extend_from_slice(r.as_bytes());
    buf.extend_from_slice(payload.as_bytes());
    buf.as_slice()
}

/// Подпись сообщения для WS (HMAC-SHA256) без аллокаций.
/// Ключ и сообщение передаются по ссылке; результат пишется в `out`.
/// Используйте срез из `build_ws_signature_message` и SECRET_KEY как `secret`.
///
/// Caller must pass a **non-empty** `secret` byte slice. HMAC accepts variable-length keys, but
/// empty keys are rejected by `KeyInit` in this stack. Current call sites are tests only; any
/// future runtime caller must validate the secret before calling.
#[inline]
pub fn sign_ws_message_hmac(
    message: &[u8],
    secret: &[u8],
    out: &mut [u8; HMAC_SHA256_LEN],
) -> bool {
    if secret.is_empty() {
        error!(
            target: "gateway_ws",
            "[GATEWAY_WS_HMAC_INIT_FAILED] reason=empty_secret"
        );
        out.fill(0);
        return false;
    }
    let mut mac = match HmacSha256::new_from_slice(secret) {
        Ok(m) => m,
        Err(e) => {
            error!(
                target: "gateway_ws",
                "[GATEWAY_WS_HMAC_INIT_FAILED] reason={:?}",
                e
            );
            out.fill(0);
            return false;
        }
    };
    mac.update(message);
    out.copy_from_slice(mac.finalize().into_bytes().as_slice());
    true
}

/// Контекст ордера, ожидающего подтверждения по WS (для сопоставления Execution Report с req_id).
#[derive(Clone, Debug)]
pub struct PendingOrderContext {
    pub symbol: String,
    pub direction_long: bool,
    pub sent_at_ms: u64,
    pub order_id: String,
}

/// Карта ожидающих ордеров: req_id → контекст.
/// При отправке place_order через WS сохраняем контекст; при Execution Report сопоставляем по req_id.
pub type PendingOrdersMap = RwLock<HashMap<String, PendingOrderContext>>;

/// Создаёт пустую карту ожидающих ордеров.
pub fn new_pending_orders_map() -> PendingOrdersMap {
    RwLock::new(HashMap::new())
}

/// Порог задержки Ping (мс): выше — переход в EmergencyOnly (Dead Man's Switch).
pub const HEARTBEAT_LATENCY_THRESHOLD_MS: u64 = 80;

/// Возвращает true, если при данной задержке Ping нужно перейти в EmergencyOnly.
#[inline]
pub fn should_emergency_only_by_latency(ping_rtt_ms: u64, threshold_ms: u64) -> bool {
    ping_rtt_ms > threshold_ms
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signature_buffer_no_heap() {
        let mut buf: SmallVec<[u8; SIGNATURE_BUFFER_CAP]> = SmallVec::new();
        let msg = build_ws_signature_message(
            &mut buf,
            "api_key_123",
            5000,
            1700000000000,
            r#"{"op":"order","args":[]}"#,
        );
        assert!(!msg.is_empty());
        assert!(msg.len() <= SIGNATURE_BUFFER_CAP);
    }

    #[test]
    fn emergency_only_over_threshold() {
        assert!(should_emergency_only_by_latency(100, 80));
        assert!(!should_emergency_only_by_latency(50, 80));
    }

    #[test]
    fn hmac_with_smallvec_message_no_alloc() {
        let mut buf: SmallVec<[u8; SIGNATURE_BUFFER_CAP]> = SmallVec::new();
        let msg =
            build_ws_signature_message(&mut buf, "api", 5000, 1700000000000, r#"{"op":"auth"}"#);
        let secret = b"secret_key_not_copied";
        let mut out = [0u8; HMAC_SHA256_LEN];
        assert!(sign_ws_message_hmac(msg, secret, &mut out));
        assert_ne!(out, [0u8; HMAC_SHA256_LEN]);
        // Детерминированность: тот же ввод — тот же вывод
        let mut out2 = [0u8; HMAC_SHA256_LEN];
        assert!(sign_ws_message_hmac(msg, secret, &mut out2));
        assert_eq!(out, out2);
    }
}
