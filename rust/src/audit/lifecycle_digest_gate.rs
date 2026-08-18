//! Persisted dedup gate for "lifecycle digest" Telegram spam across restarts.
//!
//! Problem: on every process restart, `LIFECYCLE_TG` re-renders a digest from
//! `trades_exit.jsonl` and sends it to Telegram. If the underlying records have
//! not changed, the message payload is identical. On a host that restarts the
//! guest every few minutes, this produced dozens of identical Telegram spam
//! messages (cf. VPS evidence: 15× identical 2092-byte digest in one day).
//!
//! Fix: compute a stable hash (SHA-256) of the outgoing digest payload and
//! persist it to a sidecar file. On next send, if the hash matches the last
//! persisted hash — skip the send. If it changed — send and update hash.
//!
//! Guarantees:
//! * survives process restart (file-backed),
//! * no panic on missing/corrupt sidecar (treated as "unknown hash" → send),
//! * atomic sidecar write (`.tmp` + rename), safe under power loss,
//! * zero impact on legitimate digest changes.

use std::path::Path;

use sha2::{Digest, Sha256};

/// Default sidecar filename (relative to data dir).
pub const LIFECYCLE_DIGEST_SIDECAR: &str = ".trade_lifecycle_last_digest";

/// Stable hash of the outgoing digest payload.
/// Uses SHA-256 over raw UTF-8 bytes — any byte-level change produces a new hash.
pub fn digest_hash(payload: &str) -> String {
    let mut h = Sha256::new();
    h.update(payload.as_bytes());
    format!("{:x}", h.finalize())
}

/// Load the last-sent digest hash from the sidecar.
/// Returns `None` if file missing / unreadable / empty / obviously corrupt
/// (treat all edge cases as "unknown" → caller will send).
pub fn load_last_hash(path: &Path) -> Option<String> {
    let s = std::fs::read_to_string(path).ok()?;
    let t = s.trim();
    if t.is_empty() || t.len() > 128 {
        return None;
    }
    // Accept only hex — corrupt binary / garbage → ignore.
    if !t.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    Some(t.to_string())
}

/// Atomic write of the new hash. Errors are returned for the caller to log
/// but must never abort the process.
pub fn store_last_hash(path: &Path, hash: &str) -> std::io::Result<()> {
    let tmp_path = {
        let mut p = path.as_os_str().to_owned();
        p.push(".tmp");
        std::path::PathBuf::from(p)
    };
    {
        use std::io::Write;
        let mut f = std::fs::File::create(&tmp_path)?;
        f.write_all(hash.as_bytes())?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp_path, path)
}

/// High-level gate: given a payload and sidecar path, return `true` if the
/// caller should send (and the hash has already been persisted as the new
/// last-sent value). Returns `false` if the payload is unchanged — suppress.
pub fn should_send_and_commit(path: &Path, payload: &str) -> bool {
    let new_hash = digest_hash(payload);
    let prev = load_last_hash(path);
    if prev.as_deref() == Some(new_hash.as_str()) {
        return false;
    }
    if let Err(e) = store_last_hash(path, &new_hash) {
        tracing::warn!(
            "[LIFECYCLE_TG_DEDUP] cannot persist digest hash to {}: {} (will retry next tick)",
            path.display(),
            e
        );
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_is_stable_for_same_payload() {
        assert_eq!(digest_hash("hello"), digest_hash("hello"));
    }

    #[test]
    fn hash_changes_for_different_payload() {
        assert_ne!(digest_hash("hello"), digest_hash("world"));
    }

    #[test]
    fn missing_sidecar_returns_none() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("missing-digest-file");
        assert!(load_last_hash(&path).is_none());
    }

    #[test]
    fn corrupt_sidecar_returns_none() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join(".trade_lifecycle_last_digest");
        std::fs::write(&path, b"\x00\x01\x02garbage").unwrap();
        assert!(load_last_hash(&path).is_none());
    }

    #[test]
    fn gate_sends_first_time_then_suppresses_identical() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join(".trade_lifecycle_last_digest");
        let payload = "same payload";

        assert!(should_send_and_commit(&path, payload));
        assert!(!should_send_and_commit(&path, payload));
        assert!(!should_send_and_commit(&path, payload));
    }

    #[test]
    fn gate_sends_when_payload_changes() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join(".trade_lifecycle_last_digest");

        assert!(should_send_and_commit(&path, "first"));
        assert!(should_send_and_commit(&path, "second"));
        assert!(!should_send_and_commit(&path, "second"));
        assert!(should_send_and_commit(&path, "third"));
    }

    #[test]
    fn gate_survives_process_restart_via_file() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join(".trade_lifecycle_last_digest");
        let payload = "payload-surviving-restart";

        assert!(should_send_and_commit(&path, payload));
        drop(path.clone()); // simulate end of process

        let path2 = tmp.path().join(".trade_lifecycle_last_digest");
        assert!(!should_send_and_commit(&path2, payload));
    }
}
