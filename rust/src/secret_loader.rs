//! Production-grade secret management: API-ключи только из переменных окружения или файлов,
//! никогда из config.json / .env на диске (на продакшене передавайте через systemd/Docker/K8s).
//!
//! Порядок загрузки:
//! - **BYBIT_API_KEY** или **BYBIT_API_KEY_FILE** (путь к файлу, читается первая строка);
//! - **BYBIT_SECRET_KEY** или **BYBIT_SECRET_KEY_FILE** (аналогично).
//! Файлы позволяют монтировать секреты (Docker secrets, K8s Secret volume) без попадания ключа в argv/env.
//!
//! Этап 5 Security: API secret подгружается с mlock (если возможно), чтобы не попадал в swap.

use std::fs;
use std::path::Path;

fn read_secret_from_env_or_file(env_key: &str, env_file_key: &str) -> Result<String, String> {
    if let Ok(v) = std::env::var(env_key) {
        let s = v.trim().to_string();
        if !s.is_empty() {
            return Ok(s);
        }
    }
    if let Ok(path) = std::env::var(env_file_key) {
        let path = path.trim();
        if !path.is_empty() && Path::new(path).exists() {
            let content =
                fs::read_to_string(path).map_err(|e| format!("{}: {}", env_file_key, e))?;
            let line = content.lines().next().unwrap_or("").trim().to_string();
            if !line.is_empty() {
                return Ok(line);
            }
        }
    }
    Err(format!(
        "Set {} or {} (path to file with key)",
        env_key, env_file_key
    ))
}

/// Этап 5: буфер с секретом, залоченный в RAM (mlock), чтобы не уходил в swap. При Drop — munlock.
pub struct LockedSecret(Vec<u8>, bool);

impl LockedSecret {
    /// Создаёт копию байтов и по возможности вызывает mlock. При ошибке mlock буфер всё равно хранится (без lock).
    pub fn new(bytes: Vec<u8>) -> Self {
        let locked = if bytes.is_empty() {
            false
        } else {
            #[cfg(any(
                target_os = "linux",
                target_os = "android",
                target_os = "macos",
                target_os = "freebsd"
            ))]
            {
                let ptr = bytes.as_ptr() as *mut libc::c_void;
                let len = bytes.len();
                unsafe { libc::mlock(ptr, len) == 0 }
            }
            #[cfg(not(any(
                target_os = "linux",
                target_os = "android",
                target_os = "macos",
                target_os = "freebsd"
            )))]
            {
                let _ = bytes;
                false
            }
        };
        if !locked && !bytes.is_empty() {
            tracing::debug!(
                "Secret mlock not available or failed (non-fatal); secret may be swapped."
            );
        }
        Self(bytes, locked)
    }
}

impl Drop for LockedSecret {
    fn drop(&mut self) {
        if self.1 && !self.0.is_empty() {
            #[cfg(any(
                target_os = "linux",
                target_os = "android",
                target_os = "macos",
                target_os = "freebsd"
            ))]
            unsafe {
                let ptr = self.0.as_ptr() as *mut libc::c_void;
                let _ = libc::munlock(ptr, self.0.len());
            }
        }
    }
}

/// Загружает API key и secret только из окружения или из файлов; никогда из config.json.
/// Возвращает также LockedSecret — держите его в scope на время жизни процесса, чтобы копия секрета была в mlock и не попадала в swap.
/// На продакшене: передавайте ключи через env при старте или монтируйте файлы (BYBIT_API_KEY_FILE, BYBIT_SECRET_KEY_FILE).
pub fn load_bybit_credentials() -> Result<(String, String, LockedSecret), String> {
    let api_key = read_secret_from_env_or_file("BYBIT_API_KEY", "BYBIT_API_KEY_FILE")?;
    let secret = read_secret_from_env_or_file("BYBIT_SECRET_KEY", "BYBIT_SECRET_KEY_FILE")
        .or_else(|_| read_secret_from_env_or_file("BYBIT_API_SECRET", "BYBIT_SECRET_KEY_FILE"))?;
    let locked = LockedSecret::new(secret.as_bytes().to_vec());
    Ok((api_key, secret, locked))
}
