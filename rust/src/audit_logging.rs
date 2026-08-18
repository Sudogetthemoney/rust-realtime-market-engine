//! Multi-sink audit logging: stderr + rolling `sentinel.*` + rolling `alerts.*` (target `alerts` only).
//! Ротация **ежедневно** (`tracing_appender::rolling`, префикс файла `sentinel` / `alerts` → `sentinel.yyyy-MM-dd`).
//! Старый монолитный `sentinel.log` больше не пишется; при необходимости удалите вручную после обновления.
//! Путь каталога: `SENTINEL_LOG_DIR` (если не задан: `/app/data` при существующей директории, иначе `.`).

use std::fs::OpenOptions;
use std::io;
use std::path::PathBuf;
use tracing_appender::non_blocking::WorkerGuard;
use tracing_appender::rolling::{RollingFileAppender, Rotation};
use tracing_subscriber::filter::{EnvFilter, FilterExt, FilterFn, LevelFilter};
use tracing_subscriber::layer::{Layer as _, SubscriberExt};
use tracing_subscriber::util::SubscriberInitExt;

/// Удерживает worker guard'ы appender'ов — при drop буферы сбрасываются.
pub struct FileLogGuards {
    pub _sentinel: WorkerGuard,
    pub _alerts: WorkerGuard,
}

fn build_env_filter() -> Result<EnvFilter, tracing_subscriber::filter::ParseError> {
    let mut f = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    // Явные target'ы: в коде много `tracing::info!(target: "strategy", …)` и `target: "alerts"`;
    // они НЕ матчятся на `neuro_surgeon_core=…` (это не префикс module path).
    for d in [
        "neuro_surgeon_core=info",
        "neuro_surgeon_bybit=info",
        "strategy=info",
        "alerts=warn",
    ] {
        f = f.add_directive(d.parse()?);
    }
    Ok(f)
}

/// Инициализирует tracing: stderr (как раньше у `fmt::init`), `sentinel.log` (все события по фильтру), `alerts.log` (только target=alerts).
fn default_sentinel_log_dir() -> String {
    std::env::var("SENTINEL_LOG_DIR").unwrap_or_else(|_| {
        let app_data = std::path::Path::new("/app/data");
        if app_data.is_dir() {
            "/app/data".to_string()
        } else {
            ".".to_string()
        }
    })
}

pub fn init_tracing_with_file_sinks(
) -> Result<FileLogGuards, Box<dyn std::error::Error + Send + Sync>> {
    let log_dir = default_sentinel_log_dir();
    let dir = PathBuf::from(&log_dir);
    std::fs::create_dir_all(&dir)?;

    // Ежедневная ротация: один файл на сутки, без бесконечного роста одного `sentinel.log`.
    let sentinel_file = RollingFileAppender::new(Rotation::DAILY, &dir, "sentinel");
    let alerts_file = RollingFileAppender::new(Rotation::DAILY, &dir, "alerts");

    let (sentinel_nb, sentinel_guard) = tracing_appender::non_blocking(sentinel_file);
    let (alerts_nb, alerts_guard) = tracing_appender::non_blocking(alerts_file);

    let env_filter = build_env_filter()?;
    let env_stderr = env_filter.clone();
    let env_sentinel = env_filter;

    // В файл alerts — только target=alerts и уровень ≥ WARN (без INFO-спама вроде старых MOMENTUM_V2_SKIP).
    let alerts_only = FilterFn::new(|meta: &tracing::Metadata<'_>| meta.target() == "alerts")
        .and(LevelFilter::WARN);

    tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(std::io::stderr)
                .with_filter(env_stderr),
        )
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(sentinel_nb)
                .with_filter(env_sentinel),
        )
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(alerts_nb)
                .with_filter(alerts_only),
        )
        .init();

    Ok(FileLogGuards {
        _sentinel: sentinel_guard,
        _alerts: alerts_guard,
    })
}

/// Путь к каталогу логов (для документации / тестов).
pub fn resolved_log_dir() -> PathBuf {
    PathBuf::from(default_sentinel_log_dir())
}

/// Совместимость: открыть файлы без подключения к tracing (устарело — используйте init_tracing_with_file_sinks).
pub fn init_multi_sink() -> Result<(std::fs::File, std::fs::File), io::Error> {
    let dir = resolved_log_dir();
    let _ = std::fs::create_dir_all(&dir);
    let sentinel_path = dir.join("sentinel.log");
    let alerts_path = dir.join("alerts.log");
    let sentinel = OpenOptions::new()
        .create(true)
        .append(true)
        .open(sentinel_path)?;
    let alerts = OpenOptions::new()
        .create(true)
        .append(true)
        .open(alerts_path)?;
    Ok((sentinel, alerts))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolved_log_dir_default_relative() {
        // без env — относительный путь
        let _ = resolved_log_dir();
    }

    #[test]
    fn sentinel_path_join() {
        let p = std::path::Path::new("logs").join("sentinel.log");
        assert!(p.file_name().unwrap() == "sentinel.log");
    }
}
