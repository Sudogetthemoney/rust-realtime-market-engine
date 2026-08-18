//! Sentinel 3.0: Toxic Flow Exit — немедленный выход при резком противодействии стакана.
//! OBI проверяется за последние window_ms (история значений). Без аллокации — один проход.

use std::collections::VecDeque;

/// (obi_value, ts_ms) — снимки OBI во времени.
/// Для лонга: если любой OBI в окне < threshold_long → true (выход).
/// Для шорта: если любой OBI в окне > threshold_short → true (выход).
#[inline(always)]
pub fn check_toxic_flow(
    obi_history: &VecDeque<(f64, u64)>,
    now_ms: u64,
    window_ms: u64,
    direction_long: bool,
    threshold_long: f64,
    threshold_short: f64,
) -> bool {
    let cutoff = now_ms.saturating_sub(window_ms);
    if direction_long {
        obi_history
            .iter()
            .filter(|(_, ts)| *ts >= cutoff)
            .any(|(obi, _)| *obi < threshold_long)
    } else {
        obi_history
            .iter()
            .filter(|(_, ts)| *ts >= cutoff)
            .any(|(obi, _)| *obi > threshold_short)
    }
}

/// Fix 1 experiment (см. `sentinel.momentum_v2_disable_toxic_until_tp0`):
/// чистая функция-гейт для TOXIC_FLOW поверх уже вычисленного `raw_toxic`.
///
/// Возвращает **итоговое** решение «закрыть по TOXIC_FLOW?». Не зависит от среды,
/// детерминирована, удобна для unit-тестов.
///
/// Правила:
/// - если `raw_toxic == false` → `false` (нечего подавлять, выхода и так нет);
/// - если стратегия == `MOMENTUM_V2` **и** `disable_until_tp0 == true` **и**
///   `tp0_hit == false` → `false` (pre-TP0 suppression — ядро Fix 1);
/// - если стратегия == `MOMENTUM_V2` **и** `disable_after_tp0 == true` **и**
///   `tp0_hit == true` → `false` (существующее поведение, не трогаем);
/// - иначе → `raw_toxic`.
#[inline]
pub fn should_emit_toxic_exit(
    strategy: &str,
    raw_toxic: bool,
    tp0_hit: bool,
    disable_until_tp0: bool,
    disable_after_tp0: bool,
) -> bool {
    if !raw_toxic {
        return false;
    }
    if strategy == "MOMENTUM_V2" {
        if disable_until_tp0 && !tp0_hit {
            return false;
        }
        if disable_after_tp0 && tp0_hit {
            return false;
        }
    }
    true
}

/// Сопутствующий предикат: именно pre-TP0 suppression сработал (для логирования).
#[inline]
pub fn is_momentum_v2_pre_tp0_suppression(
    strategy: &str,
    raw_toxic: bool,
    tp0_hit: bool,
    disable_until_tp0: bool,
) -> bool {
    raw_toxic && strategy == "MOMENTUM_V2" && disable_until_tp0 && !tp0_hit
}

#[cfg(test)]
mod fix1_tests {
    use super::*;

    #[test]
    fn momentum_v2_flag_true_pre_tp0_raw_true_suppresses() {
        assert!(!should_emit_toxic_exit(
            "MOMENTUM_V2",
            true,
            false,
            true,
            false
        ));
        assert!(is_momentum_v2_pre_tp0_suppression(
            "MOMENTUM_V2",
            true,
            false,
            true
        ));
    }

    #[test]
    fn momentum_v2_flag_true_tp0_hit_raw_true_allows_toxic() {
        assert!(should_emit_toxic_exit(
            "MOMENTUM_V2",
            true,
            true,
            true,
            false
        ));
        assert!(!is_momentum_v2_pre_tp0_suppression(
            "MOMENTUM_V2",
            true,
            true,
            true
        ));
    }

    #[test]
    fn momentum_v2_flag_false_preserves_old_behavior() {
        assert!(should_emit_toxic_exit(
            "MOMENTUM_V2",
            true,
            false,
            false,
            false
        ));
        assert!(should_emit_toxic_exit(
            "MOMENTUM_V2",
            true,
            true,
            false,
            false
        ));
    }

    #[test]
    fn non_momentum_v2_never_suppressed_by_fix1() {
        assert!(should_emit_toxic_exit("VACUUM", true, false, true, true));
        assert!(should_emit_toxic_exit(
            "ABSORPTION",
            true,
            false,
            true,
            true
        ));
        assert!(should_emit_toxic_exit(
            "PREDICTIVE_FLASH",
            true,
            false,
            true,
            true
        ));
        assert!(!is_momentum_v2_pre_tp0_suppression(
            "VACUUM", true, false, true
        ));
    }

    #[test]
    fn raw_false_never_emits_even_with_flag_off() {
        assert!(!should_emit_toxic_exit(
            "MOMENTUM_V2",
            false,
            false,
            true,
            false
        ));
        assert!(!should_emit_toxic_exit(
            "MOMENTUM_V2",
            false,
            true,
            false,
            false
        ));
        assert!(!should_emit_toxic_exit(
            "VACUUM", false, false, false, false
        ));
    }

    #[test]
    fn after_tp0_flag_still_works_independently() {
        // MOMENTUM_V2 + disable_after_tp0=true + tp0 hit: подавлено (legacy-поведение).
        assert!(!should_emit_toxic_exit(
            "MOMENTUM_V2",
            true,
            true,
            false,
            true
        ));
        // Оба флага включены: до TP0 — pre-TP0 suppression; после — after-TP0 suppression.
        assert!(!should_emit_toxic_exit(
            "MOMENTUM_V2",
            true,
            false,
            true,
            true
        ));
        assert!(!should_emit_toxic_exit(
            "MOMENTUM_V2",
            true,
            true,
            true,
            true
        ));
    }

    #[test]
    fn config_deserialization_defaults_until_tp0_true() {
        let json = r#"{}"#;
        let parsed: SentinelMini =
            serde_json::from_str(json).expect("empty object should deserialize with defaults");
        assert!(
            parsed.momentum_v2_disable_toxic_until_tp0,
            "default for momentum_v2_disable_toxic_until_tp0 must be true"
        );
    }

    /// Минимальный макет серде-структуры, чтобы проверить «поле отсутствует в JSON → default = true».
    /// Мы не тащим весь `SentinelConfig`, чтобы тест остался быстрым и локальным.
    #[derive(serde::Deserialize)]
    struct SentinelMini {
        #[serde(default = "crate::config::default_true")]
        momentum_v2_disable_toxic_until_tp0: bool,
    }
}
