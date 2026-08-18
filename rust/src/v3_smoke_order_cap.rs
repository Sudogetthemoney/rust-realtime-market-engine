//! Smoke-test only: cap on successfully sent `MomentumV3LimitPullback` commands via env
//! `V3_SMOKE_MAX_ORDER_COMMANDS`. Production hosts should leave this unset.

use std::sync::OnceLock;

/// Parse `V3_SMOKE_MAX_ORDER_COMMANDS` value: trim ASCII whitespace; empty / zero / invalid => off.
#[inline]
pub(crate) fn parse_v3_smoke_max_order_commands(raw: Option<&str>) -> Option<usize> {
    let s = raw?.trim();
    if s.is_empty() {
        return None;
    }
    match s.parse::<usize>() {
        Ok(0) => None,
        Ok(n) => Some(n),
        Err(_) => None,
    }
}

#[inline]
fn smoke_cap_ignored_reason(raw: &str) -> &'static str {
    let t = raw.trim();
    if t.is_empty() {
        "empty"
    } else if t.parse::<usize>() == Ok(0) {
        "zero"
    } else {
        "invalid"
    }
}

static CAP_CACHE: OnceLock<Option<usize>> = OnceLock::new();
static CAP_LOG_ONCE: OnceLock<()> = OnceLock::new();

/// Smoke cap: `Some(n)` only when env is set to a positive integer after trim. Otherwise `None`.
/// Logs at most once per process: `[V3_SMOKE_ORDER_CAP_ACTIVE]` or `[V3_SMOKE_ORDER_CAP_IGNORED]`.
#[inline]
pub(crate) fn v3_smoke_max_order_commands_cap() -> Option<usize> {
    *CAP_CACHE.get_or_init(|| {
        let env = std::env::var("V3_SMOKE_MAX_ORDER_COMMANDS");
        let cap = match &env {
            Err(_) => None,
            Ok(s) => parse_v3_smoke_max_order_commands(Some(s.as_str())),
        };
        CAP_LOG_ONCE.get_or_init(|| {
            match &env {
                Err(_) => {}
                Ok(raw) => {
                    if let Some(n) = parse_v3_smoke_max_order_commands(Some(raw.as_str())) {
                        tracing::info!(
                            target: "strategy",
                            "[V3_SMOKE_ORDER_CAP_ACTIVE] env=V3_SMOKE_MAX_ORDER_COMMANDS cap={} scope=MomentumV3LimitPullback warning=smoke_only_not_for_production",
                            n
                        );
                    } else {
                        tracing::warn!(
                            target: "strategy",
                            "[V3_SMOKE_ORDER_CAP_IGNORED] env=V3_SMOKE_MAX_ORDER_COMMANDS raw={} reason={} cap=off",
                            raw,
                            smoke_cap_ignored_reason(raw)
                        );
                    }
                }
            }
        });
        cap
    })
}

#[cfg(test)]
mod v3_smoke_cap_tests {
    use super::parse_v3_smoke_max_order_commands;

    #[test]
    fn parse_unset_is_off() {
        assert_eq!(parse_v3_smoke_max_order_commands(None), None);
    }

    #[test]
    fn parse_empty_is_off() {
        assert_eq!(parse_v3_smoke_max_order_commands(Some("")), None);
        assert_eq!(parse_v3_smoke_max_order_commands(Some("   ")), None);
    }

    #[test]
    fn parse_zero_is_off() {
        assert_eq!(parse_v3_smoke_max_order_commands(Some("0")), None);
        assert_eq!(parse_v3_smoke_max_order_commands(Some(" 0 ")), None);
    }

    #[test]
    fn parse_negative_is_off() {
        assert_eq!(parse_v3_smoke_max_order_commands(Some("-1")), None);
    }

    #[test]
    fn parse_non_numeric_is_off() {
        assert_eq!(parse_v3_smoke_max_order_commands(Some("abc")), None);
        assert_eq!(parse_v3_smoke_max_order_commands(Some("1x")), None);
    }

    #[test]
    fn parse_positive_is_active() {
        assert_eq!(parse_v3_smoke_max_order_commands(Some("1")), Some(1));
        assert_eq!(parse_v3_smoke_max_order_commands(Some("5")), Some(5));
    }

    #[test]
    fn parse_whitespace_positive_trims_to_active() {
        assert_eq!(parse_v3_smoke_max_order_commands(Some(" 2 ")), Some(2));
    }
}
