//! P6-3: composite adverse-selection score (VPIN + print size + cancel rate).

use crate::config::Config;

/// Контекст Z-VPIN для входа: при `use_vpin_zscore` штраф по сырому VPIN не применяется; токсичность — по `z` и `σ_eff`.
#[derive(Clone, Copy, Debug)]
pub struct VpinZEntryContext {
    pub ts_ms: u64,
    pub z: f64,
    pub sigma_eff: f64,
    pub enough_z_samples: bool,
}

/// Composite score [0, 1]; выше — вероятнее информированный поток.
pub fn score(config: &Config, vpin: f64, trade_size_vs_median: f64, cancel_rate: f64) -> f64 {
    let w_v = config.adverse_selection_vpin_weight;
    let w_s = config.adverse_selection_size_weight;
    let w_c = config.adverse_selection_cancel_weight;
    let size_normalized = ((trade_size_vs_median - 1.0) / 4.0).clamp(0.0, 1.0);
    (w_v * vpin.clamp(0.0, 1.0) + w_s * size_normalized + w_c * cancel_rate.clamp(0.0, 1.0))
        .clamp(0.0, 1.0)
}

/// Score без вклада VPIN (для Z-режима: размер и cancel rate).
fn score_without_vpin(config: &Config, trade_size_vs_median: f64, cancel_rate: f64) -> f64 {
    let w_s = config.adverse_selection_size_weight;
    let w_c = config.adverse_selection_cancel_weight;
    let size_normalized = ((trade_size_vs_median - 1.0) / 4.0).clamp(0.0, 1.0);
    let denom = w_s + w_c;
    if denom <= 1e-12 {
        return 0.0;
    }
    ((w_s * size_normalized + w_c * cancel_rate.clamp(0.0, 1.0)) / denom).clamp(0.0, 1.0)
}

/// true = вход разрешён (score ниже порога).
pub fn allows_entry(
    config: &Config,
    vpin: f64,
    trade_size_vs_median: f64,
    cancel_rate: f64,
    vpin_z: Option<&VpinZEntryContext>,
) -> bool {
    if !config.adverse_selection_enabled {
        return true;
    }
    if config.app.sentinel.use_vpin_zscore {
        if let Some(ctx) = vpin_z {
            if ctx.enough_z_samples && ctx.z > ctx.sigma_eff {
                return false;
            }
            return score_without_vpin(config, trade_size_vs_median, cancel_rate)
                < config.adverse_selection_threshold;
        }
    }
    score(config, vpin, trade_size_vs_median, cancel_rate) < config.adverse_selection_threshold
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg_default() -> Config {
        let mut c = Config::default();
        c.adverse_selection_enabled = true;
        c.adverse_selection_vpin_weight = 0.4;
        c.adverse_selection_size_weight = 0.3;
        c.adverse_selection_cancel_weight = 0.3;
        c.adverse_selection_threshold = 0.6;
        c
    }

    #[test]
    fn clean_market_allows_entry() {
        let c = cfg_default();
        assert!(allows_entry(&c, 0.3, 1.0, 0.1, None));
    }

    #[test]
    fn high_vpin_blocks_entry() {
        let c = cfg_default();
        assert!(!allows_entry(&c, 1.0, 1.0, 1.0, None));
    }

    #[test]
    fn large_print_blocks_entry() {
        let c = cfg_default();
        assert!(!allows_entry(&c, 0.4, 5.0, 0.5, None));
    }

    #[test]
    fn score_calculation() {
        let c = cfg_default();
        let s = score(&c, 0.5, 1.0, 0.3);
        assert!((s - 0.29).abs() < 0.01);
    }

    #[test]
    fn z_mode_blocks_on_z_over_sigma_eff() {
        let mut c = cfg_default();
        c.app.sentinel.use_vpin_zscore = true;
        let ctx = VpinZEntryContext {
            ts_ms: 0,
            z: 2.5,
            sigma_eff: 2.0,
            enough_z_samples: true,
        };
        assert!(!allows_entry(&c, 0.1, 1.0, 0.0, Some(&ctx)));
    }

    #[test]
    fn z_mode_ignores_raw_vpin_in_score() {
        let mut c = cfg_default();
        c.app.sentinel.use_vpin_zscore = true;
        let ctx = VpinZEntryContext {
            ts_ms: 0,
            z: 0.5,
            sigma_eff: 2.0,
            enough_z_samples: true,
        };
        assert!(allows_entry(&c, 1.0, 1.0, 0.0, Some(&ctx)));
    }
}
