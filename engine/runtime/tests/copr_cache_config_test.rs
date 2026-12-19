//! Explicit coprocessor cache configuration validation without global state.

use anydb_runtime::{AnyDbConfig, config::CoprCacheCfg};

#[test]
fn copr_cache_config_is_validated_per_instance() {
  let default_cfg = AnyDbConfig::default();
  assert_eq!(default_cfg.copr_cache, CoprCacheCfg::DEFAULT);
  assert!(default_cfg.copr_cache.is_active());
  assert_eq!(default_cfg.copr_cache_cfg(), CoprCacheCfg::DEFAULT);

  let disabled = AnyDbConfig {
    copr_cache: CoprCacheCfg::DISABLED,
    ..AnyDbConfig::default()
  }
  .validate()
  .expect("a disabled cache is valid");
  assert!(!disabled.copr_cache_cfg().is_active());
  assert_eq!(disabled.copr_cache_cfg(), CoprCacheCfg::DISABLED);

  let custom = CoprCacheCfg {
    capacity_byte: 1024,
    max_result_byte: 512,
    max_range_cnt: 8,
    min_process_ms: 3,
  };
  let enabled = AnyDbConfig {
    copr_cache: custom,
    ..AnyDbConfig::default()
  }
  .validate()
  .expect("a bounded cache is valid");
  assert_eq!(enabled.copr_cache_cfg(), custom);
  // Validating another instance must not alter the first instance's config.
  assert_eq!(disabled.copr_cache_cfg(), CoprCacheCfg::DISABLED);

  let err = AnyDbConfig {
    copr_cache: CoprCacheCfg {
      capacity_byte: 1024,
      max_result_byte: 2048,
      ..custom
    },
    ..AnyDbConfig::default()
  }
  .validate()
  .expect_err("a result limit above capacity must be rejected");
  assert!(err.to_string().contains("copr_cache"));
  assert_eq!(disabled.copr_cache_cfg(), CoprCacheCfg::DISABLED);
  assert_eq!(enabled.copr_cache_cfg(), custom);

  let err = AnyDbConfig {
    copr_cache: CoprCacheCfg {
      capacity_byte: 1024,
      max_result_byte: 0,
      ..custom
    },
    ..AnyDbConfig::default()
  }
  .validate()
  .expect_err("an enabled cache needs a positive result limit");
  assert!(err.to_string().contains("copr_cache"));
  assert_eq!(disabled.copr_cache_cfg(), CoprCacheCfg::DISABLED);
  assert_eq!(enabled.copr_cache_cfg(), custom);
}
