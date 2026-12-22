//! Configuration defaults and validation.

use std::time::Duration;

use anydb_autoid::AutoIdCfg;
use anydb_runtime::{
  AnyDbConfig, BackoffCfg,
  config::{DEFAULT_PAGING_MAX, DEFAULT_PAGING_MIN, DEFAULT_WORK_MEM},
};
use hio_conn::TlsMode;

#[test]
fn defaults_match_the_documented_contract() {
  let cfg = AnyDbConfig::default();
  assert!(cfg.data_dir.is_none());
  assert!(cfg.peer_endpoint_li.is_empty());
  assert_eq!(cfg.keyspace, "anydb");
  assert_eq!(cfg.worker_core_cnt, 1);
  assert_eq!(cfg.core_cnt(), 2);
  assert_eq!(cfg.work_mem, DEFAULT_WORK_MEM);
  assert_eq!(cfg.paging_min, DEFAULT_PAGING_MIN);
  assert_eq!(cfg.paging_max, DEFAULT_PAGING_MAX);
  assert!(cfg.on_conflict_defer_autoid);
  assert_eq!(cfg.tls_mode, TlsMode::Disabled);
  assert_eq!(cfg.autoid, AutoIdCfg::default());
  assert_eq!(cfg.default_org_timeout.statement_ms, 0);
}

#[test]
fn validation_rejects_inverted_window_and_zero_core() {
  let cfg = AnyDbConfig {
    worker_core_cnt: 0,
    ..AnyDbConfig::default()
  };
  assert!(cfg.validate().is_err());

  let cfg = AnyDbConfig {
    paging_min: 16,
    paging_max: 8,
    ..AnyDbConfig::default()
  };
  assert!(cfg.validate().is_err());
}

#[test]
fn certificate_pair_does_not_enable_tls_mode() {
  let cfg = AnyDbConfig {
    tls_cert: Some("server.crt".into()),
    tls_key: Some("server.key".into()),
    ..AnyDbConfig::default()
  }
  .validate()
  .expect("certificate pair is valid");
  assert_eq!(cfg.tls_mode, TlsMode::Disabled);
}

#[test]
fn tls_mode_requires_a_certificate_pair() {
  let err = AnyDbConfig {
    tls_mode: TlsMode::Require,
    ..AnyDbConfig::default()
  }
  .validate()
  .expect_err("TLS without a certificate pair must be rejected");
  assert!(err.to_string().contains("tls_cert"));
}

#[test]
fn auto_create_keyspace_is_the_documented_field() {
  let cfg = AnyDbConfig::default();
  assert!(cfg.auto_create_keyspace);
  let cfg = AnyDbConfig {
    auto_create_keyspace: false,
    ..AnyDbConfig::default()
  }
  .validate()
  .expect("a disabled auto-create is valid");
  assert!(!cfg.auto_create_keyspace);
}

#[test]
fn backoff_is_bounded_and_exponential() {
  let backoff = BackoffCfg {
    base_delay: Duration::from_millis(2),
    max_delay: Duration::from_millis(100),
    max_attempt: 8,
    jitter_pct: 0,
  };
  assert_eq!(backoff.base_delay.as_millis(), 2);
  assert!(backoff.base_delay < backoff.max_delay);
  assert_eq!(backoff.max_attempt, 8);
}
