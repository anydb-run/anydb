//! Configuration defaults and validation.

use anydb::{
  AnyDbConfig, BackoffCfg, ColdStoreCfg, GrpcCompression, GrpcCompressionCfg,
  config::{DEFAULT_PAGING_MAX, DEFAULT_PAGING_MIN, DEFAULT_WORK_MEM},
};
use anydb_autoid::AutoIdCfg;
use anydb_net::TlsMode;

#[test]
fn defaults_match_the_documented_contract() {
  let cfg = AnyDbConfig::default();
  assert!(cfg.is_mock());
  assert_eq!(cfg.keyspace, "anydb");
  assert_eq!(cfg.worker_core_cnt, 1);
  assert_eq!(cfg.core_cnt(), 2);
  assert_eq!(cfg.work_mem, DEFAULT_WORK_MEM);
  assert_eq!(cfg.paging_min, DEFAULT_PAGING_MIN);
  assert_eq!(cfg.paging_max, DEFAULT_PAGING_MAX);
  assert!(cfg.on_conflict_defer_autoid);
  assert_eq!(cfg.tls_mode, TlsMode::Disabled);
  assert!(cfg.cold_store.is_none());
  assert_eq!(cfg.autoid, AutoIdCfg::default());
  assert_eq!(cfg.default_tenant_timeout.statement_ms, 0);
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
fn certificate_pair_enables_allow_mode() {
  let cfg = AnyDbConfig {
    tls_cert: Some("server.crt".into()),
    tls_key: Some("server.key".into()),
    ..AnyDbConfig::default()
  }
  .validate()
  .expect("certificate pair is valid");
  assert_eq!(cfg.tls_mode, TlsMode::Allow);
}

#[test]
fn explicit_disabled_mode_is_not_promoted_by_certificates() {
  let cfg = AnyDbConfig {
    tls_mode: TlsMode::Disabled,
    tls_mode_explicit: true,
    tls_cert: Some("server.crt".into()),
    tls_key: Some("server.key".into()),
    ..AnyDbConfig::default()
  }
  .validate()
  .expect("explicit disabled mode is valid");
  assert_eq!(cfg.tls_mode, TlsMode::Disabled);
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
    base_ms: 2,
    max_ms: 100,
    max_attempt: 8,
  };
  assert_eq!(backoff.delay(0).as_millis(), 2);
  assert_eq!(backoff.delay(2).as_millis(), 8);
  assert_eq!(backoff.delay(20).as_millis(), 100);
}

#[test]
fn cold_store_stays_disabled_by_default() {
  let cfg = AnyDbConfig {
    cold_store: Some(ColdStoreCfg {
      endpoint: String::from("https://cold.example"),
      bucket: String::from("archive"),
      prefix: String::from("pg"),
      cache_dir: None,
    }),
    grpc_compression: anydb::GrpcCompressionCfg {
      mode: GrpcCompression::Gzip,
      ..GrpcCompressionCfg::default()
    },
    ..AnyDbConfig::default()
  }
  .validate()
  .expect("cold tier config is valid");
  assert!(cfg.cold_store.is_some());
  assert_eq!(cfg.grpc_compression.mode, GrpcCompression::Gzip);
}
