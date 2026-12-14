//! Typestate configuration, TLS policy and removed dead fields.

use anydb_kv::RetryCfg;
use anydb_net::TlsMode;
use anydb_runtime::{AnyDbConfig, TlsPolicy};

#[test]
fn validated_config_proves_its_invariants_and_derives_tls_policy() {
  let cfg = AnyDbConfig::default()
    .validate()
    .expect("default configuration is valid");
  assert_eq!(cfg.tls_policy(), &TlsPolicy::Disabled);
  assert_eq!(cfg.tls_policy().mode(), TlsMode::Disabled);
  assert_eq!(cfg.keyspace_prefix(), "anydb");
  assert_eq!(cfg.core_cnt(), 2);
  assert_eq!(cfg.as_inner().worker_core_cnt, 1);
  assert_eq!(cfg.into_inner().keyspace, "anydb");
}

#[test]
fn enabled_tls_requires_a_complete_pair() {
  let err = AnyDbConfig {
    tls_mode: TlsMode::Require,
    ..AnyDbConfig::default()
  }
  .validate()
  .expect_err("TLS without a certificate pair must be rejected");
  assert!(err.to_string().contains("tls_cert"));

  let policy = AnyDbConfig {
    tls_mode: TlsMode::Require,
    tls_cert: Some("server.crt".into()),
    tls_key: Some("server.key".into()),
    ..AnyDbConfig::default()
  }
  .validate()
  .expect("complete pair is valid")
  .tls_policy()
  .clone();
  assert!(policy.is_enabled());
  assert_eq!(policy.mode(), TlsMode::Require);
  match policy {
    TlsPolicy::Enabled { cert, key, .. } => {
      assert_eq!(cert.to_string_lossy(), "server.crt");
      assert_eq!(key.to_string_lossy(), "server.key");
    }
    TlsPolicy::Disabled => panic!("expected an enabled policy"),
  }
}

#[test]
fn certificate_pair_without_tls_mode_stays_plaintext() {
  let cfg = AnyDbConfig {
    tls_cert: Some("server.crt".into()),
    tls_key: Some("server.key".into()),
    ..AnyDbConfig::default()
  }
  .validate()
  .expect("certificate pair is valid");
  assert_eq!(cfg.tls_policy(), &TlsPolicy::Disabled);
}

#[test]
fn cold_store_configuration_was_removed() {
  // The dead cold-tier placeholder had no runtime consumer. The config source
  // must not reintroduce either the type or its field.
  let config = include_str!("../src/config.rs");
  let lib = include_str!("../src/lib.rs");
  assert!(!config.contains("ColdStoreCfg"));
  assert!(!config.contains("cold_store"));
  assert!(!lib.contains("ColdStoreCfg"));
}

#[test]
fn backoff_is_the_shared_tikv_retry_policy() {
  let cfg = AnyDbConfig::default();
  // The runtime no longer owns a parallel backoff type: the field is the TiKV
  // retry policy, so a reconnect and a request retry share one schedule.
  let retry: anydb_kv::RetryCfg = cfg.backoff_cfg;
  assert_eq!(retry, RetryCfg::default());
}
