//! Typestate configuration, TLS, and retry policy.

use core::time::Duration;

use anydb_runtime::{AnyDbConfig, RetryCfg, SharedEngineCfg, TlsPolicy};
use hio_conn::TlsMode;

#[test]
fn validated_config_proves_its_invariants_and_derives_tls_policy() {
  let cfg = AnyDbConfig::default()
    .validate()
    .expect("default configuration is valid");
  assert_eq!(cfg.tls_policy(), &TlsPolicy::Disabled);
  assert_eq!(cfg.tls_policy().mode(), TlsMode::Disabled);
  assert_eq!(cfg.keyspace_prefix(), "anydb");
  assert_eq!(cfg.core_cnt(), 2);
  assert_eq!(cfg.as_inner().shared.worker_core_cnt, 1);
  assert!(cfg.shared.peer_endpoint_li.is_empty());
  assert!(cfg.shared.data_dir.is_none());
  assert_eq!(cfg.into_inner().shared.keyspace, "anydb");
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
    shared: SharedEngineCfg {
      tls_cert: Some("server.crt".into()),
      tls_key: Some("server.key".into()),
      ..SharedEngineCfg::default()
    },
    tls_mode: TlsMode::Require,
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
    shared: SharedEngineCfg {
      tls_cert: Some("server.crt".into()),
      tls_key: Some("server.key".into()),
      ..SharedEngineCfg::default()
    },
    ..AnyDbConfig::default()
  }
  .validate()
  .expect("certificate pair is valid");
  assert_eq!(cfg.tls_policy(), &TlsPolicy::Disabled);
}

#[test]
fn backoff_is_the_shared_retry_policy() {
  let cfg = AnyDbConfig::default();
  let retry: RetryCfg = cfg.shared.backoff_cfg;
  assert_eq!(retry, RetryCfg::default());

  let err = AnyDbConfig {
    shared: SharedEngineCfg {
      backoff_cfg: RetryCfg {
        base_delay: Duration::from_millis(200),
        max_delay: Duration::from_millis(10),
        ..RetryCfg::default()
      },
      ..SharedEngineCfg::default()
    },
    ..AnyDbConfig::default()
  }
  .validate()
  .expect_err("inverted backoff window must be rejected");
  assert!(err.to_string().contains("backoff_cfg"));
}
