//! Configuration validation tests for `AnyDbConfig`.

use anydb_runtime_meta::{AnyDbConfig, Error as RuntimeError, SharedEngineCfg};
use hio_conn::TlsMode;

#[test]
fn validation_rejects_inverted_window_and_zero_core() {
  let err = AnyDbConfig {
    shared: SharedEngineCfg {
      worker_core_cnt: 0,
      ..SharedEngineCfg::default()
    },
    ..AnyDbConfig::default()
  }
  .validate()
  .expect_err("zero worker_core_cnt must fail validation");
  assert!(
    matches!(
      &err,
      RuntimeError::Config(msg) if msg.contains("worker_core_cnt must be at least one")
    ),
    "unexpected validation error: {err}"
  );

  let err = AnyDbConfig {
    shared: SharedEngineCfg {
      paging_min: 16,
      paging_max: 8,
      ..SharedEngineCfg::default()
    },
    ..AnyDbConfig::default()
  }
  .validate()
  .expect_err("inverted paging window must fail validation");
  assert!(
    matches!(
      &err,
      RuntimeError::Config(msg) if msg.contains("paging_min must not exceed paging_max")
    ),
    "unexpected validation error: {err}"
  );
}

#[test]
fn certificate_pair_does_not_enable_tls_mode() {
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
  assert!(
    matches!(
      &err,
      RuntimeError::Config(msg) if msg.contains("tls_cert and tls_key are required")
    ),
    "unexpected validation error: {err}"
  );
}
