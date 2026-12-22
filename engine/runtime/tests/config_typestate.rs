//! Typestate configuration, TLS, resource group, and retry policy.

use core::time::Duration;

use anydb_runtime::{
  AnyDbConfig, BackoffCfg, RetryCfg, TlsPolicy, TrafficClass,
  config::{
    DEFAULT_RESOURCE_GROUP_INTERNAL_BG, DEFAULT_RESOURCE_GROUP_OLAP_BATCH,
    DEFAULT_RESOURCE_GROUP_OLTP_HIGH, DEFAULT_RESOURCE_GROUP_THROTTLED,
  },
  runtime::validate_resource_groups,
};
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
  assert_eq!(cfg.as_inner().worker_core_cnt, 1);
  assert!(cfg.peer_endpoint_li.is_empty());
  assert!(cfg.data_dir.is_none());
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
fn backoff_is_the_shared_retry_policy() {
  let cfg = AnyDbConfig::default();
  let retry: RetryCfg = cfg.backoff_cfg;
  assert_eq!(retry, RetryCfg::default());

  let err = AnyDbConfig {
    backoff_cfg: BackoffCfg {
      base_delay: Duration::from_millis(200),
      max_delay: Duration::from_millis(10),
      ..BackoffCfg::default()
    },
    ..AnyDbConfig::default()
  }
  .validate()
  .expect_err("inverted backoff window must be rejected");
  assert!(err.to_string().contains("backoff_cfg"));
}

#[test]
fn resource_groups_must_be_dedicated_and_distinct() {
  for (external, internal) in [
    ("", "anydb_internal"),
    ("anydb_external", "   "),
    ("default", "anydb_internal"),
    ("anydb_external", "default"),
    ("anydb_shared", "anydb_shared"),
  ] {
    let raw = AnyDbConfig {
      resource_group_external: external.to_owned(),
      resource_group_internal: internal.to_owned(),
      ..AnyDbConfig::default()
    };
    assert!(validate_resource_groups(&raw).is_err());
    let err = raw
      .validate()
      .expect_err("an unusable resource group configuration must be rejected");
    assert!(
      err.to_string().contains("resource_group"),
      "the rejection must name the offending fields, got {err}"
    );
  }
}

#[test]
fn validated_resource_group_policy_maps_traffic_classes() {
  let cfg = AnyDbConfig {
    resource_group_external: " ext_group ".into(),
    resource_group_internal: " int_group ".into(),
    ..AnyDbConfig::default()
  }
  .validate()
  .expect("dedicated groups are valid");
  let policy = cfg.resource_groups();
  assert_eq!(policy.external(), "ext_group");
  assert_eq!(policy.internal(), "int_group");
  assert_eq!(policy.group(TrafficClass::External), "ext_group");
  assert_eq!(policy.group(TrafficClass::Internal), "int_group");
  assert_eq!(policy.oltp_high(), DEFAULT_RESOURCE_GROUP_OLTP_HIGH);
  assert_eq!(policy.oltp_std(), "ext_group");
  assert_eq!(policy.olap_batch(), DEFAULT_RESOURCE_GROUP_OLAP_BATCH);
  assert_eq!(policy.throttled(), DEFAULT_RESOURCE_GROUP_THROTTLED);
  assert_eq!(policy.internal_meta(), "int_group");
  assert_eq!(policy.internal_bg(), DEFAULT_RESOURCE_GROUP_INTERNAL_BG);
  assert_eq!(
    policy.group(TrafficClass::OltpHigh),
    DEFAULT_RESOURCE_GROUP_OLTP_HIGH
  );
  assert_eq!(
    policy.group(TrafficClass::OlapBatch),
    DEFAULT_RESOURCE_GROUP_OLAP_BATCH
  );
  assert_eq!(
    policy.group(TrafficClass::InternalBg),
    DEFAULT_RESOURCE_GROUP_INTERNAL_BG
  );
  assert_eq!(cfg.as_inner().resource_group_external, "ext_group");
  assert_eq!(cfg.as_inner().resource_group_internal, "int_group");
}

#[test]
fn layered_resource_groups_must_be_distinct() {
  let err = AnyDbConfig {
    resource_group_olap_batch: "anydb_external".into(),
    ..AnyDbConfig::default()
  }
  .validate()
  .expect_err("duplicate layered group must be rejected");
  assert!(err.to_string().contains("resource_group_olap_batch"));
}
