//! Tests for shared engine configuration composition in `anydb_runtime_meta`.

use core::time::Duration;
use std::path::PathBuf;

use anydb_base::{AutoIdCfg, TimeoutCeiling};
use anydb_runtime_meta::{AnyDbConfig, NodePluginCfg, PgCryptoCfg, RetryCfg, SharedEngineCfg};
use hio_conn::TlsMode;

fn sample_shared() -> SharedEngineCfg {
  SharedEngineCfg {
    data_dir: Some(PathBuf::from("/var/lib/anydb/runtime")),
    peer_endpoint_li: vec![String::from("10.0.0.1:7000"), String::from("10.0.0.2:7000")],
    keyspace: String::from("runtime_custom"),
    node_id: Some(7),
    worker_core_cnt: 4,
    pin_cpu_li: vec![0, 2, 4],
    work_mem: 32 * 1024 * 1024,
    paging_min: 32,
    paging_max: 512,
    enable_rc_check_ts: false,
    backoff_cfg: RetryCfg {
      base_delay: Duration::from_millis(5),
      max_delay: Duration::from_millis(50),
      max_attempt: 3,
      jitter_pct: 10,
    },
    tls_cert: Some(PathBuf::from("/etc/anydb/runtime.crt")),
    tls_key: Some(PathBuf::from("/etc/anydb/runtime.key")),
    usage_flush_interval_ms: 5_000,
    usage_hourly_retention_day: 30,
    plugin: NodePluginCfg {
      pgcrypto: PgCryptoCfg::new(10, 200_000, 1_000_000),
    },
  }
}

fn take_shared(cfg: AnyDbConfig) -> SharedEngineCfg {
  cfg.shared
}

#[test]
fn shared_roundtrip_keeps_every_field() {
  let shared = sample_shared();
  let cfg = AnyDbConfig {
    shared: shared.clone(),
    default_org_timeout: TimeoutCeiling::strict_multi_org(),
    autoid: AutoIdCfg {
      max_entry: 16,
      ttl_ms: 5_000,
      min_step: 2,
      max_step: 128,
      max_step_i32: 64,
    },
    tls_mode: TlsMode::Disabled,
  };
  let validated = cfg.validate().expect("non-default config must validate");
  assert_eq!(validated.as_inner().shared, shared);
  assert_eq!(
    validated.as_inner().default_org_timeout,
    TimeoutCeiling::strict_multi_org()
  );
  assert_eq!(validated.as_inner().autoid.max_entry, 16);
  assert_eq!(validated.as_inner().tls_mode, TlsMode::Disabled);
  assert_eq!(validated.keyspace_prefix(), "runtime_custom");
  assert_eq!(validated.core_cnt(), 5);
  let inner = validated.into_inner();
  assert_eq!(inner.shared, shared);
}

#[test]
fn replacing_shared_preserves_exclusive_fields() {
  let mut cfg = AnyDbConfig {
    shared: sample_shared(),
    default_org_timeout: TimeoutCeiling::strict_multi_org(),
    autoid: AutoIdCfg {
      max_entry: 32,
      ttl_ms: 7_000,
      min_step: 3,
      max_step: 256,
      max_step_i32: 128,
    },
    tls_mode: TlsMode::Require,
  };
  let replacement = SharedEngineCfg {
    keyspace: String::from("runtime_replaced"),
    paging_min: 16,
    paging_max: 128,
    usage_flush_interval_ms: 3_000,
    ..SharedEngineCfg::default()
  };
  cfg.shared = replacement.clone();
  assert_eq!(cfg.shared, replacement);
  assert_eq!(cfg.default_org_timeout, TimeoutCeiling::strict_multi_org());
  assert_eq!(cfg.autoid.max_entry, 32);
  assert_eq!(cfg.autoid.ttl_ms, 7_000);
  assert_eq!(cfg.autoid.min_step, 3);
  assert_eq!(cfg.autoid.max_step, 256);
  assert_eq!(cfg.autoid.max_step_i32, 128);
  assert_eq!(cfg.tls_mode, TlsMode::Require);
}

#[test]
fn moving_config_does_not_clone_node_list_or_paths() {
  let cfg = AnyDbConfig {
    shared: sample_shared(),
    ..AnyDbConfig::default()
  };
  let peer_ptr = cfg.shared.peer_endpoint_li.as_ptr();
  let keyspace_ptr = cfg.shared.keyspace.as_ptr();
  let dir_ptr = cfg
    .shared
    .data_dir
    .as_ref()
    .expect("data_dir")
    .as_os_str()
    .as_encoded_bytes()
    .as_ptr();
  let cert_ptr = cfg
    .shared
    .tls_cert
    .as_ref()
    .expect("tls_cert")
    .as_os_str()
    .as_encoded_bytes()
    .as_ptr();
  let key_ptr = cfg
    .shared
    .tls_key
    .as_ref()
    .expect("tls_key")
    .as_os_str()
    .as_encoded_bytes()
    .as_ptr();
  let moved = take_shared(cfg);
  assert_eq!(moved.peer_endpoint_li.as_ptr(), peer_ptr);
  assert_eq!(moved.keyspace.as_ptr(), keyspace_ptr);
  assert_eq!(
    moved
      .data_dir
      .as_ref()
      .expect("data_dir")
      .as_os_str()
      .as_encoded_bytes()
      .as_ptr(),
    dir_ptr
  );
  assert_eq!(
    moved
      .tls_cert
      .as_ref()
      .expect("tls_cert")
      .as_os_str()
      .as_encoded_bytes()
      .as_ptr(),
    cert_ptr
  );
  assert_eq!(
    moved
      .tls_key
      .as_ref()
      .expect("tls_key")
      .as_os_str()
      .as_encoded_bytes()
      .as_ptr(),
    key_ptr
  );
}
