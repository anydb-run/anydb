//! Tests for shared engine configuration composition in `anydb_pg_engine`.

use core::time::Duration;
use std::{net::SocketAddr, path::PathBuf};

use anydb_base::{AutoIdCfg, OrgId, TimeoutCeiling};
use anydb_pg_engine::{
  AnyDbConfig,
  config::{NodePluginCfg, PgCryptoCfg, RetryCfg, SharedEngineCfg},
};
use anydb_usage::TenantQuotaPolicy;
use hio_conn::TlsMode;

fn sample_shared() -> SharedEngineCfg {
  SharedEngineCfg {
    data_dir: Some(PathBuf::from("/var/lib/anydb/pg")),
    peer_endpoint_li: vec![String::from("10.0.1.1:7000"), String::from("10.0.1.2:7000")],
    keyspace: String::from("pg_custom"),
    node_id: Some(9),
    worker_core_cnt: 6,
    pin_cpu_li: vec![1, 3, 5, 7],
    work_mem: 48 * 1024 * 1024,
    paging_min: 48,
    paging_max: 768,
    enable_rc_check_ts: false,
    backoff_cfg: RetryCfg {
      base_delay: Duration::from_millis(4),
      max_delay: Duration::from_millis(40),
      max_attempt: 5,
      jitter_pct: 15,
    },
    tls_cert: Some(PathBuf::from("/etc/anydb/pg.crt")),
    tls_key: Some(PathBuf::from("/etc/anydb/pg.key")),
    usage_flush_interval_ms: 9_000,
    usage_hourly_retention_day: 45,
    plugin: NodePluginCfg {
      pgcrypto: PgCryptoCfg::new(9, 150_000, 2_000_000),
    },
  }
}

fn sample_cfg(shared: SharedEngineCfg) -> AnyDbConfig {
  AnyDbConfig {
    shared,
    resource_group_external: String::from("ext_rg"),
    resource_group_oltp_high: String::from("oltp_rg"),
    resource_group_olap_batch: String::from("olap_rg"),
    resource_group_throttled: String::from("throttled_rg"),
    resource_group_internal: String::from("internal_rg"),
    resource_group_internal_bg: String::from("internal_bg_rg"),
    default_org_timeout: TimeoutCeiling::strict_multi_org(),
    autoid: AutoIdCfg {
      max_entry: 24,
      ttl_ms: 6_000,
      min_step: 2,
      max_step: 96,
      max_step_i32: 48,
    },
    on_conflict_defer_autoid: false,
    tls_mode: TlsMode::Require,
    plain_listen: Some("[::1]:5432".parse::<SocketAddr>().expect("plain addr")),
    tls_listen: Some("127.0.0.1:5433".parse::<SocketAddr>().expect("tls addr")),
    org_cache_max_entry_cnt: 64,
    org_cache_max_byte_cnt: 8 * 1024 * 1024,
    advisory_renew_interval_ms: 12_000,
    tenant_quota_li: vec![TenantQuotaPolicy {
      tenant_id: OrgId::new(7),
      hard_byte_limit: 1_024,
    }],
  }
}

fn take_shared(cfg: AnyDbConfig) -> SharedEngineCfg {
  cfg.shared
}

#[test]
fn shared_roundtrip_keeps_every_field() {
  let shared = sample_shared();
  let cfg = sample_cfg(shared.clone());
  let validated = cfg.validate().expect("non-default config must validate");
  assert_eq!(validated.as_inner().shared, shared);
  assert_eq!(
    validated.as_inner().default_org_timeout,
    TimeoutCeiling::strict_multi_org()
  );
  assert_eq!(validated.as_inner().autoid.max_entry, 24);
  assert_eq!(validated.as_inner().tls_mode, TlsMode::Require);
  assert_eq!(validated.as_inner().tenant_quota_li.len(), 1);
  assert_eq!(validated.keyspace_prefix(), "pg_custom");
  assert_eq!(validated.core_cnt(), 7);
  let inner = validated.into_inner();
  assert_eq!(inner.shared, shared);
}

#[test]
fn replacing_shared_preserves_every_exclusive_field() {
  let mut cfg = sample_cfg(sample_shared());
  let replacement = SharedEngineCfg {
    keyspace: String::from("pg_replaced"),
    paging_min: 20,
    paging_max: 200,
    usage_flush_interval_ms: 4_000,
    ..SharedEngineCfg::default()
  };
  cfg.shared = replacement.clone();
  assert_eq!(cfg.shared, replacement);
  assert_eq!(cfg.resource_group_external, "ext_rg");
  assert_eq!(cfg.resource_group_oltp_high, "oltp_rg");
  assert_eq!(cfg.resource_group_olap_batch, "olap_rg");
  assert_eq!(cfg.resource_group_throttled, "throttled_rg");
  assert_eq!(cfg.resource_group_internal, "internal_rg");
  assert_eq!(cfg.resource_group_internal_bg, "internal_bg_rg");
  assert_eq!(cfg.default_org_timeout, TimeoutCeiling::strict_multi_org());
  assert_eq!(cfg.autoid.max_entry, 24);
  assert_eq!(cfg.autoid.ttl_ms, 6_000);
  assert_eq!(cfg.autoid.min_step, 2);
  assert_eq!(cfg.autoid.max_step, 96);
  assert_eq!(cfg.autoid.max_step_i32, 48);
  assert!(!cfg.on_conflict_defer_autoid);
  assert_eq!(cfg.tls_mode, TlsMode::Require);
  assert_eq!(
    cfg.plain_listen,
    Some("[::1]:5432".parse::<SocketAddr>().expect("plain addr"))
  );
  assert_eq!(
    cfg.tls_listen,
    Some("127.0.0.1:5433".parse::<SocketAddr>().expect("tls addr"))
  );
  assert_eq!(cfg.org_cache_max_entry_cnt, 64);
  assert_eq!(cfg.org_cache_max_byte_cnt, 8 * 1024 * 1024);
  assert_eq!(cfg.advisory_renew_interval_ms, 12_000);
  assert_eq!(cfg.tenant_quota_li.len(), 1);
  assert_eq!(cfg.tenant_quota_li[0].tenant_id, OrgId::new(7));
  assert_eq!(cfg.tenant_quota_li[0].hard_byte_limit, 1_024);
}

#[test]
fn moving_config_does_not_clone_node_list_or_paths() {
  let cfg = sample_cfg(sample_shared());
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
