//! Billing counters folded from TiKV execution details.

use anydb_kv::{RpcUsage, is_internal};
use anydb_kv_proto::kvrpcpb::{ExecDetailsV2, ScanDetailV2, TimeDetailV2, WriteDetail};

fn details() -> ExecDetailsV2 {
  ExecDetailsV2 {
    time_detail: None,
    scan_detail_v2: Some(ScanDetailV2 {
      processed_versions: 11,
      processed_versions_size: 512,
      ..ScanDetailV2::default()
    }),
    write_detail: Some(WriteDetail {
      process_nanos: 700,
      ..WriteDetail::default()
    }),
    time_detail_v2: Some(TimeDetailV2 {
      process_wall_time_ns: 1_000,
      ..TimeDetailV2::default()
    }),
  }
}

#[test]
fn accumulates_scan_and_write_counters() {
  let mut usage = RpcUsage::default();
  usage.accumulate(Some("external"), Some(&details()));
  assert_eq!(usage.tikv_cpu_ns, 1_700);
  assert_eq!(usage.processed_key_cnt, 11);
  assert_eq!(usage.processed_byte_cnt, 512);
  usage.add_write_bytes(64);
  assert_eq!(usage.write_byte_cnt, 64);
  assert!(!usage.is_zero());
}

#[test]
fn internal_sources_are_excluded() {
  for source in [
    "internal_gc",
    "internal_cdc",
    "internal_stats",
    "internal_ddl",
    "internal_billing",
    "internal_archive",
  ] {
    assert!(is_internal(Some(source)));
    let mut usage = RpcUsage::default();
    usage.accumulate(Some(source), Some(&details()));
    assert!(usage.is_zero(), "{source} must not reach a tenant bill");
  }
  assert!(!is_internal(Some("external")));
  assert!(!is_internal(None));
}

#[test]
fn saturating_add_never_wraps() {
  let a = RpcUsage {
    tikv_cpu_ns: u64::MAX,
    ..RpcUsage::default()
  };
  let b = RpcUsage {
    tikv_cpu_ns: 5,
    ..RpcUsage::default()
  };
  let mut out = a;
  out.add(b);
  assert_eq!(out.tikv_cpu_ns, u64::MAX);
}

#[test]
fn internal_write_sources_are_not_billed() {
  for source in ["internal_ddl", "internal_catalog", "internal_gc"] {
    let mut usage = RpcUsage::default();
    usage.add_billed_write_bytes(Some(source), 4096);
    assert_eq!(
      usage.write_byte_cnt, 0,
      "{source} must not bill write bytes"
    );
  }
  let mut usage = RpcUsage::default();
  usage.add_billed_write_bytes(Some("external"), 128);
  assert_eq!(usage.write_byte_cnt, 128);
  usage.add_billed_write_bytes(None, 64);
  assert_eq!(usage.write_byte_cnt, 192);
}
