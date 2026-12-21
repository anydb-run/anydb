//! Billing counters folded from TiKV execution details.

use anydb_kv::{RpcUsage, is_internal};
use anydb_kv_proto::kvrpcpb::{ExecDetailsV2, ScanDetailV2, WriteDetail};

fn exec_detail() -> ExecDetailsV2 {
  ExecDetailsV2 {
    scan_detail_v2: Some(ScanDetailV2 {
      processed_version: 11,
      processed_version_size: 512,
      ..ScanDetailV2::default()
    }),
    write_detail: Some(WriteDetail::default()),
    time_detail_v2: None,
  }
}

#[test]
fn accumulates_scan_and_write_counter() {
  let mut usage = RpcUsage::default();
  usage.accumulate(Some("external"), Some(&exec_detail()));
  assert_eq!(usage.read_row_cnt, 11);
  assert_eq!(usage.processed_key_cnt, 11);
  assert_eq!(usage.processed_byte_cnt, 512);
  usage.add_read_rows(4);
  assert_eq!(usage.read_row_cnt, 15);
  usage.add_billed_read_rows(Some("internal_gc"), 100);
  assert_eq!(usage.read_row_cnt, 15);
  usage.add_billed_read_rows(Some("external"), 5);
  assert_eq!(usage.read_row_cnt, 20);
  usage.add_write_byte(64);
  assert_eq!(usage.write_byte_cnt, 64);
  assert!(!usage.is_zero());
}

#[test]
fn internal_source_is_excluded() {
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
    usage.accumulate(Some(source), Some(&exec_detail()));
    assert!(usage.is_zero(), "{source} must not reach an org bill");
  }
  assert!(!is_internal(Some("external")));
  assert!(!is_internal(None));
}

#[test]
fn saturating_add_never_wraps() {
  let a = RpcUsage {
    read_row_cnt: u64::MAX,
    ..RpcUsage::default()
  };
  let b = RpcUsage {
    read_row_cnt: 5,
    ..RpcUsage::default()
  };
  let mut out = a;
  out.add(b);
  assert_eq!(out.read_row_cnt, u64::MAX);
}

#[test]
fn internal_write_source_is_not_billed() {
  for source in ["internal_ddl", "internal_catalog", "internal_gc"] {
    let mut usage = RpcUsage::default();
    usage.add_billed_write_byte(Some(source), 4096);
    assert_eq!(
      usage.write_byte_cnt, 0,
      "{source} must not bill write bytes"
    );
  }
  let mut usage = RpcUsage::default();
  usage.add_billed_write_byte(Some("external"), 128);
  assert_eq!(usage.write_byte_cnt, 128);
  usage.add_billed_write_byte(None, 64);
  assert_eq!(usage.write_byte_cnt, 192);
}

#[test]
fn billed_read_rows_exclude_internal_sources() {
  let mut usage = RpcUsage::default();
  usage.add_billed_read_rows(Some("internal_gc"), 9);
  assert_eq!(usage.read_row_cnt, 0);
  usage.add_billed_read_rows(Some("external"), 3);
  usage.add_billed_read_rows(None, 4);
  assert_eq!(usage.read_row_cnt, 7);
}

#[test]
fn missing_execution_details_leave_read_rows_to_fallback() {
  let mut usage = RpcUsage::default();
  usage.accumulate(Some("external"), None);
  assert_eq!(usage.read_row_cnt, 0);
  usage.add_billed_read_rows(Some("external"), 4);
  assert_eq!(usage.read_row_cnt, 4);
  assert_eq!(usage.processed_key_cnt, 0);
}

#[test]
fn take_read_usage_preserves_write_and_key_counters() {
  let mut usage = RpcUsage {
    read_row_cnt: 11,
    processed_key_cnt: 13,
    processed_byte_cnt: 512,
    write_byte_cnt: 64,
  };
  assert_eq!(usage.take_read_usage(), (11, 512));
  assert_eq!(
    usage,
    RpcUsage {
      read_row_cnt: 0,
      processed_key_cnt: 13,
      processed_byte_cnt: 0,
      write_byte_cnt: 64,
    }
  );
  assert_eq!(usage.take_read_usage(), (0, 0));
  assert_eq!(usage.write_byte_cnt, 64);
  assert_eq!(usage.processed_key_cnt, 13);
}
