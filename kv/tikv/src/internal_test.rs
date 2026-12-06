//! Unit tests for internal routing and accounting helpers.

use anydb_kv_proto::kvrpcpb;

use crate::{
  real::{
    AttemptUsage, TXN_PROTOCOL_VERSION, carry_copr_route, combined_min_commit_ts,
    prewrite_protocol_version,
  },
  txn::MutationEntry,
  usage::RpcUsage,
};

fn exec_details(cpu_ns: u64) -> kvrpcpb::ExecDetailsV2 {
  kvrpcpb::ExecDetailsV2 {
    time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
      process_wall_time_ns: cpu_ns,
      ..kvrpcpb::TimeDetailV2::default()
    }),
    ..kvrpcpb::ExecDetailsV2::default()
  }
}

#[test]
fn rebuilt_copr_context_keeps_route_hints() {
  let base = kvrpcpb::Context {
    request_source: String::from("internal_stats"),
    busy_threshold_ms: 12,
    not_fill_cache: true,
    ..kvrpcpb::Context::default()
  };
  let mut rebuilt = kvrpcpb::Context {
    request_source: String::from("external"),
    ..kvrpcpb::Context::default()
  };
  carry_copr_route(&mut rebuilt, Some(&base));
  assert_eq!(rebuilt.request_source, "internal_stats");
  assert_eq!(rebuilt.busy_threshold_ms, 12);
  assert!(rebuilt.not_fill_cache);
  let mut fresh = kvrpcpb::Context::default();
  carry_copr_route(&mut fresh, None);
  assert!(fresh.request_source.is_empty());
}

#[test]
fn retried_store_batch_attempt_is_not_double_counted() {
  let mut total = RpcUsage::default();
  let mut first = AttemptUsage::default();
  first.accumulate(Some("external"), Some(&exec_details(10)));
  let mut second = AttemptUsage::default();
  second.accumulate(Some("external"), Some(&exec_details(20)));
  second.accept(&mut total);
  assert_eq!(total.tikv_cpu_ns, 20);
  assert_eq!(second.value().tikv_cpu_ns, 20);
}

#[test]
fn shared_lock_prewrite_advertises_the_tikv9_protocol() {
  assert_eq!(
    prewrite_protocol_version(&[MutationEntry::put(b"k", b"v")]),
    0
  );
  assert_eq!(
    prewrite_protocol_version(&[MutationEntry::shared_lock(b"k")]),
    TXN_PROTOCOL_VERSION
  );
  assert_eq!(prewrite_protocol_version(&[MutationEntry::lock(b"k")]), 0);
}

#[test]
fn async_commit_downgrades_when_one_region_falls_back() {
  assert_eq!(combined_min_commit_ts(&[100, 120], true), 120);
  assert_eq!(combined_min_commit_ts(&[100, 0], true), 0);
  assert_eq!(combined_min_commit_ts(&[100], false), 0);
  assert_eq!(combined_min_commit_ts(&[], true), 0);
}
