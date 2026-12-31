use anydb_kv_txn::{CommitUsageMeter, NamespaceUsageDelta};

#[test]
fn meter_zero_capacity_clamps_to_single_entry_window() {
  let delta = NamespaceUsageDelta {
    data_bytes: 1,
    ..NamespaceUsageDelta::default()
  };
  let meter = CommitUsageMeter::with_dedup_cap(0);
  assert!(meter.record_commit(1, delta));
  assert!(!meter.record_commit(1, delta));
  assert!(meter.record_commit(2, delta));
  assert!(meter.record_commit(1, delta));
  assert_eq!(meter.take_delta().1, 3);
}
