//! Integration tests for GV1_44: local slot compaction and dirty batch eviction.

use anydb_base::{DatabaseId, MetaUsageDelta, OrgId, RawUsageDelta, UserId};
use anydb_usage::{
  LocalMetaUsageKey, LocalMetaUsageMap, LocalUsageMap, UnifiedMetaUsageBatch, UnifiedUsageBatch,
  UsageBucketKey,
};

fn usage_key(org: u64, db: u64, user: u64, hour: u64) -> UsageBucketKey {
  (
    OrgId::new(org),
    DatabaseId::new(db),
    UserId::new(user),
    hour,
  )
}

#[test]
fn repeated_compaction_retains_every_active_bucket() {
  let org = OrgId::new(1);
  let db = DatabaseId::new(2);
  let mut map = LocalUsageMap::with_limits(8, 8);
  for user in 1..=8 {
    assert!(map.record(
      org,
      db,
      UserId::new(user),
      7,
      RawUsageDelta::new(0, 0, user as i64)
    ));
  }
  for user in (1..=8).step_by(2) {
    assert!(map.record(
      org,
      db,
      UserId::new(user),
      7,
      RawUsageDelta::new(0, 0, -(user as i64))
    ));
  }
  assert_eq!(map.len(), 4);
  assert!(map.record(org, db, UserId::new(9), 7, RawUsageDelta::new(0, 0, 90)));
  assert!(map.record(org, db, UserId::new(10), 7, RawUsageDelta::new(0, 0, 100)));
  assert_eq!(map.dropped_cnt(), 0);
  let batch = map.take_batch();
  assert_eq!(batch.len(), 6);
  for user in (2..=8).step_by(2) {
    assert_eq!(
      batch
        .get(&(org, db, UserId::new(user), 7))
        .map(|delta| delta.storage_byte_delta),
      Some(user as i64)
    );
  }
  assert_eq!(
    batch
      .get(&(org, db, UserId::new(9), 7))
      .map(|delta| delta.storage_byte_delta),
    Some(90)
  );
}

#[test]
fn snapshot_keeps_insertion_order_without_full_sort() {
  let mut batch = UnifiedUsageBatch::with_limits(64, 128, 256);
  let keys = [
    usage_key(2, 1, 1, 5),
    usage_key(1, 1, 1, 5),
    usage_key(3, 1, 1, 5),
  ];
  for &item in &keys {
    assert!(batch.record(item, RawUsageDelta::new(1, 0, 0)));
  }
  let snapshot = batch
    .try_snapshot_dirty_li()
    .expect("dirty snapshot should succeed");
  let got: Vec<UsageBucketKey> = snapshot.iter().map(|(item, _)| *item).collect();
  assert_eq!(got, keys);
}

#[test]
fn evict_removes_only_clean_expired_hours() {
  let mut batch = UnifiedUsageBatch::with_limits(64, 128, 256);
  for hour in 1..=3 {
    for user in 0..4 {
      assert!(batch.record(usage_key(1, 1, user, hour), RawUsageDelta::new(1, 0, 0)));
    }
  }
  let snapshot = batch
    .try_snapshot_dirty_li()
    .expect("dirty snapshot should succeed");
  batch.clear_dirty_li(&snapshot);
  assert!(batch.is_clean());

  let kept_key = usage_key(1, 1, 0, 1);
  assert!(batch.record(kept_key, RawUsageDelta::new(1, 0, 0)));
  assert_eq!(batch.evict_clean_before(2), 3);
  assert_eq!(batch.len(), 9);
  assert_eq!(batch.get(kept_key).map(|delta| delta.read_row_cnt), Some(2));
  assert!(batch.get(usage_key(1, 1, 1, 1)).is_none());
  assert!(batch.get(usage_key(1, 1, 0, 2)).is_some());

  let snapshot = batch
    .try_snapshot_dirty_li()
    .expect("dirty snapshot should succeed");
  assert_eq!(snapshot.len(), 1);
  batch.clear_dirty_li(&snapshot);
  assert_eq!(batch.evict_clean_before(2), 1);
  assert_eq!(batch.len(), 8);
}

#[test]
fn local_compact_zero_slots_retains_every_active_bucket() {
  let org = OrgId::new(1);
  let mut map = LocalMetaUsageMap::with_limits(8, 8);
  for db in 1..=8 {
    assert!(map.record(
      org,
      DatabaseId::new(db),
      7,
      MetaUsageDelta::new(db as i64, 0, 0, 0)
    ));
  }
  for db in (1..=8).step_by(2) {
    assert!(map.record(
      org,
      DatabaseId::new(db),
      7,
      MetaUsageDelta::new(-(db as i64), 0, 0, 0)
    ));
  }
  assert_eq!(map.len(), 4);
  assert!(map.record(org, DatabaseId::new(9), 7, MetaUsageDelta::new(90, 0, 0, 0)));
  assert!(map.record(
    org,
    DatabaseId::new(10),
    7,
    MetaUsageDelta::new(100, 0, 0, 0)
  ));
  assert_eq!(map.dropped_cnt(), 0);
  let batch = map.take_batch();
  assert_eq!(batch.len(), 6);
  for db in (2..=8).step_by(2) {
    assert_eq!(
      batch
        .get(&(org, DatabaseId::new(db), 7))
        .map(|delta| delta.meta_byte_delta),
      Some(db as i64)
    );
  }
  assert_eq!(
    batch
      .get(&(org, DatabaseId::new(9), 7))
      .map(|delta| delta.meta_byte_delta),
    Some(90)
  );
}

#[test]
fn unified_snapshot_keeps_insertion_order_without_full_sort() {
  let mut batch = UnifiedMetaUsageBatch::with_limits(64, 128, 256);
  let keys = [
    (OrgId::new(2), DatabaseId::new(1), 5),
    (OrgId::new(1), DatabaseId::new(1), 5),
    (OrgId::new(3), DatabaseId::new(1), 5),
  ];
  for &key in &keys {
    assert!(batch.record(key, MetaUsageDelta::new(1, 0, 0, 0)));
  }
  let snapshot = batch
    .try_snapshot_dirty_li()
    .expect("dirty snapshot should succeed");
  let got: Vec<LocalMetaUsageKey> = snapshot.iter().map(|(key, _)| *key).collect();
  assert_eq!(got, keys);
}

#[test]
fn unified_evict_removes_only_clean_expired_hours() {
  let mut batch = UnifiedMetaUsageBatch::with_limits(64, 128, 256);
  for hour in 1..=3 {
    for db in 0..4 {
      assert!(batch.record(
        (OrgId::new(1), DatabaseId::new(db), hour),
        MetaUsageDelta::new(1, 0, 0, 0)
      ));
    }
  }
  let snapshot = batch
    .try_snapshot_dirty_li()
    .expect("dirty snapshot should succeed");
  batch.clear_dirty_li(&snapshot);
  assert!(batch.is_clean());

  let kept_key = (OrgId::new(1), DatabaseId::new(0), 1);
  assert!(batch.record(kept_key, MetaUsageDelta::new(1, 0, 0, 0)));
  assert_eq!(batch.evict_clean_before(2), 3);
  assert_eq!(batch.len(), 9);
  assert_eq!(
    batch.get(kept_key).map(|delta| delta.meta_byte_delta),
    Some(2)
  );
  assert!(batch.get((OrgId::new(1), DatabaseId::new(1), 1)).is_none());
  assert!(batch.get((OrgId::new(1), DatabaseId::new(0), 2)).is_some());

  let snapshot = batch
    .try_snapshot_dirty_li()
    .expect("dirty snapshot should succeed");
  assert_eq!(snapshot.len(), 1);
  batch.clear_dirty_li(&snapshot);
  assert_eq!(batch.evict_clean_before(2), 1);
  assert_eq!(batch.len(), 8);
}
