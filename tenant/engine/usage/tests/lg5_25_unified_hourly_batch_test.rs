//! Integration tests for LG5_25 unified hourly raw and metadata batches.

use anydb_base::{DatabaseId, MetaUsageDelta, OrgId, RawUsageDelta, UserId};
use anydb_usage::{LocalMetaUsageKey, UnifiedMetaUsageBatch, UnifiedUsageBatch, UsageBucketKey};

fn raw_key(user: u64, hour: u64) -> UsageBucketKey {
  (OrgId::new(1), DatabaseId::new(2), UserId::new(user), hour)
}

fn meta_key(db: u64, hour: u64) -> LocalMetaUsageKey {
  (OrgId::new(1), DatabaseId::new(db), hour)
}

#[test]
fn raw_batch_capacity_two_keeps_cross_hour_dirty_buckets_until_confirmed() {
  let mut batch = UnifiedUsageBatch::with_limits(1, 2, 2);
  let first = raw_key(1, 10);
  let second = raw_key(1, 11);
  assert!(batch.record(first, RawUsageDelta::new(1, 0, 0)));
  assert!(batch.record(second, RawUsageDelta::new(2, 0, 0)));
  assert_eq!(batch.len(), 2);
  assert!(batch.needs_rotate());

  // Updating an existing key still succeeds on a full table.
  assert!(batch.record(first, RawUsageDelta::new(3, 0, 0)));
  assert_eq!(batch.get(first), Some(RawUsageDelta::new(4, 0, 0)));
  assert_eq!(batch.len(), 2);

  // A new key is rejected and the pending count stays unchanged.
  assert!(!batch.record(raw_key(2, 10), RawUsageDelta::new(1, 0, 0)));
  assert_eq!(batch.len(), 2);
  assert_eq!(batch.dirty_cnt(), 2);

  // Confirming only the first hour must keep the second hour dirty.
  let snapshot = batch
    .try_snapshot_dirty_li()
    .expect("raw dirty snapshot should succeed");
  assert_eq!(snapshot.len(), 2);
  let first_only: Vec<_> = snapshot
    .iter()
    .copied()
    .filter(|(key, _)| key.3 == 10)
    .collect();
  batch.clear_dirty_li(&first_only);
  assert_eq!(batch.dirty_cnt(), 1);
  assert!(!batch.is_clean());
  assert!(!batch.clear_if_clean());
  assert_eq!(batch.len(), 2);

  // Expired eviction drops the confirmed hour but retains the dirty hour.
  assert_eq!(batch.evict_clean_before(11), 1);
  assert_eq!(batch.len(), 1);
  assert!(batch.get(first).is_none());
  assert_eq!(batch.get(second), Some(RawUsageDelta::new(2, 0, 0)));

  let remaining = batch
    .try_snapshot_dirty_li()
    .expect("remaining raw dirty snapshot should succeed");
  assert_eq!(remaining.len(), 1);
  batch.clear_dirty_li(&remaining);
  assert!(batch.is_clean());
  assert!(batch.clear_if_clean());
  assert!(batch.is_empty());
}

#[test]
fn meta_batch_capacity_two_keeps_cross_hour_dirty_buckets_until_confirmed() {
  let mut batch = UnifiedMetaUsageBatch::with_limits(1, 2, 2);
  let first = meta_key(1, 20);
  let second = meta_key(1, 21);
  assert!(batch.record(first, MetaUsageDelta::new(1, 0, 0, 0)));
  assert!(batch.record(second, MetaUsageDelta::new(2, 0, 0, 0)));
  assert_eq!(batch.len(), 2);
  assert!(batch.needs_rotate());

  // Updating an existing key still succeeds on a full table.
  assert!(batch.record(first, MetaUsageDelta::new(3, 0, 0, 0)));
  assert_eq!(batch.get(first), Some(MetaUsageDelta::new(4, 0, 0, 0)));
  assert_eq!(batch.len(), 2);

  // A new key is rejected and the pending count stays unchanged.
  assert!(!batch.record(meta_key(2, 20), MetaUsageDelta::new(1, 0, 0, 0)));
  assert_eq!(batch.len(), 2);
  assert_eq!(batch.dirty_cnt(), 2);

  // Confirming only the first hour must keep the second hour dirty.
  let snapshot = batch
    .try_snapshot_dirty_li()
    .expect("meta dirty snapshot should succeed");
  assert_eq!(snapshot.len(), 2);
  let first_only: Vec<_> = snapshot
    .iter()
    .copied()
    .filter(|(key, _)| key.2 == 20)
    .collect();
  batch.clear_dirty_li(&first_only);
  assert_eq!(batch.dirty_cnt(), 1);
  assert!(!batch.is_clean());
  assert!(!batch.clear_if_clean());
  assert_eq!(batch.len(), 2);

  // Expired eviction drops the confirmed hour but retains the dirty hour.
  assert_eq!(batch.evict_clean_before(21), 1);
  assert_eq!(batch.len(), 1);
  assert!(batch.get(first).is_none());
  assert_eq!(batch.get(second), Some(MetaUsageDelta::new(2, 0, 0, 0)));

  let remaining = batch
    .try_snapshot_dirty_li()
    .expect("remaining meta dirty snapshot should succeed");
  assert_eq!(remaining.len(), 1);
  batch.clear_dirty_li(&remaining);
  assert!(batch.is_clean());
  assert!(batch.clear_if_clean());
  assert!(batch.is_empty());
}

#[test]
fn merged_zero_bucket_stays_dirty_until_confirmed() {
  let mut raw = UnifiedUsageBatch::with_limits(8, 16, 16);
  let key = raw_key(1, 30);
  assert!(raw.record(key, RawUsageDelta::new(0, 0, 5)));
  assert!(raw.record(key, RawUsageDelta::new(0, 0, -5)));
  assert_eq!(raw.len(), 0);
  assert!(raw.is_empty());
  assert_eq!(raw.dirty_cnt(), 1);
  assert_eq!(
    raw
      .try_snapshot_dirty_li()
      .expect("zeroed raw dirty snapshot should succeed")[0]
      .1,
    RawUsageDelta::new(0, 0, 0)
  );
  assert!(!raw.clear_if_clean());
  let snapshot = raw
    .try_snapshot_dirty_li()
    .expect("raw dirty snapshot should succeed");
  raw.clear_dirty_li(&snapshot);
  assert!(raw.clear_if_clean());

  let mut meta = UnifiedMetaUsageBatch::with_limits(8, 16, 16);
  let key = meta_key(1, 31);
  assert!(meta.record(key, MetaUsageDelta::new(5, 0, 0, 0)));
  assert!(meta.record(key, MetaUsageDelta::new(-5, 0, 0, 0)));
  assert_eq!(meta.len(), 0);
  assert!(meta.is_empty());
  assert_eq!(meta.dirty_cnt(), 1);
  assert_eq!(
    meta
      .try_snapshot_dirty_li()
      .expect("zeroed meta dirty snapshot should succeed")[0]
      .1,
    MetaUsageDelta::new(0, 0, 0, 0)
  );
  assert!(!meta.clear_if_clean());
  let snapshot = meta
    .try_snapshot_dirty_li()
    .expect("meta dirty snapshot should succeed");
  meta.clear_dirty_li(&snapshot);
  assert!(meta.clear_if_clean());
}
