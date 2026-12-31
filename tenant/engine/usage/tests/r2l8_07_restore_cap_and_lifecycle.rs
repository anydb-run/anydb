//! Regression tests for R2L8_07: restore_batch capacity accounting, slot compaction, and lifecycle ops.

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{error, result::Result as StdResult};

use anydb_base::{DatabaseId, MetaUsageDelta, OrgId, RawUsageDelta, TimeoutBudget, UserId};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_type::EngineId;
use anydb_usage::{KvUsageStore, LocalMetaUsageMap, LocalUsageMap, UsageCtx, UsageTarget};
use hio_sync::AbortSource;

type TestResult = StdResult<(), Box<dyn error::Error>>;

fn block_on<F: Future>(mut fut: Pin<Box<F>>) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
  }
}

#[test]
fn restore_batch_reports_unaccepted_count_when_hard_cap_reached() {
  let org = OrgId::new(10);
  let db = DatabaseId::new(20);
  let u1 = UserId::new(1);
  let u2 = UserId::new(2);
  let u3 = UserId::new(3);
  let u4 = UserId::new(4);

  let mut map = LocalUsageMap::with_limits(4, 3);
  assert!(map.record(org, db, u1, 100, RawUsageDelta::new(1, 10, 0)));
  assert!(map.record(org, db, u2, 100, RawUsageDelta::new(2, 20, 0)));
  let rejected_batch = map.take_batch();
  assert_eq!(rejected_batch.len(), 2);

  // Refill up to hard_cap with one overlapping key (u1) and two new keys (u3, u4).
  assert!(map.record(org, db, u1, 100, RawUsageDelta::new(10, 100, 0)));
  assert!(map.record(org, db, u3, 100, RawUsageDelta::new(3, 30, 0)));
  assert!(map.record(org, db, u4, 100, RawUsageDelta::new(4, 40, 0)));
  assert_eq!(map.len(), 3);

  // u1 merges into its existing slot while u2 exceeds hard_cap and must be counted as unaccepted.
  let unaccepted = map.restore_batch(rejected_batch);
  assert_eq!(unaccepted, 1);
  assert_eq!(map.dropped_cnt(), 1);
  assert_eq!(map.len(), 3);

  let drained = map.take_batch();
  assert_eq!(drained.len(), 3);
  assert_eq!(
    drained.get(&(org, db, u1, 100)).map(|d| d.read_row_cnt),
    Some(11)
  );
  assert_eq!(
    drained.get(&(org, db, u1, 100)).map(|d| d.write_row_cnt),
    Some(110)
  );
  assert_eq!(
    drained.get(&(org, db, u3, 100)).map(|d| d.read_row_cnt),
    Some(3)
  );
  assert_eq!(
    drained.get(&(org, db, u4, 100)).map(|d| d.read_row_cnt),
    Some(4)
  );
  assert!(!drained.contains_key(&(org, db, u2, 100)));
}

#[test]
fn compact_zero_slots_reindexes_active_buckets_without_drop() {
  let org = OrgId::new(11);
  let db = DatabaseId::new(21);
  let u1 = UserId::new(1);
  let u2 = UserId::new(2);
  let u3 = UserId::new(3);

  let mut map = LocalUsageMap::with_limits(2, 2);
  assert!(map.record(org, db, u1, 50, RawUsageDelta::new(0, 0, 50)));
  assert!(map.record(org, db, u2, 50, RawUsageDelta::new(0, 0, 30)));
  // Cancel u1 back to zero so slot_li hits hard_cap while active_cnt == 1.
  assert!(map.record(org, db, u1, 50, RawUsageDelta::new(0, 0, -50)));
  assert_eq!(map.len(), 1);

  // Inserting u3 must trigger compact_zero_slots, reindex u2, and accept u3 cleanly.
  assert!(map.record(org, db, u3, 50, RawUsageDelta::new(7, 0, 70)));
  assert_eq!(map.len(), 2);
  assert_eq!(map.dropped_cnt(), 0);

  // Repeated zero-cancellation + compaction must retain existing active slots cleanly.
  let u4 = UserId::new(4);
  assert!(map.record(org, db, u2, 50, RawUsageDelta::new(0, 0, -30)));
  assert_eq!(map.len(), 1);
  assert!(map.record(org, db, u4, 50, RawUsageDelta::new(11, 2, 110)));
  assert_eq!(map.len(), 2);
  assert_eq!(map.dropped_cnt(), 0);

  let drained = map.take_batch();
  assert_eq!(drained.len(), 2);
  assert_eq!(
    drained.get(&(org, db, u3, 50)).map(|d| d.read_row_cnt),
    Some(7)
  );
  assert_eq!(
    drained.get(&(org, db, u4, 50)).map(|d| d.read_row_cnt),
    Some(11)
  );
}

#[test]
fn local_meta_map_flat_ht_compacts_zero_slots_and_restores_within_cap() {
  let org = OrgId::new(12);
  let d1 = DatabaseId::new(1);
  let d2 = DatabaseId::new(2);
  let d3 = DatabaseId::new(3);
  let d4 = DatabaseId::new(4);

  let mut map = LocalMetaUsageMap::with_limits(2, 2);
  assert!(map.record(org, d1, 50, MetaUsageDelta::new(64, 1, 0, 0)));
  assert!(map.record(org, d2, 50, MetaUsageDelta::new(128, 2, 0, 0)));
  // Cancel d1 back to zero so slot_li reaches hard_cap with active_cnt == 1.
  assert!(map.record(org, d1, 50, MetaUsageDelta::new(-64, -1, 0, 0)));
  assert_eq!(map.len(), 1);

  // Inserting d3 compacts zero slots cleanly without dropping d2.
  assert!(map.record(org, d3, 50, MetaUsageDelta::new(256, 3, 0, 0)));
  assert_eq!(map.len(), 2);
  assert_eq!(map.dropped_cnt(), 0);

  // d4 exceeds hard_cap=2 and is counted as dropped.
  assert!(!map.record(org, d4, 50, MetaUsageDelta::new(10, 1, 0, 0)));
  assert_eq!(map.dropped_cnt(), 1);

  let batch = map.take_batch();
  assert!(map.is_empty());
  assert_eq!(batch.len(), 2);
  assert_eq!(map.restore_batch(batch), 0);
  assert_eq!(map.len(), 2);

  let drained = map.take_batch();
  assert_eq!(
    drained.get(&(org, d2, 50)).map(|d| d.meta_byte_delta),
    Some(128)
  );
  assert_eq!(
    drained.get(&(org, d3, 50)).map(|d| d.meta_byte_delta),
    Some(256)
  );
}

#[test]
fn local_meta_restore_batch_reports_unaccepted_count_when_hard_cap_reached() {
  let org = OrgId::new(13);
  let d1 = DatabaseId::new(1);
  let d2 = DatabaseId::new(2);
  let d3 = DatabaseId::new(3);

  let mut map = LocalMetaUsageMap::with_limits(2, 2);
  assert!(map.record(org, d1, 60, MetaUsageDelta::new(10, 0, 0, 0)));
  assert!(map.record(org, d2, 60, MetaUsageDelta::new(20, 0, 0, 0)));
  let rejected = map.take_batch();
  assert_eq!(rejected.len(), 2);

  // Refill to hard_cap with one overlapping key and one new key.
  assert!(map.record(org, d1, 60, MetaUsageDelta::new(5, 0, 0, 0)));
  assert!(map.record(org, d3, 60, MetaUsageDelta::new(30, 0, 0, 0)));
  assert_eq!(map.len(), 2);

  // d1 merges into its existing slot while d2 exceeds hard_cap and is counted as unaccepted.
  let unaccepted = map.restore_batch(rejected);
  assert_eq!(unaccepted, 1);
  assert_eq!(map.dropped_cnt(), 1);
  assert_eq!(map.len(), 2);

  let drained = map.take_batch();
  assert_eq!(
    drained.get(&(org, d1, 60)).map(|d| d.meta_byte_delta),
    Some(15)
  );
  assert_eq!(
    drained.get(&(org, d3, 60)).map(|d| d.meta_byte_delta),
    Some(30)
  );
  assert!(!drained.contains_key(&(org, d2, 60)));
}

#[test]
fn lifecycle_register_transfer_and_retire_round_trip() -> TestResult {
  block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let sys = cluster.scoped_by_name("anydb")?;
    let engine_kv = cluster.scoped_by_name("anydb_pg")?;
    let engine = UsageTarget::Engine(EngineId::PG);
    let store = KvUsageStore::new(sys).with_engine(EngineId::PG, engine_kv);
    let abort_src = AbortSource::new();
    let abort = abort_src.token();
    let org_id = OrgId::new(100);
    let budget = TimeoutBudget::empty();
    let ctx = UsageCtx {
      target: engine,
      org_id,
      budget,
      abort: &abort,
    };
    let db_id = DatabaseId::new(200);
    let owner_a = UserId::new(301);
    let owner_b = UserId::new(302);

    store.register_db_owner(ctx, db_id, owner_a, 10).await?;
    let s1 = store
      .read_db_summary(engine, org_id, db_id, budget, &abort)
      .await?
      .expect("db summary after register");
    assert_eq!(s1.owner_user_id, owner_a.get());

    store
      .transfer_db_owner(ctx, db_id, owner_a, owner_b, 12)
      .await?;
    let s2 = store
      .read_db_summary(engine, org_id, db_id, budget, &abort)
      .await?
      .expect("db summary after transfer");
    assert_eq!(s2.owner_user_id, owner_b.get());
    assert_eq!(
      store
        .read_user_space(engine, org_id, owner_a, budget, &abort)
        .await?
        .expect("old owner space")
        .db_cnt,
      0
    );
    assert_eq!(
      store
        .read_user_space(engine, org_id, owner_b, budget, &abort)
        .await?
        .expect("new owner space")
        .db_cnt,
      1
    );

    store.retire_db_summary(ctx, db_id, 15).await?;
    assert!(
      store
        .read_db_summary(engine, org_id, db_id, budget, &abort)
        .await?
        .is_none()
    );
    assert_eq!(
      store
        .read_user_space(engine, org_id, owner_b, budget, &abort)
        .await?
        .expect("retired owner space")
        .db_cnt,
      0
    );
    assert_eq!(
      store
        .read_org_space(engine, org_id, budget, &abort)
        .await?
        .expect("org space")
        .db_cnt,
      0
    );
    Ok(())
  }))
}
