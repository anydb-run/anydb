//! A retry must match the exact original sync segment to release an unresolved read bound.

use std::fs;

use anydb_kv_format::WalOp;
use anydb_kv_lsm::{DurabilityMode, LsmEngine, LsmErr, LsmResult};
use anydb_spi_obj::MAX_SMALL_OBJ_BYTE;
use hio::PlatDriver;

use super::{FaultMode, FaultObjStore, TargetKind, open_engine, poll_until_suspended_and_cancel};

type Engine = LsmEngine<FaultObjStore, PlatDriver>;

async fn write(engine: &Engine, ts: u64, value: u8) -> LsmResult<u64> {
  let ops = vec![WalOp::put(vec![1], vec![value])];
  engine
    .write_registered_sync(ops, Some(engine.begin_commit_ts(ts, 2)), Vec::new())
    .await
}

fn lose_reply(obj: &FaultObjStore, engine: &Engine, fault: FaultMode, ts: u64, value: u8) {
  obj.inject(TargetKind::Wal, fault);
  poll_until_suspended_and_cancel(write(engine, ts, value), 2);
  assert!(obj.state.borrow().faults.is_empty());
  assert_eq!(engine.durable_wal_seq(), 0);
  assert_eq!(engine.next_seq(), 1);
}

#[hio::test]
async fn exact_retry_releases_only_the_interrupted_segment() {
  let obj = FaultObjStore::new();
  let (dir, e) = open_engine("exact", 40, 1, DurabilityMode::SyncWal, obj.clone()).await;
  lose_reply(&obj, &e, FaultMode::Pending, 5, 2);
  lose_reply(&obj, &e, FaultMode::CommitThenPending, 5, 2);
  assert_eq!(obj.state.borrow().wal_puts, 1);
  assert_eq!(e.min_in_flight_commit_ts(), Some((5, 2)));
  let active = e.begin_commit_ts(7, 0);
  assert_eq!(write(&e, 5, 2).await.unwrap(), 1);
  assert_eq!(obj.state.borrow().wal_puts, 1);
  assert_eq!(e.durable_wal_seq(), 1);
  assert_eq!(e.get(&[1]).await.unwrap(), Some(vec![2]));
  assert_eq!(e.min_in_flight_commit_ts(), Some((7, 0)));
  drop(active);
  assert_eq!(e.min_in_flight_commit_ts(), None);
  fs::remove_dir_all(dir).unwrap();
}

#[hio::test]
async fn same_timestamp_at_the_same_position_does_not_prove_identity() {
  let obj = FaultObjStore::new();
  let (dir, e) = open_engine("other", 41, 1, DurabilityMode::SyncWal, obj.clone()).await;
  lose_reply(&obj, &e, FaultMode::Pending, 5, 2);
  assert_eq!(write(&e, 5, 3).await.unwrap(), 1);
  assert_eq!(e.get(&[1]).await.unwrap(), Some(vec![3]));
  assert_eq!(e.min_in_flight_commit_ts(), Some((5, 2)));
  // Even equal operations at a different sequence are not the lost segment.
  assert_eq!(write(&e, 5, 2).await.unwrap(), 2);
  assert_eq!(e.min_in_flight_commit_ts(), Some((5, 2)));
  fs::remove_dir_all(dir).unwrap();
}

#[hio::test]
async fn a_second_distinct_uncertainty_requires_replay() {
  let obj = FaultObjStore::new();
  let (dir, e) = open_engine("multiple", 42, 1, DurabilityMode::SyncWal, obj.clone()).await;
  lose_reply(&obj, &e, FaultMode::Pending, 5, 2);
  lose_reply(&obj, &e, FaultMode::CommitThenPending, 9, 3);
  assert_eq!(e.min_in_flight_commit_ts(), Some((5, 2)));
  assert_eq!(write(&e, 9, 3).await.unwrap(), 1);
  assert_eq!(e.min_in_flight_commit_ts(), Some((5, 2)));
  drop(e);
  fs::remove_dir_all(dir).unwrap();

  let (dir, e) = open_engine("replayed", 42, 2, DurabilityMode::SyncWal, obj).await;
  assert_eq!(e.get(&[1]).await.unwrap(), Some(vec![3]));
  assert_eq!(e.min_in_flight_commit_ts(), None);
  fs::remove_dir_all(dir).unwrap();
}

#[hio::test]
async fn conflicting_immutable_retry_cannot_release_the_bound() {
  let obj = FaultObjStore::new();
  let (dir, e) = open_engine("conflict", 43, 1, DurabilityMode::SyncWal, obj.clone()).await;
  lose_reply(&obj, &e, FaultMode::CommitThenPending, 5, 2);
  let ops = vec![WalOp::put(vec![1], vec![3, 4])];
  let result = e
    .write_registered_sync(ops, Some(e.begin_commit_ts(5, 2)), Vec::new())
    .await;
  assert!(matches!(result, Err(LsmErr::ManifestConflict { .. })));
  assert_eq!(e.get(&[1]).await.unwrap(), None);
  assert_eq!(e.min_in_flight_commit_ts(), Some((5, 2)));
  assert_eq!(obj.state.borrow().wal_puts, 1);
  fs::remove_dir_all(dir).unwrap();
}

#[hio::test]
async fn oversized_evidence_stays_protected_until_reopen() {
  let obj = FaultObjStore::new();
  let (dir, e) = open_engine("oversized", 44, 1, DurabilityMode::SyncWal, obj.clone()).await;
  {
    // The compressed WAL is small, but retaining the original request would exceed the cap.
    let put = || {
      let ops = vec![WalOp::put(vec![1], vec![0; MAX_SMALL_OBJ_BYTE])];
      e.write_registered_sync(ops, Some(e.begin_commit_ts(5, 2)), Vec::new())
    };
    obj.inject(TargetKind::Wal, FaultMode::CommitThenPending);
    poll_until_suspended_and_cancel(put(), 2);
    assert_eq!(obj.state.borrow().wal_puts, 1);
    assert_eq!(e.min_in_flight_commit_ts(), Some((5, 2)));
    assert_eq!(put().await.unwrap(), 1);
    assert_eq!(e.durable_wal_seq(), 1);
    assert_eq!(e.min_in_flight_commit_ts(), Some((5, 2)));
  }
  drop(e);
  fs::remove_dir_all(dir).unwrap();

  let (dir, e) = open_engine("replayed-large", 44, 2, DurabilityMode::SyncWal, obj).await;
  assert_eq!(
    e.get(&[1]).await.unwrap().unwrap().len(),
    MAX_SMALL_OBJ_BYTE
  );
  assert_eq!(e.min_in_flight_commit_ts(), None);
  fs::remove_dir_all(dir).unwrap();
}

#[hio::test]
async fn same_timestamp_read_fences_follow_each_guard_and_raw_key_boundaries() {
  use anydb_kv_lsm::ReadSpan::{Point, Range};

  let obj = FaultObjStore::new();
  let (dir, e) = open_engine("spans", 48, 1, DurabilityMode::SyncWal, obj.clone()).await;
  let ts = (8, 1);
  let mut first = e.begin_commit_ts(8, 1);
  let mut second = e.begin_commit_ts(8, 1);
  first.track_keys(vec![b"a".to_vec(), b"z".to_vec()]);
  second.track_keys(vec![b"a\0".to_vec()]);
  assert!(!e.blocks_snapshot((8, 0), Point(b"a")));
  assert!(e.blocks_snapshot(ts, Point(b"z")));
  assert!(e.blocks_snapshot(ts, Range(b"a", b"a\0")));
  assert!(e.blocks_snapshot(ts, Range(b"y", b"")));
  assert!(!e.blocks_snapshot(ts, Range(b"b", b"z")));
  drop(first);
  assert_eq!(e.min_in_flight_commit_ts(), Some(ts));
  assert!(!e.blocks_snapshot(ts, Point(b"a")));
  assert!(!e.blocks_snapshot(ts, Range(b"a", b"a\0")));
  assert!(e.blocks_snapshot(ts, Point(b"a\0")));
  assert!(e.blocks_snapshot(ts, Range(b"a\0", b"b")));
  drop(second);
  assert!(!e.blocks_snapshot(ts, Range(b"", b"")));
  let mut unknown = e.begin_commit_ts(8, 1);
  assert!(e.blocks_snapshot(ts, Point(b"b")));
  unknown.track_keys(vec![b"z".to_vec(), b"a".to_vec()]);
  assert!(e.blocks_snapshot(ts, Point(b"b")));
  drop(unknown);
  lose_reply(&obj, &e, FaultMode::Pending, 5, 2);
  assert!(e.blocks_snapshot(ts, Point(b"other")));
  fs::remove_dir_all(dir).unwrap();
}
