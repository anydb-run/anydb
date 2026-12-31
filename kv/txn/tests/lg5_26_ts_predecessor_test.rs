//! Shared timestamp predecessor saturation and transaction watermark entry tests.

#[path = "support/t04_env.rs"]
mod t04_env;

use core::cell::Cell;
use std::{fs, rc::Rc};

use anydb_kv_txn::{
  KeyGateMgr, PrepareItem, PrepareReq, TxnCleanupSafePoint, participant_cleanup_txns_with_gate,
  participant_commit_with_gate, participant_prepare_tracked_with_gate, poll_shard_cdc_raw, prev_ts,
  resolved_ts_from_bounds,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{CdcCursor, WriteCond, WriteOp};
use hlc_clock::{HlcClock, HlcTs, WallClock};
use t04_env::{next_dir, open_lsm};

type TestEngine = anydb_kv_lsm::LsmEngine<MemObjStore, hio::PlatDriver>;

#[derive(Clone)]
struct TestClock(Rc<Cell<u64>>);

impl TestClock {
  fn new(now_ms: u64) -> Self {
    Self(Rc::new(Cell::new(now_ms)))
  }

  fn set(&self, now_ms: u64) {
    self.0.set(now_ms);
  }
}

impl WallClock for TestClock {
  fn now_ms(&self) -> u64 {
    self.0.get()
  }
}

fn next_ts(ts: HlcTs) -> HlcTs {
  match ts.logical.checked_add(1) {
    Some(logical) => HlcTs::new(ts.physical_ms, logical),
    None => HlcTs::new(ts.physical_ms + 1, 0),
  }
}

fn prepare_req(txn_id: u64, start_ts: HlcTs, key: &[u8]) -> PrepareReq {
  PrepareReq {
    txn_id,
    start_ts,
    primary_key: key.to_vec(),
    is_primary: true,
    lock_ttl_ms: 5_000,
    item_li: vec![PrepareItem {
      key: key.to_vec(),
      op: WriteOp::Put(b"lg5-26-val".to_vec()),
      cond: WriteCond::None,
      txn_source: 0,
      conflict_ts: start_ts,
    }],
  }
}

async fn commit_tracked_primary(
  engine: &TestEngine,
  clock: &HlcClock<TestClock>,
  gate: &KeyGateMgr,
  txn_id: u64,
  key: &[u8],
) -> (HlcTs, HlcTs) {
  let start = clock.now().unwrap();
  participant_prepare_tracked_with_gate(engine, clock, prepare_req(txn_id, start, key), &[], gate)
    .await
    .unwrap();
  let commit = clock.now().unwrap();
  participant_commit_with_gate(engine, clock, txn_id, start, commit, gate)
    .await
    .unwrap();
  (start, commit)
}

#[test]
fn zero_timestamp_stays_zero() {
  assert_eq!(prev_ts(HlcTs::ZERO), HlcTs::ZERO);
}

#[test]
fn first_logical_tick_steps_down_inside_same_millisecond() {
  assert_eq!(prev_ts(HlcTs::new(9, 1)), HlcTs::new(9, 0));
}

#[test]
fn millisecond_switch_borrows_max_logical_counter() {
  assert_eq!(prev_ts(HlcTs::new(9, 0)), HlcTs::new(8, u32::MAX));
}

#[test]
fn max_logical_counter_steps_down_inside_same_millisecond() {
  assert_eq!(
    prev_ts(HlcTs::new(9, u32::MAX)),
    HlcTs::new(9, u32::MAX - 1)
  );
}

#[test]
fn max_timestamp_steps_down_inside_same_millisecond() {
  let max = HlcTs::new(u64::MAX, u32::MAX);
  assert_eq!(prev_ts(max), HlcTs::new(u64::MAX, u32::MAX - 1));
}

#[test]
fn non_zero_predecessor_is_immediate() {
  let samples = [
    HlcTs::new(1, 0),
    HlcTs::new(1, 1),
    HlcTs::new(1, u32::MAX),
    HlcTs::new(u64::MAX, 0),
    HlcTs::new(u64::MAX, 1),
    HlcTs::new(u64::MAX, u32::MAX),
  ];
  for ts in samples {
    let prev = prev_ts(ts);
    assert!(prev < ts, "predecessor of {ts:?} must be strictly smaller");
    assert_eq!(
      next_ts(prev),
      ts,
      "no timestamp may lie between {prev:?} and {ts:?}"
    );
  }
}

#[test]
fn resolved_ts_stops_at_in_flight_predecessor() {
  let pending = HlcTs::new(120, 0);
  assert_eq!(
    resolved_ts_from_bounds(None, Some(pending)),
    prev_ts(pending)
  );
}

#[test]
fn resolved_ts_keeps_lower_intent_bound() {
  let intent = HlcTs::new(80, 3);
  let pending = HlcTs::new(120, 0);
  assert_eq!(resolved_ts_from_bounds(Some(intent), Some(pending)), intent);
}

#[test]
fn resolved_ts_without_bounds_is_max_timestamp() {
  assert_eq!(
    resolved_ts_from_bounds(None, None),
    HlcTs::new(u64::MAX, u32::MAX)
  );
}

#[hio::test]
async fn cleanup_and_cdc_watermarks_stop_at_pending_predecessor() {
  let dir = next_dir("lg5-26-watermarks");
  let obj = MemObjStore::new();
  let shard = open_lsm(&dir, 7, 1, obj).await;
  let gate = KeyGateMgr::new();
  let wall = TestClock::new(30_000);
  let clock = HlcClock::new(wall.clone(), 500).unwrap();

  let (..) = commit_tracked_primary(&shard, &clock, &gate, 1, b"k1").await;
  wall.set(30_005);
  let pending_start = clock.now().unwrap();
  assert_eq!(pending_start.logical, 0);
  participant_prepare_tracked_with_gate(
    &shard,
    &clock,
    prepare_req(2, pending_start, b"k2"),
    &[],
    &gate,
  )
  .await
  .unwrap();

  let _guard = shard.begin_commit_ts(pending_start.physical_ms, pending_start.logical);
  let stats = participant_cleanup_txns_with_gate(
    &shard,
    TxnCleanupSafePoint {
      safe_ts: HlcTs::new(u64::MAX, u32::MAX),
      absorbed_seq: None,
      batch_limit: 0,
    },
    &gate,
  )
  .await
  .unwrap();
  let page = poll_shard_cdc_raw(&shard, CdcCursor::ZERO, 0, false)
    .await
    .unwrap();

  let expected = prev_ts(pending_start);
  assert_eq!(expected, HlcTs::new(30_004, u32::MAX));
  assert_eq!(stats.cleaned_cnt, 1);
  assert_eq!(stats.persisted_safe_ts, expected);
  assert_eq!(page.resolved_ts, expected);
  assert!(stats.persisted_safe_ts < pending_start);
  assert!(page.resolved_ts < pending_start);
  drop(shard);
  fs::remove_dir_all(dir).unwrap();
}

#[hio::test]
async fn cdc_watermark_without_bounds_is_max_timestamp() {
  let dir = next_dir("lg5-26-cdc-empty");
  let obj = MemObjStore::new();
  let shard = open_lsm(&dir, 7, 1, obj).await;
  let page = poll_shard_cdc_raw(&shard, CdcCursor::ZERO, 0, false)
    .await
    .unwrap();
  assert_eq!(page.resolved_ts, HlcTs::new(u64::MAX, u32::MAX));
  drop(shard);
  fs::remove_dir_all(dir).unwrap();
}
