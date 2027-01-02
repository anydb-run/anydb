//! Verifies `scan_gc_lease_floor_state` reads `SYS_GC_LEASE` at `LATEST` without `begin()`.

use core::{
  cell::{Cell, RefCell},
  error::Error,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::collections::BTreeMap;

use anydb_spi_kv::{
  CommitRes, GC_LEASE_TAG_BARRIER, GC_LEASE_TAG_LEASE, GC_LEASE_TAG_NODE_GENERATION,
  GC_LEASE_TAG_WATERMARK, GcLeaseFloorState, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, SYS_GC_LEASE_PREFIX, ScanStatus, ShardFence, VersionedVal,
  WriteCond, WriteItem, scan_gc_lease_floor, scan_gc_lease_floor_state,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hlc_clock::HlcTs;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn block_ready<F: Future>(fut: F) -> Result<F::Output, &'static str> {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(out) => Ok(out),
    Poll::Pending => Err("unexpected Pending in synchronous mock store test"),
  }
}

struct MockTxn;

impl KvTxn for MockTxn {
  fn start_ts(&self) -> HlcTs {
    HlcTs::ZERO
  }

  async fn get(&self, _key: &[u8], _deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    Err(KvErr::Internal("unexpected txn::get".into()))
  }

  async fn batch_get(
    &self,
    _key_li: &[&[u8]],
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    Err(KvErr::Internal("unexpected txn::batch_get".into()))
  }

  async fn scan_into(
    &self,
    _range: &KeyRange,
    _out: &mut KvBatch,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    Err(KvErr::Internal("unexpected txn::scan_into".into()))
  }

  fn put(&mut self, _key: Vec<u8>, _val: Vec<u8>) -> KvResult<()> {
    Err(KvErr::Internal("unexpected txn::put".into()))
  }

  fn put_cond(&mut self, _key: Vec<u8>, _val: Vec<u8>, _cond: WriteCond) -> KvResult<()> {
    Err(KvErr::Internal("unexpected txn::put_cond".into()))
  }

  fn delete(&mut self, _key: Vec<u8>) -> KvResult<()> {
    Err(KvErr::Internal("unexpected txn::delete".into()))
  }

  fn delete_cond(&mut self, _key: Vec<u8>, _cond: WriteCond) -> KvResult<()> {
    Err(KvErr::Internal("unexpected txn::delete_cond".into()))
  }

  fn set_txn_source(&mut self, _txn_source: u64) {}

  async fn lock_keys(
    &mut self,
    _key_li: &[&[u8]],
    _mode: LockMode,
    _wait: LockWaitPolicy,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    Err(KvErr::Internal("unexpected txn::lock_keys".into()))
  }

  async fn unlock_keys(&mut self, _key_li: &[&[u8]]) -> KvResult<()> {
    Err(KvErr::Internal("unexpected txn::unlock_keys".into()))
  }

  async fn commit(
    self,
    _fence_li: &[ShardFence],
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    Err(KvErr::Internal("unexpected txn::commit".into()))
  }

  async fn rollback(self) -> KvResult<()> {
    Ok(())
  }
}

type SpyRowMap = BTreeMap<Vec<u8>, Vec<u8>>;

#[derive(Default)]
struct SpyLeaseStore {
  rows: RefCell<SpyRowMap>,
  begin_calls: Cell<usize>,
  scan_read_ts_li: RefCell<Vec<Option<HlcTs>>>,
}

impl SpyLeaseStore {
  fn reset_counters(&self) {
    self.begin_calls.set(0);
    self.scan_read_ts_li.borrow_mut().clear();
  }

  fn put(&self, key: Vec<u8>, val: Vec<u8>) {
    self.rows.borrow_mut().insert(key, val);
  }
}

impl KvStore for SpyLeaseStore {
  type Txn = MockTxn;

  fn epoch(&self) -> Epoch {
    Epoch::new(1)
  }

  fn shard_fence(&self, _key: &[u8]) -> KvResult<ShardFence> {
    Ok(ShardFence::new(ShardId(0), NodeId(1), Epoch::new(1)))
  }

  async fn get(
    &self,
    _key: &[u8],
    _read_ts: Option<HlcTs>,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    Ok(None)
  }

  async fn get_versioned(
    &self,
    _key: &[u8],
    _read_ts: Option<HlcTs>,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    Ok(None)
  }

  async fn batch_get(
    &self,
    _key_li: &[&[u8]],
    _read_ts: Option<HlcTs>,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    Ok(Vec::new())
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.scan_read_ts_li.borrow_mut().push(read_ts);
    let rows = self.rows.borrow();
    let mut out = Vec::new();
    for (k, v) in rows.range(range.start.clone()..) {
      if !range.end.is_empty() && k >= &range.end {
        break;
      }
      out.push(KvPair {
        key: k.clone(),
        val: v.clone(),
      });
      if out.len() >= range.limit {
        break;
      }
    }
    Ok(out)
  }

  async fn scan_into(
    &self,
    _range: &KeyRange,
    _read_ts: Option<HlcTs>,
    _out: &mut KvBatch,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    Ok(ScanStatus::Exhausted)
  }

  async fn write_batch(
    &self,
    _fence_li: &[ShardFence],
    _item_li: &[WriteItem],
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    Err(KvErr::Internal("unexpected write_batch".into()))
  }

  async fn delete_range(
    &self,
    _fence_li: &[ShardFence],
    _start: &[u8],
    _end: &[u8],
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    Err(KvErr::Internal("unexpected delete_range".into()))
  }

  async fn begin(&self, _deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.begin_calls.set(self.begin_calls.get() + 1);
    Err(KvErr::Internal(
      "scan_gc_lease_floor_state must not open a snapshot txn".into(),
    ))
  }
}

fn keyspace_key(tag: u8, ks: u32) -> Vec<u8> {
  let mut k = SYS_GC_LEASE_PREFIX.to_vec();
  k.push(tag);
  k.extend_from_slice(&ks.to_be_bytes());
  k
}

fn pair_val(first: u64, second: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(16);
  out.extend_from_slice(&first.to_be_bytes());
  out.extend_from_slice(&second.to_be_bytes());
  out
}

#[test]
fn scan_gc_lease_floor_uses_latest_without_begin_and_paginates() -> TestResult {
  let store = SpyLeaseStore::default();
  let dl = DeadlineMs(u64::MAX);
  let now_ms = 1_000_000_u64;

  // Empty store returns Unconfigured with 0 begin() calls and LATEST scan.
  assert_eq!(
    block_ready(scan_gc_lease_floor_state(&store, now_ms, dl))??,
    GcLeaseFloorState::Unconfigured
  );
  assert_eq!(store.begin_calls.get(), 0);
  assert_eq!(*store.scan_read_ts_li.borrow(), vec![None]);

  // Seed >256 node generation rows plus multi-keyspace watermarks and barriers to force pagination.
  for node_id in 0..270_u64 {
    let mut k = SYS_GC_LEASE_PREFIX.to_vec();
    k.push(GC_LEASE_TAG_NODE_GENERATION);
    k.extend_from_slice(&node_id.to_be_bytes());
    store.put(k, 1_u64.to_be_bytes().to_vec());
  }
  store.put(keyspace_key(GC_LEASE_TAG_LEASE, 1), vec![0_u8; 32]);
  store.put(
    keyspace_key(GC_LEASE_TAG_WATERMARK, 1),
    pair_val(900_000, 800_000),
  );
  store.put(
    keyspace_key(GC_LEASE_TAG_WATERMARK, 2),
    pair_val(950_000, 900_000),
  );
  let mut barrier_k = keyspace_key(GC_LEASE_TAG_BARRIER, 2);
  barrier_k.extend_from_slice(b"b1");
  store.put(barrier_k, pair_val(700_000, now_ms + 10_000));

  store.reset_counters();
  let floor = block_ready(scan_gc_lease_floor(&store, now_ms, dl))??;
  assert_eq!(floor, Some(700_000));
  assert_eq!(store.begin_calls.get(), 0);
  let scans = store.scan_read_ts_li.borrow();
  assert!(
    scans.len() >= 2,
    "expected multi-page scan (>256 rows), got {} pages",
    scans.len()
  );
  assert!(scans.iter().all(Option::is_none));
  drop(scans);

  // Adding a declared keyspace without a watermark transitions to Blocked without begin().
  store.put(keyspace_key(GC_LEASE_TAG_LEASE, 3), vec![0_u8; 32]);
  store.reset_counters();
  assert_eq!(
    block_ready(scan_gc_lease_floor_state(&store, now_ms, dl))??,
    GcLeaseFloorState::Blocked
  );
  assert_eq!(store.begin_calls.get(), 0);
  assert!(store.scan_read_ts_li.borrow().iter().all(Option::is_none));
  Ok(())
}
