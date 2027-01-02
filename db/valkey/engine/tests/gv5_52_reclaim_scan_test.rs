//! Regression test for `GV5_52`: narrow `reader_pins_in_txn` scan to target resource prefix.

use core::{cell::Cell, future::Future};
use std::{error::Error, rc::Rc};

use anydb_base::{OrgId, now_ms};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs};
use anydb_valkey_engine::replica::{
  GenerationState, GenerationTracker, READER_LEASE_TTL_MS, ReaderBoard, ReaderLease, Receiver,
  ReclaimBlock, ReclaimCfg, reader_key, reader_owner, reclaim_generation, save_reader_lease,
};
use anydb_valkey_repl::{ReplPos, ReplicaAction, ReplicaApply, SnapshotEntry, SnapshotValue};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn Error>>;

#[derive(Clone)]
struct CountingScanKv {
  inner: MemKvStore,
  reader_prefix: Vec<u8>,
  scanned_keys: Rc<Cell<usize>>,
}

struct CountingScanTxn {
  inner: MemKvTxn,
  reader_prefix: Vec<u8>,
  scanned_keys: Rc<Cell<usize>>,
}

impl KvTxn for CountingScanTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn get(
    &self,
    key: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<Vec<u8>>>> {
    self.inner.get(key, deadline)
  }

  fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
    self.inner.batch_get(key_li, deadline)
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    let pairs = self.inner.scan(range, deadline).await?;
    if range.start.starts_with(&self.reader_prefix) {
      self
        .scanned_keys
        .set(self.scanned_keys.get().saturating_add(pairs.len()));
    }
    Ok(pairs)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let status = self.inner.scan_into(range, out, deadline).await?;
    if range.start.starts_with(&self.reader_prefix) {
      self
        .scanned_keys
        .set(self.scanned_keys.get().saturating_add(out.len()));
    }
    Ok(status)
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  fn lock_keys(
    &mut self,
    keys: &[&[u8]],
    mode: LockMode,
    policy: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<()>> {
    self.inner.lock_keys(keys, mode, policy, deadline)
  }

  fn unlock_keys(&mut self, key_li: &[&[u8]]) -> impl Future<Output = KvResult<()>> {
    self.inner.unlock_keys(key_li)
  }

  fn commit(
    self,
    fences: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<CommitRes>> {
    self.inner.commit(fences, deadline)
  }

  fn rollback(self) -> impl Future<Output = KvResult<()>> {
    self.inner.rollback()
  }
}

impl KvStore for CountingScanKv {
  type Txn = CountingScanTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(CountingScanTxn {
      inner: self.inner.begin(deadline).await?,
      reader_prefix: self.reader_prefix.clone(),
      scanned_keys: Rc::clone(&self.scanned_keys),
    })
  }

  fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<Vec<u8>>>> {
    self.inner.get(key, read_ts, deadline)
  }

  fn batch_get(
    &self,
    keys: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
    self.inner.batch_get(keys, read_ts, deadline)
  }

  fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<VersionedVal>>> {
    self.inner.get_versioned(key, read_ts, deadline)
  }

  fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<ScanStatus>> {
    self.inner.scan_into(range, read_ts, out, deadline)
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  fn write_batch(
    &self,
    fences: &[ShardFence],
    items: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<HlcTs>> {
    self.inner.write_batch(fences, items, deadline)
  }

  fn delete_range(
    &self,
    fences: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<u64>> {
    self.inner.delete_range(fences, start, end, deadline)
  }
}

#[test]
fn gv5_52_reclaim_generation_scans_only_target_resource_leases() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let mem = MemKvStore::new();
    let org = OrgId::new(7);
    let mut rx1 = Receiver::open_for(&mem, org, 1, "a:6379").await?;
    let pos1 = ReplPos::new([b'1'; 40], 10);
    rx1
      .apply(
        vec![
          ReplicaAction::FullResync(pos1),
          ReplicaAction::Snapshot(SnapshotEntry {
            db_id: 0,
            key: b"p:k".to_vec(),
            value: SnapshotValue::String(b"v1".to_vec()),
            expire_at_ms: None,
          }),
          ReplicaAction::Streaming,
        ],
        10,
      )
      .await?;
    let retired_gen = rx1.checkpoint().ok_or("missing gen1")?.generation;
    // Rotate resource 1 to a new generation so retired_gen becomes Retired.
    let mut rx2 = Receiver::open_for(&mem, org, 1, "b:6379").await?;
    rx2
      .apply(
        vec![
          ReplicaAction::FullResync(ReplPos::new([b'2'; 40], 20)),
          ReplicaAction::Streaming,
        ],
        20,
      )
      .await?;

    // Populate many unrelated reader leases on resource 2.
    for owner in 1_u64..=20 {
      save_reader_lease(
        &mem,
        org,
        2,
        reader_owner(owner, 0),
        &ReaderLease {
          expire_ms: now_ms() + READER_LEASE_TTL_MS,
          generation_li: vec![retired_gen],
        },
      )
      .await?;
    }
    let board = ReaderBoard::new(1, 0);
    let pin = board.pin(&mem, org, 1, retired_gen, now_ms()).await?;
    let probe_key = reader_key(org, 0, reader_owner(0, 0));
    let reader_prefix = probe_key[..probe_key.len() - 20].to_vec();

    let scanned = Rc::new(Cell::new(0));
    let counting = CountingScanKv {
      inner: mem.clone(),
      reader_prefix,
      scanned_keys: Rc::clone(&scanned),
    };
    let tracker = GenerationTracker::new();
    let blocked =
      reclaim_generation(&counting, org, retired_gen, &tracker, ReclaimCfg::default()).await?;
    assert_eq!(blocked.blocked, Some(ReclaimBlock::Readers));
    // Only resource 1's single reader lease should have been scanned, never resource 2's 20 leases.
    assert_eq!(scanned.get(), 1);

    drop(pin);
    board.refresh(&mem, now_ms()).await?;
    scanned.set(0);
    let done =
      reclaim_generation(&counting, org, retired_gen, &tracker, ReclaimCfg::default()).await?;
    assert!(done.is_done());
    assert_ne!(GenerationState::Visible, GenerationState::Retired);
    assert_eq!(scanned.get(), 2);
    TestResult::Ok(())
  })
}
