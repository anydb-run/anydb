//! Regression test for GV4_06: GC authorizes a range with the single start
//! fence, and a shard epoch change during deletion fails once before retrying.

use core::cell::Cell;
use std::rc::Rc;

use anydb_base::TimeoutBudget;
use anydb_ddl::{Error as DdlError, GcQueue, GcRoute, table_range};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio::MockRuntime;
use hlc_clock::HlcTs;

use super::common::{
  TestCluster, TestResult, TestStore, TestTxn, abort_token, advance_gc, arm_gc_lease, backend,
  drain_run, table_gc_task,
};

/// Virtual two-shard view over the single-shard scoped mock store.
#[derive(Clone)]
struct TwoShardStore {
  inner: TestStore,
  inner_fence: ShardFence,
  epoch_li: Rc<[Cell<u64>; 2]>,
  bump_s2: Rc<Cell<bool>>,
  covered: Rc<Cell<bool>>,
}

/// Transaction wrapper mapping virtual shard fences back to the inner store.
struct TwoShardTxn {
  inner: TestTxn,
  inner_fence: ShardFence,
}

impl TwoShardStore {
  fn new(inner: TestStore) -> TestResult<Self> {
    let inner_fence = inner.shard_fence(b"probe")?;
    Ok(Self {
      inner,
      inner_fence,
      epoch_li: Rc::new([Cell::new(1), Cell::new(1)]),
      bump_s2: Rc::new(Cell::new(false)),
      covered: Rc::new(Cell::new(false)),
    })
  }

  fn shard_idx(key: &[u8]) -> usize {
    usize::from(key.last().map_or(0, |byte| *byte) & 1)
  }

  fn virtual_fence(&self, key: &[u8]) -> ShardFence {
    let idx = Self::shard_idx(key);
    ShardFence::new(
      ShardId::new(idx as u64),
      self.inner_fence.owner,
      Epoch::new(self.epoch_li[idx].get()),
    )
  }
}

impl KvTxn for TwoShardTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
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

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    _fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(&[self.inner_fence], deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for TwoShardStore {
  type Txn = TwoShardTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    Ok(self.virtual_fence(key))
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    _fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self
      .inner
      .write_batch(&[self.inner_fence], item_li, deadline)
      .await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    let auth = self.virtual_fence(start);
    if !fence_li.contains(&auth) {
      let actual = fence_li
        .iter()
        .find(|fence| fence.shard == auth.shard)
        .map_or(Epoch::new(0), |fence| fence.epoch);
      return Err(KvErr::StaleEpoch {
        expected: auth.epoch,
        actual,
      });
    }
    if fence_li.len() == 1 {
      self.covered.set(true);
    }
    if self.bump_s2.replace(false) {
      let prev = Epoch::new(self.epoch_li[1].get());
      self.epoch_li[1].set(self.epoch_li[1].get().saturating_add(1));
      return Err(KvErr::StaleEpoch {
        expected: Epoch::new(self.epoch_li[1].get()),
        actual: prev,
      });
    }
    self
      .inner
      .delete_range(&[self.inner_fence], start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let inner = self.inner.begin(deadline).await?;
    Ok(TwoShardTxn {
      inner,
      inner_fence: self.inner_fence,
    })
  }
}

#[test]
fn gv3_24_gc_range_fences_cover_all_shards_and_reject_stale_s2() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = backend(&cluster)?;
    let range = table_range(4_096);
    let write_li: Vec<_> = (0..1_025_u32)
      .map(|idx| {
        let mut key = range.0.clone();
        key.extend_from_slice(&idx.to_be_bytes());
        (codec.pack_key(&key), Some(vec![1_u8]))
      })
      .collect();
    cluster.commit_write(write_li).await?;

    let budget = TimeoutBudget::empty();
    let mut queue = GcQueue::new();
    queue
      .persist(&codec, &kv, &table_gc_task(1, 4_096, 1_000), budget)
      .await?;
    let abort = abort_token();
    let stamp = arm_gc_lease(&kv, codec.id().get()).await?;
    let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    let store = TwoShardStore::new(kv.clone())?;

    store.bump_s2.set(true);
    let err = queue
      .drain_routed(
        GcRoute {
          target_li: &[],
          safe_point: &cluster,
        },
        &codec,
        &store,
        safe,
        drain_run(stamp, &abort),
      )
      .await
      .err()
      .ok_or("a shard epoch change during deletion must fail the drain")?;
    if !matches!(err, DdlError::Kv(KvErr::StaleEpoch { .. })) {
      return Err(format!("unexpected drain error: {err}").into());
    }
    if !cluster.destroy_li().is_empty() {
      return Err("a stale epoch must not delete the range".into());
    }

    let done = queue
      .drain_routed(
        GcRoute {
          target_li: &[],
          safe_point: &cluster,
        },
        &codec,
        &store,
        safe,
        drain_run(stamp, &abort),
      )
      .await?;
    if done != 1 {
      return Err(format!("expected one retired task, got {done}").into());
    }
    if !store.covered.get() {
      return Err("delete_range must be authorized by the single start fence".into());
    }
    if cluster.destroy_li().len() != 1 {
      return Err("the multi-shard range must be destroyed once".into());
    }
    if !queue.pending_li(&kv, budget).await?.is_empty() {
      return Err("a retired task row must be removed".into());
    }
    Ok(())
  }))
}
