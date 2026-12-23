//! KV-backed HNSW merge, search and entry-migration tests.

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

use anydb_base::{IndexId, TimeoutBudget};
use anydb_index::{
  Error, KvHnsw, KvHnswIndex, NodeWrite, VectorMetric, decode_adjacency, decode_vector,
  encode_adjacency, encode_vector,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use hio::MockRuntime;
use hlc_clock::HlcTs;

mod entry_relink;
mod flush;
mod tombstone;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Test wrapper recording commit counts, scan limits and optional conflict injection.
#[derive(Clone)]
pub(crate) struct CountingStore {
  inner: ScopedMemKvStore,
  commit_cnt: Rc<Cell<usize>>,
  fail_next_commit: Rc<Cell<bool>>,
  scan_limits: Rc<RefCell<Vec<usize>>>,
}

impl CountingStore {
  pub(crate) fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      commit_cnt: Rc::new(Cell::new(0)),
      fail_next_commit: Rc::new(Cell::new(false)),
      scan_limits: Rc::new(RefCell::new(Vec::new())),
    }
  }

  pub(crate) fn commit_cnt(&self) -> usize {
    self.commit_cnt.get()
  }

  pub(crate) fn inject_commit_conflict(&self) {
    self.fail_next_commit.set(true);
  }

  pub(crate) fn scan_limit_li(&self) -> Vec<usize> {
    self.scan_limits.borrow().clone()
  }
}

pub(crate) struct CountingTxn {
  inner: ScopedMemKvTxn,
  commit_cnt: Rc<Cell<usize>>,
  fail_next_commit: Rc<Cell<bool>>,
}

impl KvTxn for CountingTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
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

  async fn commit(self, deadline: Option<DeadlineMs>) -> KvResult<CommitRes> {
    if self.fail_next_commit.replace(false) {
      let _ = self.inner.rollback().await;
      return Err(KvErr::Conflict);
    }
    let res = self.inner.commit(deadline).await?;
    self.commit_cnt.set(self.commit_cnt.get() + 1);
    Ok(res)
  }

  async fn commit_fenced(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    if self.fail_next_commit.replace(false) {
      let _ = self.inner.rollback().await;
      return Err(KvErr::Conflict);
    }
    let res = self.inner.commit_fenced(fence_li, deadline).await?;
    self.commit_cnt.set(self.commit_cnt.get() + 1);
    Ok(res)
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for CountingStore {
  type Txn = CountingTxn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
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
    self.scan_limits.borrow_mut().push(range.limit);
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.scan_limits.borrow_mut().push(range.limit);
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(item_li, deadline).await
  }

  async fn write_batch_fenced(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self
      .inner
      .write_batch_fenced(fence_li, item_li, deadline)
      .await
  }

  async fn delete_range(
    &self,
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.inner.delete_range(start, end, deadline).await
  }

  async fn delete_range_fenced(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range_fenced(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(CountingTxn {
      inner: self.inner.begin(deadline).await?,
      commit_cnt: Rc::clone(&self.commit_cnt),
      fail_next_commit: Rc::clone(&self.fail_next_commit),
    })
  }
}

#[test]
fn kv_hnsw_vector_wire_roundtrip() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let vector = vec![0.125_f32, -0.25, 0.5, 1.0];
    let raw = encode_vector(&vector)?;
    assert_eq!(decode_vector(&raw)?, vector);
    let neighbor_li = vec![1_u64, 2, 3];
    assert_eq!(
      decode_adjacency(&encode_adjacency(&neighbor_li))?,
      neighbor_li
    );
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn kv_hnsw_index_flush_and_search() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = KvHnsw {
      phys_table_id: 4096,
      index_id: IndexId::new(5),
    };
    let mut index = KvHnswIndex::new(kv, spec, VectorMetric::L2, 32)?;
    index
      .put_node(1, &[0.0, 0.0, 0.0, 0.0], &[2, 3], TimeoutBudget::empty())
      .await?;
    index
      .put_node(2, &[0.1, 0.0, 0.0, 0.0], &[1], TimeoutBudget::empty())
      .await?;
    index
      .put_node(3, &[9.0, 9.0, 9.0, 9.0], &[1], TimeoutBudget::empty())
      .await?;
    index.enqueue(1, TimeoutBudget::empty()).await?;
    index.enqueue(2, TimeoutBudget::empty()).await?;
    index.enqueue(3, TimeoutBudget::empty()).await?;
    assert_eq!(index.flush_delta(10, TimeoutBudget::empty()).await?, 3);
    assert_eq!(index.delta_len(), 0);

    let found = index
      .search(&[0.0, 0.0, 0.0, 0.0], 2, 8, TimeoutBudget::empty())
      .await?;
    assert_eq!(found.first().map(|item| item.0), Some(1));
    index.mark_tombstone(2, TimeoutBudget::empty()).await?;
    let found = index
      .search(&[0.1, 0.0, 0.0, 0.0], 2, 8, TimeoutBudget::empty())
      .await?;
    assert!(!found.iter().any(|(id, _)| *id == 2));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn kv_hnsw_reject_invalid_layout() -> TestResult {
  assert!(
    KvHnsw {
      phys_table_id: 1,
      index_id: IndexId::new(1),
    }
    .validate()
    .is_err()
  );
  assert!(
    KvHnsw {
      phys_table_id: 4096,
      index_id: IndexId::new(u64::MAX),
    }
    .validate()
    .is_err()
  );
  Ok(())
}

#[test]
fn batch_put_and_enqueue_becomes_searchable_after_flush() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = CountingStore::new(cluster.scoped_by_name("anydb")?);
    let spec = KvHnsw {
      phys_table_id: 4096,
      index_id: IndexId::new(12),
    };
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 32)?;
    let vectors = [[0.0_f32, 0.0], [0.1, 0.0], [0.2, 0.0]];
    let node_li: Vec<NodeWrite<'_>> = vectors
      .iter()
      .enumerate()
      .map(|(node, vector)| NodeWrite {
        node: node as u64,
        vector,
        neighbor_li: &[],
      })
      .collect();
    let txn_before = kv.commit_cnt();
    index
      .put_and_enqueue_batch(&node_li, TimeoutBudget::empty())
      .await?;
    assert_eq!(
      kv.commit_cnt() - txn_before,
      1,
      "a batch must commit its vectors and queue rows in one transaction"
    );
    for node in 0..vectors.len() as u64 {
      assert!(kv.get(&spec.vector_key(node)?, None, None).await?.is_some());
      assert!(kv.get(&spec.delta_key(node)?, None, None).await?.is_some());
    }
    assert_eq!(index.delta_len(), 3);
    assert_eq!(index.flush_delta(16, TimeoutBudget::empty()).await?, 3);
    assert_eq!(index.delta_len(), 0);
    let found = index
      .search(&[0.0, 0.0], 3, 8, TimeoutBudget::empty())
      .await?;
    assert_eq!(found.len(), 3);
    assert_eq!(found.first().map(|(id, _)| *id), Some(0));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn rewriting_a_node_drops_its_stale_higher_level_adjacency() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = KvHnsw {
      phys_table_id: 4096,
      index_id: IndexId::new(13),
    };
    let mut index = KvHnswIndex::new(kv, spec, VectorMetric::L2, 8)?;
    let warm: Rc<[u64]> = Rc::from(&[7_u64, 8][..]);
    index.upper().insert(1, 5, warm);
    assert!(index.upper().get(1, 5).is_some());
    index
      .put_node(5, &[0.0, 0.0], &[1], TimeoutBudget::empty())
      .await?;
    assert!(
      index.upper().get(1, 5).is_none(),
      "a rewrite must invalidate every stale level of the node"
    );
    assert!(index.upper().get(0, 5).is_some());
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn evicted_cache_still_serves_search_from_the_same_snapshot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = KvHnsw {
      phys_table_id: 4096,
      index_id: IndexId::new(11),
    };
    let mut index = KvHnswIndex::new(kv, spec, VectorMetric::L2, 1)?;
    for node in 0..16_u64 {
      let offset = node as f32 * 0.01;
      index
        .put_node(node, &[offset, offset], &[], TimeoutBudget::empty())
        .await?;
      index.enqueue(node, TimeoutBudget::empty()).await?;
    }
    assert_eq!(index.flush_delta(32, TimeoutBudget::empty()).await?, 16);
    let found = index
      .search(&[0.05, 0.05], 3, 8, TimeoutBudget::empty())
      .await?;
    assert_eq!(found.len(), 3);
    assert!(found.iter().any(|(id, _)| *id == 5));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

/// Reads the persisted entry point from the mutable state row.
pub(crate) async fn state_entry_at(
  kv: &ScopedMemKvStore,
  spec: &KvHnsw,
) -> StateResult<Option<u64>> {
  let Some(raw) = kv.get(&spec.state_key()?, None, None).await? else {
    return Ok(None);
  };
  if raw.get(13) != Some(&1) {
    return Ok(None);
  }
  let bytes: [u8; 8] = raw
    .get(14..22)
    .and_then(|slice| slice.try_into().ok())
    .ok_or(Error::CorruptEntry("state row entry width"))?;
  Ok(Some(u64::from_be_bytes(bytes)))
}

type StateResult<T> = Result<T, Error>;
