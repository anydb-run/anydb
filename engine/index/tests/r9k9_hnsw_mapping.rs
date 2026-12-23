//! HNSW mapping atomicity, monotonic node allocation and ghost-node regression tests.

use std::{cell::Cell, error, rc::Rc};

use anydb_base::{IndexId, TimeoutBudget};
use anydb_catalog::{CatalogMutation, commit_mutation_li};
use anydb_index::{
  Error, HANDLE_TAG, Handle, KvHnsw, KvHnswIndex, NodeWrite, REVERSE_TAG, VectorMetric,
  hnsw_node_id,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use hio::MockRuntime;
use hlc_clock::HlcTs;

#[derive(Clone)]
struct CommitCountStore {
  inner: ScopedMemKvStore,
  commit_cnt: Rc<Cell<usize>>,
}

impl CommitCountStore {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      commit_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn commit_cnt(&self) -> usize {
    self.commit_cnt.get()
  }
}

struct CommitCountTxn {
  inner: ScopedMemKvTxn,
  commit_cnt: Rc<Cell<usize>>,
}

impl KvTxn for CommitCountTxn {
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
    let res = self.inner.commit(deadline).await?;
    self.commit_cnt.set(self.commit_cnt.get() + 1);
    Ok(res)
  }

  async fn commit_fenced(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    let res = self.inner.commit_fenced(fence_li, deadline).await?;
    self.commit_cnt.set(self.commit_cnt.get() + 1);
    Ok(res)
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for CommitCountStore {
  type Txn = CommitCountTxn;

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
    Ok(CommitCountTxn {
      inner: self.inner.begin(deadline).await?,
      commit_cnt: Rc::clone(&self.commit_cnt),
    })
  }
}

type TestResult = Result<(), Box<dyn error::Error>>;

fn spec(index_id: u64) -> KvHnsw {
  KvHnsw {
    phys_table_id: 4096,
    index_id: IndexId::new(index_id),
  }
}

/// Candidate count of the retired bounded probe, for collision testing.
const RETIRED_PROBE_MAX: u64 = 32;

/// Reproduces one retired probe candidate locally.
fn retired_probe_node_id(handle: &Handle, salt: u64) -> u64 {
  let base = hnsw_node_id(handle);
  if salt == 0 {
    return base;
  }
  let mut seed = [0_u8; 16];
  seed[..8].copy_from_slice(&base.to_be_bytes());
  seed[8..].copy_from_slice(&salt.to_be_bytes());
  ihash::hash64(&seed)
}

fn handle_key(spec: &KvHnsw, node: u64) -> Result<Vec<u8>, Error> {
  let mut key = spec.base_prefix()?;
  key.push(HANDLE_TAG);
  key.extend_from_slice(&KvHnsw::scatter(node).to_be_bytes());
  Ok(key)
}

fn reverse_key(spec: &KvHnsw, handle: &Handle) -> Result<Vec<u8>, Error> {
  let mut key = spec.base_prefix()?;
  key.push(REVERSE_TAG);
  key.push(1);
  key.extend_from_slice(&handle.encode_handle());
  Ok(key)
}

/// Persists one mapping pair as an earlier writer would have left it.
async fn seed_mapping(
  index: &KvHnswIndex<ScopedMemKvStore>,
  node: u64,
  handle: &Handle,
  budget: TimeoutBudget,
) -> Result<(), Error> {
  let spec = index.spec();
  let raw = handle.encode_handle();
  let space = match handle {
    Handle::Int(_) => 0_u8,
    Handle::Common(_) => 1_u8,
  };
  let forward_key = handle_key(spec, node)?;
  let mut reverse_key = spec.base_prefix()?;
  reverse_key.push(REVERSE_TAG);
  reverse_key.push(space);
  reverse_key.extend_from_slice(&raw);
  let mut value = vec![space];
  value.extend_from_slice(&raw);
  let kv = index.backend().clone();
  commit_mutation_li(
    &kv,
    vec![
      CatalogMutation::put(&forward_key, &value),
      CatalogMutation::put(&reverse_key, &node.to_be_bytes()),
    ],
    budget,
  )
  .await?;
  Ok(())
}

#[test]
fn r9k9_bind_stages_mapping_until_atomic_write() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(9101);
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let handle = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 0x41]);
    let handle_raw = handle.encode_handle();

    let node = index.bind_node(&handle, budget).await?;
    assert_eq!(index.node_of_handle(&handle, budget).await?, None);
    assert_eq!(index.handle_of_node(node, budget).await?, None);
    assert!(
      kv.get(&handle_key(&spec, node)?, None, None)
        .await?
        .is_none(),
      "bind alone must not persist its forward mapping row"
    );
    assert!(
      kv.get(&reverse_key(&spec, &handle)?, None, None)
        .await?
        .is_none(),
      "bind alone must not persist its reverse mapping row"
    );

    let vector = [0.0_f32, 0.0];
    let write = [NodeWrite {
      node,
      vector: &vector,
      neighbor_li: &[],
    }];
    index.put_and_enqueue_batch(&write, budget).await?;
    assert_eq!(
      index.handle_of_node(node, budget).await?.as_deref(),
      Some(handle_raw.as_slice())
    );
    assert_eq!(index.node_of_handle(&handle, budget).await?, Some(node));
    assert!(kv.get(&spec.vector_key(node)?, None, None).await?.is_some());
    assert!(kv.get(&spec.delta_key(node)?, None, None).await?.is_some());
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn r9k9_concurrent_cleanup_and_rebind_has_no_ghost_node() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let raw_kv = cluster.scoped_by_name("anydb")?;
    let kv = CommitCountStore::new(raw_kv.clone());
    let spec = spec(9102);
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let handle = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 0x42]);
    let old_vector = [0.0_f32, 0.0];

    let node = index.bind_node(&handle, budget).await?;
    let write = [NodeWrite {
      node,
      vector: &old_vector,
      neighbor_li: &[],
    }];
    index.put_and_enqueue_batch(&write, budget).await?;
    while index.flush_delta(16, budget).await? > 0 {}

    index.mark_tombstone(node, budget).await?;
    // The reinsert reads the reverse mapping before the merge cleans it, so it
    // holds the old node id while the merge deletes the mapping pair.
    assert_eq!(index.bind_node(&handle, budget).await?, node);
    assert_eq!(index.flush_delta(16, budget).await?, 1);
    assert_eq!(index.node_of_handle(&handle, budget).await?, None);
    assert_eq!(index.handle_of_node(node, budget).await?, None);

    let new_vector = [3.0_f32, 4.0];
    let write = [NodeWrite {
      node,
      vector: &new_vector,
      neighbor_li: &[],
    }];
    let txn_before = kv.commit_cnt();
    index.put_and_enqueue_batch(&write, budget).await?;
    assert_eq!(
      kv.commit_cnt() - txn_before,
      1,
      "mapping, vector and delta must commit in one transaction"
    );
    assert!(
      raw_kv
        .get(&handle_key(&spec, node)?, None, None)
        .await?
        .is_some(),
      "the reinsert did not restore its forward mapping"
    );
    assert!(
      raw_kv
        .get(&reverse_key(&spec, &handle)?, None, None)
        .await?
        .is_some()
    );
    assert!(
      raw_kv
        .get(&spec.vector_key(node)?, None, None)
        .await?
        .is_some()
    );
    assert!(
      raw_kv
        .get(&spec.delta_key(node)?, None, None)
        .await?
        .is_some()
    );

    while index.flush_delta(16, budget).await? > 0 {}
    assert_eq!(index.node_of_handle(&handle, budget).await?, Some(node));
    assert_eq!(
      index.handle_of_node(node, budget).await?,
      Some(handle.encode_handle())
    );
    let found = index.search(&new_vector, 1, 8, budget).await?;
    assert_eq!(found.first().map(|(item, _)| *item), Some(node));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn r9k9_monotonic_autoid_replaces_bounded_probe() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let mut index = KvHnswIndex::new(kv, spec(9103), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let handle = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 0x43]);
    // Occupy every candidate the old bounded probe would have tried.
    for salt in 0..RETIRED_PROBE_MAX {
      let node = retired_probe_node_id(&handle, salt);
      seed_mapping(&index, node, &Handle::Int(node as i64), budget).await?;
    }
    let first = index.bind_node(&handle, budget).await?;
    assert!(
      !(0..RETIRED_PROBE_MAX).any(|salt| retired_probe_node_id(&handle, salt) == first),
      "the bound node reused one of the occupied retired probe candidates"
    );
    let other = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 0x44]);
    let second = index.bind_node(&other, budget).await?;
    assert!(
      second > first,
      "common-handle node allocation must be monotonic: {first} then {second}"
    );
    Ok::<(), Error>(())
  })?;
  Ok(())
}
