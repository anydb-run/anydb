//! HNSW incoming-edge cleanup and in-transaction multi-level updates.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{IndexId, TimeoutBudget};
use anydb_catalog::{CatalogMutation, commit_mutation_li};
use anydb_index::{Error, KvHnsw, KvHnswIndex, VectorMetric, decode_adjacency};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvPair, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Clone)]
struct ScanLogStore {
  inner: ScopedMemKvStore,
  scan_limits: Rc<RefCell<Vec<usize>>>,
}

impl ScanLogStore {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      scan_limits: Rc::new(RefCell::new(Vec::new())),
    }
  }

  fn scan_limit_li(&self) -> Vec<usize> {
    self.scan_limits.borrow().clone()
  }
}

impl KvStore for ScanLogStore {
  type Txn = ScopedMemKvTxn;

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
    self.inner.begin(deadline).await
  }
}

fn spec(index_id: u64) -> KvHnsw {
  KvHnsw {
    phys_table_id: 4096,
    index_id: IndexId::new(index_id),
  }
}

async fn flush_all(index: &mut KvHnswIndex<ScanLogStore>) -> Result<(), Error> {
  while index.flush_delta(256, TimeoutBudget::empty()).await? != 0 {}
  Ok(())
}

#[test]
fn r9k9b_cleanup_hides_deleted_node_without_full_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let raw_kv = cluster.scoped_by_name("anydb")?;
    let kv = ScanLogStore::new(raw_kv.clone());
    let spec = spec(9201);
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 32)?;
    for node in 0..4_u64 {
      let offset = node as f32;
      index
        .put_node(node, &[offset, 0.0], &[], TimeoutBudget::empty())
        .await?;
      index.enqueue(node, TimeoutBudget::empty()).await?;
    }
    flush_all(&mut index).await?;

    // Make node 1 report no neighbors while node 2 still points at it, so the
    // deleted node's own outgoing list never reveals the incoming edge.
    let removed = 1_u64;
    let primary = spec.adjacency_key(0, 2)?;
    commit_mutation_li(
      &raw_kv,
      vec![
        CatalogMutation::put(
          &spec.adjacency_key(0, removed)?,
          &anydb_index::encode_adjacency(&[]),
        ),
        CatalogMutation::put(&primary, &anydb_index::encode_adjacency(&[0, removed])),
      ],
      TimeoutBudget::empty(),
    )
    .await?;

    index
      .mark_tombstone(removed, TimeoutBudget::empty())
      .await?;
    let scans_before = kv.scan_limit_li().len();
    flush_all(&mut index).await?;
    let scans = kv.scan_limit_li()[scans_before..].to_vec();
    assert!(
      scans.iter().all(|&limit| limit <= 256),
      "cleanup must not scan a whole adjacency level: {scans:?}"
    );

    assert!(
      raw_kv
        .get(&spec.vector_key(removed)?, None, None)
        .await?
        .is_none(),
      "the deleted node kept its vector row"
    );
    assert!(
      raw_kv
        .get(&spec.adjacency_key(0, removed)?, None, None)
        .await?
        .is_none(),
      "the deleted node kept its adjacency row"
    );
    let found = index
      .search(&[removed as f32, 0.0], 4, 8, TimeoutBudget::empty())
      .await?;
    assert!(
      !found.iter().any(|(id, _)| *id == removed),
      "the deleted node stayed searchable"
    );
    // A dangling incoming edge is tolerated lazily: the survivor row remains
    // readable and search skips the missing neighbor.
    let survivor = raw_kv
      .get(&spec.adjacency_key(0, 2)?, None, None)
      .await?
      .ok_or(Error::CorruptEntry("survivor adjacency row vanished"))?;
    let neighbor_li = decode_adjacency(&survivor)?;
    assert!(neighbor_li.contains(&0));
    Ok::<(), Error>(())
  })?;
  Ok(())
}
