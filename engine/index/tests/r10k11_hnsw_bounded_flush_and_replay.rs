//! Bounded HNSW pending scans, batched flush and lazy deletion (`r10k11`).

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{IndexId, TimeoutBudget};
use anydb_index::{Error, KvHnsw, KvHnswIndex, NodeWrite, VectorMetric};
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

#[test]
fn r10k11_pending_scan_and_flush_are_bounded_and_hide_deleted_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let raw_kv = cluster.scoped_by_name("anydb")?;
    let kv = ScanLogStore::new(raw_kv.clone());
    let spec = spec(1101);
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 64)?;
    let budget = TimeoutBudget::empty();
    let row_cnt = 1_100_usize;
    let deleted = 1_u64;
    let vector_li: Vec<[f32; 2]> = (0..row_cnt).map(|id| [id as f32, 0.0]).collect();
    let write_li: Vec<NodeWrite<'_>> = vector_li
      .iter()
      .enumerate()
      .map(|(node, vector)| NodeWrite {
        node: node as u64,
        vector,
        neighbor_li: &[],
      })
      .collect();
    index.put_and_enqueue_batch(&write_li, budget).await?;
    index.mark_tombstone(deleted, budget).await?;

    // More pending rows than one scan page: the paged top-k search must still
    // return the nearest live pending vectors without an unbounded scan.
    let scan_before = kv.scan_limit_li().len();
    let found = index.search(&[500.0, 0.0], 3, 8, budget).await?;
    let scan_li = kv.scan_limit_li()[scan_before..].to_vec();
    assert!(
      scan_li.len() >= 2,
      "a pending queue wider than one page must be paged: {scan_li:?}"
    );
    assert!(
      scan_li.iter().all(|&limit| limit <= 1_024),
      "pending search used an unbounded scan: {scan_li:?}"
    );
    assert_eq!(
      found.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
      vec![500, 499, 501]
    );

    let flush_before = kv.scan_limit_li().len();
    let mut processed = 0_usize;
    loop {
      let step = index.flush_delta(256, budget).await?;
      if step == 0 {
        break;
      }
      processed += step;
    }
    let flush_scans = kv.scan_limit_li()[flush_before..].to_vec();
    assert!(
      flush_scans.iter().all(|&limit| limit <= 256),
      "flush used an unbounded scan: {flush_scans:?}"
    );
    assert_eq!(processed, row_cnt);
    assert_eq!(index.delta_len(), 0);

    assert!(
      raw_kv
        .get(&spec.vector_key(deleted)?, None, None)
        .await?
        .is_none(),
      "the deleted vector row survived the flush"
    );
    let visible = index.search(&[500.0, 0.0], row_cnt, row_cnt, budget).await?;
    assert!(
      !visible.iter().any(|(id, _)| *id == deleted),
      "the deleted node is still visible"
    );
    let mut seen_li: Vec<u64> = visible.iter().map(|(id, _)| *id).collect();
    seen_li.sort_unstable();
    seen_li.dedup();
    let expected_li: Vec<u64> = (0..row_cnt as u64).filter(|&id| id != deleted).collect();
    assert_eq!(seen_li, expected_li, "every live vector must be searchable");
    Ok::<(), Error>(())
  })?;
  Ok(())
}
