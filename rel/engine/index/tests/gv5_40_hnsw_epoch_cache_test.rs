//! GV5_40: HNSW `VectorCache` is invalidated completely when `graph_epoch`
//! advances after delete-log overflow so stale vectors never linger in cache.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{IndexId, TimeoutBudget};
use anydb_index::{Error, KvHnsw, KvHnswIndex, NodeWrite, VECTOR_TAG, VectorMetric};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvPair, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Clone)]
struct VecReadTracker {
  inner: ScopedMemKvStore,
  vec_prefix: Vec<u8>,
  vec_reads: Rc<RefCell<Vec<u64>>>,
}

impl VecReadTracker {
  fn new(inner: ScopedMemKvStore, spec: &KvHnsw) -> Result<Self, Error> {
    let mut vec_prefix = spec.base_prefix()?;
    vec_prefix.push(VECTOR_TAG);
    Ok(Self {
      inner,
      vec_prefix,
      vec_reads: Rc::new(RefCell::new(Vec::new())),
    })
  }

  fn reset(&self) {
    self.vec_reads.borrow_mut().clear();
  }

  fn read_nodes(&self) -> Vec<u64> {
    self.vec_reads.borrow().clone()
  }

  fn record_key(&self, key: &[u8]) {
    if let Some(tail) = key.strip_prefix(self.vec_prefix.as_slice())
      && let Ok(bytes) = <[u8; 8]>::try_from(tail)
    {
      self.vec_reads.borrow_mut().push(u64::from_be_bytes(bytes));
    }
  }
}

impl KvStore for VecReadTracker {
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
    self.record_key(key);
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
    for key in key_li {
      self.record_key(key);
    }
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
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.inner.begin(deadline).await
  }
}

#[test]
fn gv5_40_graph_epoch_rotation_clears_warm_vector_cache() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = KvHnsw {
      phys_table_id: 4096,
      index_id: IndexId::new(5401),
    };
    let tracker = VecReadTracker::new(kv.clone(), &spec)?;
    let budget = TimeoutBudget::empty();

    let mut writer = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 512)?;
    let initial: Vec<[f32; 4]> = (0..=260_u32).map(|i| [i as f32, 0.0, 0.0, 0.0]).collect();
    let writes: Vec<NodeWrite<'_>> = initial
      .iter()
      .enumerate()
      .map(|(node, vec)| NodeWrite {
        node: node as u64,
        vector: vec,
        neighbor_li: &[],
      })
      .collect();
    writer.put_and_enqueue_batch(&writes, budget).await?;
    while writer.flush_delta(64, budget).await? > 0 {}

    // Warm reader's VectorCache on node 0.
    let reader = KvHnswIndex::new(tracker.clone(), spec, VectorMetric::L2, 512)?;
    let first = reader.search(&[0.0, 0.0, 0.0, 0.0], 1, 8, budget).await?;
    assert_eq!(first.first().map(|hit| hit.0), Some(0));

    // Overwrite all 261 nodes (> MAX_DELETE_LOG_ENTRIES = 256) so node 0 is
    // evicted from the trimmed delete log and `graph_epoch` increments.
    let updated: Vec<[f32; 4]> = (0..=260_u32)
      .map(|i| {
        if i == 0 {
          [999.0, 0.0, 0.0, 0.0]
        } else {
          [(i as f32) + 1.0, 0.0, 0.0, 0.0]
        }
      })
      .collect();
    let next_writes: Vec<NodeWrite<'_>> = updated
      .iter()
      .enumerate()
      .map(|(node, vec)| NodeWrite {
        node: node as u64,
        vector: vec,
        neighbor_li: &[],
      })
      .collect();
    writer.put_and_enqueue_batch(&next_writes, budget).await?;
    while writer.flush_delta(64, budget).await? > 0 {}

    tracker.reset();
    let second = reader.search(&[2.0, 0.0, 0.0, 0.0], 2, 16, budget).await?;
    assert!(
      second.iter().all(|hit| hit.0 != 0),
      "node 0 vector update after graph_epoch rotation must invalidate warm cache"
    );
    assert!(
      !tracker.read_nodes().is_empty(),
      "graph_epoch rotation must clear VectorCache and reload vectors from KV"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
