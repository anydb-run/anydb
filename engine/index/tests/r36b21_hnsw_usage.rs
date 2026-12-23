//! HNSW write-path usage accounting without pre-commit snapshot reads.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{IndexId, TimeoutBudget};
use anydb_index::{Handle, KvHnsw, KvHnswIndex, NodeWrite, VectorMetric};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvPair, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal, WriteCond,
  WriteItem, WriteOp,
};
use anydb_spi_type::DeadlineMs;
use hio::MockRuntime;
use hlc_clock::HlcTs;
use ordkey::prefix_end;

type TestResult = Result<(), Box<dyn error::Error>>;

fn spec(index_id: u64) -> KvHnsw {
  KvHnsw {
    phys_table_id: 4096,
    index_id: IndexId::new(index_id),
  }
}

#[derive(Default)]
struct GetLog {
  req_cnt: RefCell<usize>,
  keys: RefCell<Vec<Vec<Vec<u8>>>>,
}

#[derive(Clone)]
struct LoggingStore {
  inner: ScopedMemKvStore,
  log: Rc<GetLog>,
}

impl KvStore for LoggingStore {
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
    *self.log.req_cnt.borrow_mut() += 1;
    self.log.keys.borrow_mut().push(vec![key.to_vec()]);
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
    let keys: Vec<Vec<u8>> = key_li.iter().map(|key| key.to_vec()).collect();
    *self.log.req_cnt.borrow_mut() += 1;
    self.log.keys.borrow_mut().push(keys);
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
    self.inner.begin(deadline).await
  }
}

async fn prefix_byte(kv: &ScopedMemKvStore, prefix: &[u8]) -> Result<u64, anydb_spi_kv::KvErr> {
  let Some(end) = prefix_end(prefix) else {
    return Ok(0);
  };
  let pair_li = kv
    .scan(&KeyRange::forward(prefix, end, 100_000), None, None)
    .await?;
  Ok(
    pair_li
      .into_iter()
      .map(|pair| u64::try_from(pair.key.len().saturating_add(pair.val.len())).unwrap_or(u64::MAX))
      .sum(),
  )
}

#[test]
fn r36b21_new_batch_commit_keeps_three_staging_reads() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let inner = cluster.scoped_by_name("anydb")?;
    let log = Rc::new(GetLog::default());
    let client = LoggingStore {
      inner: inner.clone(),
      log: Rc::clone(&log),
    };
    let spec = spec(3601);
    let mut index = KvHnswIndex::new(client, spec.clone(), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let vector = [1.0_f32, 2.0];
    let node_li: Vec<u64> = (1..=256).collect();
    let write_li: Vec<NodeWrite<'_>> = node_li
      .iter()
      .map(|&node| NodeWrite {
        node,
        vector: &vector,
        neighbor_li: &[],
      })
      .collect();
    index.put_and_enqueue_batch(&write_li, budget).await?;
    assert_eq!(
      *log.req_cnt.borrow(),
      3,
      "staging reads only config, adjacency and tombstones"
    );
    let observed_key_li: Vec<Vec<u8>> = node_li
      .iter()
      .flat_map(|&node| [spec.vector_key(node), spec.delta_key(node)])
      .collect::<Result<Vec<_>, _>>()?;
    for key in &observed_key_li {
      assert!(
        log.keys.borrow().iter().any(|request| request.contains(key)),
        "vector and delta old widths must ride the existing staging reads"
      );
    }
    let (delta, ts) = index.take_usage_delta();
    assert!(ts > 0);
    let expected = i128::from(prefix_byte(&inner, &prefix_of(&spec)?).await?);
    assert_eq!(i128::from(delta), expected);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r36b26_restart_and_repeated_tombstone_old_widths_close_usage() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(3603);
    let prefix = spec.base_prefix()?;
    let budget = TimeoutBudget::empty();
    let node = 7_u64;
    let vector = [1.0_f32, 2.0];
    let write_li = [NodeWrite {
      node,
      vector: &vector,
      neighbor_li: &[],
    }];
    let mut total = 0_i128;

    let mut first = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 16)?;
    first.put_and_enqueue_batch(&write_li, budget).await?;
    total += i128::from(first.take_usage_delta().0);
    assert_eq!(
      total,
      i128::from(prefix_byte(&kv, &prefix).await?),
      "usage must match physical graph bytes after each step"
    );

    // A fresh instance does not remember `node` in `pending`, so the existing
    // delta row must be observed from storage rather than treated as new.
    let mut second = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 16)?;
    let updated = [-0.25_f32, 0.5];
    let update_li = [NodeWrite {
      node,
      vector: &updated,
      neighbor_li: &[],
    }];
    second.put_and_enqueue_batch(&update_li, budget).await?;
    total += i128::from(second.take_usage_delta().0);
    assert_eq!(
      total,
      i128::from(prefix_byte(&kv, &prefix).await?),
      "usage must match physical graph bytes after each step"
    );

    // Re-queueing an already persisted delta is an overwrite of equal width.
    let mut queue_again = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 16)?;
    queue_again.enqueue(node, budget).await?;
    let (queue_delta, _) = queue_again.take_usage_delta();
    assert_eq!(
      queue_delta, 0,
      "existing delta overwrite has zero byte delta"
    );

    let mut tombstone = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 16)?;
    tombstone.mark_tombstone(node, budget).await?;
    total += i128::from(tombstone.take_usage_delta().0);
    assert_eq!(
      total,
      i128::from(prefix_byte(&kv, &prefix).await?),
      "usage must match physical graph bytes after each step"
    );

    // A second tombstone overwrites an existing tombstone row with the same
    // width; it must not be charged again as newly created bytes.
    tombstone.mark_tombstone(node, budget).await?;
    let (tombstone_delta, _) = tombstone.take_usage_delta();
    assert_eq!(
      tombstone_delta, 0,
      "repeated tombstone overwrite must report zero bytes"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r36b26_old_vector_raw_width_controls_signed_delta() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(3604);
    let prefix = spec.base_prefix()?;
    let node = 9_u64;
    let old_vector_key = spec.vector_key(node)?;
    kv.write_batch(
      &[WriteItem {
        key: old_vector_key,
        op: WriteOp::Put(vec![0xAA_u8; 4_096]),
        cond: WriteCond::None,
      }],
      None,
    )
    .await?;
    let before = i128::from(prefix_byte(&kv, &prefix).await?);
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 16)?;
    let vector = [1.0_f32, 2.0];
    let write_li = [NodeWrite {
      node,
      vector: &vector,
      neighbor_li: &[],
    }];
    index.put_and_enqueue_batch(&write_li, TimeoutBudget::empty()).await?;
    let (delta, _) = index.take_usage_delta();
    let after = i128::from(prefix_byte(&kv, &prefix).await?);
    assert_eq!(
      i128::from(delta),
      after - before,
      "usage delta must use the actual old raw vector width"
    );
    assert!(
      delta < 0,
      "shrinking an oversized old row must report a signed deduction"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

fn prefix_of(spec: &KvHnsw) -> Result<Vec<u8>, anydb_index::Error> {
  spec.base_prefix()
}

#[test]
fn r36b21_usage_delta_closes_across_update_mapping_and_tombstone() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(3602);
    let prefix = spec.base_prefix()?;
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let node = (1_u64..=1000)
      .find(|&id| KvHnsw::node_level(id, 16, 12) > 0)
      .ok_or("missing multi-level node")?;
    let handle = Handle::Int(node as i64);
    assert_eq!(index.bind_node(&handle, budget).await?, node);
    let vector = [0.25_f32, -0.5];
    let write_li = [NodeWrite {
      node,
      vector: &vector,
      neighbor_li: &[],
    }];
    index.put_and_enqueue_batch(&write_li, budget).await?;
    let mut total = 0_i128;
    let take = |index: &KvHnswIndex<_>, total: &mut i128| {
      let (delta, _) = index.take_usage_delta();
      *total += i128::from(delta);
    };
    take(&index, &mut total);
    assert_eq!(total, i128::from(prefix_byte(&kv, &prefix).await?));
    while index.flush_delta(16, budget).await? > 0 {}
    take(&index, &mut total);
    assert_eq!(total, i128::from(prefix_byte(&kv, &prefix).await?));
    let updated = [-0.25_f32, 0.5];
    let update_li = [NodeWrite {
      node,
      vector: &updated,
      neighbor_li: &[],
    }];
    index.put_and_enqueue_batch(&update_li, budget).await?;
    take(&index, &mut total);
    assert_eq!(total, i128::from(prefix_byte(&kv, &prefix).await?));
    while index.flush_delta(16, budget).await? > 0 {}
    take(&index, &mut total);
    assert_eq!(total, i128::from(prefix_byte(&kv, &prefix).await?));
    index.mark_tombstone(node, budget).await?;
    take(&index, &mut total);
    assert_eq!(total, i128::from(prefix_byte(&kv, &prefix).await?));
    while index.flush_delta(16, budget).await? > 0 {}
    take(&index, &mut total);
    assert_eq!(total, i128::from(prefix_byte(&kv, &prefix).await?));
    assert_eq!(index.take_usage_delta().0, 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
