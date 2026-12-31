//! Regression tests for `R2L8_06`: HNSW `entry_fallback` pure `level_of`
//! pruning before reading vector bytes, eliminating unbounded `pending_id_set_at`
//! preloads, and skipping pending vector reads once `merged_best` is non-empty.

use std::{cell::RefCell, cmp::Reverse, error, rc::Rc};

use anydb_base::{IndexId, TimeoutBudget};
use anydb_index::{
  DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL, DELTA_TAG, KvHnsw, KvHnswIndex, VECTOR_TAG, VectorMetric,
  encode_node_layers, encode_vector,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvPair, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal, WriteCond,
  WriteItem, WriteOp,
};
use anydb_spi_type::DeadlineMs;
use hio::MockRuntime;
use hlc_clock::HlcTs;
use ihash::HashSet;

type TestResult = Result<(), Box<dyn error::Error>>;

fn spec(index_id: u64) -> KvHnsw {
  KvHnsw {
    phys_table_id: 4096,
    index_id: IndexId::new(index_id),
  }
}

#[derive(Default)]
struct KvCounters {
  delta_scan_cnt: usize,
  vector_get_cnt: usize,
  delta_get_cnt: usize,
  vector_get_keys: HashSet<Vec<u8>>,
}

#[derive(Clone)]
struct CountingKvStore {
  inner: ScopedMemKvStore,
  vector_prefix: Vec<u8>,
  delta_prefix: Vec<u8>,
  cnt: Rc<RefCell<KvCounters>>,
}

impl CountingKvStore {
  fn new(inner: ScopedMemKvStore, spec: &KvHnsw) -> Result<Self, anydb_index::Error> {
    let mut base = spec.base_prefix()?;
    let mut vector_prefix = base.clone();
    vector_prefix.push(VECTOR_TAG);
    base.push(DELTA_TAG);
    Ok(Self {
      inner,
      vector_prefix,
      delta_prefix: base,
      cnt: Rc::new(RefCell::new(KvCounters::default())),
    })
  }

  fn reset(&self) {
    *self.cnt.borrow_mut() = KvCounters::default();
  }

  fn snapshot(&self) -> (usize, usize, usize) {
    let c = self.cnt.borrow();
    (c.delta_scan_cnt, c.vector_get_cnt, c.delta_get_cnt)
  }

  fn vector_key_was_read(&self, key: &[u8]) -> bool {
    self.cnt.borrow().vector_get_keys.contains(key)
  }

  fn count_key(&self, key: &[u8]) {
    let mut c = self.cnt.borrow_mut();
    if key.starts_with(&self.vector_prefix) {
      c.vector_get_cnt += 1;
      c.vector_get_keys.insert(key.to_vec());
    } else if key.starts_with(&self.delta_prefix) {
      c.delta_get_cnt += 1;
    }
  }
}

impl KvStore for CountingKvStore {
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
    self.count_key(key);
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
      self.count_key(key);
    }
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    if range.start.starts_with(&self.delta_prefix) {
      self.cnt.borrow_mut().delta_scan_cnt += 1;
    }
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if range.start.starts_with(&self.delta_prefix) {
      self.cnt.borrow_mut().delta_scan_cnt += 1;
    }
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

async fn write_bulk_nodes(
  kv: &ScopedMemKvStore,
  spec: &KvHnsw,
  nodes: impl Iterator<Item = u64>,
  mark_delta: bool,
) -> TestResult {
  let empty_adj = encode_node_layers(false, &[&[]])?;
  let fence = kv.shard_fence(&spec.base_prefix()?)?;
  let mut batch = Vec::with_capacity(4096);
  for node in nodes {
    let vec_bytes = encode_vector(&[node as f32, 0.0, 0.0, 0.0])?;
    batch.push(WriteItem {
      key: spec.adjacency_key(node)?,
      op: WriteOp::Put(empty_adj.clone()),
      cond: WriteCond::None,
    });
    batch.push(WriteItem {
      key: spec.vector_key(node)?,
      op: WriteOp::Put(vec_bytes),
      cond: WriteCond::None,
    });
    if mark_delta {
      batch.push(WriteItem {
        key: spec.delta_key(node)?,
        op: WriteOp::Put(vec![1]),
        cond: WriteCond::None,
      });
    }
    if batch.len() >= 4096 {
      kv.write_batch(&[fence], &batch, None).await?;
      batch.clear();
    }
  }
  if !batch.is_empty() {
    kv.write_batch(&[fence], &batch, None).await?;
  }
  Ok(())
}

async fn tombstone_adj_only(kv: &ScopedMemKvStore, spec: &KvHnsw, node: u64) -> TestResult {
  let tomb_adj = encode_node_layers(true, &[&[]])?;
  let fence = kv.shard_fence(&spec.base_prefix()?)?;
  kv.write_batch(
    &[fence],
    &[WriteItem {
      key: spec.adjacency_key(node)?,
      op: WriteOp::Put(tomb_adj),
      cond: WriteCond::None,
    }],
    None,
  )
  .await?;
  Ok(())
}

#[test]
fn r2l8_06_100k_node_fallback_prunes_vector_reads_and_avoids_delta_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(20601);
    let budget = TimeoutBudget::empty();
    let mut seed_idx = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 16)?;

    // Seed node 0 at level 0 so meta + state (delta_empty = true) are persisted,
    // then tombstone it to force `entry_live` into `entry_fallback`.
    let seed_node = (0_u64..)
      .find(|n| KvHnsw::node_level(*n, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL) == 0)
      .ok_or("no level-0 node")?;
    seed_idx
      .put_node(seed_node, &[0.0, 0.0, 0.0, 0.0], &[], budget)
      .await?;
    seed_idx.enqueue(seed_node, budget).await?;
    assert_eq!(seed_idx.flush_delta(16, budget).await?, 1);

    // Populate 100,000 merged nodes (start=10_000..110_000) directly into KV.
    let start_id = 10_000_u64;
    let total_nodes = 100_000_u64;
    write_bulk_nodes(&kv, &spec, start_id..(start_id + total_nodes), false).await?;
    // Tombstone seed_node adjacency directly so persisted `state.delta_empty = true` remains intact.
    tombstone_adj_only(&kv, &spec, seed_node).await?;
    drop(seed_idx);

    let expected_best = (start_id..(start_id + total_nodes))
      .max_by_key(|&n| {
        (
          KvHnsw::node_level(n, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL),
          Reverse(n),
        )
      })
      .ok_or("empty range")?;

    let counting = CountingKvStore::new(kv.clone(), &spec)?;
    counting.reset();
    let read_idx = KvHnswIndex::new(counting.clone(), spec.clone(), VectorMetric::L2, 16)?;
    let hits = read_idx.search(&[0.0, 0.0, 0.0, 0.0], 1, 8, budget).await?;

    let (delta_scans, vector_gets, _delta_gets) = counting.snapshot();
    assert_eq!(
      hits.first().map(|(id, _)| *id),
      Some(expected_best),
      "entry_fallback must pick the exact highest-level lowest-id merged node"
    );
    assert_eq!(
      delta_scans, 0,
      "entry_fallback must not scan delta_prefix when delta_empty is true"
    );
    assert!(
      vector_gets <= 256,
      "level pruning must reduce 100k vector reads to <= 256 record-breakers, got {vector_gets}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r2l8_06_merged_best_nonempty_never_reads_pending_vectors_in_fallback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(20602);
    let budget = TimeoutBudget::empty();
    let mut seed_idx = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 16)?;

    // Choose a level-0 seed, flush it, then add a merged level-1 winner on page 1
    // and 32 high-level (level >= 2) nodes on page 2 that still have delta keys.
    let seed_node = (0_u64..)
      .find(|n| KvHnsw::node_level(*n, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL) == 0)
      .ok_or("no level-0 node")?;
    seed_idx
      .put_node(seed_node, &[0.0, 0.0, 0.0, 0.0], &[], budget)
      .await?;
    seed_idx.enqueue(seed_node, budget).await?;
    assert_eq!(seed_idx.flush_delta(16, budget).await?, 1);

    // Populate page 1 (1..=1023 excluding seed_node) with merged nodes so
    // `merged_best` is already non-empty before page 2, then place 32
    // higher-level pending nodes on page 2.
    write_bulk_nodes(
      &kv,
      &spec,
      (1_u64..=1_023).filter(|&n| n != seed_node),
      false,
    )
    .await?;
    let merged_winner = (1_u64..=1_023)
      .filter(|&n| n != seed_node)
      .max_by_key(|&n| {
        (
          KvHnsw::node_level(n, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL),
          Reverse(n),
        )
      })
      .ok_or("empty page 1")?;
    let winner_level = KvHnsw::node_level(merged_winner, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL);

    let high_pending: Vec<u64> = (20_000_u64..)
      .filter(|n| KvHnsw::node_level(*n, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL) > winner_level)
      .take(32)
      .collect();
    write_bulk_nodes(&kv, &spec, high_pending.iter().copied(), true).await?;

    // Tombstone seed_node adjacency directly so persisted `state.delta_empty = true` remains intact.
    tombstone_adj_only(&kv, &spec, seed_node).await?;
    drop(seed_idx);

    let counting = CountingKvStore::new(kv.clone(), &spec)?;
    counting.reset();
    let read_idx = KvHnswIndex::new(counting.clone(), spec.clone(), VectorMetric::L2, 16)?;
    let hits = read_idx.search(&[0.0, 0.0, 0.0, 0.0], 1, 8, budget).await?;

    let (delta_scans, vector_gets, delta_gets) = counting.snapshot();
    assert_eq!(
      hits.first().map(|(id, _)| *id),
      Some(merged_winner),
      "merged_best must win over higher-level pending nodes"
    );
    assert_eq!(
      delta_scans, 0,
      "must never run unbounded pending_id_set_at scan"
    );
    assert_eq!(
      delta_gets, 33,
      "only merged_winner (1) + the 32 pruned higher-level candidates should check delta_key"
    );
    assert_eq!(
      vector_gets, 3,
      "only tombstoned seed entry_live (1) + merged_winner entry_fallback/greedy (2) should read vectors"
    );
    for pending_node in &high_pending {
      let pending_vk = spec.vector_key(*pending_node)?;
      assert!(
        !counting.vector_key_was_read(&pending_vk),
        "once merged_best is non-empty, pending candidate {pending_node} must trigger 0 vector reads"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
