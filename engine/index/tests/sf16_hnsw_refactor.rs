//! SF16 regression tests: raw 64B-alignable vector wire layout, merged
//! multi-layer adjacency+tombstone row, sequential node keys and fixed-width LE state.

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

use anydb_base::{IndexId, TimeoutBudget};
use anydb_index::{
  ADJACENCY_TAG, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL, Error, KvHnsw, KvHnswIndex, VECTOR_TAG,
  VectorMetric, decode_vector, encode_vector,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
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

#[derive(Clone)]
struct ReadStatsKv {
  inner: ScopedMemKvStore,
  adj_prefix: Vec<u8>,
  vec_prefix: Vec<u8>,
  batch_keys: Rc<Cell<usize>>,
  adj_gets: Rc<Cell<usize>>,
  vec_gets: Rc<Cell<usize>>,
  other_gets: Rc<Cell<usize>>,
  requested: Rc<RefCell<Vec<Vec<u8>>>>,
}

impl ReadStatsKv {
  fn new(inner: ScopedMemKvStore, spec: &KvHnsw) -> Result<Self, Error> {
    let base = spec.base_prefix()?;
    let mut adj_prefix = base.clone();
    adj_prefix.push(ADJACENCY_TAG);
    let mut vec_prefix = base;
    vec_prefix.push(VECTOR_TAG);
    Ok(Self {
      inner,
      adj_prefix,
      vec_prefix,
      batch_keys: Rc::new(Cell::new(0)),
      adj_gets: Rc::new(Cell::new(0)),
      vec_gets: Rc::new(Cell::new(0)),
      other_gets: Rc::new(Cell::new(0)),
      requested: Rc::new(RefCell::new(Vec::new())),
    })
  }

  fn reset(&self) {
    self.batch_keys.set(0);
    self.adj_gets.set(0);
    self.vec_gets.set(0);
    self.other_gets.set(0);
    self.requested.borrow_mut().clear();
  }
}

struct ReadStatsTxn {
  inner: ScopedMemKvTxn,
}

impl KvTxn for ReadStatsTxn {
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

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for ReadStatsKv {
  type Txn = ReadStatsTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self
      .batch_keys
      .set(self.batch_keys.get().saturating_add(key_li.len()));
    for key in key_li {
      self.requested.borrow_mut().push(key.to_vec());
      if key.starts_with(&self.adj_prefix) {
        self.adj_gets.set(self.adj_gets.get().saturating_add(1));
      } else if key.starts_with(&self.vec_prefix) {
        self.vec_gets.set(self.vec_gets.get().saturating_add(1));
      } else {
        self.other_gets.set(self.other_gets.get().saturating_add(1));
      }
    }
    self.inner.batch_get(key_li, ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, ts, out, deadline).await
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
    Ok(ReadStatsTxn {
      inner: self.inner.begin(deadline).await?,
    })
  }
}

#[test]
fn sf16_1536_dim_vector_is_6144_bytes_raw_le() -> TestResult {
  let vector: Vec<f32> = (0..1536).map(|i| (i as f32) * 0.25 - 10.0).collect();
  let encoded = encode_vector(&vector)?;
  assert_eq!(
    encoded.len(),
    6144,
    "1536-dim vector must occupy exactly 6144 bytes without 4B dim header"
  );
  assert_eq!(decode_vector(&encoded)?, vector);
  Ok(())
}

#[test]
fn sf16_sequential_node_keys_without_biject64_and_fixed_le_state() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(1601);
    let budget = TimeoutBudget::empty();
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 32)?;
    for node in 1..=8_u64 {
      index
        .put_node(node, &[node as f32, 0.0, 0.0, 0.0], &[], budget)
        .await?;
      index.enqueue(node, budget).await?;
    }
    while index.flush_delta(32, budget).await? > 0 {}

    // Vector keys must preserve sequential node_id ordering (no biject64 scatter).
    let vec_prefix = spec.vector_prefix()?;
    let vec_end = prefix_end(&vec_prefix).ok_or("vector prefix has no end")?;
    let vec_pairs = kv
      .scan(
        &KeyRange::forward(vec_prefix.clone(), vec_end, 64),
        None,
        None,
      )
      .await?;
    let got_ids: Vec<u64> = vec_pairs
      .iter()
      .map(|pair| {
        let tail: [u8; 8] = pair.key[vec_prefix.len()..].try_into()?;
        Ok::<u64, Box<dyn error::Error>>(u64::from_be_bytes(tail))
      })
      .collect::<Result<_, _>>()?;
    assert_eq!(
      got_ids,
      vec![1, 2, 3, 4, 5, 6, 7, 8],
      "vector keys must stay in sequential node_id order"
    );

    // State row must be fixed 30-byte version 4 in little-endian.
    let state_raw = kv
      .get(&spec.state_key()?, None, None)
      .await?
      .ok_or("missing state row")?;
    assert_eq!(state_raw.first(), Some(&4), "state row must be version 4");
    assert_eq!(state_raw.len(), 30, "state row must be fixed 30 bytes");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn sf16_cold_and_warm_search_reads_at_most_2_and_1_keys_per_node() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let raw_kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(1602);
    let budget = TimeoutBudget::empty();
    let mut writer = KvHnswIndex::new(raw_kv.clone(), spec.clone(), VectorMetric::L2, 64)?;
    let node_cnt = 12_u64;
    for node in 0..node_cnt {
      writer
        .put_node(node, &[node as f32, 0.0, 0.0, 0.0], &[], budget)
        .await?;
      writer.enqueue(node, budget).await?;
    }
    while writer.flush_delta(64, budget).await? > 0 {}

    // Flush all nodes (including any tombstones) so the graph is clean and `delta_empty == true`.
    let high_node = (100_u64..10_000)
      .find(|id| KvHnsw::node_level(*id, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL) >= 1)
      .ok_or("missing high-level node")?;
    writer
      .put_node(high_node, &[5.5, 0.0, 0.0, 0.0], &[], budget)
      .await?;
    writer.enqueue(high_node, budget).await?;
    while writer.flush_delta(64, budget).await? > 0 {}

    let base = spec.base_prefix()?;
    let end = prefix_end(&base).ok_or("base prefix has no end")?;
    let all_pairs = raw_kv
      .scan(&KeyRange::forward(base.clone(), end, 1_000), None, None)
      .await?;
    let separate_tombstones = all_pairs
      .iter()
      .filter(|pair| pair.key.get(base.len()) == Some(&b'd'))
      .count();
    assert_eq!(
      separate_tombstones, 0,
      "separate TOMBSTONE_TAG ('d') rows must not exist"
    );
    let adj_rows_for_high = all_pairs
      .iter()
      .filter(|pair| pair.key.get(base.len()) == Some(&ADJACENCY_TAG))
      .filter(|pair| pair.key[base.len() + 1..] == high_node.to_be_bytes())
      .count();
    assert_eq!(
      adj_rows_for_high, 1,
      "multi-layer node must occupy exactly 1 merged adjacency row"
    );

    // Cold reader search: at most 2 keys (vector + merged adj) per node, 0 separate tombstone reads.
    let counting = ReadStatsKv::new(raw_kv.clone(), &spec)?;
    let reader = KvHnswIndex::new(counting.clone(), spec.clone(), VectorMetric::L2, 128)?;
    counting.reset();
    let cold_hits = reader.search(&[5.0, 0.0, 0.0, 0.0], 4, 8, budget).await?;
    assert!(!cold_hits.is_empty());
    let cold_vec = counting.vec_gets.get();
    let cold_adj = counting.adj_gets.get();
    // Meta + state (2 keys) are the only non-vec/non-adj gets (no 'd' tombstone keys!).
    assert!(
      counting.other_gets.get() <= 2,
      "must not read separate tombstone keys, saw {} non-vec/non-adj gets",
      counting.other_gets.get()
    );
    assert!(cold_vec > 0 && cold_adj > 0);
    assert!(
      cold_vec + cold_adj <= cold_adj * 2,
      "cold search must fetch <= 2 keys per expanded node"
    );

    // Warm reader search: vector cache hits -> 0 vector reads, only 1 adj/flag read per node!
    counting.reset();
    let warm_hits = reader.search(&[5.0, 0.0, 0.0, 0.0], 4, 8, budget).await?;
    assert_eq!(warm_hits, cold_hits);
    assert_eq!(
      counting.vec_gets.get(),
      0,
      "warm vector cache hit must issue 0 vector reads"
    );
    assert_eq!(
      counting.other_gets.get(),
      2,
      "warm search must only read meta+state outside adjacency rows"
    );
    assert!(counting.adj_gets.get() > 0);

    // Cross-instance tombstone without flushing: still hides node 5 without creating any 'd' row.
    writer.mark_tombstone(5, budget).await?;
    let post_tombstone_pairs = raw_kv
      .scan(
        &KeyRange::forward(
          base.clone(),
          prefix_end(&base).ok_or("base prefix has no end")?,
          1_000,
        ),
        None,
        None,
      )
      .await?;
    assert_eq!(
      post_tombstone_pairs
        .iter()
        .filter(|pair| pair.key.get(base.len()) == Some(&b'd'))
        .count(),
      0,
      "mark_tombstone must store tombstone bit in merged 'a' row, not 'd' row"
    );
    let after_tombstone = reader.search(&[5.0, 0.0, 0.0, 0.0], 4, 8, budget).await?;
    assert!(
      !after_tombstone.iter().any(|(id, _)| *id == 5),
      "warm reader must observe cross-instance tombstone bit in merged row"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
