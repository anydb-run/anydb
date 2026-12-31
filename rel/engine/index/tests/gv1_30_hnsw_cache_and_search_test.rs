//! GV1_30: incremental HNSW vector-cache invalidation, bounded delta/known sets,
//! and strict error propagation without NaN or `unwrap_or_default` masking.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{IndexId, TimeoutBudget};
use anydb_catalog::{CatalogMutation, commit_mutation_li};
use anydb_index::{
  Error, Handle, KvHnsw, KvHnswIndex, NodeWrite, VECTOR_TAG, VectorMetric, encode_vector,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, ScanStatus, ShardFence, VersionedVal,
  WriteItem,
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
fn gv1_30_merge_preserves_reader_and_sibling_vector_cache_hit_rate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec_a = spec(3001);
    let spec_b = spec(3002);
    let budget = TimeoutBudget::empty();

    let mut writer_a = KvHnswIndex::new(kv.clone(), spec_a.clone(), VectorMetric::L2, 128)?;
    let init_a: Vec<[f32; 4]> = (0..16_u32).map(|i| [i as f32, 0.0, 0.0, 0.0]).collect();
    let writes_a: Vec<NodeWrite<'_>> = init_a
      .iter()
      .enumerate()
      .map(|(node, vec)| NodeWrite {
        node: node as u64,
        vector: vec,
        neighbor_li: &[],
      })
      .collect();
    writer_a.put_and_enqueue_batch(&writes_a, budget).await?;
    while writer_a.flush_delta(32, budget).await? > 0 {}

    let mut writer_b = KvHnswIndex::new(kv.clone(), spec_b.clone(), VectorMetric::L2, 128)?;
    let init_b: Vec<[f32; 4]> = (0..8_u32).map(|i| [0.0, i as f32, 0.0, 0.0]).collect();
    let writes_b: Vec<NodeWrite<'_>> = init_b
      .iter()
      .enumerate()
      .map(|(node, vec)| NodeWrite {
        node: node as u64,
        vector: vec,
        neighbor_li: &[],
      })
      .collect();
    writer_b.put_and_enqueue_batch(&writes_b, budget).await?;
    while writer_b.flush_delta(32, budget).await? > 0 {}

    let tracker_a = VecReadTracker::new(kv.clone(), &spec_a)?;
    let tracker_b = VecReadTracker::new(kv.clone(), &spec_b)?;
    let reader_a = KvHnswIndex::new(tracker_a.clone(), spec_a.clone(), VectorMetric::L2, 128)?;
    let reader_b = KvHnswIndex::new(tracker_b.clone(), spec_b.clone(), VectorMetric::L2, 128)?;

    // Warm both readers, then record all cached node ids on reader A.
    let _ = reader_a
      .search(&[0.0, 0.0, 0.0, 0.0], 8, 16, budget)
      .await?;
    let warmed_a: HashSet<u64> = tracker_a.read_nodes().into_iter().collect();
    assert!(!warmed_a.is_empty());
    let _ = reader_b
      .search(&[0.0, 0.0, 0.0, 0.0], 8, 16, budget)
      .await?;
    assert!(!tracker_b.read_nodes().is_empty());

    tracker_a.reset();
    tracker_b.reset();
    let _ = reader_a
      .search(&[0.0, 0.0, 0.0, 0.0], 8, 16, budget)
      .await?;
    let _ = reader_b
      .search(&[0.0, 0.0, 0.0, 0.0], 8, 16, budget)
      .await?;
    assert!(tracker_a.read_nodes().is_empty());
    assert!(tracker_b.read_nodes().is_empty());

    // Insert new nodes into index A and merge them: sibling index B and the
    // warmed nodes in reader A must not suffer cache invalidation.
    let extra_a: Vec<[f32; 4]> = (16..24_u32).map(|i| [i as f32, 0.0, 0.0, 0.0]).collect();
    let extra_writes: Vec<NodeWrite<'_>> = extra_a
      .iter()
      .enumerate()
      .map(|(off, vec)| NodeWrite {
        node: (16 + off) as u64,
        vector: vec,
        neighbor_li: &[],
      })
      .collect();
    writer_a
      .put_and_enqueue_batch(&extra_writes, budget)
      .await?;
    while writer_a.flush_delta(32, budget).await? > 0 {}

    tracker_a.reset();
    tracker_b.reset();
    let hits_b = reader_b.search(&[0.0, 1.0, 0.0, 0.0], 4, 8, budget).await?;
    assert_eq!(hits_b.first().map(|(id, _)| *id), Some(1));
    assert!(
      tracker_b.read_nodes().is_empty(),
      "index A merge evicted sibling index B vector cache: {:?}",
      tracker_b.read_nodes()
    );

    let hits_a = reader_a
      .search(&[0.0, 0.0, 0.0, 0.0], 8, 16, budget)
      .await?;
    assert_eq!(hits_a.first().map(|(id, _)| *id), Some(0));
    let refetched_warm: Vec<u64> = tracker_a
      .read_nodes()
      .into_iter()
      .filter(|id| warmed_a.contains(id))
      .collect();
    assert!(
      refetched_warm.is_empty(),
      "merge evicted warmed reader vector cache entries: {refetched_warm:?}"
    );

    // Tombstone + cleanup on node 0 removes node 0 incrementally without wiping
    // unrelated warmed vectors in reader A.
    writer_a.mark_tombstone(0, budget).await?;
    while writer_a.flush_delta(32, budget).await? > 0 {}
    tracker_a.reset();
    let post_del = reader_a.search(&[0.0, 0.0, 0.0, 0.0], 4, 8, budget).await?;
    assert!(!post_del.iter().any(|(id, _)| *id == 0));
    assert_eq!(post_del.first().map(|(id, _)| *id), Some(1));
    let refetched_after_del: Vec<u64> = tracker_a
      .read_nodes()
      .into_iter()
      .filter(|id| warmed_a.contains(id) && *id != 0)
      .collect();
    assert!(
      refetched_after_del.is_empty(),
      "tombstone cleanup evicted unrelated warmed vectors: {refetched_after_del:?}"
    );
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn gv1_30_overwrite_refreshes_stale_reader_and_respects_zero_flush_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(3003);
    let budget = TimeoutBudget::empty();

    let mut writer = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 64)?;
    let init: Vec<[f32; 4]> = (0..8_u32).map(|i| [i as f32, 0.0, 0.0, 0.0]).collect();
    let writes: Vec<NodeWrite<'_>> = init
      .iter()
      .enumerate()
      .map(|(node, vec)| NodeWrite {
        node: node as u64,
        vector: vec,
        neighbor_li: &[],
      })
      .collect();
    writer.put_and_enqueue_batch(&writes, budget).await?;
    assert_eq!(writer.flush_delta(0, budget).await?, 0);
    assert_eq!(writer.delta_len(), 8);
    while writer.flush_delta(16, budget).await? > 0 {}

    let reader = KvHnswIndex::new(kv, spec, VectorMetric::L2, 64)?;
    let cold = reader.search(&[2.0, 0.0, 0.0, 0.0], 2, 8, budget).await?;
    assert_eq!(cold.first().map(|(id, _)| *id), Some(2));

    // Overwrite node 2 to a far location and merge: reader must observe the
    // updated coordinates without returning stale cached node 2 bytes.
    let new_vec = [100.0_f32, 0.0, 0.0, 0.0];
    writer
      .put_and_enqueue_batch(
        &[NodeWrite {
          node: 2,
          vector: &new_vec,
          neighbor_li: &[],
        }],
        budget,
      )
      .await?;
    while writer.flush_delta(16, budget).await? > 0 {}

    let after_new = reader.search(&new_vec, 2, 8, budget).await?;
    assert_eq!(after_new.first().map(|(id, _)| *id), Some(2));
    let after_old = reader.search(&[2.0, 0.0, 0.0, 0.0], 2, 8, budget).await?;
    assert_ne!(after_old.first().map(|(id, _)| *id), Some(2));
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn gv1_30_corrupt_vector_dim_in_kv_surfaces_error_instead_of_nan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(3004);
    let budget = TimeoutBudget::empty();

    let mut writer = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 32)?;
    let init: Vec<[f32; 4]> = (0..4_u32).map(|i| [i as f32, 0.0, 0.0, 0.0]).collect();
    let writes: Vec<NodeWrite<'_>> = init
      .iter()
      .enumerate()
      .map(|(node, vec)| NodeWrite {
        node: node as u64,
        vector: vec,
        neighbor_li: &[],
      })
      .collect();
    writer.put_and_enqueue_batch(&writes, budget).await?;
    while writer.flush_delta(16, budget).await? > 0 {}

    // Replace node 1's persisted vector with a 3-element payload: valid f32
    // framing, but invalid dimension for this 4-element graph.
    let bad_bytes = encode_vector(&[1.0_f32, 0.0, 0.0])?;
    commit_mutation_li(
      &kv,
      vec![CatalogMutation::put(&spec.vector_key(1)?, &bad_bytes)],
      budget,
    )
    .await?;

    let reader = KvHnswIndex::new(kv, spec, VectorMetric::L2, 32)?;
    let err = reader
      .search(&[0.0, 0.0, 0.0, 0.0], 4, 8, budget)
      .await
      .expect_err("dimension mismatch must surface Error::InvalidVector");
    assert!(matches!(err, Error::InvalidVector));
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn gv1_30_delete_cleanup_reinsert_same_int_handle_invalidates_warm_reader() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(3005);
    let budget = TimeoutBudget::empty();

    let mut writer = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 64)?;
    let target_handle = Handle::Int(5);
    for raw_id in 0..12_i64 {
      let handle = Handle::Int(raw_id);
      let node = writer.bind_node(&handle, budget).await?;
      assert_eq!(node, raw_id as u64);
      let vec = [raw_id as f32, 0.0, 0.0, 0.0];
      writer.put_node(node, &vec, &[], budget).await?;
      writer.enqueue(node, budget).await?;
    }
    while writer.flush_delta(32, budget).await? > 0 {}

    // Warm an independent reader on both the target handle and its siblings.
    let tracker = VecReadTracker::new(kv.clone(), &spec)?;
    let reader = KvHnswIndex::new(tracker.clone(), spec.clone(), VectorMetric::L2, 64)?;
    let warm_target = reader.search(&[5.0, 0.0, 0.0, 0.0], 4, 16, budget).await?;
    assert_eq!(warm_target.first().copied(), Some((5, 0.0)));
    let warm_origin = reader.search(&[0.0, 0.0, 0.0, 0.0], 4, 16, budget).await?;
    assert_eq!(warm_origin.first().copied(), Some((0, 0.0)));

    // Tombstone and flush-clean Handle::Int(5) while `reader` issues zero queries
    // during the cleanup window.
    writer.mark_tombstone(5, budget).await?;
    while writer.flush_delta(16, budget).await? > 0 {}

    // Reinsert the exact same integer primary key (which reuses node id 5)
    // with a distinct vector before merging and verify both unmerged and merged views.
    let rebound_node = writer.bind_node(&target_handle, budget).await?;
    assert_eq!(rebound_node, 5);
    let new_vec = [200.0_f32, 0.0, 0.0, 0.0];
    writer.put_node(rebound_node, &new_vec, &[], budget).await?;
    writer.enqueue(rebound_node, budget).await?;

    tracker.reset();
    let unmerged_old = reader.search(&[5.0, 0.0, 0.0, 0.0], 2, 16, budget).await?;
    assert_ne!(
      unmerged_old.first().map(|(id, _)| *id),
      Some(5),
      "warm reader must not hit stale deleted vector before merge"
    );
    let unmerged_new = reader.search(&new_vec, 2, 16, budget).await?;
    assert_eq!(unmerged_new.first().copied(), Some((5, 0.0)));
    let sibling_reads_before_merge = tracker.read_nodes();
    assert!(
      !sibling_reads_before_merge.contains(&0),
      "delete-epoch invalidation must preserve unrelated warm sibling node 0"
    );

    // After merging the reinserted node into the graph, a separate warm reader
    // caches both node 5 at `new_vec` and sibling 0, then skips cleanup and
    // merge queries before searching again.
    let tracker_post = VecReadTracker::new(kv.clone(), &spec)?;
    let reader_post = KvHnswIndex::new(tracker_post.clone(), spec, VectorMetric::L2, 64)?;
    assert_eq!(
      reader_post
        .search(&new_vec, 2, 16, budget)
        .await?
        .first()
        .copied(),
      Some((5, 0.0))
    );
    assert_eq!(
      reader_post
        .search(&[0.0, 0.0, 0.0, 0.0], 4, 16, budget)
        .await?
        .first()
        .copied(),
      Some((0, 0.0))
    );

    writer.mark_tombstone(5, budget).await?;
    while writer.flush_delta(16, budget).await? > 0 {}
    let rebound_again = writer.bind_node(&target_handle, budget).await?;
    assert_eq!(rebound_again, 5);
    let third_vec = [0.0_f32, 500.0, 0.0, 0.0];
    writer
      .put_node(rebound_again, &third_vec, &[], budget)
      .await?;
    writer.enqueue(rebound_again, budget).await?;
    while writer.flush_delta(16, budget).await? > 0 {}

    tracker_post.reset();
    let after_merge_old = reader_post.search(&new_vec, 2, 16, budget).await?;
    assert_ne!(after_merge_old.first().map(|(id, _)| *id), Some(5));
    let after_merge_new = reader_post.search(&third_vec, 2, 16, budget).await?;
    assert_eq!(after_merge_new.first().copied(), Some((5, 0.0)));
    let reads_post = tracker_post.read_nodes();
    assert!(reads_post.contains(&5));
    assert!(
      !reads_post.contains(&0),
      "second targeted invalidation must still keep unrelated warm sibling 0 cached"
    );
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn gv1_30_delete_log_overflow_rotates_epoch_and_historical_search_stays_isolated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(3006);
    let budget = TimeoutBudget::empty();

    let mut writer = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 512)?;
    let init: Vec<[f32; 4]> = (0..270_u32).map(|i| [i as f32, 0.0, 0.0, 0.0]).collect();
    let writes: Vec<NodeWrite<'_>> = init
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

    let snap_txn = kv.begin(None).await?;
    let snap_before_cleanup = snap_txn.start_ts();
    let _ = snap_txn.rollback().await;

    let reader = KvHnswIndex::new(kv, spec, VectorMetric::L2, 512)?;
    assert_eq!(
      reader
        .search(&[0.0, 0.0, 0.0, 0.0], 2, 16, budget)
        .await?
        .first()
        .copied(),
      Some((0, 0.0))
    );
    assert_eq!(
      reader
        .search(&[269.0, 0.0, 0.0, 0.0], 2, 16, budget)
        .await?
        .first()
        .copied(),
      Some((269, 0.0))
    );

    // Tombstone and clean up 265 nodes (> MAX_DELETE_LOG_ENTRIES = 256) so older
    // delete-log entries trim and rotate `graph_epoch`.
    for node in 0..265_u64 {
      writer.mark_tombstone(node, budget).await?;
    }
    while writer.flush_delta(64, budget).await? > 0 {}

    let new_vec = [999.0_f32, 0.0, 0.0, 0.0];
    writer.put_node(0, &new_vec, &[], budget).await?;
    writer.enqueue(0, budget).await?;
    while writer.flush_delta(32, budget).await? > 0 {}

    // Warm reader must observe the rotated graph_epoch and read node 0's new vector.
    assert_eq!(
      reader
        .search(&new_vec, 2, 16, budget)
        .await?
        .first()
        .copied(),
      Some((0, 0.0))
    );
    assert_ne!(
      reader
        .search(&[0.0, 0.0, 0.0, 0.0], 2, 16, budget)
        .await?
        .first()
        .map(|(id, _)| *id),
      Some(0)
    );

    // Historical snapshot search before cleanup must still see node 0 at [0, 0, 0, 0]
    // without poisoning the warm reader cache for subsequent latest searches.
    assert_eq!(
      reader
        .search_at(&[0.0, 0.0, 0.0, 0.0], 2, 16, snap_before_cleanup, budget)
        .await?
        .first()
        .copied(),
      Some((0, 0.0))
    );
    assert_eq!(
      reader
        .search(&new_vec, 2, 16, budget)
        .await?
        .first()
        .copied(),
      Some((0, 0.0))
    );
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

/// Reads one fixed little-endian `u64` field of the 29-byte state row.
fn state_u64(raw: &[u8], at: usize) -> Result<u64, Error> {
  let bytes: [u8; 8] = raw
    .get(at..at + 8)
    .and_then(|chunk| chunk.try_into().ok())
    .ok_or(Error::CorruptEntry("state row field width"))?;
  Ok(u64::from_le_bytes(bytes))
}

#[test]
fn gv1_30_overwrite_evicts_only_the_changed_node_and_keeps_graph_epoch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(3007);
    let budget = TimeoutBudget::empty();

    let mut writer = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 128)?;
    let init: Vec<[f32; 4]> = (0..16_u32).map(|i| [i as f32, 0.0, 0.0, 0.0]).collect();
    let writes: Vec<NodeWrite<'_>> = init
      .iter()
      .enumerate()
      .map(|(node, vec)| NodeWrite {
        node: node as u64,
        vector: vec,
        neighbor_li: &[],
      })
      .collect();
    writer.put_and_enqueue_batch(&writes, budget).await?;
    while writer.flush_delta(32, budget).await? > 0 {}

    let tracker = VecReadTracker::new(kv.clone(), &spec)?;
    let reader = KvHnswIndex::new(tracker.clone(), spec.clone(), VectorMetric::L2, 128)?;
    let _ = reader.search(&[2.0, 0.0, 0.0, 0.0], 8, 16, budget).await?;
    let _ = reader.search(&[11.0, 0.0, 0.0, 0.0], 8, 16, budget).await?;
    let warmed: HashSet<u64> = tracker.read_nodes().into_iter().collect();
    assert!(
      warmed.contains(&2),
      "warm set must cover the overwritten node"
    );

    tracker.reset();
    let _ = reader.search(&[2.0, 0.0, 0.0, 0.0], 4, 8, budget).await?;
    assert!(
      tracker.read_nodes().is_empty(),
      "warm reader must serve every vector from cache"
    );

    let state_before = kv
      .get(&spec.state_key()?, None, None)
      .await?
      .ok_or(Error::CorruptEntry("missing state row"))?;
    let graph_epoch_before = state_u64(&state_before, 21)?;
    let delete_epoch_before = state_u64(&state_before, 13)?;

    // Overwriting one node must record that node in the change log instead of
    // rotating the global graph epoch, so unrelated warm entries stay valid.
    let new_vec = [900.0_f32, 0.0, 0.0, 0.0];
    writer
      .put_and_enqueue_batch(
        &[NodeWrite {
          node: 2,
          vector: &new_vec,
          neighbor_li: &[],
        }],
        budget,
      )
      .await?;
    let state_after_write = kv
      .get(&spec.state_key()?, None, None)
      .await?
      .ok_or(Error::CorruptEntry("missing state row"))?;
    assert_eq!(
      state_u64(&state_after_write, 21)?,
      graph_epoch_before,
      "overwrite must not rotate graph_epoch and wipe the whole vector cache"
    );
    assert!(
      state_u64(&state_after_write, 13)? > delete_epoch_before,
      "overwrite must advance the change frontier"
    );
    while writer.flush_delta(16, budget).await? > 0 {}

    tracker.reset();
    let near_new = reader.search(&new_vec, 2, 8, budget).await?;
    assert_eq!(near_new.first().map(|(id, _)| *id), Some(2));
    let near_old = reader.search(&[2.0, 0.0, 0.0, 0.0], 4, 8, budget).await?;
    assert_ne!(
      near_old.first().map(|(id, _)| *id),
      Some(2),
      "reader must observe the overwritten coordinates"
    );
    let refetched: Vec<u64> = tracker
      .read_nodes()
      .into_iter()
      .filter(|id| warmed.contains(id) && *id != 2)
      .collect();
    assert!(
      refetched.is_empty(),
      "overwrite must evict only the changed node, refetched {refetched:?}"
    );
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn gv1_30_change_frontier_without_change_log_surfaces_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(3008);
    let budget = TimeoutBudget::empty();

    let mut writer = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 64)?;
    let init: Vec<[f32; 4]> = (0..4_u32).map(|i| [i as f32, 0.0, 0.0, 0.0]).collect();
    let writes: Vec<NodeWrite<'_>> = init
      .iter()
      .enumerate()
      .map(|(node, vec)| NodeWrite {
        node: node as u64,
        vector: vec,
        neighbor_li: &[],
      })
      .collect();
    writer.put_and_enqueue_batch(&writes, budget).await?;
    while writer.flush_delta(16, budget).await? > 0 {}

    let reader = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 64)?;
    let _ = reader.search(&[1.0, 0.0, 0.0, 0.0], 2, 8, budget).await?;

    // Advance the change frontier, then drop the persisted change log so the
    // invalidated node ids become unknown.
    let new_vec = [70.0_f32, 0.0, 0.0, 0.0];
    writer
      .put_and_enqueue_batch(
        &[NodeWrite {
          node: 1,
          vector: &new_vec,
          neighbor_li: &[],
        }],
        budget,
      )
      .await?;
    let mut log_key = spec.base_prefix()?;
    log_key.push(b'd');
    commit_mutation_li(&kv, vec![CatalogMutation::delete(&log_key)], budget).await?;

    let err = reader
      .search(&[1.0, 0.0, 0.0, 0.0], 2, 8, budget)
      .await
      .expect_err("a missing change log must surface Error::CorruptEntry");
    assert!(matches!(err, Error::CorruptEntry(_)));
    Ok::<(), Error>(())
  }))?;
  Ok(())
}
