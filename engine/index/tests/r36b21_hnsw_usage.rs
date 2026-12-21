//! HNSW write-path usage accounting without pre-commit snapshot reads.

use std::{cell::RefCell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, IndexId, TimeoutBudget, strinc};
use anydb_index::{Handle, KvHnsw, KvHnswIndex, NodeWrite, VectorMetric};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn spec(index_id: u64) -> KvHnsw {
  KvHnsw {
    phys_table_id: 1024,
    index_id: IndexId::new(index_id),
  }
}

#[derive(Default)]
struct GetLog {
  req_cnt: RefCell<usize>,
  keys: RefCell<Vec<Vec<Vec<u8>>>>,
}

#[derive(Clone)]
struct LoggingClient {
  inner: MockTiKvClient,
  log: Rc<GetLog>,
}

impl KvIdentity for LoggingClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for LoggingClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.inner.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.inner.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.inner.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.buffer_get(req).await
  }
}

impl KvClient for LoggingClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    let keys = req.key_li.clone();
    *self.log.req_cnt.borrow_mut() += 1;
    self.log.keys.borrow_mut().push(keys);
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  async fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self
      .inner
      .warm_suffix(lower, upper, max_region, budget)
      .await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

fn prefix_byte(cluster: &MockCluster, codec: &KeyspaceCodec, prefix: &[u8]) -> u64 {
  let Some(end) = strinc(prefix) else {
    return 0;
  };
  let packed = codec.pack_range(prefix, &end);
  cluster
    .scan_range(&packed.start, &packed.end, cluster.tso_one(), 100_000)
    .into_iter()
    .map(|(key, value)| {
      let key_byte = codec.strip_key(&key).map_or(key.len(), <[u8]>::len);
      u64::try_from(key_byte.saturating_add(value.len())).unwrap_or(u64::MAX)
    })
    .sum()
}

#[test]
fn r36b21_new_batch_commit_keeps_three_staging_reads() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let inner = MockTiKvClient::new(cluster.clone(), codec.clone());
    let log = Rc::new(GetLog::default());
    let client = LoggingClient {
      inner,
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
    let expected = i128::from(prefix_byte(&cluster, &codec, &prefix_of(&spec)?));
    assert_eq!(i128::from(delta), expected);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r36b26_restart_and_repeated_tombstone_old_widths_close_usage() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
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
    let take = |index: &KvHnswIndex<_>, total: &mut i128| -> TestResult {
      let (delta, _) = index.take_usage_delta();
      *total += i128::from(delta);
      assert_eq!(
        *total,
        i128::from(prefix_byte(&cluster, &codec, &prefix)),
        "usage must match physical graph bytes after each step"
      );
      Ok(())
    };

    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let mut first = KvHnswIndex::new(client, spec.clone(), VectorMetric::L2, 16)?;
    first.put_and_enqueue_batch(&write_li, budget).await?;
    take(&first, &mut total)?;

    // A fresh instance does not remember `node` in `pending`, so the existing
    // delta row must be observed from storage rather than treated as new.
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let mut second = KvHnswIndex::new(client, spec.clone(), VectorMetric::L2, 16)?;
    let updated = [-0.25_f32, 0.5];
    let update_li = [NodeWrite {
      node,
      vector: &updated,
      neighbor_li: &[],
    }];
    second.put_and_enqueue_batch(&update_li, budget).await?;
    take(&second, &mut total)?;

    // Re-queueing an already persisted delta is an overwrite of equal width.
    let mut queue_again = KvHnswIndex::new(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      spec.clone(),
      VectorMetric::L2,
      16,
    )?;
    queue_again.enqueue(node, budget).await?;
    let (queue_delta, _) = queue_again.take_usage_delta();
    assert_eq!(queue_delta, 0, "existing delta overwrite has zero byte delta");

    let mut tombstone = KvHnswIndex::new(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      spec.clone(),
      VectorMetric::L2,
      16,
    )?;
    tombstone.mark_tombstone(node, budget).await?;
    take(&tombstone, &mut total)?;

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
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let spec = spec(3604);
    let prefix = spec.base_prefix()?;
    let node = 9_u64;
    let old_vector_key = spec.vector_key(node)?;
    let physical = codec.pack_key(&old_vector_key);
    let start_ts = cluster.tso_one();
    let commit_ts = cluster.tso_one();
    cluster.commit_write(
      vec![(physical, Some(vec![0xAA_u8; 4_096]))],
      start_ts,
      commit_ts,
      0,
    );
    let before = i128::from(prefix_byte(&cluster, &codec, &prefix));
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let mut index = KvHnswIndex::new(client, spec.clone(), VectorMetric::L2, 16)?;
    let vector = [1.0_f32, 2.0];
    let write_li = [NodeWrite {
      node,
      vector: &vector,
      neighbor_li: &[],
    }];
    index.put_and_enqueue_batch(&write_li, TimeoutBudget::empty()).await?;
    let (delta, _) = index.take_usage_delta();
    let after = i128::from(prefix_byte(&cluster, &codec, &prefix));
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
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = spec(3602);
    let prefix = spec.base_prefix()?;
    let mut index = KvHnswIndex::new(client, spec.clone(), VectorMetric::L2, 16)?;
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
    assert_eq!(total, i128::from(prefix_byte(&cluster, &codec, &prefix)));
    while index.flush_delta(16, budget).await? > 0 {}
    take(&index, &mut total);
    assert_eq!(total, i128::from(prefix_byte(&cluster, &codec, &prefix)));
    let updated = [-0.25_f32, 0.5];
    let update_li = [NodeWrite {
      node,
      vector: &updated,
      neighbor_li: &[],
    }];
    index.put_and_enqueue_batch(&update_li, budget).await?;
    take(&index, &mut total);
    assert_eq!(total, i128::from(prefix_byte(&cluster, &codec, &prefix)));
    while index.flush_delta(16, budget).await? > 0 {}
    take(&index, &mut total);
    assert_eq!(total, i128::from(prefix_byte(&cluster, &codec, &prefix)));
    index.mark_tombstone(node, budget).await?;
    take(&index, &mut total);
    assert_eq!(total, i128::from(prefix_byte(&cluster, &codec, &prefix)));
    while index.flush_delta(16, budget).await? > 0 {}
    take(&index, &mut total);
    assert_eq!(total, i128::from(prefix_byte(&cluster, &codec, &prefix)));
    assert_eq!(index.take_usage_delta().0, 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
