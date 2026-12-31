//! GV4_07: lock-free HNSW query handle, batched handle resolution and
//! statement-snapshot handle consistency.

use std::{
  cell::{Cell, RefCell},
  error,
  future::Future,
  pin::Pin,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::Duration,
};

use anydb_base::{IndexId, TimeoutBudget};
use anydb_index::{Handle, KvHnsw, KvHnswIndex, NodeWrite, VectorMetric};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, ScanStatus, ShardFence, VersionedVal,
  WriteItem,
};
use anydb_spi_type::DeadlineMs;
use hio::{
  MockRuntime,
  time::{now_ns, sleep},
};
use hio_exec::join_all;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

fn spec(index_id: u64) -> KvHnsw {
  KvHnsw {
    phys_table_id: 4096,
    index_id: IndexId::new(index_id),
  }
}

#[derive(Default)]
struct ReadLog {
  batch_cnt: Cell<usize>,
  get_cnt: Cell<usize>,
  keys: RefCell<Vec<Vec<Vec<u8>>>>,
}

impl ReadLog {
  fn reset(&self) {
    self.batch_cnt.set(0);
    self.get_cnt.set(0);
    self.keys.borrow_mut().clear();
  }
}

#[derive(Clone)]
struct LoggingStore {
  inner: ScopedMemKvStore,
  log: Rc<ReadLog>,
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
    self.log.get_cnt.set(self.log.get_cnt.get() + 1);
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
    self.log.batch_cnt.set(self.log.batch_cnt.get() + 1);
    self
      .log
      .keys
      .borrow_mut()
      .push(key_li.iter().map(|key| key.to_vec()).collect());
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
fn handles_of_nodes_at_reads_all_mappings_in_one_batch() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let log = Rc::new(ReadLog::default());
    let store = LoggingStore {
      inner: kv.clone(),
      log: Rc::clone(&log),
    };
    let budget = TimeoutBudget::empty();
    let mut index = KvHnswIndex::new(store, spec(4071), VectorMetric::L2, 64)?;
    let handle_li: Vec<Handle> = (1..=100_i64).map(Handle::Int).collect();
    let vector = [1.0_f32, 2.0];
    let mut write_li = Vec::with_capacity(handle_li.len());
    for handle in &handle_li {
      let node = index.bind_node(handle, budget).await?;
      write_li.push(NodeWrite {
        node,
        vector: &vector,
        neighbor_li: &[],
      });
    }
    index.put_and_enqueue_batch(&write_li, budget).await?;
    while index.flush_delta(256, budget).await? > 0 {}

    let query = index.query_handle();
    let node_li: Vec<u64> = (1..=100_u64).collect();
    let ts = {
      let txn = kv.begin(None).await?;
      let ts = txn.start_ts();
      txn.rollback().await?;
      ts
    };
    log.reset();
    let found = query.handles_of_nodes_at(&node_li, ts, budget).await?;
    assert_eq!(found.len(), handle_li.len());
    assert_eq!(log.batch_cnt.get(), 1, "handle mapping must be one batch");
    assert_eq!(log.get_cnt.get(), 0, "handle mapping must not point-read");
    for (node, handle) in node_li.iter().zip(&found) {
      assert_eq!(*handle, Handle::Int(*node as i64));
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn handles_of_nodes_at_keeps_statement_snapshot_after_cleanup() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let budget = TimeoutBudget::empty();
    let mut index = KvHnswIndex::new(kv.clone(), spec(4072), VectorMetric::L2, 16)?;
    let handle = Handle::Int(7);
    let node = index.bind_node(&handle, budget).await?;
    let vector = [1.0_f32, 2.0];
    let write_li = [NodeWrite {
      node,
      vector: &vector,
      neighbor_li: &[],
    }];
    index.put_and_enqueue_batch(&write_li, budget).await?;
    while index.flush_delta(16, budget).await? > 0 {}

    let snapshot_ts = {
      let txn = kv.begin(None).await?;
      let ts = txn.start_ts();
      txn.rollback().await?;
      ts
    };
    index.mark_tombstone(node, budget).await?;
    while index.flush_delta(16, budget).await? > 0 {}
    assert_eq!(index.handle_of_node(node, budget).await?, None);

    let query = index.query_handle();
    let old = query
      .handles_of_nodes_at(&[node], snapshot_ts, budget)
      .await?;
    assert_eq!(old, vec![handle]);
    let fresh_ts = {
      let txn = kv.begin(None).await?;
      let ts = txn.start_ts();
      txn.rollback().await?;
      ts
    };
    let fresh = query.handles_of_nodes_at(&[node], fresh_ts, budget).await?;
    assert!(fresh.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

struct PauseGate {
  key: RefCell<Option<Vec<u8>>>,
  entered: Cell<bool>,
  released: Cell<bool>,
  resume_waker: RefCell<Option<Waker>>,
}

impl PauseGate {
  fn new(key: Vec<u8>) -> Self {
    Self {
      key: RefCell::new(Some(key)),
      entered: Cell::new(false),
      released: Cell::new(false),
      resume_waker: RefCell::new(None),
    }
  }

  fn release(&self) {
    self.released.set(true);
    if let Some(waker) = self.resume_waker.borrow_mut().take() {
      waker.wake();
    }
  }
}

struct ResumeWait(Rc<PauseGate>);

impl Future for ResumeWait {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    if self.0.released.get() {
      return Poll::Ready(());
    }
    *self.0.resume_waker.borrow_mut() = Some(cx.waker().clone());
    Poll::Pending
  }
}

#[derive(Clone)]
struct PausingStore {
  inner: ScopedMemKvStore,
  pause: Rc<PauseGate>,
}

impl KvStore for PausingStore {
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
    let should_pause = {
      let target = self.pause.key.borrow();
      target
        .as_ref()
        .is_some_and(|target| key_li.contains(&target.as_slice()))
    };
    if should_pause {
      self.pause.key.borrow_mut().take();
      self.pause.entered.set(true);
      ResumeWait(Rc::clone(&self.pause)).await;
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

#[derive(Clone)]
struct DelayingStore {
  inner: ScopedMemKvStore,
}

impl KvStore for DelayingStore {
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
    sleep(Duration::from_millis(1)).await;
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    sleep(Duration::from_millis(1)).await;
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    sleep(Duration::from_millis(1)).await;
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    sleep(Duration::from_millis(1)).await;
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    sleep(Duration::from_millis(1)).await;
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
fn handles_of_nodes_at_empty_and_mixed_batches() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let log = Rc::new(ReadLog::default());
    let store = LoggingStore {
      inner: kv.clone(),
      log: Rc::clone(&log),
    };
    let budget = TimeoutBudget::empty();
    let mut index = KvHnswIndex::new(store, spec(4074), VectorMetric::L2, 64)?;
    let handle_li: Vec<Handle> = (1..=3_i64).map(Handle::Int).collect();
    let vector = [1.0_f32, 2.0];
    let mut write_li = Vec::with_capacity(handle_li.len());
    let mut node_li = Vec::with_capacity(handle_li.len());
    for handle in &handle_li {
      let node = index.bind_node(handle, budget).await?;
      node_li.push(node);
      write_li.push(NodeWrite {
        node,
        vector: &vector,
        neighbor_li: &[],
      });
    }
    index.put_and_enqueue_batch(&write_li, budget).await?;
    while index.flush_delta(256, budget).await? > 0 {}

    let old_ts = {
      let txn = kv.begin(None).await?;
      let ts = txn.start_ts();
      txn.rollback().await?;
      ts
    };
    let query = index.query_handle();
    log.reset();
    assert!(
      query
        .handles_of_nodes_at(&[], old_ts, budget)
        .await?
        .is_empty()
    );
    assert_eq!(
      log.batch_cnt.get(),
      0,
      "empty batch must not read the KV store"
    );
    assert_eq!(log.get_cnt.get(), 0, "empty batch must not point-read");

    index.mark_tombstone(node_li[1], budget).await?;
    while index.flush_delta(256, budget).await? > 0 {}
    let fresh_ts = {
      let txn = kv.begin(None).await?;
      let ts = txn.start_ts();
      txn.rollback().await?;
      ts
    };
    let mixed = query
      .handles_of_nodes_at(&node_li, fresh_ts, budget)
      .await?;
    assert_eq!(mixed, vec![Handle::Int(1), Handle::Int(3)]);

    log.reset();
    let all = query.handles_of_nodes_at(&node_li, old_ts, budget).await?;
    assert_eq!(all, handle_li);
    assert_eq!(log.batch_cnt.get(), 1);
    assert_eq!(log.get_cnt.get(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn stale_snapshot_does_not_publish_into_vector_cache() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let budget = TimeoutBudget::empty();
    let spec = spec(4073);
    let old_vec = [0.0_f32, 0.0];
    let new_vec = [10.0_f32, 0.0];

    let mut writer = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 64)?;
    let handle = Handle::Int(1);
    let node = writer.bind_node(&handle, budget).await?;
    writer
      .put_and_enqueue_batch(
        &[NodeWrite {
          node,
          vector: &old_vec,
          neighbor_li: &[],
        }],
        budget,
      )
      .await?;
    while writer.flush_delta(16, budget).await? > 0 {}

    let snapshot_ts = {
      let txn = kv.begin(None).await?;
      let ts = txn.start_ts();
      txn.rollback().await?;
      ts
    };
    let pause = Rc::new(PauseGate::new(spec.vector_key(node)?));
    let store = PausingStore {
      inner: kv.clone(),
      pause: Rc::clone(&pause),
    };
    let reader = KvHnswIndex::new(store, spec.clone(), VectorMetric::L2, 64)?;
    let query = reader.query_handle();
    let old_task = hio::spawn_local({
      let query = Rc::clone(&query);
      async move {
        query
          .search_at(&[0.0, 0.0], 1, 4, snapshot_ts, budget)
          .await
      }
    });
    while !pause.entered.get() {
      hio::yield_now().await;
    }

    writer
      .put_and_enqueue_batch(
        &[NodeWrite {
          node,
          vector: &new_vec,
          neighbor_li: &[],
        }],
        budget,
      )
      .await?;
    while writer.flush_delta(16, budget).await? > 0 {}
    let fresh_ts = {
      let txn = kv.begin(None).await?;
      let ts = txn.start_ts();
      txn.rollback().await?;
      ts
    };
    let fresh = query.search_at(&new_vec, 1, 4, fresh_ts, budget).await?;
    assert_eq!(fresh.first().map(|(id, _)| *id), Some(node));
    assert!(
      fresh[0].1 < 1e-6,
      "fresh query must observe the overwritten vector, got distance {}",
      fresh[0].1
    );

    pause.release();
    let old_hits = old_task.await??;
    assert_eq!(old_hits.first().map(|(id, _)| *id), Some(node));
    assert!(
      old_hits[0].1 < 1e-6,
      "stale snapshot must keep the old vector, got distance {}",
      old_hits[0].1
    );

    let after = query.search_at(&new_vec, 1, 4, fresh_ts, budget).await?;
    assert!(
      after[0].1 < 1e-6,
      "stale snapshot polluted the shared vector cache, got distance {}",
      after[0].1
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn same_core_concurrent_searches_scale_throughput() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let budget = TimeoutBudget::empty();
    let spec = spec(4075);
    let mut writer = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 256)?;
    let vector_li: Vec<[f32; 4]> = (0..16_u32)
      .map(|id| [id as f32, (id % 3) as f32, 0.0, 0.0])
      .collect();
    let write_li: Vec<NodeWrite<'_>> = vector_li
      .iter()
      .enumerate()
      .map(|(node, vector)| NodeWrite {
        node: node as u64,
        vector,
        neighbor_li: &[],
      })
      .collect();
    writer.put_and_enqueue_batch(&write_li, budget).await?;
    while writer.flush_delta(256, budget).await? > 0 {}

    let baseline_index = KvHnswIndex::new(
      DelayingStore { inner: kv.clone() },
      spec.clone(),
      VectorMetric::L2,
      256,
    )?;
    let baseline = baseline_index.query_handle();
    let start = now_ns();
    let single_hits = baseline
      .search(&[1.0, 0.0, 0.0, 0.0], 10, 16, budget)
      .await?;
    let single_ns = now_ns().saturating_sub(start);
    assert!(!single_hits.is_empty());

    let concurrent_index = KvHnswIndex::new(
      DelayingStore { inner: kv.clone() },
      spec,
      VectorMetric::L2,
      256,
    )?;
    let concurrent = concurrent_index.query_handle();
    let start = now_ns();
    let fut_li: Vec<_> = (0..64)
      .map(|_| {
        let query = Rc::clone(&concurrent);
        async move { query.search(&[1.0, 0.0, 0.0, 0.0], 10, 16, budget).await }
      })
      .collect();
    let result_li = join_all(fut_li).await;
    let concurrent_ns = now_ns().saturating_sub(start);
    for result in result_li {
      assert!(!result?.is_empty());
    }
    let speedup = (64_u128 * u128::from(single_ns)) / u128::from(concurrent_ns.max(1));
    assert!(
      speedup >= 20,
      "64 concurrent searches must reach at least 20x single-session throughput: \
       single={single_ns}ns concurrent={concurrent_ns}ns speedup={speedup}x"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
