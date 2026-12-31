//! r3f2 regression tests: event-driven convergence and boxed DDL errors.

use std::{
  cell::Cell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{DatabaseId, LeaseOwnerId, NodeId, OrgId, TimeoutBudget, TimeoutKind, Tso};
use anydb_catalog::{Catalog, NodeLease, node_lease_key};
use anydb_cdc::CdcChange;
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, Error as DdlError, SchemaEpoch};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvPair, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio::MockRuntime;
use hio_exec::sleep;
use hlc_clock::HlcTs;

use super::common::{
  TestCluster, TestError, TestResult, TestStore, abort_token, backend, seed_parent, table_meta,
};

#[test]
fn node_lease_event_wakes_the_schema_barrier() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    let lagging = lease_of(1, 1, u64::MAX)?;
    catalog
      .put_raw(
        &node_lease_key(1),
        &lagging.encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let abort = abort_token();
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
    let fence = barrier_fence(5);
    let barrier = executor.schema_barrier(fence, budget, &abort);
    let feed = async {
      sleep(Duration::from_millis(1)).await;
      let converged = NodeLease {
        applied_control_ts: 5,
        ..lagging
      };
      executor.apply_node_lease_row(1, &converged, Tso::new(u64::MAX / 2))
    };
    let (barrier_result, applied) = hio::join(barrier, feed).await;
    barrier_result?;
    assert!(applied?, "the committed lease row must advance the watch");
    Ok(())
  }))
}

/// One live lease row with the supplied applied epoch.
fn lease_of(node: u64, applied_control_ts: u64, expire_ts_ms: u64) -> TestResult<NodeLease> {
  Ok(NodeLease {
    node_id: NodeId::new(node).ok_or("invalid node id")?,
    owner_id: LeaseOwnerId::new([9; 16]),
    expire_ts_ms,
    applied_control_ts,
    oldest_active_start_ts: 0,
  })
}

fn barrier_fence(epoch: u64) -> SchemaEpoch {
  SchemaEpoch {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    epoch,
  }
}

#[test]
fn unwatched_lease_change_still_wakes_the_barrier() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    let lagging = lease_of(1, 1, u64::MAX)?;
    catalog
      .put_raw(
        &node_lease_key(1),
        &lagging.encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
    let abort = abort_token();
    let barrier = executor.schema_barrier(barrier_fence(5), budget, &abort);
    let feed = async {
      sleep(Duration::from_millis(1)).await;
      let converged = NodeLease {
        applied_control_ts: 5,
        ..lagging
      };
      catalog
        .put_raw(
          &node_lease_key(1),
          &converged.encode(),
          TimeoutBudget::empty(),
        )
        .await?;
      // A commit for a node this process never scanned must still wake the
      // barrier: the watcher list is seeded lazily by the lease scan.
      let foreign = lease_of(99, 1, u64::MAX)?;
      let change = CdcChange::put(
        node_lease_key(99),
        foreign.encode().to_vec(),
        Tso::new(1),
        Tso::new(u64::MAX / 2),
      );
      assert!(!executor.apply_node_lease_change(&change)?);
      Ok::<(), TestError>(())
    };
    let (barrier_result, feed_result) = hio::join(barrier, feed).await;
    barrier_result?;
    feed_result?;
    Ok(())
  }))
}

#[test]
fn lagging_node_li_wake_aggregately_and_offline_node_is_pruned() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    let lagging_a = lease_of(1, 1, u64::MAX)?;
    let lagging_b = lease_of(2, 1, u64::MAX)?;
    for lease in [lagging_a, lagging_b] {
      catalog
        .put_raw(
          &node_lease_key(lease.node_id.get()),
          &lease.encode(),
          TimeoutBudget::empty(),
        )
        .await?;
    }
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
    let abort = abort_token();
    let barrier = executor.schema_barrier(barrier_fence(5), budget, &abort);
    let feed = async {
      sleep(Duration::from_millis(1)).await;
      let converged_a = NodeLease {
        applied_control_ts: 5,
        ..lagging_a
      };
      catalog
        .put_raw(
          &node_lease_key(1),
          &converged_a.encode(),
          TimeoutBudget::empty(),
        )
        .await?;
      assert!(executor.apply_node_lease_row(1, &converged_a, Tso::new(u64::MAX / 2))?);
      sleep(Duration::from_millis(1)).await;
      // The second node stops heartbeating; the routed CDC change must wake the
      // barrier so it prunes the stale watcher instead of polling forever.
      let expired_b = NodeLease {
        expire_ts_ms: 0,
        ..lagging_b
      };
      catalog
        .put_raw(
          &node_lease_key(2),
          &expired_b.encode(),
          TimeoutBudget::empty(),
        )
        .await?;
      let change = CdcChange::put(
        node_lease_key(2),
        expired_b.encode().to_vec(),
        Tso::new(1),
        Tso::new(u64::MAX / 2),
      );
      assert!(executor.apply_node_lease_change(&change)?);
      Ok::<(), TestError>(())
    };
    let (barrier_result, feed_result) = hio::join(barrier, feed).await;
    barrier_result?;
    feed_result?;
    let converged_b = NodeLease {
      applied_control_ts: 5,
      ..lagging_b
    };
    assert!(
      !executor.apply_node_lease_row(2, &converged_b, Tso::new(u64::MAX / 2))?,
      "the watcher of the offline node must be pruned"
    );
    Ok(())
  }))
}

#[test]
fn local_commit_proves_only_its_own_fence() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let catalog = Catalog::new(backend(&cluster)?)?;
    let lagging = lease_of(1, 80, u64::MAX)?;
    catalog
      .put_raw(
        &node_lease_key(1),
        &lagging.encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    let consumed = Rc::new(Cell::new(80_u64));
    let reader = Rc::clone(&consumed);
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?
      .with_local_watermark(1, move |commit_ts| {
        Some(commit_ts.map_or(reader.get(), |ts| reader.get().max(ts)))
      });
    let meta = table_meta(1, 4, 4096);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let outcome = executor.alter_table(&meta, TimeoutBudget::empty()).await?;
    let commit_ts = outcome.commit_ts;
    assert!(
      commit_ts > 80,
      "the local commit must advance past the old slot"
    );
    let mid = 80 + (commit_ts - 80) / 2;
    let short = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(40)), None, None);
    let mid_res = executor
      .schema_barrier(barrier_fence(mid), short, &abort_token())
      .await;
    assert!(
      matches!(mid_res, Err(DdlError::Timeout(TimeoutKind::Statement))),
      "a later local commit must never satisfy an earlier change's barrier, got {mid_res:?}"
    );
    // Only full consumption of the earlier change releases its barrier.
    consumed.set(mid);
    let wait = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
    executor
      .schema_barrier(barrier_fence(mid), wait, &abort_token())
      .await?;
    // The commit proof itself was scoped to the committing wait and did not
    // persist as the node watermark.
    let short = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(40)), None, None);
    let tail_res = executor
      .schema_barrier(barrier_fence(commit_ts), short, &abort_token())
      .await;
    assert!(
      matches!(tail_res, Err(DdlError::Timeout(TimeoutKind::Statement))),
      "an uncommitted fence must wait for consumed progress, got {tail_res:?}"
    );
    Ok(())
  }))
}

#[test]
fn local_live_watermark_settles_a_stale_local_lease() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    let lagging = lease_of(1, 1, u64::MAX)?;
    catalog
      .put_raw(
        &node_lease_key(1),
        &lagging.encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    let probed = Rc::new(Cell::new(0_usize));
    let probed_c = Rc::clone(&probed);
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?
      .with_local_watermark(1, move |_| {
        probed_c.set(probed_c.get().saturating_add(1));
        Some(5)
      });
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(60)), None, None);
    let res = executor
      .schema_barrier(barrier_fence(5), budget, &abort_token())
      .await;
    assert_eq!(
      res.map_err(|err| err.to_string()),
      Ok(()),
      "fresh local live watermark must settle a stale local lease"
    );
    assert!(
      probed.get() >= 1,
      "stale local lease must consult the local watermark"
    );
    Ok(())
  }))
}

#[test]
fn local_live_watermark_below_fence_keeps_the_barrier_closed() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    let converged = lease_of(1, 5, u64::MAX)?;
    catalog
      .put_raw(
        &node_lease_key(1),
        &converged.encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?
      .with_local_watermark(1, |_| Some(1));
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(30)), None, None);
    let lag_res = executor
      .schema_barrier(barrier_fence(5), budget, &abort_token())
      .await;
    assert!(
      matches!(lag_res, Err(DdlError::Timeout(TimeoutKind::Statement))),
      "a lagging local core must still block even when the durable lease is ahead, got {lag_res:?}"
    );
    Ok(())
  }))
}

/// Backend wrapper counting transaction starts and scans during one barrier.
#[derive(Clone)]
struct CountingBeginStore {
  inner: TestStore,
  begin_cnt: Rc<Cell<u64>>,
  scan_cnt: Rc<Cell<u64>>,
}

impl CountingBeginStore {
  fn new(inner: TestStore) -> Self {
    Self {
      inner,
      begin_cnt: Rc::new(Cell::new(0)),
      scan_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn reset(&self) {
    self.begin_cnt.set(0);
    self.scan_cnt.set(0);
  }

  fn begin_cnt(&self) -> u64 {
    self.begin_cnt.get()
  }

  fn scan_cnt(&self) -> u64 {
    self.scan_cnt.get()
  }
}

impl KvStore for CountingBeginStore {
  type Txn = <TestStore as KvStore>::Txn;

  fn epoch(&self) -> Epoch {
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
    self.scan_cnt.set(self.scan_cnt.get().saturating_add(1));
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.scan_cnt.set(self.scan_cnt.get().saturating_add(1));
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
    self.begin_cnt.set(self.begin_cnt.get().saturating_add(1));
    self.inner.begin(deadline).await
  }
}

#[test]
fn lagging_barrier_retries_without_reopening_transactions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    let lagging = lease_of(1, 1, u64::MAX)?;
    catalog
      .put_raw(
        &node_lease_key(1),
        &lagging.encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    let store = CountingBeginStore::new(backend(&cluster)?);
    let executor = DdlExecutor::new(store.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    store.reset();
    let budget = TimeoutBudget::new(
      Some(Instant::now() + Duration::from_millis(250)),
      None,
      None,
    );
    let res = executor
      .schema_barrier(barrier_fence(5), budget, &abort_token())
      .await;
    assert!(matches!(
      res,
      Err(DdlError::Timeout(TimeoutKind::Statement))
    ));
    assert!(
      store.scan_cnt() >= 2,
      "the lagging barrier must poll more than once"
    );
    assert!(
      store.begin_cnt() <= 1,
      "polling must not reopen one MVCC transaction per round, got {}",
      store.begin_cnt()
    );
    Ok(())
  }))
}

const _: () = assert!(
  size_of::<anydb_ddl::Error>() <= 48,
  "cold variants stay boxed and the hot index variant bounds the size"
);
