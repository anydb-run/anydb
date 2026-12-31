//! Cancellation and safe-point regression tests for online DDL.
//!
//! The first test proves that cancelling a shard acquisition after the local
//! busy marker was inserted does not pin the shard for the process lifetime.
//! The remaining tests prove that column, GIN and HNSW backfills arm and release
//! a safe-point GC barrier on the success path.

use core::{
  cell::{Cell, RefCell},
  future,
};
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{ColId, IndexId, LeaseOwnerId, OwnedDatum, TSO_LOGICAL_BIT, TimeoutBudget};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, IndexKind, IndexMeta};
use anydb_ddl::{
  AddColumnMode, DEFAULT_DDL_SHARD_CNT, DdlExecutor, DdlQueue, GC_LIFE_TIME_MS, GcAdvance, GcBound,
  GcQueue, GcRun, GinBackfillHost, GinPage, HnswBuildCall, HnswBuildTarget, SafePointPlane,
  SafePointReq, SafePointSet,
};
use anydb_index::Handle;
use anydb_spi_kv::{KeyRange, KvBatch, KvPair, KvResult, KvStore, ScanStatus, WriteItem};
use anydb_spi_rel::IndexState;
use anydb_spi_type::{DeadlineMs, Epoch, SqlType};
use anydb_store::TableStore;
use hio::{MockRuntime, spawn_local};
use hio_exec::timeout;
use hio_sync::{AbortSource, AbortToken, Notify};
use hlc_clock::HlcTs;

use super::common::{
  RecordingSafePoint, TestCluster, TestResult, TestStore, TestTxn, abort_token, arm_gc_lease,
  backend, begin, call, row_a, seed_parent, table_gc_task, table_meta,
};

/// Coordinates pausing a spawned backfill right after its KV barrier is armed.
struct PauseGate {
  armed: Cell<bool>,
  once: Cell<bool>,
  keyspace_id: Cell<u32>,
  barrier_id: RefCell<String>,
  barrier_ts: Cell<u64>,
  hit: Notify,
  go: Notify,
}

impl PauseGate {
  fn new() -> Rc<Self> {
    Rc::new(Self {
      armed: Cell::new(false),
      once: Cell::new(true),
      keyspace_id: Cell::new(0),
      barrier_id: RefCell::new(String::new()),
      barrier_ts: Cell::new(0),
      hit: Notify::new(),
      go: Notify::new(),
    })
  }
}

/// Safe-point plane delegating to `TestCluster` while signalling `PauseGate`.
struct NotifySafePoint<'a> {
  inner: &'a TestCluster,
  gate: Rc<PauseGate>,
}

impl SafePointPlane for NotifySafePoint<'_> {
  fn gc_bound(&self, keyspace_id: u32) -> anydb_ddl::Result<GcBound> {
    self.inner.gc_bound(keyspace_id)
  }

  fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
    now: Instant,
  ) -> anydb_ddl::Result<u64> {
    self.inner.advance_txn_safe_point(keyspace_id, target, now)
  }

  fn advance_gc_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
    now: Instant,
  ) -> anydb_ddl::Result<u64> {
    self.inner.advance_gc_safe_point(keyspace_id, target, now)
  }

  fn set_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_s: i64,
    now: Instant,
  ) -> anydb_ddl::Result<u64> {
    self.gate.keyspace_id.set(keyspace_id);
    *self.gate.barrier_id.borrow_mut() = barrier_id.to_owned();
    self.gate.barrier_ts.set(barrier_ts);
    self.gate.armed.set(true);
    self
      .inner
      .set_barrier(keyspace_id, barrier_id, barrier_ts, ttl_s, now)
  }

  fn delete_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    now: Instant,
  ) -> anydb_ddl::Result<Option<u64>> {
    self.inner.delete_barrier(keyspace_id, barrier_id, now)
  }
}

/// Mode of the injectable begin gate.
#[derive(Clone, Copy, PartialEq, Eq)]
enum BeginMode {
  Hang,
  Ready,
}

/// Store whose `begin` or `scan` can pause to model cancellation or mid-flight inspection.
#[derive(Clone)]
struct GatedBegin {
  inner: TestStore,
  mode: Rc<Cell<BeginMode>>,
  begin_gate: Option<Rc<PauseGate>>,
  scan_gate: Option<Rc<PauseGate>>,
}

impl GatedBegin {
  fn ready_with_gates(
    inner: TestStore,
    begin_gate: Option<Rc<PauseGate>>,
    scan_gate: Option<Rc<PauseGate>>,
  ) -> Self {
    Self {
      inner,
      mode: Rc::new(Cell::new(BeginMode::Ready)),
      begin_gate,
      scan_gate,
    }
  }
}

impl KvStore for GatedBegin {
  type Txn = TestTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<anydb_spi_kv::ShardFence> {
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
  ) -> KvResult<Option<anydb_spi_kv::VersionedVal>> {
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
    if let Some(gate) = &self.scan_gate
      && gate.armed.get()
      && gate.once.replace(false)
    {
      gate.hit.notify_one();
      gate.go.notified().await;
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
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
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
    match self.mode.get() {
      BeginMode::Hang => future::pending().await,
      BeginMode::Ready => {
        if let Some(gate) = &self.begin_gate
          && gate.armed.get()
          && gate.once.replace(false)
        {
          gate.hit.notify_one();
          gate.go.notified().await;
        }
        self.inner.begin(deadline).await
      }
    }
  }
}

/// GIN host that accepts every page without writing a text index.
struct CountingGin {
  applied: usize,
}

impl GinBackfillHost for CountingGin {
  async fn apply_page(
    &mut self,
    page: GinPage<'_>,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> anydb_ddl::Result<usize> {
    self.applied = self.applied.saturating_add(page.row_li.len());
    Ok(page.row_li.len())
  }
}

#[test]
fn cancelled_shard_lease_leaves_the_shard_releasable() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let mode = Rc::new(Cell::new(BeginMode::Hang));
    let client = GatedBegin {
      inner: backend(&cluster)?,
      mode: Rc::clone(&mode),
      begin_gate: None,
      scan_gate: None,
    };
    let queue = DdlQueue::new(
      client,
      8,
      LeaseOwnerId::generate().map_err(|err| err.to_string())?,
      anydb_ddl::DEFAULT_DDL_LEASE_MS,
    )?;
    let shard = 3_u16;
    let budget = TimeoutBudget::empty();
    // The acquisition blocks in its first transaction begin after marking the
    // shard busy; dropping the timed-out future must clear that marker.
    let Err(timed_out) = timeout(Duration::from_millis(10), queue.try_lease(shard, budget)).await
    else {
      return Err("held begin future must time out".into());
    };
    assert_eq!(timed_out.to_string(), "deadline has elapsed");
    assert!(
      !queue.is_busy(shard),
      "a cancelled acquisition pinned the shard"
    );
    mode.set(BeginMode::Ready);
    let lease = queue
      .try_lease(shard, budget)
      .await?
      .ok_or("the shard stayed busy after cancellation")?;
    assert!(queue.is_busy(shard));
    drop(lease);
    assert!(!queue.is_busy(shard));
    Ok(())
  }))
}

#[test]
fn column_backfill_arms_and_releases_its_safe_point() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 40, 4_096);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    store.insert(&mut writer, &Handle::Int(1), &row_a())?;
    store.insert(&mut writer, &Handle::Int(2), &row_a())?;
    writer.commit().await?;
    let mut next = meta.clone();
    next
      .column_li
      .push(ColumnMeta::new(ColId::new(3), "extra", SqlType::Int4));
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&next, TimeoutBudget::empty()).await?;
    let job = anydb_ddl::BackfillJob {
      job_id: None,
      mode: AddColumnMode::VolatileBackfill,
      table: next,
      column: ColumnMeta::new(ColId::new(3), "extra", SqlType::Int4),
      handle_col: ColId::new(1),
      cursor: Vec::new(),
      applied_n: 0,
    };
    let safe_point = RecordingSafePoint::new(&cluster);
    let abort = abort_token();
    let scanned = executor
      .run_backfill_safe_point(&safe_point, &job, 8, call(&abort), |_| {
        Ok(OwnedDatum::Int4(7))
      })
      .await?;
    assert_eq!(scanned, 2);
    assert!(safe_point.armed(), "the backfill never armed a GC barrier");
    assert!(
      safe_point.released(),
      "the backfill never released its GC barrier"
    );
    Ok(())
  }))
}

#[test]
fn gin_backfill_arms_and_releases_its_safe_point() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 41, 4_097);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    store.insert(&mut writer, &Handle::Int(1), &row_a())?;
    store.insert(&mut writer, &Handle::Int(2), &row_a())?;
    writer.commit().await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let mut index = IndexMeta::new(
      IndexId::new(21),
      "idx_gin",
      FIRST_USER_OID + 60,
      vec![ColId::new(2)],
    );
    index.kind = IndexKind::Gin { raw: Vec::new() };
    index.state = IndexState::DeleteOnly;
    let safe_point = RecordingSafePoint::new(&cluster);
    let abort = abort_token();
    let mut gin = CountingGin { applied: 0 };
    let report = executor
      .create_index_with_gin(
        &meta,
        index,
        ColId::new(1),
        8,
        SafePointReq {
          safe_point: &safe_point,
          req: anydb_ddl::IndexBuildReq {
            call: call(&abort),
            gin: &mut gin,
          },
        },
      )
      .await?;
    assert_eq!(report.backfilled_n, 2);
    assert!(safe_point.armed(), "the GIN build never armed a GC barrier");
    assert!(
      safe_point.released(),
      "the GIN build never released its GC barrier"
    );
    Ok(())
  }))
}

#[test]
fn hnsw_backfill_arms_and_releases_its_safe_point() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 42, 4_098);
    let vector = ColumnMeta::new(ColId::new(3), "embedding", SqlType::Vector);
    meta.column_li.push(vector);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    store.insert(
      &mut writer,
      &Handle::Int(1),
      &[
        (ColId::new(1), OwnedDatum::Int8(1)),
        (ColId::new(2), OwnedDatum::Text("alpha".into())),
        (ColId::new(3), OwnedDatum::Vector(vec![1.0_f32, 0.0, 0.0])),
      ],
    )?;
    writer.commit().await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let mut index = IndexMeta::new(
      IndexId::new(22),
      "idx_hnsw",
      FIRST_USER_OID + 61,
      vec![ColId::new(3)],
    );
    index.kind = IndexKind::Hnsw { raw: Vec::new() };
    index.state = IndexState::DeleteOnly;
    let safe_point = RecordingSafePoint::new(&cluster);
    let abort = abort_token();
    let report = executor
      .create_index_hnsw(
        &meta,
        index,
        ColId::new(1),
        8,
        SafePointReq {
          safe_point: &safe_point,
          req: HnswBuildCall {
            call: call(&abort),
            target: HnswBuildTarget {
              phys_table_id: meta.phys_table_id,
            },
          },
        },
      )
      .await?;
    assert_eq!(report.backfilled_n, 1);
    assert!(
      safe_point.armed(),
      "the HNSW build never armed a GC barrier"
    );
    assert!(
      safe_point.released(),
      "the HNSW build never released its GC barrier"
    );
    Ok(())
  }))
}

/// Verifies while a spawned backfill pauses after arming that an independent core's
/// `SafePointSet` is clamped by the durable KV barrier, then aborts and proves cleanup.
async fn assert_paused_kv_barrier_clamps_and_cleans_up(
  cluster: &TestCluster,
  gate: &PauseGate,
  abort_src: &AbortSource,
  task_id: u64,
  backfill_task: hio::JoinHandle<anydb_ddl::Result<()>>,
) -> TestResult<(u64, usize)> {
  gate.hit.notified().await;
  let barrier_ts = gate.barrier_ts.get();
  assert!(barrier_ts > 0);

  let codec = cluster.codec("anydb")?;
  let kv = backend(cluster)?;
  let stamp = arm_gc_lease(&kv, codec.id().get()).await?;
  let budget = TimeoutBudget::empty();
  let mut queue_core0 = GcQueue::new();
  let mut task = table_gc_task(
    task_id,
    9_900,
    barrier_ts.saturating_add(10 << TSO_LOGICAL_BIT),
  );
  task.keyspace_id = codec.id().get();
  queue_core0.persist(&codec, &kv, &task, budget).await?;

  let sp_core0 = SafePointSet::new();
  let gc_abort = AbortSource::new();
  let gc_token = gc_abort.token();
  let candidate_ts = barrier_ts.saturating_add(100 << TSO_LOGICAL_BIT);
  // Advance past `GC_LIFE_TIME_MS` while simulating one mid-flight barrier renewal
  // so `candidate_ts` clears the lifetime horizon without expiring the armed KV barrier.
  cluster.advance_physical_ms(300_000);
  let barrier_id = gate.barrier_id.borrow().clone();
  SafePointSet::new()
    .set_kv_barrier(
      &kv,
      (gate.keyspace_id.get(), &barrier_id),
      barrier_ts,
      600,
      budget,
    )
    .await?;
  cluster.advance_physical_ms(GC_LIFE_TIME_MS + 1_000 - 300_000);
  queue_core0
    .advance_and_drain(
      &codec,
      &sp_core0,
      &kv,
      GcRun {
        policy: GcAdvance {
          stamp,
          candidate: candidate_ts,
          ttl: 60,
        },
        budget,
        abort: &gc_token,
      },
    )
    .await?;
  assert!(
    queue_core0.last_safe_point() <= barrier_ts,
    "durable KV backfill barrier must clamp isolated core 0 GC safe point"
  );
  assert_eq!(queue_core0.pending_li(&kv, budget).await?.len(), 1);

  abort_src.abort();
  gate.go.notify_one();
  assert!(backfill_task.await.map_err(|err| err.to_string())?.is_err());

  queue_core0
    .advance_and_drain(
      &codec,
      &sp_core0,
      &kv,
      GcRun {
        policy: GcAdvance {
          stamp,
          candidate: candidate_ts,
          ttl: 60,
        },
        budget,
        abort: &gc_token,
      },
    )
    .await?;
  assert_eq!(queue_core0.last_safe_point(), candidate_ts);
  let pending_after = queue_core0.pending_li(&kv, budget).await?;
  assert!(pending_after.is_empty());
  Ok((barrier_ts, pending_after.len()))
}

#[test]
fn column_backfill_kv_barrier_clamps_cross_core_gc_and_cleans_up_on_abort() -> TestResult {
  let rt = MockRuntime::new()?;
  let (barrier_ts, remaining) = rt.block_on(Box::pin(async {
    let cluster = Rc::new(TestCluster::new());
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 43, 4_099);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    store.insert(&mut writer, &Handle::Int(1), &row_a())?;
    store.insert(&mut writer, &Handle::Int(2), &row_a())?;
    writer.commit().await?;
    let mut next = meta.clone();
    next
      .column_li
      .push(ColumnMeta::new(ColId::new(3), "extra", SqlType::Int4));
    let codec = cluster.codec("anydb")?;
    let setup_exec = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?
      .with_keyspace(codec.clone())
      .with_sys_keyspace(codec.clone());
    setup_exec
      .create_table(&next, TimeoutBudget::empty())
      .await?;

    let gate = PauseGate::new();
    let exec = DdlExecutor::new(
      GatedBegin::ready_with_gates(backend(&cluster)?, Some(Rc::clone(&gate)), None),
      DEFAULT_DDL_SHARD_CNT,
      1,
    )?
    .with_keyspace(codec.clone())
    .with_sys_keyspace(codec);
    let job = anydb_ddl::BackfillJob {
      job_id: None,
      mode: AddColumnMode::VolatileBackfill,
      table: next,
      column: ColumnMeta::new(ColId::new(3), "extra", SqlType::Int4),
      handle_col: ColId::new(1),
      cursor: Vec::new(),
      applied_n: 0,
    };
    let abort_src = AbortSource::new();
    let token = abort_src.token();
    let cluster_c = Rc::clone(&cluster);
    let gate_c = Rc::clone(&gate);
    let task = spawn_local(async move {
      let sp = NotifySafePoint {
        inner: &cluster_c,
        gate: gate_c,
      };
      exec
        .run_backfill_safe_point(&sp, &job, 1, call(&token), |_| Ok(OwnedDatum::Int4(7)))
        .await?;
      Ok(())
    });

    assert_paused_kv_barrier_clamps_and_cleans_up(&cluster, &gate, &abort_src, 201, task).await
  }))?;
  assert!(barrier_ts > 0);
  assert_eq!(remaining, 0);
  Ok(())
}

#[test]
fn gin_backfill_kv_barrier_clamps_cross_core_gc_and_cleans_up_on_abort() -> TestResult {
  let rt = MockRuntime::new()?;
  let (barrier_ts, remaining) = rt.block_on(Box::pin(async {
    let cluster = Rc::new(TestCluster::new());
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 44, 4_100);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    store.insert(&mut writer, &Handle::Int(1), &row_a())?;
    store.insert(&mut writer, &Handle::Int(2), &row_a())?;
    writer.commit().await?;
    let codec = cluster.codec("anydb")?;
    let setup_exec = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?
      .with_keyspace(codec.clone())
      .with_sys_keyspace(codec.clone());
    setup_exec
      .create_table(&meta, TimeoutBudget::empty())
      .await?;

    let mut index = IndexMeta::new(
      IndexId::new(23),
      "idx_gin_kv",
      FIRST_USER_OID + 62,
      vec![ColId::new(2)],
    );
    index.kind = IndexKind::Gin { raw: Vec::new() };
    index.state = IndexState::DeleteOnly;

    let gate = PauseGate::new();
    let exec = DdlExecutor::new(
      GatedBegin::ready_with_gates(backend(&cluster)?, None, Some(Rc::clone(&gate))),
      DEFAULT_DDL_SHARD_CNT,
      1,
    )?
    .with_keyspace(codec.clone())
    .with_sys_keyspace(codec);
    let abort_src = AbortSource::new();
    let token = abort_src.token();
    let cluster_c = Rc::clone(&cluster);
    let gate_c = Rc::clone(&gate);
    let task = spawn_local(async move {
      let sp = NotifySafePoint {
        inner: &cluster_c,
        gate: gate_c,
      };
      let mut gin = CountingGin { applied: 0 };
      exec
        .create_index_with_gin(
          &meta,
          index,
          ColId::new(1),
          8,
          SafePointReq {
            safe_point: &sp,
            req: anydb_ddl::IndexBuildReq {
              call: call(&token),
              gin: &mut gin,
            },
          },
        )
        .await?;
      Ok(())
    });

    assert_paused_kv_barrier_clamps_and_cleans_up(&cluster, &gate, &abort_src, 202, task).await
  }))?;
  assert!(barrier_ts > 0);
  assert_eq!(remaining, 0);
  Ok(())
}

#[test]
fn hnsw_backfill_kv_barrier_clamps_cross_core_gc_and_cleans_up_on_abort() -> TestResult {
  let rt = MockRuntime::new()?;
  let (barrier_ts, remaining) = rt.block_on(Box::pin(async {
    let cluster = Rc::new(TestCluster::new());
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 45, 4_101);
    meta
      .column_li
      .push(ColumnMeta::new(ColId::new(3), "embedding", SqlType::Vector));
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    store.insert(
      &mut writer,
      &Handle::Int(1),
      &[
        (ColId::new(1), OwnedDatum::Int8(1)),
        (ColId::new(2), OwnedDatum::Text("alpha".into())),
        (ColId::new(3), OwnedDatum::Vector(vec![1.0_f32, 0.0, 0.0])),
      ],
    )?;
    writer.commit().await?;
    let codec = cluster.codec("anydb")?;
    let setup_exec = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?
      .with_keyspace(codec.clone())
      .with_sys_keyspace(codec.clone());
    setup_exec
      .create_table(&meta, TimeoutBudget::empty())
      .await?;

    let mut index = IndexMeta::new(
      IndexId::new(24),
      "idx_hnsw_kv",
      FIRST_USER_OID + 63,
      vec![ColId::new(3)],
    );
    index.kind = IndexKind::Hnsw { raw: Vec::new() };
    index.state = IndexState::DeleteOnly;

    let gate = PauseGate::new();
    let exec = DdlExecutor::new(
      GatedBegin::ready_with_gates(backend(&cluster)?, None, Some(Rc::clone(&gate))),
      DEFAULT_DDL_SHARD_CNT,
      1,
    )?
    .with_keyspace(codec.clone())
    .with_sys_keyspace(codec);
    let abort_src = AbortSource::new();
    let token = abort_src.token();
    let cluster_c = Rc::clone(&cluster);
    let gate_c = Rc::clone(&gate);
    let task = spawn_local(async move {
      let sp = NotifySafePoint {
        inner: &cluster_c,
        gate: gate_c,
      };
      exec
        .create_index_hnsw(
          &meta,
          index,
          ColId::new(1),
          8,
          SafePointReq {
            safe_point: &sp,
            req: HnswBuildCall {
              call: call(&token),
              target: HnswBuildTarget {
                phys_table_id: meta.phys_table_id,
              },
            },
          },
        )
        .await?;
      Ok(())
    });

    assert_paused_kv_barrier_clamps_and_cleans_up(&cluster, &gate, &abort_src, 203, task).await
  }))?;
  assert!(barrier_ts > 0);
  assert_eq!(remaining, 0);
  Ok(())
}
