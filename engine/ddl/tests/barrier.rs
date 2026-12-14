//! Cancellation and safe-point regression tests for online DDL.
//!
//! The first test proves that cancelling a shard acquisition after the local
//! busy marker was inserted does not pin the shard for the process lifetime.
//! The remaining tests prove that column, GIN and HNSW backfills arm and release
//! a PD GC barrier on the success path.

use anydb_base::{IndexId, LeaseOwnerId};
use anydb_ddl::DdlQueue;
mod common;

use core::{
  cell::{Cell, RefCell},
  future,
};
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{AdaptiveWindow, ColId, OwnedDatum, SqlType, TimeoutBudget};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, IndexKind, IndexMeta, IndexState};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlCall, DdlExecutor, GinBackfillHost, GinPage, HnswBuildCall,
  HnswBuildTarget, SafePointReq,
};
use anydb_index::Handle;
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GcBarrier, GcPd, GcState, GetReq, KeyspaceCodec, KvClient,
  KvIdentity, KvResult, Route, ScanReq, TxnSafePointAdvance,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::TableStore;
use common::{TestResult, abort_token, backend, begin, row_a, row_n, seed_parent, table_meta};
use hio::{MockRuntime, time::timeout};
use hio_sync::AbortToken;

/// GC control plane that records every barrier install and removal.
struct RecordingPd<'a> {
  inner: &'a MockCluster,
  set_li: RefCell<Vec<String>>,
  del_li: RefCell<Vec<String>>,
}

impl<'a> RecordingPd<'a> {
  fn new(inner: &'a MockCluster) -> Self {
    Self {
      inner,
      set_li: RefCell::new(Vec::new()),
      del_li: RefCell::new(Vec::new()),
    }
  }

  fn armed(&self) -> bool {
    !self.set_li.borrow().is_empty()
  }

  fn released(&self) -> bool {
    !self.del_li.borrow().is_empty()
  }
}

impl GcPd for RecordingPd<'_> {
  async fn get_gc_state(&self, keyspace_id: u32) -> KvResult<GcState> {
    self.inner.get_gc_state(keyspace_id).await
  }

  async fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<TxnSafePointAdvance> {
    self.inner.advance_txn_safe_point(keyspace_id, target).await
  }

  async fn set_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> KvResult<GcBarrier> {
    self.set_li.borrow_mut().push(barrier_id.to_owned());
    self
      .inner
      .set_gc_barrier(keyspace_id, barrier_id, barrier_ts, ttl_second)
      .await
  }

  async fn delete_gc_barrier(&self, keyspace_id: u32, barrier_id: &str) -> KvResult<()> {
    self.del_li.borrow_mut().push(barrier_id.to_owned());
    self.inner.delete_gc_barrier(keyspace_id, barrier_id).await
  }
}

/// Mode of the injectable TSO gate.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TsoMode {
  Hang,
  Ready,
}

/// Client whose `tso` can stay pending to model a cancelled acquisition.
struct GatedTso {
  inner: MockTiKvClient,
  mode: Rc<Cell<TsoMode>>,
}

impl Clone for GatedTso {
  fn clone(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      mode: Rc::clone(&self.mode),
    }
  }
}

impl KvIdentity for GatedTso {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for GatedTso {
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

impl KvClient for GatedTso {
  async fn tso(&self) -> KvResult<u64> {
    match self.mode.get() {
      TsoMode::Hang => future::pending().await,
      TsoMode::Ready => self.inner.tso().await,
    }
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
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

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region).await
  }

  async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

fn call(abort: &AbortToken) -> DdlCall<'_> {
  DdlCall {
    budget: TimeoutBudget::empty(),
    abort,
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
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mode = Rc::new(Cell::new(TsoMode::Hang));
    let client = GatedTso {
      inner: backend(&cluster)?,
      mode: Rc::clone(&mode),
    };
    let queue = DdlQueue::new(
      client,
      8,
      LeaseOwnerId::generate().map_err(|err| err.to_string())?,
      anydb_ddl::DEFAULT_DDL_LEASE_MS,
    )?;
    let shard = 3_u16;
    let budget = TimeoutBudget::empty();
    // The acquisition blocks in its first TSO call after marking the shard
    // busy; dropping the timed-out future must clear that marker.
    assert!(
      timeout(Duration::from_millis(10), queue.try_lease(shard, budget))
        .await
        .is_err()
    );
    assert!(
      !queue.is_busy(shard),
      "a cancelled acquisition pinned the shard"
    );
    mode.set(TsoMode::Ready);
    let lease = queue
      .try_lease(shard, budget)
      .await?
      .ok_or("the shard stayed busy after cancellation")?;
    assert!(queue.is_busy(shard));
    drop(lease);
    assert!(!queue.is_busy(shard));
    Ok(())
  })
}

#[test]
fn column_backfill_arms_and_releases_its_safe_point() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 40, 4_096, None);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    store.insert(&mut writer, &Handle::Int(1), &row_a())?;
    writer.commit().await?;
    let mut next = meta.clone();
    next
      .column_li
      .push(ColumnMeta::new(ColId::new(3), "extra", SqlType::Int4));
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&next, TimeoutBudget::empty()).await?;
    let job = anydb_ddl::BackfillJob {
      table: next,
      column: ColumnMeta::new(ColId::new(3), "extra", SqlType::Int4),
      handle_col: ColId::new(1),
    };
    let pd = RecordingPd::new(&cluster);
    let abort = abort_token();
    let scanned = executor
      .run_backfill_pd(&pd, &job, 8, call(&abort), |_| OwnedDatum::Int4(7))
      .await?;
    assert_eq!(scanned, 1);
    assert!(pd.armed(), "the backfill never armed a GC barrier");
    assert!(pd.released(), "the backfill never released its GC barrier");
    Ok(())
  })
}

#[test]
fn gin_backfill_arms_and_releases_its_safe_point() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 41, 4_097, None);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut writer = begin(&cluster).await?;
    store.insert(&mut writer, &Handle::Int(1), &row_n(1, "alpha"))?;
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
    let pd = RecordingPd::new(&cluster);
    let abort = abort_token();
    let mut gin = CountingGin { applied: 0 };
    let report = executor
      .create_index_with_gin_pd(
        &meta,
        index,
        ColId::new(1),
        8,
        SafePointReq {
          pd: &pd,
          req: anydb_ddl::IndexBuildReq {
            call: call(&abort),
            gin: &mut gin,
          },
        },
      )
      .await?;
    assert_eq!(report.backfilled_n, 1);
    assert!(pd.armed(), "the GIN build never armed a GC barrier");
    assert!(pd.released(), "the GIN build never released its GC barrier");
    Ok(())
  })
}

#[test]
fn hnsw_backfill_arms_and_releases_its_safe_point() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 42, 4_098, None);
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
    let pd = RecordingPd::new(&cluster);
    let abort = abort_token();
    let report = executor
      .create_index_hnsw_pd(
        &meta,
        index,
        ColId::new(1),
        8,
        SafePointReq {
          pd: &pd,
          req: HnswBuildCall {
            call: call(&abort),
            target: HnswBuildTarget {
              phys_table_id: meta.phys_table_id,
              scope_id: meta.scope_id,
            },
          },
        },
      )
      .await?;
    assert_eq!(report.backfilled_n, 1);
    assert!(pd.armed(), "the HNSW build never armed a GC barrier");
    assert!(
      pd.released(),
      "the HNSW build never released its GC barrier"
    );
    Ok(())
  })
}
