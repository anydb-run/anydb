//! `ctx.race` cancellation coverage for pushed-down stream prefetch.

use std::{cell::Cell, error, future::pending, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, TimeoutBudget};
use anydb_exec::{Error, ExecContext, PhysExec, ScanExec, TiKvDagExec};
use anydb_kv::{
  CoprBatch, CoprReq, DagPlan, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity,
  KvResult, Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::{MockRuntime, sync::AbortSource, yield_now};

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Default)]
struct Stats {
  active: Cell<usize>,
  started: Cell<usize>,
}

struct ActiveGuard {
  stats: Rc<Stats>,
}

impl Drop for ActiveGuard {
  fn drop(&mut self) {
    self
      .stats
      .active
      .set(self.stats.active.get().saturating_sub(1));
  }
}

/// Mock client whose coprocessor requests never answer, so cancellation must
/// abort every prefetched task.
struct BlockingClient {
  inner: MockTiKvClient,
  stats: Rc<Stats>,
}

impl Clone for BlockingClient {
  fn clone(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      stats: Rc::clone(&self.stats),
    }
  }
}

impl KvIdentity for BlockingClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

fn unused<T>() -> KvResult<T> {
  Err(KvError::Coprocessor("unused backend entry"))
}

impl KvTxnRpc for BlockingClient {
  async fn prewrite(&self, _req: PrewriteReq) -> KvResult<PrewriteResp> {
    unused()
  }

  async fn commit(&self, _req: CommitReq) -> KvResult<CommitResp> {
    unused()
  }

  async fn rollback(&self, _req: RollbackReq) -> KvResult<()> {
    unused()
  }

  async fn pessimistic_lock(&self, _req: PessimisticReq) -> KvResult<PessimisticResp> {
    unused()
  }

  async fn pessimistic_rollback(&self, _req: RollbackReq) -> KvResult<()> {
    unused()
  }

  async fn check_secondary_lock(&self, _req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    unused()
  }

  async fn check_txn_status(&self, _req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    unused()
  }

  async fn resolve_lock(&self, _req: ResolveLockReq) -> KvResult<()> {
    unused()
  }

  async fn heartbeat(&self, _req: HeartbeatReq) -> KvResult<u64> {
    unused()
  }

  async fn flush(&self, _req: FlushReq) -> KvResult<()> {
    unused()
  }

  async fn buffer_get(&self, _req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    unused()
  }
}

impl KvClient for BlockingClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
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

  async fn coprocessor(&self, _req: CoprReq) -> KvResult<CoprBatch> {
    let active = self.stats.active.get().saturating_add(1);
    self.stats.active.set(active);
    self
      .stats
      .started
      .set(self.stats.started.get().saturating_add(1));
    let _guard = ActiveGuard {
      stats: Rc::clone(&self.stats),
    };
    pending::<KvResult<CoprBatch>>().await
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

  async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize, budget: TimeoutBudget) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize, budget: TimeoutBudget) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region, budget).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

#[test]
fn ctx_race_cancel_aborts_background_prefetch_tasks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    for key in [b"k1", b"k2", b"k3"] {
      assert!(cluster.split_region(&codec.pack_key(key)).is_some());
    }
    let stats = Rc::new(Stats::default());
    let client = BlockingClient {
      inner: MockTiKvClient::new(cluster.clone(), codec),
      stats: Rc::clone(&stats),
    };
    let exec = TiKvDagExec::new(
      client,
      DagPlan::table_scan(1024, Vec::new()),
      Vec::new(),
      Vec::new(),
      1,
      Vec::new(),
    );
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Dag(exec)));
    let source = Rc::new(AbortSource::new());
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, BlockingClient>::new_in(TimeoutBudget::empty())
        .with_abort(source.token());
    let abort_task = Rc::clone(&source);
    let wait_stats = Rc::clone(&stats);
    hio::spawn_local(async move {
      for _ in 0..256 {
        if wait_stats.started.get() >= 4 {
          break;
        }
        yield_now().await;
      }
      abort_task.abort();
    })
    .detach();

    let err = exec
      .next_chunk(&mut ctx)
      .await
      .err()
      .ok_or("cancelled scan must return an error")?;
    assert_eq!(err.sqlstate(), "57014");
    let started_after_cancel = stats.started.get();
    assert_eq!(started_after_cancel, 4);
    for _ in 0..8 {
      yield_now().await;
    }
    assert!(matches!(err, Error::Canceled));
    assert_eq!(stats.active.get(), 0, "ctx.race leaked prefetch tasks");
    assert_eq!(stats.started.get(), started_after_cancel);
    drop(exec);
    for _ in 0..8 {
      yield_now().await;
    }
    assert_eq!(stats.active.get(), 0);
    assert_eq!(stats.started.get(), started_after_cancel);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
