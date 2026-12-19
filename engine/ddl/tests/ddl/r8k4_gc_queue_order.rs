//! r8k4: GC queue key order, safe-point truncation and bounded progression.

use std::{cell::Cell, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, EngineKind, KeyspaceSlot, TimeoutBudget};
use anydb_catalog::{Catalog, gc_task_done_key, gc_task_key};
use anydb_ddl::{GcQueue, GcRoute, GcTarget, GcTask, table_range};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GcBound, GcCoordinator, GcPd, GetReq, KeyspaceCodec, KvClient,
  KvIdentity, KvResult, MutationEntry, Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;
use hio_sync::AbortSource;

use super::common::{TestResult, abort_token, arm_gc_lease, backend, drain_run};

const PAGE: usize = 256;

fn bound(ts: u64) -> GcBound {
  GcBound {
    txn_safe_point: ts,
    gc_safe_point: ts,
  }
}

fn mk_task(id: u64, org: u64, drop_ts: u64) -> GcTask {
  let mut task = GcTask::new(id, org, 1_000, 1024, None, vec![table_range(1024)]);
  task.drop_ts = drop_ts;
  task
}

#[test]
fn r8k4_key_order_is_keyspace_time_org_task() {
  let early = gc_task_key(2, 999, 9, 9);
  let org_a = gc_task_key(2, 1_000, 1, 9);
  let org_a_later_task = gc_task_key(2, 1_000, 1, 10);
  let org_b = gc_task_key(2, 1_000, 2, 1);
  let keyspace_a = gc_task_key(1, 5_000, 1, 1);
  assert!(keyspace_a < early);
  assert!(early < org_a);
  assert!(org_a < org_a_later_task);
  assert!(org_a_later_task < org_b);
}

async fn bounded_case(extra: usize) -> TestResult<(usize, u64, usize)> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb")?;
  let kv = backend(&cluster)?;
  let queue = GcQueue::new();
  let budget = TimeoutBudget::empty();
  for id in 1..=4_u64 {
    queue.persist(&kv, &mk_task(id, id, 1_000), budget).await?;
  }
  for idx in 0..extra {
    let id = 100 + idx as u64;
    let org = 1 + idx as u64 % 97;
    queue.persist(&kv, &mk_task(id, org, 1_001), budget).await?;
  }
  let coordinator = GcCoordinator::new(&codec, 0);
  let stamp = arm_gc_lease(&kv, codec.id().get()).await?;
  let abort = abort_token();
  let before = cluster.scan_call_cnt();
  let mut queue = queue;
  let done = queue
    .drain_routed(
      GcRoute {
        target_li: &[],
        pd: &cluster,
      },
      &coordinator,
      &kv,
      bound(1_000),
      drain_run(stamp, &abort),
    )
    .await?;
  let scan_cnt = cluster.scan_call_cnt() - before;
  let pending = queue.pending_li(&kv, budget).await?.len();
  Ok((done, scan_cnt, pending))
}

#[test]
fn r8k4_due_reads_do_not_grow_with_undue_orgs_and_tasks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut baseline = None;
    for extra in [0_usize, PAGE + 44, PAGE * 2 + 88] {
      let (done, scan_cnt, pending) = bounded_case(extra).await?;
      assert_eq!(done, 4, "only the fixed due tasks may retire");
      assert_eq!(pending, extra, "every undue task must survive");
      assert!(
        scan_cnt <= (4 + 3) as u64,
        "due-only drain must stay within fixed pages and probes, got {scan_cnt}"
      );
      if let Some(base) = baseline {
        assert_eq!(
          scan_cnt, base,
          "adding undue orgs and tasks must not add scan pages"
        );
      } else {
        baseline = Some(scan_cnt);
      }
    }
    Ok(())
  })
}

#[test]
fn r8k4_same_time_and_exact_safe_point_retire_once() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let mut queue = GcQueue::new();
    for (id, org) in [(1_u64, 2_u64), (2, 1), (3, 1)] {
      queue.persist(&kv, &mk_task(id, org, 1_000), budget).await?;
    }
    queue.persist(&kv, &mk_task(4, 1, 1_001), budget).await?;
    let coordinator = GcCoordinator::new(&codec, 0);
    let stamp = arm_gc_lease(&kv, codec.id().get()).await?;
    let abort = abort_token();
    let done = queue
      .drain_routed(
        GcRoute {
          target_li: &[],
          pd: &cluster,
        },
        &coordinator,
        &kv,
        bound(1_000),
        drain_run(stamp, &abort),
      )
      .await?;
    assert_eq!(
      done, 3,
      "every task at the safe point must retire exactly once"
    );
    let left = queue.pending_li(&kv, budget).await?;
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].task_id, 4, "the task above the safe point stays");
    let done = queue
      .drain_routed(
        GcRoute {
          target_li: &[],
          pd: &cluster,
        },
        &coordinator,
        &kv,
        bound(1_001),
        drain_run(stamp, &abort),
      )
      .await?;
    assert_eq!(done, 1);
    assert!(queue.pending_li(&kv, budget).await?.is_empty());
    Ok(())
  })
}

#[test]
fn r8k4_cross_keyspace_progress_is_gated_per_keyspace() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let sys_codec = cluster.codec("anydb")?;
    cluster.add_keyspace("anydb_pg");
    let pg_codec = cluster.codec("anydb_pg")?;
    let sys_kv = backend(&cluster)?;
    let pg_kv = MockTiKvClient::new(cluster.clone(), pg_codec.clone());
    let budget = TimeoutBudget::empty();
    let mut queue = GcQueue::new();
    queue
      .persist(&sys_kv, &mk_task(1, 1, 1_000), budget)
      .await?;
    let mut pg_task = mk_task(2, 1, 1_000);
    pg_task.stamp_keyspace(&pg_codec);
    let pg_key = gc_task_key(
      pg_task.keyspace_id,
      pg_task.drop_ts,
      pg_task.org_id,
      pg_task.task_id,
    );
    anydb_catalog::commit_mutation_li(
      &sys_kv,
      vec![MutationEntry::put(&pg_key, &pg_task.encode()?)],
      &pg_key,
      budget,
      "test",
    )
    .await?;
    let pg_id = pg_codec.id().get();
    cluster.advance_txn_safe_point(pg_id, 999).await?;
    cluster.advance_gc_safe_point(pg_id, 999)?;
    let target_li = vec![
      GcTarget::new(KeyspaceSlot::Sys, &sys_kv),
      GcTarget::new(KeyspaceSlot::Engine(EngineKind::Pg), &pg_kv),
    ];
    let coordinator = GcCoordinator::new(&sys_codec, 0);
    let stamp = arm_gc_lease(&sys_kv, sys_codec.id().get()).await?;
    let abort = abort_token();
    let done = queue
      .drain_routed(
        GcRoute {
          target_li: &target_li,
          pd: &cluster,
        },
        &coordinator,
        &sys_kv,
        bound(1_000),
        drain_run(stamp, &abort),
      )
      .await?;
    assert_eq!(done, 1, "only the keyspace past its safe point may retire");
    let left = queue.pending_li(&sys_kv, budget).await?;
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].task_id, 2);

    cluster.advance_txn_safe_point(pg_id, 1_000).await?;
    cluster.advance_gc_safe_point(pg_id, 1_000)?;
    let done = queue
      .drain_routed(
        GcRoute {
          target_li: &target_li,
          pd: &cluster,
        },
        &coordinator,
        &sys_kv,
        bound(1_000),
        drain_run(stamp, &abort),
      )
      .await?;
    assert_eq!(done, 1);
    assert!(queue.pending_li(&sys_kv, budget).await?.is_empty());
    Ok(())
  })
}

#[test]
fn r8k4_open_task_repair_waits_for_safe_point_and_stays_bounded() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let mut queue = GcQueue::new();
    let open = GcTask::new(7, 1, 1_000, 1024, None, vec![table_range(1024)]);
    queue.persist(&kv, &open, budget).await?;
    let coordinator = GcCoordinator::new(&codec, 0);
    let stamp = arm_gc_lease(&kv, codec.id().get()).await?;
    let abort = abort_token();
    let done = queue
      .drain_routed(
        GcRoute {
          target_li: &[],
          pd: &cluster,
        },
        &coordinator,
        &kv,
        bound(1_000),
        drain_run(stamp, &abort),
      )
      .await?;
    assert_eq!(
      done, 0,
      "a repaired open task must not bypass the safe point"
    );
    assert!(cluster.destroy_li().is_empty());
    let repaired = queue
      .pending_li(&kv, budget)
      .await?
      .into_iter()
      .next()
      .ok_or("open task disappeared before repair")?;
    assert!(repaired.is_finalised());
    assert!(repaired.drop_ts > 1_000);
    let safe = bound(repaired.drop_ts);
    let done = queue
      .drain_routed(
        GcRoute {
          target_li: &[],
          pd: &cluster,
        },
        &coordinator,
        &kv,
        safe,
        drain_run(stamp, &abort),
      )
      .await?;
    assert_eq!(done, 1);
    assert!(queue.pending_li(&kv, budget).await?.is_empty());
    Ok(())
  })
}

#[test]
fn r8k4_takeover_drains_once_without_duplicate_or_residue() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let mut first = GcQueue::new();
    let mut second = GcQueue::new();
    let sealed = mk_task(9, 1, 1_000);
    first.persist(&kv, &sealed, budget).await?;
    let coordinator = GcCoordinator::new(&codec, 0);
    let stamp = arm_gc_lease(&kv, codec.id().get()).await?;
    let abort = abort_token();
    let done = first
      .drain_routed(
        GcRoute {
          target_li: &[],
          pd: &cluster,
        },
        &coordinator,
        &kv,
        bound(1_000),
        drain_run(stamp, &abort),
      )
      .await?;
    assert_eq!(done, 1);
    let done = second
      .drain_routed(
        GcRoute {
          target_li: &[],
          pd: &cluster,
        },
        &coordinator,
        &kv,
        bound(1_000),
        drain_run(stamp, &abort),
      )
      .await?;
    assert_eq!(
      done, 0,
      "a peer takeover must not retire the same task twice"
    );
    assert!(cluster.destroy_li().is_empty());
    let catalog = Catalog::new(backend(&cluster)?)?;
    let key = gc_task_key(codec.id().get(), 1_000, 9, 1);
    assert!(catalog.get_raw(&key, budget).await?.is_none());
    let done_key = gc_task_done_key(codec.id().get(), 9, 1);
    assert!(catalog.get_raw(&done_key, budget).await?.is_none());
    assert!(second.pending_li(&kv, budget).await?.is_empty());
    Ok(())
  })
}

#[test]
fn r8k4_isolated_task_is_left_for_its_runtime() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let sys_codec = cluster.codec("anydb")?;
    cluster.add_keyspace("anydb_pg");
    let pg_codec = cluster.codec("anydb_pg")?;
    let sys_kv = backend(&cluster)?;
    let pg_kv = MockTiKvClient::new(cluster.clone(), pg_codec.clone());
    let budget = TimeoutBudget::empty();
    let mut task = mk_task(5, 1, 1_000);
    task.stamp_keyspace(&pg_codec);
    task.slot = KeyspaceSlot::Sys;
    let key = gc_task_key(task.keyspace_id, task.drop_ts, task.org_id, task.task_id);
    anydb_catalog::commit_mutation_li(
      &sys_kv,
      vec![MutationEntry::put(&key, &task.encode()?)],
      &key,
      budget,
      "test",
    )
    .await?;
    let pg_id = pg_codec.id().get();
    cluster.advance_txn_safe_point(pg_id, 1_000).await?;
    cluster.advance_gc_safe_point(pg_id, 1_000)?;
    let target_li = vec![
      GcTarget::new(KeyspaceSlot::Sys, &sys_kv),
      GcTarget::new(KeyspaceSlot::Engine(EngineKind::Pg), &pg_kv),
    ];
    let coordinator = GcCoordinator::new(&sys_codec, 0);
    let stamp = arm_gc_lease(&sys_kv, sys_codec.id().get()).await?;
    let abort = abort_token();
    let mut queue = GcQueue::new();
    let done = queue
      .drain_routed(
        GcRoute {
          target_li: &target_li,
          pd: &cluster,
        },
        &coordinator,
        &sys_kv,
        bound(1_000),
        drain_run(stamp, &abort),
      )
      .await?;
    assert_eq!(
      done, 0,
      "a task whose slot this runtime does not own stays put"
    );
    assert_eq!(queue.pending_li(&sys_kv, budget).await?.len(), 1);
    Ok(())
  })
}

#[derive(Clone)]
struct AbortAfterScan {
  inner: MockTiKvClient,
  source: Rc<AbortSource>,
  remaining: Rc<Cell<u32>>,
}

impl AbortAfterScan {
  fn new(inner: MockTiKvClient, after: u32) -> (Self, hio_sync::AbortToken) {
    let source = Rc::new(AbortSource::new());
    let token = source.token();
    (
      Self {
        inner,
        source,
        remaining: Rc::new(Cell::new(after)),
      },
      token,
    )
  }
}

impl KvIdentity for AbortAfterScan {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for AbortAfterScan {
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

impl KvClient for AbortAfterScan {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let left = self.remaining.get();
    if left > 0 {
      self.remaining.set(left - 1);
      if left == 1 {
        self.source.abort();
      }
    }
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
fn r8k4_mid_drain_cancel_stops_without_losing_the_rest() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let mut queue = GcQueue::new();
    for id in 1..=4_u64 {
      queue.persist(&kv, &mk_task(id, 1, 1_000), budget).await?;
    }
    let coordinator = GcCoordinator::new(&codec, 0);
    let stamp = arm_gc_lease(&kv, codec.id().get()).await?;
    let (cancel_kv, cancel_abort) = AbortAfterScan::new(kv.clone(), 3);
    let cancelled = queue
      .drain_routed(
        GcRoute {
          target_li: &[],
          pd: &cluster,
        },
        &coordinator,
        &cancel_kv,
        bound(1_000),
        drain_run(stamp, &cancel_abort),
      )
      .await?;
    assert_eq!(cancelled, 1, "cancel must stop after the task in flight");
    assert_eq!(queue.pending_li(&kv, budget).await?.len(), 3);
    assert!(cluster.destroy_li().is_empty());
    let abort = abort_token();
    let done = queue
      .drain_routed(
        GcRoute {
          target_li: &[],
          pd: &cluster,
        },
        &coordinator,
        &kv,
        bound(1_000),
        drain_run(stamp, &abort),
      )
      .await?;
    assert_eq!(done, 3, "the remaining tasks must survive cancellation");
    assert!(queue.pending_li(&kv, budget).await?.is_empty());
    Ok(())
  })
}
