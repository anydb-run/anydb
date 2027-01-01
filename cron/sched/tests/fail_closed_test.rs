//! Regression tests for fail-closed cron lease-conflict propagation and service-loop error exit.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  future::Future,
  pin::{Pin, pin},
  rc::Rc,
  task::{Context, Poll, Waker},
  thread,
  time::Duration,
};

use anydb_cron_sched::{KvCronStore, ShardCronSched};
use anydb_mock_kv::spi::MemKvStore;
use anydb_rel_sys::{CRON_JOB_SCHEMA, CRON_RUN_SCHEMA, CronJobRow, CronJobRowKey};
use anydb_spi_cron::{
  CronAction, CronClaimReq, CronEngineKind, CronErr, CronJobMeta, CronResult, CronRunStatus,
  CronStore, CronTarget,
};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{RelStaticTable, RelTxn};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, DeadlineMs, Epoch, HlcTs, JobId, NodeId, SchemaId, TenantId};
use anydb_spi_worker::{ErrorRecord, ErrorSink, WorkerResult};
use anydb_store::KvRelEngine;
use hio_exec::{CoreContext, Executor};
use hio_sync::AbortSource;
use hio_trait::{CoreId, IoDriver, IoResult, RemoteWake};

fn box_fut<'a, F: Future + 'a>(fut: F) -> Pin<Box<dyn Future<Output = F::Output> + 'a>> {
  Box::pin(fut)
}

#[derive(Clone)]
struct NoopWake;

impl RemoteWake for NoopWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }

  fn wake_from_core(&self, _core: CoreId) -> IoResult<()> {
    Ok(())
  }
}

struct NoopDriver;

impl IoDriver for NoopDriver {
  type Wake = NoopWake;

  fn local_wake(&self) -> Self::Wake {
    NoopWake
  }

  fn flush_submit(&self) -> IoResult<usize> {
    Ok(0)
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    if let Some(dur) = timeout {
      thread::sleep(dur);
    }
    Ok(0)
  }

  fn reclaim_idle(&self) {}
}

fn block_on<T>(fut: Pin<Box<dyn Future<Output = T> + '_>>) -> T {
  Executor::new(Rc::new(NoopDriver)).block_on(fut)
}

fn poll_with_ctx<F: Future>(ctx: &CoreContext, fut: &mut Pin<&mut F>) -> Poll<F::Output> {
  let _guard = ctx.enter();
  let mut cx = Context::from_waker(Waker::noop());
  fut.as_mut().poll(&mut cx)
}

#[derive(Clone)]
struct FaultKvStore {
  inner: MemKvStore,
  commit_errs: Rc<RefCell<VecDeque<KvErr>>>,
  scan_errs: Rc<RefCell<VecDeque<KvErr>>>,
  commit_attempts: Rc<Cell<usize>>,
}

impl FaultKvStore {
  fn new(epoch: u64) -> Self {
    let inner = MemKvStore::new();
    inner.set_epoch(epoch);
    Self {
      inner,
      commit_errs: Rc::new(RefCell::new(VecDeque::new())),
      scan_errs: Rc::new(RefCell::new(VecDeque::new())),
      commit_attempts: Rc::new(Cell::new(0)),
    }
  }

  fn push_commit_errs(&self, errs: impl IntoIterator<Item = KvErr>) {
    self.commit_errs.borrow_mut().extend(errs);
  }

  fn push_scan_err(&self, err: KvErr) {
    self.scan_errs.borrow_mut().push_back(err);
  }
}

struct FaultKvTxn<T> {
  inner: T,
  commit_errs: Rc<RefCell<VecDeque<KvErr>>>,
  scan_errs: Rc<RefCell<VecDeque<KvErr>>>,
  commit_attempts: Rc<Cell<usize>>,
}

impl<T: KvTxn> KvTxn for FaultKvTxn<T> {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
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
    if let Some(err) = self.scan_errs.borrow_mut().pop_front() {
      return Err(err);
    }
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if let Some(err) = self.scan_errs.borrow_mut().pop_front() {
      return Err(err);
    }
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

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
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
    self.commit_attempts.set(self.commit_attempts.get() + 1);
    let err = self.commit_errs.borrow_mut().pop_front();
    if let Some(err) = err {
      let _ = self.inner.rollback().await;
      return Err(err);
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for FaultKvStore {
  type Txn = FaultKvTxn<<MemKvStore as KvStore>::Txn>;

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
    if let Some(err) = self.scan_errs.borrow_mut().pop_front() {
      return Err(err);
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
    if let Some(err) = self.scan_errs.borrow_mut().pop_front() {
      return Err(err);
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
    Ok(FaultKvTxn {
      inner: self.inner.begin(deadline).await?,
      commit_errs: Rc::clone(&self.commit_errs),
      scan_errs: Rc::clone(&self.scan_errs),
      commit_attempts: Rc::clone(&self.commit_attempts),
    })
  }
}

#[derive(Clone, Default)]
struct RecordingTarget {
  fired: Rc<RefCell<Vec<u64>>>,
}

impl CronTarget for RecordingTarget {
  async fn execute(&self, job: &CronJobMeta, _fire_sec: i64) -> CronResult<()> {
    self.fired.borrow_mut().push(job.job_id.get());
    Ok(())
  }
}

#[derive(Clone)]
struct NoopErrorSink;

impl ErrorSink for NoopErrorSink {
  async fn record_error(&self, _rec: ErrorRecord) -> WorkerResult<()> {
    Ok(())
  }
}

fn job_meta(tenant_id: TenantId, job_id: u64, fire_sec: i64) -> CronJobMeta {
  CronJobMeta {
    job_id: JobId::new(job_id).expect("job id"),
    tenant_id,
    username: Box::from(""),
    name: format!("fc-{job_id}").into_boxed_str(),
    expr: Box::from("* * * * *"),
    tz_offset_sec: 0,
    action: CronAction::EngineCmd {
      engine: CronEngineKind::Pg,
      db_name: Box::from("ops"),
      cmd: Box::from("SELECT 1"),
    },
    enabled: true,
    next_fire_sec: fire_sec,
  }
}

async fn sql_remove_job(kv: FaultKvStore, tenant: TenantId, job: JobId) {
  let rel = KvRelEngine::new(kv);
  rel.register_static_table(&CRON_JOB_SCHEMA);
  rel.register_table(CRON_JOB_SCHEMA.to_table_meta());
  rel.register_static_table(&CRON_RUN_SCHEMA);
  rel.register_table(CRON_RUN_SCHEMA.to_table_meta());
  let mut txn = rel
    .begin(
      tenant,
      DatabaseId::new(0),
      SchemaId::new(0),
      sys_table_id::CRON_JOB,
    )
    .await
    .expect("begin sql remove");
  CronJobRow::remove(
    &mut txn,
    &CronJobRowKey {
      tenant_id: tenant.get(),
      job_id: job.get(),
    },
  )
  .await
  .expect("sql remove");
  txn.commit().await.expect("commit sql remove");
}

#[test]
fn orphan_retirement_and_poll_expired_surface_error_after_three_lease_conflicts() {
  block_on(box_fut(async {
    // 1. `retire_expired_orphans` retries 3 lease conflicts and errors on the 4th.
    let kv = FaultKvStore::new(1);
    let store = KvCronStore::new(kv.clone());
    let tenant = TenantId::new(10).expect("tenant");
    let job_id = JobId::new(1).expect("job");

    store
      .upsert_job(job_meta(tenant, 1, 100))
      .await
      .expect("upsert");
    let _ = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id,
        fire_sec: 100,
        next_fire_sec: 160,
        now_ms: 100_000,
        lease_ms: 1_000,
        owner_node: NodeId::new(1),
        owner_epoch: Epoch::new(1),
      })
      .await
      .expect("claim")
      .expect("claimed");
    assert!(store.remove_job(tenant, job_id).await.expect("remove"));

    kv.commit_attempts.set(0);
    kv.push_commit_errs([
      KvErr::Conflict,
      KvErr::Conflict,
      KvErr::Conflict,
      KvErr::Conflict,
    ]);
    let err = store
      .poll_expired_run(105_000, 10)
      .await
      .expect_err("4th lease conflict in retire_expired_orphans must fail");
    assert!(matches!(err, CronErr::Store(_)), "got {err:?}");
    assert_eq!(kv.commit_attempts.get(), 4);

    // 3 conflicts succeed on the 4th attempt.
    kv.commit_attempts.set(0);
    kv.push_commit_errs([KvErr::Conflict, KvErr::Conflict, KvErr::Conflict]);
    let retired = store
      .poll_expired_run(105_000, 10)
      .await
      .expect("3 conflicts recover on 4th attempt");
    assert!(retired.is_empty());
    assert_eq!(kv.commit_attempts.get(), 4);
    let runs = store.list_run(tenant, job_id, None, 4).await.expect("runs");
    assert_eq!(runs[0].status, CronRunStatus::Failed);
    assert_eq!(runs[0].err_msg.as_deref(), Some("orphaned"));

    // 2. `poll_expired_run_tenant` (SQL-deleted job still in RUNNING state) retries 3
    //    lease conflicts and surfaces error on the 4th instead of returning Ok(Vec::new()).
    let kv2 = FaultKvStore::new(1);
    let store2 = KvCronStore::new(kv2.clone());
    let job_sql = JobId::new(2).expect("job 2");
    store2
      .upsert_job(job_meta(tenant, 2, 200))
      .await
      .expect("upsert 2");
    let _ = store2
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id: job_sql,
        fire_sec: 200,
        next_fire_sec: 260,
        now_ms: 200_000,
        lease_ms: 1_000,
        owner_node: NodeId::new(1),
        owner_epoch: Epoch::new(1),
      })
      .await
      .expect("claim 2")
      .expect("claimed 2");
    sql_remove_job(kv2.clone(), tenant, job_sql).await;

    kv2.commit_attempts.set(0);
    kv2.push_commit_errs([
      KvErr::Conflict,
      KvErr::Conflict,
      KvErr::Conflict,
      KvErr::Conflict,
    ]);
    let err2 = store2
      .poll_expired_run(205_000, 10)
      .await
      .expect_err("4th lease conflict in poll_expired_run_tenant must fail");
    assert!(matches!(err2, CronErr::Store(_)), "got {err2:?}");
    assert_eq!(kv2.commit_attempts.get(), 4);

    // 3 conflicts succeed on the 4th attempt and retire the orphan run.
    kv2.commit_attempts.set(0);
    kv2.push_commit_errs([KvErr::Conflict, KvErr::Conflict, KvErr::Conflict]);
    let retired2 = store2
      .poll_expired_run(205_000, 10)
      .await
      .expect("3 conflicts recover on 4th attempt");
    assert!(retired2.is_empty());
    assert_eq!(kv2.commit_attempts.get(), 4);
    let runs2 = store2
      .list_run(tenant, job_sql, None, 4)
      .await
      .expect("runs2");
    assert_eq!(runs2[0].status, CronRunStatus::Failed);
    assert_eq!(runs2[0].err_msg.as_deref(), Some("orphaned"));
  }));
}

#[test]
fn service_loop_exits_on_unrecoverable_errors_and_survives_transient_lock() {
  // 1. Unrecoverable storage error causes run_service_loop_checked to return Err and
  //    run_service_loop to exit cleanly instead of spinning forever.
  let ctx = CoreContext::with_now_ns(0);
  ctx.set_wall_clock_us(0);
  let kv = FaultKvStore::new(1);
  kv.push_scan_err(KvErr::InvalidRange);
  let sched = ShardCronSched::routed(
    NodeId::new(1),
    KvCronStore::new(kv.clone()),
    RecordingTarget::default(),
    NoopErrorSink,
  );
  let stop_src = AbortSource::new();
  let stop_tok = stop_src.token();
  let mut checked =
    pin!(sched.run_service_loop_checked(&stop_tok, 1, 1_000, 1_000, || { kv.epoch().get() }));
  let res = match poll_with_ctx(&ctx, &mut checked) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("service loop must exit immediately on unrecoverable storage error"),
  };
  assert!(matches!(res, Err(CronErr::Store(_))));

  kv.push_scan_err(KvErr::InvalidRange);
  let mut unchecked =
    pin!(sched.run_service_loop(&stop_tok, 1, 1_000, 1_000, || { kv.epoch().get() }));
  assert!(matches!(
    poll_with_ctx(&ctx, &mut unchecked),
    Poll::Ready(())
  ));

  // 2. Unrecoverable epoch fence (without epoch advance) exits with CronErr::EpochFenced.
  let kv_epoch = FaultKvStore::new(1);
  kv_epoch.push_scan_err(KvErr::StaleEpoch {
    expected: Epoch::new(9),
    actual: Epoch::new(1),
  });
  let sched_epoch = ShardCronSched::routed(
    NodeId::new(1),
    KvCronStore::new(kv_epoch.clone()),
    RecordingTarget::default(),
    NoopErrorSink,
  );
  let mut epoch_loop =
    pin!(
      sched_epoch.run_service_loop_checked(&stop_tok, 1, 1_000, 1_000, || kv_epoch.epoch().get(),)
    );
  let epoch_res = match poll_with_ctx(&ctx, &mut epoch_loop) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("service loop must exit on unrecoverable epoch fence"),
  };
  assert_eq!(epoch_res, Err(CronErr::EpochFenced));

  // 3. Transient KeyLocked does not terminate the loop and recovers on the next tick.
  let kv_lock = FaultKvStore::new(1);
  let tenant = TenantId::new(55).expect("tenant");
  let store_lock = KvCronStore::new(kv_lock.clone());
  {
    let _guard = ctx.enter();
    let mut up = pin!(store_lock.upsert_job(job_meta(tenant, 1, 0)));
    let mut cx = Context::from_waker(Waker::noop());
    while up.as_mut().poll(&mut cx).is_pending() {}
  }
  // `tick_at_inner` runs both `poll_expired_run` and `poll_due` with `defer_locked`,
  // so inject `KeyLocked` for both phases' initial discovery scans on tick 1.
  kv_lock.push_scan_err(KvErr::KeyLocked);
  kv_lock.push_scan_err(KvErr::KeyLocked);
  let target = RecordingTarget::default();
  let sched_lock =
    ShardCronSched::routed(NodeId::new(1), store_lock, target.clone(), NoopErrorSink);
  let mut lock_loop =
    pin!(
      sched_lock.run_service_loop_checked(&stop_tok, 1, 1_000, 60_000, || kv_lock.epoch().get(),)
    );
  assert!(poll_with_ctx(&ctx, &mut lock_loop).is_pending());
  assert!(target.fired.borrow().is_empty());

  ctx.advance_time(1_000_000_000);
  assert!(poll_with_ctx(&ctx, &mut lock_loop).is_pending());
  assert_eq!(target.fired.borrow().as_slice(), &[1]);

  stop_src.abort();
  assert!(matches!(
    poll_with_ctx(&ctx, &mut lock_loop),
    Poll::Ready(Ok(()))
  ));
}
