//! Regression tests for IF260: a removed last job still wakes at its lease deadline.

use std::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  pin::{Pin, pin},
  rc::Rc,
  task::{Context, Poll, Waker},
  time::Duration,
};

use anydb_cron_sched::{CronWake, KvCronClaim, KvCronStore, ShardCronSched, TickStats};
use anydb_mock_kv::spi::MemKvStore;
use anydb_rel_sys::{
  CRON_JOB_SCHEMA, CRON_RUN_RUNNING, CRON_RUN_SCHEMA, CRON_RUN_SUCCEEDED, CronJobRow,
  CronJobRowKey, CronRunRow,
};
use anydb_spi_cron::{
  CronAction, CronClaimReq, CronEngineKind, CronErr, CronJobMeta, CronResult, CronRunStatus,
  CronStore, CronTarget,
};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{RelStaticTable, RelTxn};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, DeadlineMs, Epoch, HlcTs, JobId, NodeId, SchemaId, TenantId};
use anydb_spi_worker::{ErrorRecord, ErrorSink, WorkerResult};
use anydb_store::KvRelEngine;
use hio_exec::CoreContext;

#[path = "if260_orphan_wake_test/sql_delete.rs"]
mod sql_delete;

const TENANT_RAW: u64 = 9;
const JOB_RAW: u64 = 41;
const FIRE_SEC: i64 = 100;
const DEADLINE_MS: u64 = 105_000;

fn ms(value: u64) -> Duration {
  Duration::from_millis(value)
}

fn ids() -> (TenantId, JobId) {
  (
    TenantId::new(TENANT_RAW).expect("tenant id"),
    JobId::new(JOB_RAW).expect("job id"),
  )
}

// Type-erase test futures so `block_on` coroutines stay shallow under default recursion limits.
fn box_fut<'a, F: Future + 'a>(fut: F) -> Pin<Box<dyn Future<Output = F::Output> + 'a>> {
  Box::pin(fut)
}

// Polls a ready-only test future on a no-op waker; store calls never block here.
fn block_on<T>(mut fut: Pin<Box<dyn Future<Output = T> + '_>>) -> T {
  // Scheduler row stamps read the executor wall clock, so the polling needs a context.
  let ctx = CoreContext::with_now_ns(0);
  let _guard = ctx.enter();
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
  }
}

#[derive(Default)]
struct ScanStats {
  scan_cnt: Cell<usize>,
  max_limit: Cell<usize>,
}

impl ScanStats {
  fn reset(&self) {
    self.scan_cnt.set(0);
    self.max_limit.set(0);
  }

  fn record(&self, range: &KeyRange) {
    self.scan_cnt.set(self.scan_cnt.get() + 1);
    self.max_limit.set(self.max_limit.get().max(range.limit));
  }
}

#[derive(Clone)]
struct CountingKvStore {
  inner: MemKvStore,
  stats: Rc<ScanStats>,
}

impl CountingKvStore {
  fn new(epoch: u64) -> Self {
    let inner = MemKvStore::new();
    inner.set_epoch(epoch);
    Self {
      inner,
      stats: Rc::new(ScanStats::default()),
    }
  }
}

struct CountingKvTxn<T> {
  inner: T,
  stats: Rc<ScanStats>,
}

impl<T: KvTxn> KvTxn for CountingKvTxn<T> {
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
    self.stats.record(range);
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.stats.record(range);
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
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for CountingKvStore {
  type Txn = CountingKvTxn<<MemKvStore as KvStore>::Txn>;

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
    self.stats.record(range);
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.stats.record(range);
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
    fence: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.inner.delete_range(fence, start, end, deadline).await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let inner = self.inner.begin(deadline).await?;
    Ok(CountingKvTxn {
      inner,
      stats: Rc::clone(&self.stats),
    })
  }
}

#[derive(Clone, Default)]
struct RecordingTarget {
  fired: Rc<RefCell<Vec<(u64, i64)>>>,
}

impl CronTarget for RecordingTarget {
  async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    self.fired.borrow_mut().push((job.job_id.get(), fire_sec));
    Ok(())
  }
}

#[derive(Clone, Default)]
struct NullErrorSink;

type TestSched = ShardCronSched<KvCronStore<CountingKvStore>, RecordingTarget, NullErrorSink>;

impl ErrorSink for NullErrorSink {
  async fn record_error(&self, _rec: ErrorRecord) -> WorkerResult<()> {
    Ok(())
  }
}

// Deterministic simulated clock plus the every-`sleep_for` duration log.
struct Sim {
  clock: Rc<Cell<u64>>,
  sleeps: Rc<RefCell<Vec<Duration>>>,
}

impl Sim {
  fn new(start_ms: u64) -> Self {
    Self {
      clock: Rc::new(Cell::new(start_ms)),
      sleeps: Rc::new(RefCell::new(Vec::new())),
    }
  }

  // Pends once so manual polling resolves the timer and advances the clock.
  fn step(&self, dur: Duration) -> impl Future<Output = ()> {
    self.sleeps.borrow_mut().push(dur);
    let clock = Rc::clone(&self.clock);
    let mut polled = false;
    poll_fn(move |_cx: &mut Context<'_>| {
      if polled {
        let step = u64::try_from(dur.as_millis()).unwrap_or(u64::MAX);
        clock.set(clock.get().saturating_add(step));
        Poll::Ready(())
      } else {
        polled = true;
        Poll::Pending
      }
    })
  }
}

fn build_rel(kv: CountingKvStore) -> KvRelEngine<CountingKvStore> {
  let rel = KvRelEngine::new(kv);
  rel.register_static_table(&CRON_JOB_SCHEMA);
  rel.register_table(CRON_JOB_SCHEMA.to_table_meta());
  rel.register_static_table(&CRON_RUN_SCHEMA);
  rel.register_table(CRON_RUN_SCHEMA.to_table_meta());
  rel
}

type TestFixture = (
  CountingKvStore,
  KvCronStore<CountingKvStore>,
  TenantId,
  JobId,
);

// Fresh instrumented store plus the default tenant/job ids shared by every scenario.
fn fixture() -> TestFixture {
  let kv = CountingKvStore::new(1);
  let store = KvCronStore::new(kv.clone());
  let (tenant, job) = ids();
  (kv, store, tenant, job)
}

fn harness(
  store: KvCronStore<CountingKvStore>,
  start_ms: u64,
) -> (RecordingTarget, CronWake, Sim, TestSched) {
  let target = RecordingTarget::default();
  let sched = ShardCronSched::new(1, NodeId::new(1), store, target.clone(), NullErrorSink);
  (target, CronWake::new(), Sim::new(start_ms), sched)
}

fn shutdown_total(
  wake: &CronWake,
  fut: &mut Pin<&mut impl Future<Output = CronResult<TickStats>>>,
  cx: &mut Context<'_>,
  expect: (usize, usize, usize),
) {
  wake.shutdown();
  let poll = fut.as_mut().poll(cx);
  assert!(
    matches!(poll, Poll::Ready(_)),
    "run_until must exit after shutdown"
  );
  if let Poll::Ready(res) = poll {
    let total = res.expect("run_until ok");
    assert_eq!((total.polled, total.succeeded, total.failed), expect);
  }
}

fn job_meta(tenant: TenantId, job: JobId, next_fire_sec: i64) -> CronJobMeta {
  CronJobMeta {
    job_id: job,
    tenant_id: tenant,
    username: Box::from(""),
    name: Box::from(format!("job-{}", job.get())),
    expr: Box::from("* * * * *"),
    tz_offset_sec: 0,
    action: CronAction::EngineCmd {
      engine: CronEngineKind::Pg,
      db_name: Box::from("ops"),
      cmd: Box::from("SELECT 1"),
    },
    enabled: true,
    next_fire_sec,
  }
}

async fn upsert_job(store: &KvCronStore<CountingKvStore>, meta: CronJobMeta) {
  store.upsert_job(meta).await.expect("upsert");
}

async fn remove_last_job(store: &KvCronStore<CountingKvStore>, tenant: TenantId, job: JobId) {
  let ok = store.remove_job(tenant, job).await.expect("remove job");
  assert!(ok, "remove must report a deleted job");
}

async fn claim_job(
  store: &KvCronStore<CountingKvStore>,
  tenant: TenantId,
  job: JobId,
  now_ms: u64,
  lease_ms: u64,
) -> KvCronClaim {
  store
    .claim_due(CronClaimReq {
      tenant_id: tenant,
      job_id: job,
      fire_sec: FIRE_SEC,
      next_fire_sec: 160,
      now_ms,
      lease_ms,
      owner_node: NodeId::new(1),
      owner_epoch: Epoch::new(1),
    })
    .await
    .expect("claim_due ok")
    .expect("job claimed")
}

// A fenced holder can no longer finish its run, so completion must fail closed.
async fn assert_claim_fenced(
  store: &KvCronStore<CountingKvStore>,
  claim: &KvCronClaim,
  finish_sec: i64,
) {
  let res = store
    .complete_run(claim, finish_sec, CronRunStatus::Succeeded, None)
    .await;
  assert_eq!(res, Err(CronErr::ClaimFenced));
}

// Models SQL `cron.unschedule`, which deletes the row without marking orphaned leases.
async fn sql_remove_job(kv: &CountingKvStore, tenant: TenantId, job: JobId) {
  let rel = build_rel(kv.clone());
  let mut txn = rel
    .begin(
      tenant,
      DatabaseId::new(0),
      SchemaId::new(0),
      sys_table_id::CRON_JOB,
    )
    .await
    .expect("begin sql removal txn");
  let key = CronJobRowKey {
    tenant_id: tenant.get(),
    job_id: job.get(),
  };
  CronJobRow::remove(&mut txn, &key)
    .await
    .expect("sql remove");
  txn.commit().await.expect("commit sql removal");
}

fn run_row(job: JobId, tenant: TenantId, fire_sec: i64, state: u8, lease_ms: u64) -> CronRunRow {
  CronRunRow {
    job_id: job.get(),
    fire_sec,
    tenant_id: tenant.get(),
    node_id: 1,
    state,
    claim_gen: 1,
    lease_until_ms: lease_ms,
    attempt: 1,
    finished_sec: if state == CRON_RUN_RUNNING { 0 } else { 50 },
    err_msg: None,
    engine_kind: 1,
    username: String::new(),
    db_name: String::new(),
    command: String::new(),
    job_pid: 0,
    return_message: String::new(),
  }
}

async fn seed_runs(kv: &CountingKvStore, tenant: TenantId, row_li: Vec<CronRunRow>) {
  let rel = build_rel(kv.clone());
  let mut txn = rel
    .begin(
      tenant,
      DatabaseId::new(0),
      SchemaId::new(0),
      sys_table_id::CRON_RUN,
    )
    .await
    .expect("begin seed txn");
  for row in &row_li {
    CronRunRow::put(&mut txn, row).await.expect("put run row");
  }
  txn.commit().await.expect("commit seed rows");
}

async fn setup_expiry_scenario(
  kv: CountingKvStore,
) -> (KvCronStore<CountingKvStore>, TenantId, JobId, KvCronClaim) {
  let writer = KvCronStore::new(kv.clone());
  let (tenant, job) = ids();
  upsert_job(&writer, job_meta(tenant, job, FIRE_SEC)).await;
  let claim = claim_job(&writer, tenant, job, 101_000, 4_000).await;
  let rows = (0..150_i64)
    .map(|idx| run_row(job, tenant, -(idx + 1), CRON_RUN_SUCCEEDED, 0))
    .collect();
  seed_runs(&kv, tenant, rows).await;
  remove_last_job(&writer, tenant, job).await;
  (writer, tenant, job, claim)
}

async fn drive_expiry_to_deadline(
  store: KvCronStore<CountingKvStore>,
  tenant: TenantId,
  job: JobId,
  claim: KvCronClaim,
  stats: Rc<ScanStats>,
) {
  let (target, wake, sim, sched) = harness(store.clone(), 101_000);
  let mut loop_fut = pin!(sched.run_until(&wake, 16, || sim.clock.get(), |d| sim.step(d)));
  let mut cx = Context::from_waker(Waker::noop());
  stats.reset();

  // The only timer is the 4s wait for the orphan lease deadline, never a RETRY_DELAY spin.
  assert!(matches!(loop_fut.as_mut().poll(&mut cx), Poll::Pending));
  assert_eq!(*sim.sleeps.borrow(), [ms(4_000)]);

  // At 105s the tick retires the orphan and re-probes straight into idle wait.
  assert!(matches!(loop_fut.as_mut().poll(&mut cx), Poll::Pending));
  assert_eq!(sim.clock.get(), DEADLINE_MS);
  assert_eq!(*sim.sleeps.borrow(), [ms(4_000)]);
  let (scans, limit) = (stats.scan_cnt.get(), stats.max_limit.get());
  assert!(scans <= 16, "O(1) bounded loop, {} scans", scans);
  assert!(limit <= 64, "bounded scans, limit {}", limit);
  assert!(target.fired.borrow().is_empty());
  assert_claim_fenced(&store, &claim, 105).await;
  let runs = store.list_run(tenant, job, None, 200).await.expect("runs");
  assert_eq!(runs.len(), 151);
  let row = &runs[0];
  assert_eq!(row.fire_sec, FIRE_SEC);
  assert_eq!(row.status, CronRunStatus::Failed);
  assert_eq!(row.err_msg.as_deref(), Some("orphaned"));
  assert_eq!((row.finished_sec, row.claim_gen, row.attempt), (105, 1, 1));
  assert!(
    runs[1..]
      .iter()
      .all(|r| r.status == CronRunStatus::Succeeded && r.finished_sec == 50)
  );
  shutdown_total(&wake, &mut loop_fut, &mut cx, (0, 0, 0));
}

async fn assert_sql_delete_last_job(complete_before_deadline: bool) -> (CronRunStatus, i64) {
  let (kv, store, tenant, job) = fixture();
  upsert_job(&store, job_meta(tenant, job, FIRE_SEC)).await;
  let claim = claim_job(&store, tenant, job, 100_000, 5_000).await;
  sql_remove_job(&kv, tenant, job).await;
  assert_eq!(store.next_wake_ms().await.expect("wake"), Some(DEADLINE_MS));
  let (target, wake, sim, sched) = harness(store.clone(), 100_000);
  let mut loop_fut = pin!(sched.run_until(&wake, 16, || sim.clock.get(), |d| sim.step(d)));
  let mut cx = Context::from_waker(Waker::noop());
  assert!(matches!(loop_fut.as_mut().poll(&mut cx), Poll::Pending));
  assert_eq!(*sim.sleeps.borrow(), [ms(5_000)]);
  if complete_before_deadline {
    store
      .complete_run(&claim, 104, CronRunStatus::Succeeded, None)
      .await
      .expect("holder completes");
  }
  // At 105s the loop either probes `None` or retires the stale lease, never RETRY_DELAY.
  assert!(matches!(loop_fut.as_mut().poll(&mut cx), Poll::Pending));
  assert_eq!(sim.clock.get(), DEADLINE_MS);
  assert_eq!(*sim.sleeps.borrow(), [ms(5_000)]);
  assert!(target.fired.borrow().is_empty());
  let runs = store.list_run(tenant, job, None, 8).await.expect("runs");
  assert_eq!(runs.len(), 1);
  let row = &runs[0];
  if complete_before_deadline {
    assert_eq!(row.status, CronRunStatus::Succeeded);
    assert_eq!(row.finished_sec, 104);
  } else {
    assert_eq!(row.status, CronRunStatus::Failed);
    assert_eq!(row.finished_sec, 105);
    assert_eq!(row.err_msg.as_deref(), Some("orphaned"));
    assert_claim_fenced(&store, &claim, 105).await;
  }
  shutdown_total(&wake, &mut loop_fut, &mut cx, (0, 0, 0));
  (row.status, row.finished_sec)
}

async fn assert_sql_delete_recreate_with_later_fire() -> [(i64, CronRunStatus); 2] {
  let (kv, store, tenant, job) = fixture();
  upsert_job(&store, job_meta(tenant, job, FIRE_SEC)).await;
  let old_claim = claim_job(&store, tenant, job, 100_000, 5_000).await;
  sql_remove_job(&kv, tenant, job).await;
  // Recreating the same `job_id` with a later schedule isolates the old run first.
  store
    .upsert_job(job_meta(tenant, job, 200))
    .await
    .expect("recreate");
  assert_eq!(store.next_wake_ms().await.expect("wake"), Some(DEADLINE_MS));

  let (target, wake, sim, sched) = harness(store.clone(), 101_000);
  let mut loop_fut = pin!(sched.run_until(&wake, 16, || sim.clock.get(), |d| sim.step(d)));
  let mut cx = Context::from_waker(Waker::noop());

  // The first wakeup is the old orphan lease deadline, not the recreated 200s fire time.
  assert!(matches!(loop_fut.as_mut().poll(&mut cx), Poll::Pending));
  assert_eq!(*sim.sleeps.borrow(), [ms(4_000)]);
  assert!(target.fired.borrow().is_empty());

  // At 105s the old `fire_sec=100` run retires and the loop sleeps until the 200s fire.
  assert!(matches!(loop_fut.as_mut().poll(&mut cx), Poll::Pending));
  assert_eq!(sim.clock.get(), DEADLINE_MS);
  assert_eq!(*sim.sleeps.borrow(), [ms(4_000), ms(95_000)]);
  assert_claim_fenced(&store, &old_claim, 105).await;
  let runs = store.list_run(tenant, job, None, 8).await.expect("runs");
  assert_eq!(runs.len(), 1);
  let row = &runs[0];
  assert_eq!(row.fire_sec, FIRE_SEC);
  assert_eq!(row.err_msg.as_deref(), Some("orphaned"));
  assert_eq!(row.status, CronRunStatus::Failed);
  assert_eq!((row.finished_sec, row.claim_gen, row.attempt), (105, 1, 1));

  // At 200s the recreated job fires once and both history records survive.
  assert!(matches!(loop_fut.as_mut().poll(&mut cx), Poll::Pending));
  assert_eq!(sim.clock.get(), 200_000);
  assert_eq!(*sim.sleeps.borrow(), [ms(4_000), ms(95_000), ms(40_000)]);
  assert_eq!(target.fired.borrow().as_slice(), &[(JOB_RAW, 200)]);
  let runs = store.list_run(tenant, job, None, 8).await.expect("runs");
  assert_eq!(runs.len(), 2);
  let (newest, oldest) = (&runs[0], &runs[1]);
  let r0 = (
    newest.fire_sec,
    newest.status,
    newest.claim_gen,
    newest.attempt,
  );
  assert_eq!(r0, (200, CronRunStatus::Succeeded, 1, 1));
  let r1 = (
    oldest.fire_sec,
    oldest.status,
    oldest.claim_gen,
    oldest.attempt,
  );
  assert_eq!(r1, (FIRE_SEC, CronRunStatus::Failed, 1, 1));
  shutdown_total(&wake, &mut loop_fut, &mut cx, (1, 1, 0));
  [
    (newest.fire_sec, newest.status),
    (oldest.fire_sec, oldest.status),
  ]
}

async fn assert_same_id_recreate_at_same_fire(via_remove_job: bool) -> (i64, CronRunStatus) {
  let (kv, store, tenant, job) = fixture();
  upsert_job(&store, job_meta(tenant, job, FIRE_SEC)).await;
  let old_claim = claim_job(&store, tenant, job, 100_000, 5_000).await;
  if via_remove_job {
    remove_last_job(&store, tenant, job).await;
  } else {
    sql_remove_job(&kv, tenant, job).await;
  }
  // Recreating the same `job_id` at the same fire second takes over the old run row.
  store
    .upsert_job(job_meta(tenant, job, FIRE_SEC))
    .await
    .expect("recreate");

  let (target, wake, sim, sched) = harness(store.clone(), 100_000);
  let mut loop_fut = pin!(sched.run_until(&wake, 16, || sim.clock.get(), |d| sim.step(d)));
  let mut cx = Context::from_waker(Waker::noop());

  // The recreated job fires at 100s and fences the stale `claim_gen = 1` holder.
  assert!(matches!(loop_fut.as_mut().poll(&mut cx), Poll::Pending));
  assert_eq!(*sim.sleeps.borrow(), [ms(20_000)]);
  assert_eq!(target.fired.borrow().as_slice(), &[(JOB_RAW, FIRE_SEC)]);
  assert_claim_fenced(&store, &old_claim, 101).await;
  let runs = store.list_run(tenant, job, None, 8).await.expect("runs");
  assert_eq!(runs.len(), 1);
  let row = &runs[0];
  let got = (row.fire_sec, row.status, row.claim_gen, row.attempt);
  assert_eq!(got, (FIRE_SEC, CronRunStatus::Succeeded, 2, 1));
  shutdown_total(&wake, &mut loop_fut, &mut cx, (1, 1, 0));
  (row.fire_sec, row.status)
}

#[test]
fn if260_last_job_removed_completes_before_deadline_without_reschedule() {
  block_on(box_fut(async {
    let (_, store, tenant, job) = fixture();
    upsert_job(&store, job_meta(tenant, job, FIRE_SEC)).await;
    let claim = claim_job(&store, tenant, job, 100_000, 5_000).await;
    remove_last_job(&store, tenant, job).await;

    // Removing the last job keeps the in-flight lease visible and wakes at its deadline.
    assert_eq!(store.next_wake_ms().await.expect("wake"), Some(DEADLINE_MS));
    let runs = store.list_run(tenant, job, None, 8).await.expect("runs");
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].status, CronRunStatus::Running);

    let (target, wake, sim, sched) = harness(store.clone(), 100_000);
    let mut loop_fut = pin!(sched.run_until(&wake, 16, || sim.clock.get(), |d| sim.step(d)));
    let mut cx = Context::from_waker(Waker::noop());

    // The loop sleeps until the 105s deadline: no busy polling and no re-dispatch.
    assert!(matches!(loop_fut.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(*sim.sleeps.borrow(), [ms(5_000)]);
    assert!(target.fired.borrow().is_empty());

    // The original holder finishes one second before the deadline.
    store
      .complete_run(&claim, 104, CronRunStatus::Succeeded, None)
      .await
      .expect("holder completes before deadline");

    // Waking at the deadline finds no job and no lease, so the loop parks idle.
    assert!(matches!(loop_fut.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(sim.clock.get(), DEADLINE_MS);
    assert_eq!(*sim.sleeps.borrow(), [ms(5_000)]);
    let runs = store.list_run(tenant, job, None, 8).await.expect("runs");
    let row = &runs[0];
    assert_eq!(row.status, CronRunStatus::Succeeded);
    assert_eq!(row.finished_sec, 104);
    shutdown_total(&wake, &mut loop_fut, &mut cx, (0, 0, 0));
  }));
}

#[test]
fn if260_last_job_removed_expires_and_retires_without_busy_polling_or_scan_overflow() {
  block_on(box_fut(async {
    // Warm handle that cached the tenant, then a cold handle that must discover it.
    for cold in [false, true] {
      let kv = CountingKvStore::new(1);
      let stats = Rc::clone(&kv.stats);
      let (writer, tenant, job, claim) = setup_expiry_scenario(kv.clone()).await;
      let store = if cold {
        KvCronStore::new(kv.clone())
      } else {
        writer
      };
      assert_eq!(store.next_wake_ms().await.expect("wake"), Some(DEADLINE_MS));
      if cold {
        assert_eq!(store.full_discovery_cnt(), 1);
      }
      drive_expiry_to_deadline(store, tenant, job, claim, stats).await;
    }

    // 80 expired orphans (> one 64-row retire page) all drain at the lease deadline.
    let (kv, store, tenant, job) = fixture();
    let stats = Rc::clone(&kv.stats);
    upsert_job(&store, job_meta(tenant, job, FIRE_SEC)).await;
    let rows = (1..=80_i64)
      .map(|seq| run_row(job, tenant, seq, CRON_RUN_RUNNING, DEADLINE_MS))
      .collect();
    seed_runs(&kv, tenant, rows).await;
    remove_last_job(&store, tenant, job).await;
    assert_eq!(store.next_wake_ms().await.expect("wake"), Some(DEADLINE_MS));
    stats.reset();
    let (target, wake, sim, sched) = harness(store.clone(), DEADLINE_MS);
    let mut loop_fut = pin!(sched.run_until(&wake, 16, || sim.clock.get(), |d| sim.step(d)));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(loop_fut.as_mut().poll(&mut cx), Poll::Pending));
    assert!(sim.sleeps.borrow().is_empty(), "retirement must not sleep");
    let (limit, scans) = (stats.max_limit.get(), stats.scan_cnt.get());
    assert!(limit <= 64, "retire limit {limit}");
    assert!(scans <= 16, "retire scans {scans}");
    assert!(target.fired.borrow().is_empty());
    let runs = store.list_run(tenant, job, None, 200).await.expect("runs");
    assert_eq!(runs.len(), 80);
    assert!(runs.iter().all(|r| r.status == CronRunStatus::Failed
      && r.err_msg.as_deref() == Some("orphaned")
      && r.finished_sec == 105));
    shutdown_total(&wake, &mut loop_fut, &mut cx, (0, 0, 0));
  }));
}
