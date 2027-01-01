//! GV3_35 regression tests: per-tenant wake probe hints on cron discovery.

use std::{
  cell::{Cell, RefCell},
  future::Future,
  pin::{Pin, pin},
  rc::Rc,
  task::{Context, Poll, Waker},
  thread,
  time::Duration,
};

use anydb_cron_sched::{KvCronStore, ShardCronSched};
use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_cron::{
  CronAction, CronAlterReq, CronClaimReq, CronEngineKind, CronJobMeta, CronResult, CronRunStatus,
  CronService, CronStore, CronTarget,
};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, JobId, NodeId, TenantId};
use anydb_spi_worker::{ErrorRecord, ErrorSink, WorkerResult};
use hio_exec::{CoreContext, Executor};
use hio_sync::AbortSource;
use hio_trait::{CoreId, IoDriver, IoResult, RemoteWake};
use hlc_clock::HlcTs;

const TENANT_CNT: u64 = 1_000;

// Type-erase test futures so `block_on` coroutines stay shallow under default recursion limits.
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

fn finish_ready<T, F: Future<Output = T>>(mut fut: Pin<&mut F>) -> T {
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
  }
}

#[derive(Clone, Default)]
struct ProbeStats {
  scan_cnt: Rc<Cell<usize>>,
  begin_cnt: Rc<Cell<usize>>,
}

impl ProbeStats {
  fn reset(&self) {
    self.scan_cnt.set(0);
    self.begin_cnt.set(0);
  }
}

#[derive(Clone)]
struct CountingKvStore {
  inner: MemKvStore,
  stats: ProbeStats,
}

impl CountingKvStore {
  fn new(epoch: u64) -> Self {
    let inner = MemKvStore::new();
    inner.set_epoch(epoch);
    Self {
      inner,
      stats: ProbeStats::default(),
    }
  }
}

struct CountingKvTxn<T> {
  inner: T,
  stats: ProbeStats,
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
    self.stats.scan_cnt.set(self.stats.scan_cnt.get() + 1);
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.stats.scan_cnt.set(self.stats.scan_cnt.get() + 1);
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
    self.stats.scan_cnt.set(self.stats.scan_cnt.get() + 1);
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.stats.scan_cnt.set(self.stats.scan_cnt.get() + 1);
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
    self.stats.begin_cnt.set(self.stats.begin_cnt.get() + 1);
    let inner = self.inner.begin(deadline).await?;
    Ok(CountingKvTxn {
      inner,
      stats: self.stats.clone(),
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
struct RecordingErrorSink;

impl ErrorSink for RecordingErrorSink {
  async fn record_error(&self, _rec: ErrorRecord) -> WorkerResult<()> {
    Ok(())
  }
}

fn tenant_li() -> Vec<TenantId> {
  (1..=TENANT_CNT)
    .filter_map(TenantId::new)
    .collect::<Vec<_>>()
}

fn job_meta(tenant_id: TenantId, job_id: u64, fire_sec: i64) -> CronJobMeta {
  CronJobMeta {
    job_id: JobId::new(job_id).expect("job id"),
    tenant_id,
    username: Box::from(""),
    name: format!("gv3-35-{job_id}").into_boxed_str(),
    expr: Box::from("*/5 * * * *"),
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

#[test]
fn gv3_35_thousand_idle_tenants_probe_with_zero_backend_scans_in_steady_state() {
  block_on(box_fut(async {
    let kv = CountingKvStore::new(1);
    let tenants = tenant_li();
    assert_eq!(tenants.len(), TENANT_CNT as usize);
    let store = KvCronStore::with_tenants(kv.clone(), tenants);
    let sched = ShardCronSched::new(
      1,
      NodeId::new(1),
      store,
      RecordingTarget::default(),
      RecordingErrorSink,
    );

    // Cold probe reads only per-tenant index heads for the configured tenants.
    assert_eq!(sched.next_wake_ms().await.expect("cold wake"), None);
    assert!(
      kv.stats.scan_cnt.get() >= TENANT_CNT as usize,
      "cold probe must stay O(T) per-tenant head reads, saw {} scans",
      kv.stats.scan_cnt.get()
    );
    assert_eq!(
      kv.stats.begin_cnt.get(),
      0,
      "wake probes must stay on LATEST reads without transactions"
    );

    kv.stats.reset();
    for _ in 0..10 {
      assert_eq!(sched.next_wake_ms().await.expect("warm wake"), None);
    }
    assert_eq!(
      kv.stats.scan_cnt.get(),
      0,
      "10 steady-state wake probes must issue zero backend KV scans"
    );
    assert_eq!(kv.stats.begin_cnt.get(), 0);
  }));
}

#[test]
fn gv3_35_new_job_refreshes_only_its_own_tenant_probe_hint() {
  block_on(box_fut(async {
    let kv = CountingKvStore::new(1);
    let tenant = TenantId::new(21).expect("tenant");
    let sibling = TenantId::new(22).expect("tenant");
    let store = KvCronStore::with_tenants(kv.clone(), vec![tenant, sibling]);
    let sched = ShardCronSched::new(
      1,
      NodeId::new(1),
      store.clone(),
      RecordingTarget::default(),
      RecordingErrorSink,
    );
    assert_eq!(sched.next_wake_ms().await.expect("cold wake"), None);

    store
      .upsert_job(job_meta(tenant, 1, 120))
      .await
      .expect("upsert");
    kv.stats.reset();
    assert_eq!(
      sched.next_wake_ms().await.expect("dirty wake"),
      Some(120_000)
    );
    // One due head plus two lease heads for the mutated tenant, never the cached sibling.
    assert!(
      kv.stats.scan_cnt.get() <= 3,
      "only the dirty tenant may refresh, saw {} scans",
      kv.stats.scan_cnt.get()
    );
    assert_eq!(kv.stats.begin_cnt.get(), 0);

    kv.stats.reset();
    assert_eq!(
      sched.next_wake_ms().await.expect("clean wake"),
      Some(120_000)
    );
    assert_eq!(kv.stats.scan_cnt.get(), 0);
  }));
}

#[test]
fn gv3_35_existing_job_upsert_refreshes_earlier_fire_hint() {
  block_on(box_fut(async {
    let kv = CountingKvStore::new(1);
    let tenant = TenantId::new(31).expect("tenant");
    let store = KvCronStore::with_tenants(kv.clone(), vec![tenant]);
    let sched = ShardCronSched::new(
      1,
      NodeId::new(1),
      store.clone(),
      RecordingTarget::default(),
      RecordingErrorSink,
    );

    store
      .upsert_job(job_meta(tenant, 1, 900))
      .await
      .expect("initial upsert");
    assert_eq!(
      sched.next_wake_ms().await.expect("cold wake"),
      Some(900_000)
    );

    // Rewriting an existing job earlier must invalidate its cached due hint.
    store
      .upsert_job(job_meta(tenant, 1, 120))
      .await
      .expect("re-upsert");
    kv.stats.reset();
    assert_eq!(
      sched.next_wake_ms().await.expect("dirty wake"),
      Some(120_000)
    );
    assert!(
      kv.stats.scan_cnt.get() <= 3,
      "only the mutated tenant may refresh, saw {} scans",
      kv.stats.scan_cnt.get()
    );
    assert_eq!(kv.stats.begin_cnt.get(), 0);

    kv.stats.reset();
    assert_eq!(
      sched.next_wake_ms().await.expect("clean wake"),
      Some(120_000)
    );
    assert_eq!(kv.stats.scan_cnt.get(), 0);
  }));
}

#[test]
fn gv3_35_alter_job_frequency_and_active_refresh_wake_hint() {
  block_on(box_fut(async {
    let kv = CountingKvStore::new(1);
    let tenant = TenantId::new(32).expect("tenant");
    let store = KvCronStore::with_tenants(kv.clone(), vec![tenant]);
    let sched = ShardCronSched::new(
      1,
      NodeId::new(1),
      store.clone(),
      RecordingTarget::default(),
      RecordingErrorSink,
    );
    let job_id = JobId::new(1).expect("job id");
    store
      .upsert_job(job_meta(tenant, 1, 900))
      .await
      .expect("upsert");
    assert_eq!(
      sched.next_wake_ms().await.expect("cold wake"),
      Some(900_000)
    );

    store
      .alter_job(CronAlterReq {
        tenant_id: tenant,
        job_id,
        expr: Some(Box::from("0 0 * * *")),
        db_name: None,
        username: None,
        command: None,
        active: None,
        now_sec: 60,
      })
      .await
      .expect("alter expr");
    assert_eq!(
      sched.next_wake_ms().await.expect("frequency wake"),
      Some(86_400_000)
    );

    store
      .alter_job(CronAlterReq {
        tenant_id: tenant,
        job_id,
        expr: None,
        db_name: None,
        username: None,
        command: None,
        active: Some(false),
        now_sec: 60,
      })
      .await
      .expect("disable");
    assert_eq!(sched.next_wake_ms().await.expect("disabled wake"), None);

    store
      .alter_job(CronAlterReq {
        tenant_id: tenant,
        job_id,
        expr: None,
        db_name: None,
        username: None,
        command: None,
        active: Some(true),
        now_sec: 60,
      })
      .await
      .expect("enable");
    assert_eq!(
      sched.next_wake_ms().await.expect("enabled wake"),
      Some(86_400_000)
    );
  }));
}

#[test]
fn gv3_35_claim_and_complete_refresh_wake_hint_immediately() {
  block_on(box_fut(async {
    let kv = CountingKvStore::new(1);
    let tenant = TenantId::new(33).expect("tenant");
    let job_id = JobId::new(1).expect("job id");
    let store = KvCronStore::with_tenants(kv.clone(), vec![tenant]);
    let sched = ShardCronSched::new(
      1,
      NodeId::new(1),
      store.clone(),
      RecordingTarget::default(),
      RecordingErrorSink,
    );
    store
      .upsert_job(job_meta(tenant, 1, 100))
      .await
      .expect("upsert");
    assert_eq!(
      sched.next_wake_ms().await.expect("cold wake"),
      Some(100_000)
    );

    let claim = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id,
        fire_sec: 100,
        next_fire_sec: 160,
        now_ms: 100_000,
        lease_ms: 30_000,
        owner_node: NodeId::new(1),
        owner_epoch: Epoch::new(1),
      })
      .await
      .expect("claim")
      .expect("claim issued");
    assert_eq!(
      sched.next_wake_ms().await.expect("claim wake"),
      Some(130_000)
    );

    store
      .complete_run(&claim, 160, CronRunStatus::Succeeded, None)
      .await
      .expect("complete");
    assert_eq!(
      sched.next_wake_ms().await.expect("complete wake"),
      Some(160_000)
    );
  }));
}

#[test]
fn gv4_10_remote_job_fires_after_one_refresh_cycle() {
  block_on(box_fut(async {
    let kv = CountingKvStore::new(1);
    let tenant = TenantId::new(77).expect("tenant");
    let local_store = KvCronStore::new(kv.clone());
    let target = RecordingTarget::default();
    let local = ShardCronSched::new(
      1,
      NodeId::new(1),
      local_store.clone(),
      target.clone(),
      RecordingErrorSink,
    );
    assert_eq!(local.next_wake_ms().await.expect("cold wake"), None);

    let remote_store = KvCronStore::new(kv.clone());
    let mut remote_job = job_meta(tenant, 1, 10);
    remote_job.expr = Box::from("* * * * *");
    remote_store
      .upsert_job(remote_job)
      .await
      .expect("remote upsert");
    // The local handle keeps its cached tenant set until one refresh cycle runs.
    assert_eq!(local.next_wake_ms().await.expect("stale wake"), None);

    local.refresh_tenants();
    kv.stats.reset();
    assert_eq!(
      local.next_wake_ms().await.expect("refreshed wake"),
      Some(10_000)
    );
    let tick = local.tick(10, 1).await.expect("tick");
    assert_eq!(tick.succeeded, 1);
    assert_eq!(target.fired.borrow().as_slice(), &[1]);
  }));
}

#[test]
fn gv5_24_service_loop_refreshes_remote_tenant_and_stops() {
  let ctx = CoreContext::with_now_ns(0);
  // Pin the wall clock to tick zero so due-time assertions do not read the host clock.
  ctx.set_wall_clock_us(0);
  let kv = CountingKvStore::new(1);
  let tenant = TenantId::new(77).expect("tenant");
  let local_store = KvCronStore::new(kv.clone());
  let probe_store = local_store.clone();
  let target = RecordingTarget::default();
  let local = ShardCronSched::routed(
    NodeId::new(1),
    local_store,
    target.clone(),
    RecordingErrorSink,
  );
  let stop_src = AbortSource::new();
  let stop_tok = stop_src.token();
  let mut service =
    pin!(local.run_service_loop(&stop_tok, 1, 60_000, 1_000, || { kv.epoch().get() }));

  assert!(poll_with_ctx(&ctx, &mut service).is_pending());
  assert_eq!(probe_store.full_discovery_cnt(), 1);
  assert!(target.fired.borrow().is_empty());

  let remote_store = KvCronStore::new(kv.clone());
  let mut remote_job = job_meta(tenant, 1, 10);
  remote_job.expr = Box::from("* * * * *");
  let mut upsert = pin!(remote_store.upsert_job(remote_job));
  // The row stamp comes from the executor wall clock, so the upsert needs the context.
  let guard = ctx.enter();
  finish_ready(upsert.as_mut()).expect("remote upsert");
  drop(guard);

  // Absolute t = 1s: the refresh deadline fires and rescans remote tenants only.
  ctx.advance_time(1_000_000_000);
  assert!(poll_with_ctx(&ctx, &mut service).is_pending());
  assert_eq!(ctx.wall_clock_ms(), 1_000);
  assert_eq!(probe_store.full_discovery_cnt(), 2);
  assert!(
    target.fired.borrow().is_empty(),
    "refresh discovery must not dispatch before the next tick"
  );

  // Absolute t = 59s: one more refresh cycle, still before the 60s tick.
  ctx.advance_time(59_000_000_000);
  assert!(poll_with_ctx(&ctx, &mut service).is_pending());
  assert_eq!(ctx.wall_clock_ms(), 59_000);
  assert_eq!(probe_store.full_discovery_cnt(), 3);
  assert!(target.fired.borrow().is_empty());

  // Absolute t = 60s: refresh and tick deadlines coincide, scanning only once.
  ctx.advance_time(60_000_000_000);
  assert!(poll_with_ctx(&ctx, &mut service).is_pending());
  assert_eq!(ctx.wall_clock_ms(), 60_000);
  assert_eq!(
    probe_store.full_discovery_cnt(),
    4,
    "coincident refresh and tick deadlines must scan only once"
  );
  assert_eq!(target.fired.borrow().as_slice(), &[1]);

  stop_src.abort();
  assert!(matches!(poll_with_ctx(&ctx, &mut service), Poll::Ready(())));
}

#[test]
fn idle_tick_skips_orphan_retire_txn_until_orphan_expires() {
  block_on(box_fut(async {
    let kv = CountingKvStore::new(1);
    let tenant = TenantId::new(88).expect("tenant");
    let orphan_job = JobId::new(1).expect("orphan job");
    let store = KvCronStore::with_tenants(kv.clone(), vec![tenant]);
    let sched = ShardCronSched::new(
      1,
      NodeId::new(1),
      store.clone(),
      RecordingTarget::default(),
      RecordingErrorSink,
    );

    store
      .upsert_job(job_meta(tenant, orphan_job.get(), 100))
      .await
      .expect("upsert orphan job");
    let _ = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id: orphan_job,
        fire_sec: 100,
        next_fire_sec: 160,
        now_ms: 100_000,
        lease_ms: 30_000,
        owner_node: NodeId::new(1),
        owner_epoch: Epoch::new(1),
      })
      .await
      .expect("claim")
      .expect("claimed");
    assert!(store.remove_job(tenant, orphan_job).await.expect("remove"));
    store
      .upsert_job(job_meta(tenant, 2, 900))
      .await
      .expect("upsert future job");

    kv.stats.reset();
    let pre = sched.tick(120, 16).await.expect("unexpired idle tick");
    assert_eq!(pre.polled, 0);
    assert_eq!(
      kv.stats.begin_cnt.get(),
      0,
      "unexpired orphan and future job must not open any transaction"
    );

    kv.stats.reset();
    let due = sched.tick(130, 16).await.expect("orphan retire tick");
    assert_eq!(due.polled, 0);
    assert_eq!(kv.stats.begin_cnt.get(), 1);
    let runs = store
      .list_run(tenant, orphan_job, None, 4)
      .await
      .expect("runs");
    assert_eq!(runs[0].status, CronRunStatus::Failed);
    assert_eq!(runs[0].err_msg.as_deref(), Some("orphaned"));

    kv.stats.reset();
    let post = sched.tick(131, 16).await.expect("post-retire idle tick");
    assert_eq!(post.polled, 0);
    assert_eq!(
      kv.stats.begin_cnt.get(),
      0,
      "retired orphan must not open transactions on subsequent idle ticks"
    );
  }));
}
