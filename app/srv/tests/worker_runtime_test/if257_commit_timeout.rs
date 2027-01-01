use core::{
  cell::{Cell, RefCell},
  future::Future,
  time::Duration,
};
use std::rc::Rc;

use anydb_base::{OrgId, RoleId, TimeoutCeiling};
use anydb_catalog::{is_system_key, table_id_of};
use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_pg_engine::{AnyDbConfig, EngineCtx};
use anydb_spi_cron::{CronAction, CronJobMeta};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{
  DeadlineMs, EngineId, EngineMask, Epoch, JobId, NodeId, OwnedDatum, TenantId,
};
use anydb_spi_worker::{
  DbBindingSpec, FnPath, ScheduledEvent, SqlHost, SqlStmt, TriggerEvent, TriggerOutcome,
  WorkerBundle, WorkerHost, WorkerMethod, WorkerQuota, WorkerReq, WorkerRes, WorkerResult,
};
use anydb_srv::{
  worker_host::{HostOpGate, ServerSqlBinding, ServerWorkerHost},
  worker_runtime::{WorkerCoreFactory, WorkerCoreRunner, WorkerdRuntime},
};
use anydb_tenant::TenantPlane;
use hio::{Either, select, spawn_local};
use hio_exec::sleep;
use hio_sync::Notify;
use hlc_clock::HlcTs;

use super::support::test_rt;

/// Per-invocation execution budget used to time out parked batches.
const EXEC_TIMEOUT_MS: u64 = 200;
/// Base64 of the placeholder module; this fixture drives SQL without JS.
const ENTRY_B64: &str = "ZXhwb3J0IGRlZmF1bHQge307";

/// Storage COMMIT park shared between the KV wrapper and the test body.
struct CommitPark {
  armed: Cell<bool>,
  commit_cnt: Cell<u64>,
  entered: Notify,
  release: Notify,
}

impl CommitPark {
  fn new() -> Self {
    Self {
      armed: Cell::new(false),
      commit_cnt: Cell::new(0),
      entered: Notify::new(),
      release: Notify::new(),
    }
  }
}

/// KV store wrapper parking every armed transaction COMMIT until released.
#[derive(Clone)]
struct BlockCommitKv {
  inner: MemKvStore,
  park: Rc<CommitPark>,
}

struct BlockCommitTxn {
  inner: <MemKvStore as KvStore>::Txn,
  park: Rc<CommitPark>,
  writes_data: bool,
}

fn is_user_table_key(key: &[u8]) -> bool {
  table_id_of(key).is_some() && !is_system_key(key)
}

impl KvTxn for BlockCommitTxn {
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
    self.inner.scan(range, deadline).await
  }
  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }
  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.writes_data |= is_user_table_key(&key);
    self.inner.put(key, val)
  }
  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.writes_data |= is_user_table_key(&key);
    self.inner.put_cond(key, val, cond)
  }
  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.writes_data |= is_user_table_key(&key);
    self.inner.delete(key)
  }
  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.writes_data |= is_user_table_key(&key);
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
    let Self {
      inner,
      park,
      writes_data,
    } = self;
    if writes_data && park.armed.replace(false) {
      park.commit_cnt.set(park.commit_cnt.get().saturating_add(1));
      park.entered.notify_one();
      park.release.notified().await;
    }
    inner.commit(fence_li, deadline).await
  }
  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for BlockCommitKv {
  type Txn = BlockCommitTxn;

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
    Ok(BlockCommitTxn {
      inner: self.inner.begin(deadline).await?,
      park: Rc::clone(&self.park),
      writes_data: false,
    })
  }
}

/// Shape of the SQL batch dispatched by the fixture core on each invocation.
#[derive(Clone, Copy, PartialEq, Eq)]
enum BatchShape {
  /// Suspend inside a statement list so cancellation lands before COMMIT.
  PreCommit,
  /// Reach COMMIT with one statement so cancellation lands inside COMMIT.
  InCommit,
}

struct TimeoutCore {
  host: Box<ServerWorkerHost<BlockCommitKv, MemObjStore, TenantPlane<BlockCommitKv>>>,
  shape: Rc<Cell<BatchShape>>,
  batch_cnt: Rc<Cell<u64>>,
  park: Rc<CommitPark>,
}

impl TimeoutCore {
  /// Runs the shape-selected batch that parks before or inside storage COMMIT.
  async fn run_parked_batch(&self) -> WorkerResult<()> {
    self.batch_cnt.set(self.batch_cnt.get().saturating_add(1));
    let binding = self.host.sql_binding("OPS")?;
    let stmt_li = match self.shape.get() {
      BatchShape::PreCommit => vec![
        SqlStmt::new("INSERT INTO t_commit VALUES (1)"),
        SqlStmt::new("SELECT pg_sleep(30)"),
      ],
      BatchShape::InCommit => {
        // Arm only once the invocation reaches the batch so prepare reads never park.
        self.park.armed.set(true);
        vec![SqlStmt::new("INSERT INTO t_commit VALUES (2)")]
      }
    };
    binding.batch(&stmt_li).await?;
    Ok(())
  }
}

impl WorkerCoreRunner for TimeoutCore {
  fn prepare_bundle(&self, bundle: &WorkerBundle) -> WorkerResult<()> {
    self.host.prepare_bundle(bundle)
  }

  async fn call_trigger_batch(
    &mut self,
    _bundle: &WorkerBundle,
    event_li: &[TriggerEvent],
  ) -> WorkerResult<Vec<TriggerOutcome>> {
    self.run_parked_batch().await?;
    Ok(vec![TriggerOutcome::Ack; event_li.len()])
  }

  async fn call_fetch(
    &mut self,
    _bundle: &WorkerBundle,
    _req: WorkerReq,
  ) -> WorkerResult<WorkerRes> {
    self.run_parked_batch().await?;
    Ok(WorkerRes {
      status: 200,
      header_li: Vec::new(),
      body: Vec::new(),
    })
  }

  async fn call_scheduled(
    &mut self,
    _bundle: &WorkerBundle,
    _event: &ScheduledEvent,
  ) -> WorkerResult<()> {
    self.run_parked_batch().await
  }
}

struct TimeoutFactory {
  engine: Rc<EngineCtx<BlockCommitKv, TenantPlane<BlockCommitKv>>>,
  shape: Rc<Cell<BatchShape>>,
  batch_cnt: Rc<Cell<u64>>,
  park: Rc<CommitPark>,
}

impl WorkerCoreFactory for TimeoutFactory {
  type Core = TimeoutCore;
  type Gate = HostOpGate;

  fn build(&self) -> WorkerResult<(Self::Core, Rc<Self::Gate>)> {
    let gate = Rc::new(HostOpGate::default());
    let host = Box::new(ServerWorkerHost::with_gate(
      Rc::clone(&self.engine),
      MemObjStore::new(),
      &[],
      &[],
      Rc::clone(&gate),
    )?);
    Ok((
      TimeoutCore {
        host,
        shape: Rc::clone(&self.shape),
        batch_cnt: Rc::clone(&self.batch_cnt),
        park: Rc::clone(&self.park),
      },
      gate,
    ))
  }
}

fn db_bundle(tid: TenantId) -> Result<WorkerBundle, String> {
  let path = FnPath::parse_single(tid, "ops", Some("v1")).map_err(|err| err.to_string())?;
  Ok(WorkerBundle {
    path,
    compat_date: Box::from("2026-01-01"),
    compat_flag_li: Vec::new(),
    entry: Box::from("index.js"),
    chunk_li: Vec::new(),
    db_binding_li: vec![DbBindingSpec {
      binding: Box::from("OPS"),
      tenant_id: tid,
      db_name: Box::from("appdb"),
      read_only: false,
    }],
    bucket_binding_li: Vec::new(),
    email_binding_li: Vec::new(),
    valkey_binding_li: Vec::new(),
    env_var_li: Vec::new(),
    quota: WorkerQuota::default(),
  })
}

fn deploy_body(tenant_id: u64) -> String {
  format!(
    "{{\"manifest\":{{\"schema_ver\":1,\"tenant_id\":{tenant_id},\"name\":\"ops\",\"entry\":\"index.js\",\
     \"chunk_li\":[{{\"path\":\"index.js\",\"kind\":\"esm\",\"size\":18,\"crc32c\":0,\"encoding\":\"identity\"}}],\
     \"binding_li\":[{{\"binding\":\"OPS\",\"db_name\":\"appdb\",\"read_only\":false}}],\
     \"cron_li\":[],\"compat_date\":\"2026-01-01\",\"etag\":\"\"}},\
     \"chunk_li\":[{{\"path\":\"index.js\",\"data_b64\":\"{ENTRY_B64}\"}}]}}"
  )
}

fn trigger_event(tid: TenantId) -> TriggerEvent {
  TriggerEvent {
    event_id: 257,
    source: EngineId::WORKER,
    origin_tenant_id: tid,
    runner_tenant_id: tid,
    trace_id: 257,
    hop_depth: 0,
    truncated: false,
    locator: None,
    source_path: Box::from("m"),
    event_kind: Box::from("k"),
    ts: HlcTs::new(1000, 0),
    attempt: 1,
    payload: b"if257".to_vec(),
  }
}

async fn committed_rows(
  db: &ServerSqlBinding<BlockCommitKv, TenantPlane<BlockCommitKv>>,
) -> Result<Vec<Vec<OwnedDatum>>, String> {
  let res = db
    .query_all(&SqlStmt::new("SELECT id FROM t_commit ORDER BY id"))
    .await
    .map_err(|err| err.to_string())?;
  Ok(res.row_li)
}

async fn wait_host_idle<B, O, F>(runtime: &WorkerdRuntime<B, O, F>)
where
  B: KvStore + Clone + 'static,
  O: ObjStore + Clone + 'static,
  F: WorkerCoreFactory,
{
  for _ in 0..400 {
    if runtime.core_diag().1 == 0 {
      return;
    }
    sleep(Duration::from_millis(5)).await;
  }
  assert_eq!(runtime.core_diag().1, 0, "cancelled host ops must drain");
}

/// One runtime fixture sharing a tenant, SQL binding, commit park, and batch shape.
struct CommitFixture {
  runtime: Rc<WorkerdRuntime<BlockCommitKv, MemObjStore, TimeoutFactory>>,
  db: ServerSqlBinding<BlockCommitKv, TenantPlane<BlockCommitKv>>,
  park: Rc<CommitPark>,
  shape: Rc<Cell<BatchShape>>,
  batch_cnt: Rc<Cell<u64>>,
  tid: TenantId,
  path: FnPath,
}

fn worker_req() -> WorkerReq {
  WorkerReq {
    method: WorkerMethod::Get,
    url: Box::from("https://worker.test/ops"),
    header_li: Vec::new(),
    body: Vec::new(),
  }
}

fn scheduled_job(tid: TenantId) -> Result<CronJobMeta, String> {
  let job_id = JobId::new(1).ok_or_else(|| String::from("job id must be non-zero"))?;
  Ok(CronJobMeta {
    job_id,
    tenant_id: tid,
    username: Box::from(""),
    name: Box::from("if257-ops"),
    expr: Box::from("* * * * *"),
    tz_offset_sec: 0,
    action: CronAction::WorkerFn {
      target: Box::from("ops/__scheduled"),
      payload: Vec::new(),
    },
    enabled: true,
    next_fire_sec: 0,
  })
}

/// Spawns one runtime invocation, waits for its COMMIT to park, and returns its result.
async fn run_until_commit_parked<Fut, T>(park: &CommitPark, fut: Fut) -> Result<T, String>
where
  Fut: Future<Output = T> + 'static,
  T: 'static,
{
  let outcome_slot = Rc::new(RefCell::new(None));
  let done = Rc::new(Notify::new());
  let run_slot = Rc::clone(&outcome_slot);
  let run_done = Rc::clone(&done);
  let task = spawn_local(async move {
    let out = fut.await;
    *run_slot.borrow_mut() = Some(out);
    run_done.notify_one();
  });
  match select(park.entered.notified(), done.notified()).await {
    Either::Left(()) => {}
    Either::Right(()) => {
      return Err(String::from(
        "invocation finished before parking inside COMMIT",
      ));
    }
  }
  done.notified().await;
  let _ = task.await;
  let outcome = outcome_slot.borrow_mut().take();
  outcome.ok_or_else(|| String::from("invocation outcome missing"))
}

/// Builds one runtime over a committed-row table plus a writable SQL binding.
async fn setup_commit_fixture(tenant_name: &str) -> Result<CommitFixture, String> {
  let inner = MemKvStore::new();
  let park = Rc::new(CommitPark::new());
  let store = BlockCommitKv {
    inner: inner.clone(),
    park: Rc::clone(&park),
  };
  let plane = TenantPlane::new(inner).map_err(|err| err.to_string())?;
  plane
    .bootstrap_root(EngineMask::ALL)
    .await
    .map_err(|err| err.to_string())?;
  let child = plane
    .create_tenant(TenantId::ROOT, TenantId::ROOT, tenant_name, None)
    .await
    .map_err(|err| err.to_string())?;
  let tid = TenantId::new(child.tenant_id)
    .ok_or_else(|| String::from("created tenant id must be non-zero"))?;
  let eng_plane = Rc::new(TenantPlane::new(store.clone()).map_err(|err| err.to_string())?);
  let engine = Rc::new(
    EngineCtx::from_backend_with_plane(store.clone(), eng_plane, &AnyDbConfig::default())
      .map_err(|err| err.to_string())?,
  );
  let org_id = OrgId::new(tid.get());
  let org_name = format!("tenant-{}", tid.get());
  engine
    .ensure_org_id(org_id, &org_name, TimeoutCeiling::default())
    .await
    .map_err(|err| err.to_string())?;
  engine
    .ensure_database(org_id, "appdb", RoleId::new(1))
    .await
    .map_err(|err| err.to_string())?;

  let sql_host = ServerWorkerHost::with_gate(
    Rc::clone(&engine),
    MemObjStore::new(),
    &[],
    &[],
    Rc::new(HostOpGate::default()),
  )
  .map_err(|err| err.to_string())?;
  sql_host
    .prepare_bundle(&db_bundle(tid)?)
    .map_err(|err| err.to_string())?;
  let db = sql_host.sql_binding("OPS").map_err(|err| err.to_string())?;
  db.exec(&SqlStmt::new("CREATE TABLE t_commit (id bigint)"))
    .await
    .map_err(|err| err.to_string())?;

  let shape = Rc::new(Cell::new(BatchShape::PreCommit));
  let batch_cnt = Rc::new(Cell::new(0));
  let runtime = Rc::new(
    WorkerdRuntime::from_factory(
      store,
      NodeId::new(1),
      Some(MemObjStore::new()),
      Some(TimeoutFactory {
        engine: Rc::clone(&engine),
        shape: Rc::clone(&shape),
        batch_cnt: Rc::clone(&batch_cnt),
        park: Rc::clone(&park),
      }),
      false,
      true,
    )
    .map_err(|err| err.to_string())?
    .with_exec_timeout(EXEC_TIMEOUT_MS),
  );
  runtime
    .deploy_json(deploy_body(tid.get()).as_bytes(), 0)
    .await?;
  let path = FnPath::parse_single(tid, "ops", None).map_err(|err| err.to_string())?;
  Ok(CommitFixture {
    runtime,
    db,
    park,
    shape,
    batch_cnt,
    tid,
    path,
  })
}

#[test]
fn if257_in_commit_timeout_rejects_and_pre_commit_timeout_retries() -> Result<(), String> {
  test_rt().block_on(Box::pin(async {
    let fixture = setup_commit_fixture("if257_commit").await?;
    let CommitFixture {
      runtime,
      db,
      park,
      shape,
      batch_cnt,
      tid,
      path,
    } = &fixture;

    // 1. A timeout before COMMIT stays retryable and leaves nothing behind.
    shape.set(BatchShape::PreCommit);
    let pre = runtime
      .call_trigger_batch(path, &[trigger_event(*tid)])
      .await;
    assert_eq!(pre.len(), 1);
    assert!(
      matches!(&pre[0], TriggerOutcome::Retry { code, .. } if code.as_ref() == "EXEC_TIMEOUT"),
      "pre-commit timeout must retry: {pre:?}"
    );
    wait_host_idle(runtime.as_ref()).await;
    assert!(committed_rows(db).await?.is_empty());

    // 2. A timeout inside COMMIT rejects: replaying could duplicate durable writes.
    shape.set(BatchShape::InCommit);
    let run_rt = Rc::clone(runtime);
    let run_path = path.clone();
    let run_tid = *tid;
    let out = run_until_commit_parked(park, async move {
      run_rt
        .call_trigger_batch(&run_path, &[trigger_event(run_tid)])
        .await
    })
    .await?;
    assert_eq!(out.len(), 1);
    assert!(
      matches!(&out[0], TriggerOutcome::Reject { code, .. }
        if code.as_ref() == "COMMIT_OUTCOME_UNKNOWN"),
      "in-commit timeout must reject: {out:?}"
    );
    assert_eq!(
      batch_cnt.get(),
      2,
      "the cancelled batch must not be replayed"
    );
    assert_eq!(park.commit_cnt.get(), 1, "COMMIT must be attempted once");

    // 3. A later pre-commit timeout on a rebuilt core still retries.
    shape.set(BatchShape::PreCommit);
    let again = runtime
      .call_trigger_batch(path, &[trigger_event(*tid)])
      .await;
    assert_eq!(again.len(), 1);
    assert!(
      matches!(&again[0], TriggerOutcome::Retry { code, .. } if code.as_ref() == "EXEC_TIMEOUT"),
      "pre-commit timeout after an unknown commit must still retry: {again:?}"
    );
    wait_host_idle(runtime.as_ref()).await;
    assert!(committed_rows(db).await?.is_empty());
    Ok::<(), String>(())
  }))
}

#[test]
fn if257_fetch_and_scheduled_timeouts_reject_unknown_commit() -> Result<(), String> {
  test_rt().block_on(Box::pin(async {
    let fixture = setup_commit_fixture("if257_fetch_sched").await?;
    fixture.shape.set(BatchShape::InCommit);

    let run_rt = Rc::clone(&fixture.runtime);
    let tid = fixture.tid;
    let fetch_res = run_until_commit_parked(&fixture.park, async move {
      run_rt.call_fetch(tid.get(), "ops", worker_req()).await
    })
    .await?;
    let err = match fetch_res {
      Err(err) => err,
      Ok(_) => return Err(String::from("fetch timeout inside COMMIT must fail")),
    };
    assert!(
      err.contains("commit outcome unknown"),
      "fetch must report an unknown commit: {err}"
    );
    wait_host_idle(fixture.runtime.as_ref()).await;
    assert_eq!(
      fixture.park.commit_cnt.get(),
      1,
      "fetch COMMIT must be attempted once"
    );

    let run_rt = Rc::clone(&fixture.runtime);
    let job = scheduled_job(tid)?;
    let sched_res = run_until_commit_parked(&fixture.park, async move {
      run_rt.call_scheduled(&job, 0).await
    })
    .await?;
    let err = match sched_res {
      Err(err) => err,
      Ok(_) => return Err(String::from("scheduled timeout inside COMMIT must fail")),
    };
    assert!(
      err.to_string().contains("commit outcome unknown"),
      "scheduled must report an unknown commit: {err}"
    );
    wait_host_idle(fixture.runtime.as_ref()).await;
    assert_eq!(
      fixture.park.commit_cnt.get(),
      2,
      "scheduled COMMIT must be attempted once"
    );
    assert!(committed_rows(&fixture.db).await?.is_empty());
    Ok::<(), String>(())
  }))
}
