#![cfg(feature = "worker_workerd")]

use core::{
  cell::{Cell, RefCell},
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::rc::Rc;

use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_spi_cron::{CronAction, CronJobMeta};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, ScanStatus, ShardFence, VersionedVal,
  WriteItem,
};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{DeadlineMs, EngineId, Epoch, JobId, NodeId, TenantId};
use anydb_spi_worker::{
  FetchHost, FnPath, ObjGetOpt, ObjGetRes, ObjHost, ObjListOpt, ObjListRes, ObjPutOpt,
  ScheduledEvent, SocketHost, SqlHost, SqlMeta, SqlRes, SqlRow, SqlStmt, SqlTx, TriggerEvent,
  TriggerOutcome, WorkerBundle, WorkerEngine, WorkerErr, WorkerHost, WorkerReq, WorkerRes,
  WorkerResult,
};
use anydb_srv::{
  admin::http::{DeployReply, DeployReq, deploy_channel},
  worker::WorkerdEngine,
  worker_runtime::{CoreOpGate, WorkerCoreFactory, WorkerCoreRunner, WorkerdRuntime},
};
use anydb_worker_host::{HioSocketStream, ObjHostAdapter};
use anydb_worker_trigger::{KvTriggerOutbox, OutboxItem, TriggerOutbox};
use hio::spawn_local;
use hio_exec::{sleep, timeout};
use hio_sync::Notify;
use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt};

#[derive(Default)]
struct LocalOpGate {
  active_cnt: Cell<usize>,
  idle: Notify,
}

impl LocalOpGate {
  fn enter(gate: &Rc<Self>) -> LocalOpGuard {
    gate.active_cnt.set(gate.active_cnt.get().saturating_add(1));
    LocalOpGuard(Rc::clone(gate))
  }
}

impl CoreOpGate for LocalOpGate {
  fn active_cnt(&self) -> usize {
    self.active_cnt.get()
  }
  async fn wait_idle(&self) {
    while self.active_cnt.get() > 0 {
      self.idle.notified().await;
    }
  }
}

struct LocalOpGuard(Rc<LocalOpGate>);

impl Drop for LocalOpGuard {
  fn drop(&mut self) {
    let left = self.0.active_cnt.get().saturating_sub(1);
    self.0.active_cnt.set(left);
    if left == 0 {
      self.0.idle.notify_one();
    }
  }
}

const SLOW_SCRIPT: &[u8] = br#"export default {
  async fetch(req, env) {
    if (new URL(req.url).pathname === '/hang') {
      await new Promise((r) => setTimeout(r, 5000));
    }
    await env.ASSETS.put('fetch.txt', 'ok');
    return new Response('ok');
  },
  async trigger(event, env) {
    if (event.event_kind === 'hang') {
      await new Promise((r) => setTimeout(r, 5000));
    }
    await env.ASSETS.put('evt-' + event.event_id + '.txt', event.payload);
    return { status: 'ack' };
  },
  async scheduled(ctrl, env) {
    if (ctrl.cron === 'hang') {
      await new Promise((r) => setTimeout(r, 5000));
    }
    await env.ASSETS.put('sched.txt', 'cron-ok');
  },
};
"#;

fn b64_encode(raw: &[u8]) -> String {
  const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  let mut out = String::with_capacity(raw.len().div_ceil(3) * 4);
  for chunk in raw.chunks(3) {
    let triple = (u32::from(chunk[0]) << 16)
      | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
      | u32::from(*chunk.get(2).unwrap_or(&0));
    out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
    out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
    out.push(if chunk.len() > 1 {
      TABLE[((triple >> 6) & 0x3f) as usize] as char
    } else {
      '='
    });
    out.push(if chunk.len() > 2 {
      TABLE[(triple & 0x3f) as usize] as char
    } else {
      '='
    });
  }
  out
}

fn deploy_body(tenant_id: u64, script: &[u8]) -> String {
  let b64 = b64_encode(script);
  format!(
    "{{\"manifest\":{{\"schema_ver\":1,\"tenant_id\":{tenant_id},\"name\":\"ops\",\"entry\":\"index.js\",\
     \"chunk_li\":[{{\"path\":\"index.js\",\"kind\":\"esm\",\"size\":{},\"crc32\":\"\",\"encoding\":\"identity\"}}],\
     \"bucket_li\":[{{\"binding\":\"ASSETS\",\"prefix\":\"certs\",\"read_only\":false}}],\
     \"cron_li\":[],\"compat_date\":\"2026-01-01\",\"etag\":\"\"}},\
     \"chunk_li\":[{{\"path\":\"index.js\",\"data_b64\":\"{b64}\"}}]}}",
    script.len()
  )
}

fn test_rt() -> hio::Runtime {
  hio::RuntimeBuilder::new()
    .backend(hio::Backend::Epoll)
    .build()
    .expect("runtime")
}

struct NoSqlTx;

fn no_sql<T>() -> WorkerResult<T> {
  Err(WorkerErr::Db(Box::from("sql binding requires role-sql")))
}

impl SqlTx for NoSqlTx {
  async fn query_raw(&mut self, _: &SqlStmt) -> WorkerResult<Vec<SqlRow>> {
    no_sql()
  }
  async fn query_all(&mut self, _: &SqlStmt) -> WorkerResult<SqlRes> {
    no_sql()
  }
  async fn exec(&mut self, _: &SqlStmt) -> WorkerResult<SqlMeta> {
    no_sql()
  }
  async fn commit(self) -> WorkerResult<()> {
    no_sql()
  }
  async fn rollback(self) -> WorkerResult<()> {
    no_sql()
  }
}

struct NoSqlHost;

impl SqlHost for NoSqlHost {
  type Tx = NoSqlTx;
  async fn query_raw(&self, _: &SqlStmt) -> WorkerResult<Vec<SqlRow>> {
    no_sql()
  }
  async fn query_all(&self, _: &SqlStmt) -> WorkerResult<SqlRes> {
    no_sql()
  }
  async fn exec(&self, _: &SqlStmt) -> WorkerResult<SqlMeta> {
    no_sql()
  }
  async fn batch(&self, _: &[SqlStmt]) -> WorkerResult<Vec<SqlRes>> {
    no_sql()
  }
  async fn begin_tx(&self) -> WorkerResult<Self::Tx> {
    no_sql()
  }
}

#[derive(Clone)]
struct ParkObjStore {
  inner: MemObjStore,
  park_put: Rc<Cell<bool>>,
  park_entered: Rc<Notify>,
  park_release: Rc<Notify>,
}

impl ParkObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      park_put: Rc::new(Cell::new(false)),
      park_entered: Rc::new(Notify::new()),
      park_release: Rc::new(Notify::new()),
    }
  }
}

impl ObjStore for ParkObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().starts_with("tenant/") && self.park_put.replace(false) {
      self.park_entered.notify_one();
      self.park_release.notified().await;
    }
    self.inner.put(key, data, cond).await
  }
  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }
  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }
  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }
  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }
  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.inner.delete_if_version(key, expected_version).await
  }
  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }
  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

struct TestObjBinding<O: ObjStore + Clone + 'static> {
  adapter: ObjHostAdapter<O>,
  op_gate: Rc<LocalOpGate>,
}

impl<O: ObjStore + Clone + 'static> ObjHost for TestObjBinding<O> {
  async fn head(&self, key: &str) -> WorkerResult<Option<ObjMeta>> {
    let _guard = LocalOpGate::enter(&self.op_gate);
    self.adapter.head(key).await
  }
  async fn get(&self, key: &str, opt: ObjGetOpt) -> WorkerResult<ObjGetRes> {
    let _guard = LocalOpGate::enter(&self.op_gate);
    self.adapter.get(key, opt).await
  }
  async fn put(&self, key: &str, data: &[u8], opt: ObjPutOpt) -> WorkerResult<Option<ObjMeta>> {
    let _guard = LocalOpGate::enter(&self.op_gate);
    self.adapter.put(key, data, opt).await
  }
  async fn delete_batch(&self, key_li: &[&str]) -> WorkerResult<usize> {
    let _guard = LocalOpGate::enter(&self.op_gate);
    self.adapter.delete_batch(key_li).await
  }
  async fn list(&self, opt: ObjListOpt) -> WorkerResult<ObjListRes> {
    let _guard = LocalOpGate::enter(&self.op_gate);
    self.adapter.list(opt).await
  }
}

struct TestNoSqlHost<O: ObjStore + Clone + 'static> {
  obj: O,
  obj_map: RefCell<HashMap<(u64, Box<str>), ObjHostAdapter<O>>>,
  active_tenant: Cell<u64>,
  op_gate: Rc<LocalOpGate>,
}

impl<O: ObjStore + Clone + 'static> TestNoSqlHost<O> {
  fn prepare_bundle(&self, bundle: &WorkerBundle) -> WorkerResult<()> {
    let tid = bundle.path.tenant_id;
    for spec in &bundle.bucket_binding_li {
      let prefix = format!("tenant/{tid}/{}", spec.prefix.trim_matches('/'));
      let adapter = ObjHostAdapter::scoped(self.obj.clone(), &prefix, spec.read_only)?;
      self
        .obj_map
        .borrow_mut()
        .insert((tid.get(), spec.binding.clone()), adapter);
    }
    self.active_tenant.set(tid.get());
    Ok(())
  }
}

impl<O: ObjStore + Clone + 'static> FetchHost for TestNoSqlHost<O> {
  async fn fetch(&self, _: WorkerReq, _: Duration, _: usize) -> WorkerResult<WorkerRes> {
    let _guard = LocalOpGate::enter(&self.op_gate);
    Err(WorkerErr::InvalidState(Box::from("fetch unused")))
  }
}

impl<O: ObjStore + Clone + 'static> SocketHost for TestNoSqlHost<O> {
  type Stream = HioSocketStream;
  async fn connect_tcp(&self, _: &str, _: u16, _: Duration) -> WorkerResult<Self::Stream> {
    let _guard = LocalOpGate::enter(&self.op_gate);
    Err(WorkerErr::InvalidState(Box::from("tcp unused")))
  }
  async fn connect_tls(&self, _: &str, _: u16, _: Duration) -> WorkerResult<Self::Stream> {
    let _guard = LocalOpGate::enter(&self.op_gate);
    Err(WorkerErr::InvalidState(Box::from("tls unused")))
  }
}

impl<O: ObjStore + Clone + 'static> WorkerHost for TestNoSqlHost<O> {
  type Obj<'a> = TestObjBinding<O>;
  type Sql<'a> = NoSqlHost;
  fn obj_binding(&self, binding: &str) -> WorkerResult<Self::Obj<'_>> {
    let key = (self.active_tenant.get(), Box::<str>::from(binding));
    let adapter = self
      .obj_map
      .borrow()
      .get(&key)
      .cloned()
      .ok_or_else(|| WorkerErr::Obj(format!("unknown obj binding `{binding}`").into()))?;
    Ok(TestObjBinding {
      adapter,
      op_gate: Rc::clone(&self.op_gate),
    })
  }
  fn sql_binding(&self, _: &str) -> WorkerResult<Self::Sql<'_>> {
    no_sql()
  }
}

struct TestNoSqlCore<O: ObjStore + Clone + 'static> {
  engine: WorkerdEngine<TestNoSqlHost<O>>,
  host: Box<TestNoSqlHost<O>>,
}

impl<O: ObjStore + Clone + 'static> WorkerCoreRunner for TestNoSqlCore<O> {
  fn prepare_bundle(&self, bundle: &WorkerBundle) -> WorkerResult<()> {
    self.host.prepare_bundle(bundle)
  }
  async fn call_trigger_batch(
    &mut self,
    bundle: &WorkerBundle,
    event_li: &[TriggerEvent],
  ) -> WorkerResult<Vec<TriggerOutcome>> {
    self
      .engine
      .call_trigger_batch(bundle, event_li, self.host.as_ref())
      .await
  }
  async fn call_fetch(&mut self, bundle: &WorkerBundle, req: WorkerReq) -> WorkerResult<WorkerRes> {
    self
      .engine
      .call_fetch(bundle, req, self.host.as_ref())
      .await
  }
  async fn call_scheduled(
    &mut self,
    bundle: &WorkerBundle,
    event: &ScheduledEvent,
  ) -> WorkerResult<()> {
    self
      .engine
      .call_scheduled(bundle, event, self.host.as_ref())
      .await
  }
}

#[derive(Clone)]
struct TestNoSqlFactory<O: ObjStore + Clone + 'static> {
  obj: O,
}

impl<O: ObjStore + Clone + 'static> WorkerCoreFactory for TestNoSqlFactory<O> {
  type Core = TestNoSqlCore<O>;
  type Gate = LocalOpGate;

  fn build(&self) -> WorkerResult<(Self::Core, Rc<Self::Gate>)> {
    let gate = Rc::new(LocalOpGate::default());
    let host = Box::new(TestNoSqlHost {
      obj: self.obj.clone(),
      obj_map: RefCell::new(HashMap::new()),
      active_tenant: Cell::new(0),
      op_gate: Rc::clone(&gate),
    });
    let engine = WorkerdEngine::new(host.as_ref(), 64 * 1024 * 1024, 8)?;
    Ok((TestNoSqlCore { engine, host }, gate))
  }
}

#[derive(Clone)]
struct TrackedKvStore {
  inner: MemKvStore,
  begin_cnt: Rc<Cell<u64>>,
  scan_cnt: Rc<Cell<u64>>,
  shard_owner_by_tenant: bool,
}

impl TrackedKvStore {
  fn new(shard_owner_by_tenant: bool) -> Self {
    Self {
      inner: MemKvStore::new().with_owner(NodeId::new(1)),
      begin_cnt: Rc::new(Cell::new(0)),
      scan_cnt: Rc::new(Cell::new(0)),
      shard_owner_by_tenant,
    }
  }
}

fn shard_tenant_from_key(key: &[u8]) -> Option<u64> {
  if key.first().copied() == Some(b's') && key.get(1).copied() == Some(8) {
    let raw: [u8; 8] = key.get(2..10)?.try_into().ok()?;
    return Some(u64::from_be_bytes(raw));
  }
  None
}

impl KvStore for TrackedKvStore {
  type Txn = <MemKvStore as KvStore>::Txn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    let mut fence = self.inner.shard_fence(key)?;
    if self.shard_owner_by_tenant
      && let Some(tid) = shard_tenant_from_key(key)
    {
      fence.owner = NodeId::new(tid.max(1));
    }
    Ok(fence)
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
fn rl10_06_cancel_trigger_and_scheduled_recovers_without_permanent_busy() {
  test_rt().block_on(async {
    let store = TrackedKvStore::new(false);
    let obj = ParkObjStore::new();
    let factory = TestNoSqlFactory { obj: obj.clone() };
    let runtime = WorkerdRuntime::from_factory(
      store,
      NodeId::new(1),
      Some(obj.clone()),
      Some(factory),
      true,
      true,
    )
    .expect("nosql runtime");
    runtime
      .deploy_json(deploy_body(7, SLOW_SCRIPT).as_bytes(), 0)
      .await
      .expect("deploy");

    let t7 = TenantId::new(7).expect("t7");
    let path = FnPath::parse_single(t7, "ops", None).expect("path");
    let mk_ev = |id: u64, kind: &str| TriggerEvent {
      event_id: id,
      source: EngineId::WORKER,
      origin_tenant_id: t7,
      runner_tenant_id: t7,
      trace_id: id,
      hop_depth: 0,
      truncated: false,
      locator: None,
      source_path: Box::from("m"),
      event_kind: Box::from(kind),
      ts: HlcTs::new(1000, 0),
      attempt: 1,
      payload: b"ok".to_vec(),
    };

    // 1. Cancel trigger_batch during JS sleep (active_cnt == 0 -> CoreSlot::Empty).
    {
      let ev = [mk_ev(1, "hang")];
      let mut fut = pin!(runtime.call_trigger_batch(&path, &ev));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    }
    let out = runtime.call_trigger_batch(&path, &[mk_ev(2, "ok")]).await;
    assert_eq!(out, vec![TriggerOutcome::Ack]);
    assert_eq!(
      obj
        .get(&ObjKey::parse("tenant/7/certs/evt-2.txt").expect("k"))
        .await
        .expect("evt2")
        .data,
      b"ok"
    );

    // 2. Cancel scheduled during JS sleep -> rebuilds and executes next scheduled tick.
    {
      let hang_job = CronJobMeta {
        tenant_id: t7,
        job_id: JobId::new(1).expect("j1"),
        name: Box::from("hang"),
        expr: Box::from("hang"),
        tz_offset_sec: 0,
        action: CronAction::WorkerFn {
          target: Box::from("ops/__scheduled"),
          payload: Vec::new(),
        },
        enabled: true,
        next_fire_sec: 60,
      };
      let mut fut = pin!(runtime.call_scheduled(&hang_job, 60));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    }
    let ok_job = CronJobMeta {
      tenant_id: t7,
      job_id: JobId::new(2).expect("j2"),
      name: Box::from("ok"),
      expr: Box::from("* * * * *"),
      tz_offset_sec: 0,
      action: CronAction::WorkerFn {
        target: Box::from("ops/__scheduled"),
        payload: Vec::new(),
      },
      enabled: true,
      next_fire_sec: 60,
    };
    runtime
      .call_scheduled(&ok_job, 60)
      .await
      .expect("scheduled must recover after cancel");
    assert_eq!(
      obj
        .get(&ObjKey::parse("tenant/7/certs/sched.txt").expect("k"))
        .await
        .expect("sched")
        .data,
      b"cron-ok"
    );

    // 3. Cancel trigger_batch while parked inside host op (Retiring) -> wait_idle + rebuild.
    obj.park_put.set(true);
    let park_ev = [mk_ev(3, "park")];
    let _ = hio::select(
      runtime.call_trigger_batch(&path, &park_ev),
      obj.park_entered.notified(),
    )
    .await;
    assert_eq!(runtime.core_diag().1, 1);
    obj.park_release.notify_one();
    let recovered = runtime.call_trigger_batch(&path, &[mk_ev(4, "ok")]).await;
    assert_eq!(recovered, vec![TriggerOutcome::Ack]);
    assert_eq!(runtime.core_diag().1, 0);
    assert!(runtime.peak_live_core_cnt() <= 1);
  });
}

#[test]
fn rl10_06_owner_node_filters_trigger_outbox_shards() {
  test_rt().block_on(async {
    let store = TrackedKvStore::new(true);
    let obj = MemObjStore::new();
    let mk_rt = |node: u64| {
      let factory = TestNoSqlFactory { obj: obj.clone() };
      WorkerdRuntime::from_factory(
        store.clone(),
        NodeId::new(node),
        Some(obj.clone()),
        Some(factory),
        false,
        true,
      )
      .expect("runtime")
    };
    let rt1 = mk_rt(1);
    rt1
      .deploy_json(deploy_body(1, SLOW_SCRIPT).as_bytes(), 0)
      .await
      .expect("deploy t1");
    rt1
      .deploy_json(deploy_body(2, SLOW_SCRIPT).as_bytes(), 0)
      .await
      .expect("deploy t2");

    let outbox = KvTriggerOutbox::new(store.clone());
    let mk_item = |tid_raw: u64, eid: u64| {
      let tid = TenantId::new(tid_raw).expect("tid");
      OutboxItem {
        event: TriggerEvent {
          event_id: eid,
          source: EngineId::WORKER,
          origin_tenant_id: tid,
          runner_tenant_id: tid,
          trace_id: eid,
          hop_depth: 0,
          truncated: false,
          locator: None,
          source_path: Box::from("m"),
          event_kind: Box::from("ok"),
          ts: HlcTs::new(1000, 0),
          attempt: 1,
          payload: format!("tenant-{tid_raw}").into_bytes(),
        },
        tenant_id: tid,
        target_path: FnPath::parse_single(tid, "ops", None).expect("path"),
        is_alert_rule: false,
        next_attempt_ms: 1000,
        max_attempts: 2,
        base_backoff_ms: 50,
      }
    };
    let mut txn = store.begin(None).await.expect("txn");
    outbox
      .enqueue_in_txn(&mut txn, &mk_item(1, 101))
      .expect("e1");
    outbox
      .enqueue_in_txn(&mut txn, &mk_item(2, 202))
      .expect("e2");
    txn
      .commit(&[store.shard_fence(b"s").expect("f")], None)
      .await
      .expect("commit");

    let (_, stats1) = rt1.run_once(100, 8, 8).await.expect("node1 dispatch");
    assert_eq!((stats1.polled, stats1.delivered), (1, 1));
    assert_eq!(
      obj
        .get(&ObjKey::parse("tenant/1/certs/evt-101.txt").expect("k1"))
        .await
        .expect("t1 obj")
        .data,
      b"tenant-1"
    );
    let missing_t2 = obj
      .get(&ObjKey::parse("tenant/2/certs/evt-202.txt").expect("k2"))
      .await;
    assert!(
      matches!(missing_t2, Err(ObjErr::NotFound)),
      "node 1 must not claim or execute tenant 2 shard owned by node 2: {missing_t2:?}"
    );
    // WorkerdEngine binds one thread-local KJ EventLoop per thread; drop rt1 before rt2.
    drop(rt1);

    let rt2 = mk_rt(2);
    let (_, stats2) = rt2.run_once(100, 8, 8).await.expect("node2 dispatch");
    assert_eq!((stats2.polled, stats2.delivered), (1, 1));
    assert_eq!(
      obj
        .get(&ObjKey::parse("tenant/2/certs/evt-202.txt").expect("k2"))
        .await
        .expect("t2 obj")
        .data,
      b"tenant-2"
    );
  });
}

#[test]
fn rl10_06_idle_three_seconds_zero_polling_wakeups_and_prompt_deploy() {
  test_rt().block_on(async {
    for enable_cron in [false, true] {
      let store = TrackedKvStore::new(false);
      let obj = MemObjStore::new();
      let factory = TestNoSqlFactory { obj: obj.clone() };
      let runtime = Rc::new(
        WorkerdRuntime::from_factory(
          store.clone(),
          NodeId::new(1),
          Some(obj),
          Some(factory),
          enable_cron,
          true,
        )
        .expect("runtime"),
      );
      let (deploy_tx, deploy_rx) = deploy_channel();
      let stop = Shutdown::new();
      let loop_rt = Rc::clone(&runtime);
      let loop_stop = stop.clone();
      let task = spawn_local(async move {
        loop_rt
          .run_with_wake(loop_stop, Some(deploy_rx), None)
          .await;
      });

      sleep(Duration::from_millis(80)).await;
      let base_begins = store.begin_cnt.get();
      let base_scans = store.scan_cnt.get();
      let base_disc = runtime.outbox_full_discovery_cnt();

      sleep(Duration::from_millis(3100)).await;
      assert_eq!(
        store.begin_cnt.get(),
        base_begins,
        "idle 3.1s (enable_cron={enable_cron}) must perform 0 KV txn begins"
      );
      assert_eq!(
        store.scan_cnt.get(),
        base_scans,
        "idle 3.1s (enable_cron={enable_cron}) must perform 0 KV scans"
      );
      assert_eq!(
        runtime.outbox_full_discovery_cnt(),
        base_disc,
        "idle 3.1s (enable_cron={enable_cron}) must perform 0 full outbox discoveries"
      );

      let (reply_tx, reply_rx) = hio_chan::mpmc::bounded_async(1);
      deploy_tx
        .send(DeployReq {
          body: deploy_body(9, SLOW_SCRIPT).into_bytes(),
          now_sec: 100,
          reply: reply_tx,
        })
        .await
        .expect("send deploy");
      let reply = timeout(Duration::from_millis(500), reply_rx.recv())
        .await
        .expect("deploy reply must arrive promptly")
        .expect("reply channel");
      assert!(matches!(reply, DeployReply::Ok(ref etag) if !etag.is_empty()));

      stop.trigger();
      let _ = task.await;
    }
  });
}
