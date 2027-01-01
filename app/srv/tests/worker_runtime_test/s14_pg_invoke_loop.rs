use core::cell::{Cell, RefCell};
use std::rc::Rc;

use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_pg_engine::{AnyDbConfig, EngineCtx, SessionHandle};
use anydb_rel_sys::TriggerErrorRecord;
use anydb_spi_rel::{RelRow, RelScan, RelTxn, RowBatch, RowRange, ShardKey};
use anydb_spi_tenant::{DEFAULT_MAX_DEPTH, TriggerCtx};
use anydb_spi_type::{DatabaseId, EngineMask, NodeId, OwnedDatum, SchemaId, TenantId};
use anydb_spi_worker::{
  DbBindingSpec, FnPath, ScheduledEvent, SqlHost, SqlStmt, TriggerEvent, TriggerOutcome,
  WorkerBundle, WorkerErr, WorkerHost, WorkerQuota, WorkerReq, WorkerRes, WorkerResult,
};
use anydb_srv::{
  worker_host::{HostOpGate, ServerSqlBinding, ServerWorkerHost},
  worker_runtime::{WorkerCoreFactory, WorkerCoreRunner, WorkerdRuntime},
};
use anydb_tenant::{ERR_LOOP_DEPTH_EXCEEDED, TenantPlane};

use super::support::{
  decode_trigger_error_row_buf, engine_with_plane, now_ms_sec, pg_identity, test_rt,
};

/// Base64 of the placeholder module; this fixture drives SQL without JS.
const ENTRY_B64: &str = "ZXhwb3J0IGRlZmF1bHQge307";

/// One trigger event observed by the fixture worker core.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LoopSeen {
  /// Outbox item event identifier delivered to this hop.
  event_id: u64,
  /// Causal trace identifier carried by the event.
  trace_id: u64,
  /// Hop depth carried by the event.
  hop_depth: u8,
}

/// Worker core that sets the received causal context and inserts one PG row.
struct LoopCore {
  host: Box<ServerWorkerHost<MemKvStore, MemObjStore, TenantPlane<MemKvStore>>>,
  seen: Rc<RefCell<Vec<LoopSeen>>>,
  next_id: Rc<Cell<u64>>,
}

impl WorkerCoreRunner for LoopCore {
  fn prepare_bundle(&self, bundle: &WorkerBundle) -> WorkerResult<()> {
    self.host.prepare_bundle(bundle)
  }

  async fn call_trigger_batch(
    &mut self,
    _bundle: &WorkerBundle,
    event_li: &[TriggerEvent],
  ) -> WorkerResult<Vec<TriggerOutcome>> {
    let mut out = Vec::with_capacity(event_li.len());
    for ev in event_li {
      self.seen.borrow_mut().push(LoopSeen {
        event_id: ev.event_id,
        trace_id: ev.trace_id,
        hop_depth: ev.hop_depth,
      });
      self.host.set_trigger_ctx(
        TriggerCtx {
          trace_id: ev.trace_id,
          hop_depth: ev.hop_depth,
        },
        ev.ts.physical_ms,
      );
      let id = self.next_id.get().saturating_add(1);
      self.next_id.set(id);
      let stmt = SqlStmt::new(format!("INSERT INTO pg_loop VALUES ({id})"));
      let res = match self.host.sql_binding("OPS") {
        Ok(binding) => binding.exec(&stmt).await.map(|_| ()),
        Err(err) => Err(err),
      };
      self.host.set_trigger_ctx(TriggerCtx::new(0), 0);
      res?;
      out.push(TriggerOutcome::Ack);
    }
    Ok(out)
  }

  async fn call_fetch(
    &mut self,
    _bundle: &WorkerBundle,
    _req: WorkerReq,
  ) -> WorkerResult<WorkerRes> {
    Err(WorkerErr::InvalidState(Box::from(
      "fetch unsupported in loop core",
    )))
  }

  async fn call_scheduled(
    &mut self,
    _bundle: &WorkerBundle,
    _event: &ScheduledEvent,
  ) -> WorkerResult<()> {
    Err(WorkerErr::InvalidState(Box::from(
      "scheduled unsupported in loop core",
    )))
  }
}

/// Factory building [`LoopCore`] instances that share observation counters.
struct LoopFactory {
  engine: Rc<EngineCtx<MemKvStore, TenantPlane<MemKvStore>>>,
  seen: Rc<RefCell<Vec<LoopSeen>>>,
  next_id: Rc<Cell<u64>>,
}

impl WorkerCoreFactory for LoopFactory {
  type Core = LoopCore;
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
      LoopCore {
        host,
        seen: Rc::clone(&self.seen),
        next_id: Rc::clone(&self.next_id),
      },
      gate,
    ))
  }
}

/// Shared runtime, verification binding, and observed events of one fixture.
struct LoopFixture {
  store: MemKvStore,
  runtime: Rc<WorkerdRuntime<MemKvStore, MemObjStore, LoopFactory>>,
  host: ServerWorkerHost<MemKvStore, MemObjStore, TenantPlane<MemKvStore>>,
  db: ServerSqlBinding<MemKvStore, TenantPlane<MemKvStore>>,
  seen: Rc<RefCell<Vec<LoopSeen>>>,
  tid: TenantId,
  now_sec: i64,
}

fn loop_bundle(tid: TenantId) -> WorkerBundle {
  WorkerBundle {
    path: FnPath::parse_single(tid, "ops", Some("v1")).expect("path"),
    compat_date: Box::from("2026-01-01"),
    compat_flag_li: Vec::new(),
    entry: Box::from("index.js"),
    chunk_li: Vec::new(),
    db_binding_li: vec![DbBindingSpec {
      binding: Box::from("OPS"),
      tenant_id: tid,
      db_name: Box::from("opsdb"),
      read_only: false,
    }],
    bucket_binding_li: Vec::new(),
    email_binding_li: Vec::new(),
    valkey_binding_li: Vec::new(),
    env_var_li: Vec::new(),
    quota: WorkerQuota::default(),
  }
}

fn loop_deploy_body(tenant_id: u64) -> String {
  format!(
    "{{\"manifest\":{{\"schema_ver\":1,\"tenant_id\":{tenant_id},\"name\":\"ops\",\"entry\":\"index.js\",\
     \"chunk_li\":[{{\"path\":\"index.js\",\"kind\":\"esm\",\"size\":18,\"crc32c\":0,\"encoding\":\"identity\"}}],\
     \"binding_li\":[{{\"binding\":\"OPS\",\"db_name\":\"opsdb\",\"read_only\":false}}],\
     \"cron_li\":[],\"compat_date\":\"2026-01-01\",\"etag\":\"\"}},\
     \"chunk_li\":[{{\"path\":\"index.js\",\"data_b64\":\"{ENTRY_B64}\"}}]}}"
  )
}

/// Builds the loop fixture over a fresh store and optionally stages one PG insert.
async fn setup_loop_fixture(tenant_name: &str, seed_initial: bool) -> LoopFixture {
  let store = MemKvStore::new();
  let engine = engine_with_plane(store.clone(), &AnyDbConfig::default());
  let plane = TenantPlane::new(store.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let child = plane
    .create_tenant(TenantId::ROOT, TenantId::ROOT, tenant_name, None)
    .await
    .expect("tenant");
  let tid = TenantId::new(child.tenant_id).expect("tid");
  let identity = pg_identity(&engine, child.tenant_id).await;

  let host = ServerWorkerHost::with_gate(
    Rc::clone(&engine),
    MemObjStore::new(),
    &[],
    &[],
    Rc::new(HostOpGate::default()),
  )
  .expect("host");
  host.prepare_bundle(&loop_bundle(tid)).expect("bundle");
  let mut sql = SessionHandle::new(Rc::clone(&engine), identity, true);
  sql
    .execute("CREATE TABLE pg_loop (id INT PRIMARY KEY)")
    .await
    .expect("create");
  sql
    .execute(
      "CREATE TRIGGER t_ops AFTER INSERT ON pg_loop \
       FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/ops')",
    )
    .await
    .expect("trigger");
  if seed_initial {
    sql
      .execute("INSERT INTO pg_loop VALUES (0)")
      .await
      .expect("seed");
  }
  let db = host.sql_binding("OPS").expect("binding");

  let seen = Rc::new(RefCell::new(Vec::new()));
  let next_id = Rc::new(Cell::new(0_u64));
  let runtime = Rc::new(
    WorkerdRuntime::from_factory(
      store.clone(),
      NodeId::new(1),
      Some(MemObjStore::new()),
      Some(LoopFactory {
        engine: Rc::clone(&engine),
        seen: Rc::clone(&seen),
        next_id,
      }),
      false,
      true,
    )
    .expect("runtime"),
  );
  runtime
    .deploy_json(loop_deploy_body(tid.get()).as_bytes(), 0)
    .await
    .expect("deploy");
  let now_sec = now_ms_sec().saturating_add(60);
  LoopFixture {
    store,
    runtime,
    host,
    db,
    seen,
    tid,
    now_sec,
  }
}

async fn row_ids(db: &ServerSqlBinding<MemKvStore, TenantPlane<MemKvStore>>) -> Vec<i64> {
  db.query_all(&SqlStmt::new("SELECT id FROM pg_loop ORDER BY id"))
    .await
    .expect("rows")
    .row_li
    .into_iter()
    .map(|row| match row.into_iter().next() {
      Some(OwnedDatum::Int8(id)) => id,
      _ => -1,
    })
    .collect()
}

async fn trigger_errors(store: &MemKvStore, tenant: TenantId) -> Vec<TriggerErrorRecord> {
  let plane = TenantPlane::new(store.clone()).expect("plane");
  let txn = plane
    .rel()
    .begin(
      tenant,
      DatabaseId::new(0),
      SchemaId::new(0),
      TriggerErrorRecord::TABLE,
    )
    .await
    .expect("begin");
  let mut scan = txn
    .scan(
      TriggerErrorRecord::TABLE,
      &RowRange::all_in_shard(ShardKey::from_u64(tenant.get()), 64),
    )
    .await
    .expect("scan");
  let mut batch = RowBatch::new();
  let mut out = Vec::new();
  while scan.next_batch(&mut batch, 16).await.expect("next") > 0 {
    for raw in batch.iter() {
      out.push(decode_trigger_error_row_buf(raw));
    }
  }
  let _ = txn.rollback().await;
  out
}

#[test]
fn s14_pg_invoke_loop_cuts_off_at_default_max_depth() {
  test_rt().block_on(Box::pin(async {
    let f = setup_loop_fixture("s14_pg_invoke_loop", true).await;
    for hop in 1..=DEFAULT_MAX_DEPTH {
      let (_, stats) = f.runtime.run_once(f.now_sec, 8, 8).await.expect("run_once");
      assert_eq!(
        (stats.polled, stats.delivered),
        (1, 1),
        "hop {hop} must poll and deliver one event: {stats:?}"
      );
      let ids = row_ids(&f.db).await;
      assert_eq!(
        ids.len(),
        usize::from(hop) + 1,
        "hop {hop} must insert one pg_loop row: {ids:?}"
      );
    }

    let trace_id = {
      let seen = f.seen.borrow();
      assert_eq!(seen.len(), usize::from(DEFAULT_MAX_DEPTH));
      let trace_id = seen.first().expect("first delivered event").trace_id;
      assert_ne!(trace_id, 0, "trace id must be assigned by the first hop");
      for (idx, ev) in seen.iter().enumerate() {
        assert_eq!(ev.trace_id, trace_id, "trace id must persist across hops");
        assert_ne!(ev.event_id, 0, "outbox event id must be non-zero");
        assert_eq!(
          ev.hop_depth,
          u8::try_from(idx + 1).expect("hop depth"),
          "hop depths must advance from 1 to DEFAULT_MAX_DEPTH"
        );
      }
      trace_id
    };

    let (_, idle) = f.runtime.run_once(f.now_sec, 8, 8).await.expect("run_once");
    assert_eq!(
      (idle.polled, idle.delivered),
      (0, 0),
      "hop 4 must stop outbox recursion: {idle:?}"
    );

    let errs = trigger_errors(&f.store, f.tid).await;
    assert_eq!(
      errs.len(),
      1,
      "one loop-depth error must be recorded: {errs:?}"
    );
    let rec = &errs[0];
    assert_eq!(rec.code, ERR_LOOP_DEPTH_EXCEEDED);
    assert_eq!(rec.hop_depth, DEFAULT_MAX_DEPTH);
    assert_eq!(rec.event_id, trace_id);
    assert_ne!(rec.event_id, 0, "error must preserve non-zero event id");
    assert!(rec.message.contains("LOOP_DEPTH_EXCEEDED"));
  }));
}

#[test]
fn s14_sql_binding_batch_preserves_trigger_ctx() {
  test_rt().block_on(Box::pin(async {
    let f = setup_loop_fixture("s14_sql_batch", false).await;
    let trace_id = 0x5151_0000_0014_u64;
    f.host.set_trigger_ctx(
      TriggerCtx {
        trace_id,
        hop_depth: DEFAULT_MAX_DEPTH,
      },
      4242,
    );
    let binding = f.host.sql_binding("OPS").expect("binding");
    let res = binding
      .batch(&[SqlStmt::new("INSERT INTO pg_loop VALUES (99)")])
      .await
      .expect("batch");
    f.host.set_trigger_ctx(TriggerCtx::new(0), 0);
    assert_eq!(res.len(), 1);
    assert_eq!(res[0].meta.changes, 1);
    assert_eq!(row_ids(&f.db).await, vec![99]);

    let errs = trigger_errors(&f.store, f.tid).await;
    assert_eq!(
      errs.len(),
      1,
      "batch at max depth must record one loop error: {errs:?}"
    );
    let rec = &errs[0];
    assert_eq!(rec.code, ERR_LOOP_DEPTH_EXCEEDED);
    assert_eq!(rec.hop_depth, DEFAULT_MAX_DEPTH);
    assert_eq!(rec.event_id, trace_id);
    assert_ne!(rec.event_id, 0);
    assert!(rec.message.contains("LOOP_DEPTH_EXCEEDED"));

    let (_, stats) = f.runtime.run_once(f.now_sec, 8, 8).await.expect("run_once");
    assert_eq!(
      (stats.polled, stats.delivered),
      (0, 0),
      "batch at max depth must not enqueue a derived event: {stats:?}"
    );
  }));
}
