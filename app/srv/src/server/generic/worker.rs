//! Generic worker and cron execution loop for non-SQL topologies.

use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::rc::Rc;

use anydb_net::Shutdown;
use anydb_spi_obj::ObjStore;
use anydb_spi_type::NodeId;
use anydb_spi_worker::{
  FetchHost, ScheduledEvent, SocketHost, SqlHost, SqlMeta, SqlRes, SqlRow, SqlStmt, SqlTx,
  TriggerEvent, TriggerOutcome, WorkerBundle, WorkerEngine, WorkerErr, WorkerHost, WorkerReq,
  WorkerRes, WorkerResult,
};
use anydb_worker_host::{
  EgressPolicy, HioFetchHost, HioSocketHost, HioSocketStream, ObjHostAdapter,
};
use hio::try_spawn_local_in;
use ihash::{HashMap, HashMapExt};

use crate::{
  admin::http::DeployRx,
  error::{Error, Result},
  server::{bootstrap::ListenerHandle, sched::BACKGROUND_GROUP},
  worker::WorkerdEngine,
  worker_runtime::{
    LocalOpGate, WorkerdRuntime, WorkerCoreFactory, WorkerCoreRunner,
  },
};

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

type ObjAdapterMap<O> = RefCell<HashMap<(u64, Box<str>), ObjHostAdapter<O>>>;

struct GenericWorkerHost<O: ObjStore + Clone + 'static> {
  obj: O,
  fetch: HioFetchHost,
  socket: HioSocketHost,
  obj_map: ObjAdapterMap<O>,
  active_tenant: Cell<u64>,
  op_gate: Rc<LocalOpGate>,
}

impl<O: ObjStore + Clone + 'static> GenericWorkerHost<O> {
  fn new(obj: O, op_gate: Rc<LocalOpGate>) -> WorkerResult<Self> {
    let egress = EgressPolicy::strict();
    Ok(Self {
      obj,
      fetch: HioFetchHost::new(egress.clone(), 4)?,
      socket: HioSocketHost::new(egress),
      obj_map: RefCell::new(HashMap::new()),
      active_tenant: Cell::new(0),
      op_gate,
    })
  }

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

impl<O: ObjStore + Clone + 'static> FetchHost for GenericWorkerHost<O> {
  async fn fetch(
    &self,
    req: WorkerReq,
    timeout: Duration,
    max_res_byte: usize,
  ) -> WorkerResult<WorkerRes> {
    let _guard = LocalOpGate::enter(&self.op_gate);
    self.fetch.fetch(req, timeout, max_res_byte).await
  }
}

impl<O: ObjStore + Clone + 'static> SocketHost for GenericWorkerHost<O> {
  type Stream = HioSocketStream;
  async fn connect_tcp(
    &self,
    host: &str,
    port: u16,
    timeout: Duration,
  ) -> WorkerResult<Self::Stream> {
    let _guard = LocalOpGate::enter(&self.op_gate);
    self.socket.connect_tcp(host, port, timeout).await
  }
  async fn connect_tls(
    &self,
    host: &str,
    port: u16,
    timeout: Duration,
  ) -> WorkerResult<Self::Stream> {
    let _guard = LocalOpGate::enter(&self.op_gate);
    self.socket.connect_tls(host, port, timeout).await
  }
}

impl<O: ObjStore + Clone + 'static> WorkerHost for GenericWorkerHost<O> {
  type Obj<'a> = ObjHostAdapter<O>;
  type Sql<'a> = NoSqlHost;
  fn obj_binding(&self, binding: &str) -> WorkerResult<Self::Obj<'_>> {
    let key = (self.active_tenant.get(), Box::<str>::from(binding));
    self
      .obj_map
      .borrow()
      .get(&key)
      .cloned()
      .ok_or_else(|| WorkerErr::Obj(format!("unknown obj binding `{binding}`").into()))
  }
  fn sql_binding(&self, _: &str) -> WorkerResult<Self::Sql<'_>> {
    no_sql()
  }
}

struct GenericWorkerdCore<O: ObjStore + Clone + 'static> {
  engine: WorkerdEngine<GenericWorkerHost<O>>,
  host: Box<GenericWorkerHost<O>>,
}

impl<O: ObjStore + Clone + 'static> WorkerCoreRunner for GenericWorkerdCore<O> {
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

struct GenericCoreFactory<O: ObjStore + Clone + 'static> {
  obj: O,
  memory_budget: u64,
  max_workers: usize,
}

impl<O: ObjStore + Clone + 'static> WorkerCoreFactory for GenericCoreFactory<O> {
  type Core = GenericWorkerdCore<O>;
  type Gate = LocalOpGate;

  fn build(&self) -> WorkerResult<(Self::Core, Rc<Self::Gate>)> {
    let gate = Rc::new(LocalOpGate::default());
    let host = Box::new(GenericWorkerHost::new(self.obj.clone(), Rc::clone(&gate))?);
    let engine = WorkerdEngine::new(host.as_ref(), self.memory_budget, self.max_workers)?;
    Ok((GenericWorkerdCore { engine, host }, gate))
  }
}

pub(super) fn spawn_generic_worker_loop<
  B: anydb_spi_kv::KvStore + Clone + 'static,
  O: ObjStore + Clone + 'static,
>(
  backend: B,
  obj: O,
  enable_cron: bool,
  node_id: u32,
  stop: Shutdown,
  deploy_rx: Option<DeployRx>,
) -> Result<ListenerHandle> {
  let owner_node = NodeId::new(u64::from(node_id.max(1)));
  let factory = GenericCoreFactory {
    obj: obj.clone(),
    memory_budget: 64 * 1024 * 1024,
    max_workers: 8,
  };
  let runtime = WorkerdRuntime::from_factory(
    backend,
    owner_node,
    Some(obj),
    Some(factory),
    enable_cron,
    true,
  )
  .map_err(|err| Error::Server(err.to_string()))?;
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    runtime.run_with_wake(stop, deploy_rx, None).await;
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn generic worker loop: {err}")))
}
