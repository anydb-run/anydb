//! Shared non-SQL host gate, object adapter builder, and generic worker host.

use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::rc::Rc;

use anydb_spi_obj::{ObjMeta, ObjStore};
use anydb_spi_type::{OwnedDatum, TenantId};
use anydb_spi_worker::{
  BucketBindingSpec, FetchHost, ObjGetOpt, ObjGetRes, ObjHost, ObjListOpt, ObjListRes, ObjPutOpt,
  SocketHost, SqlHost, SqlMeta, SqlRes, SqlStmt, SqlTx, WorkerBundle, WorkerErr, WorkerHost,
  WorkerReq, WorkerRes, WorkerResult,
};
use anydb_worker_host::{
  EgressPolicy, HioFetchHost, HioSocketHost, HioSocketStream, ObjHostAdapter,
};
use ihash::{HashMap, HashMapExt};

/// Per-core active async host operation gate used for graceful worker drain.
#[derive(Default)]
pub struct HostOpGate {
  active_cnt: Cell<usize>,
  idle: hio_sync::Notify,
}

impl HostOpGate {
  /// Returns the number of currently active host operations.
  #[inline]
  pub(crate) fn active_cnt(&self) -> usize {
    self.active_cnt.get()
  }

  /// Waits until every active host operation on this gate has completed.
  pub(crate) async fn wait_idle(&self) {
    while self.active_cnt.get() > 0 {
      self.idle.notified().await;
    }
  }
}

/// RAII guard incrementing [`HostOpGate::active_cnt`] for one async host call.
pub(crate) struct HostOpGuard(Rc<HostOpGate>);

impl HostOpGuard {
  /// Enters the host operation gate until the returned guard is dropped.
  pub(crate) fn enter(gate: &Rc<HostOpGate>) -> Self {
    gate.active_cnt.set(gate.active_cnt.get().saturating_add(1));
    Self(Rc::clone(gate))
  }
}

impl Drop for HostOpGuard {
  fn drop(&mut self) {
    let left = self.0.active_cnt.get().saturating_sub(1);
    self.0.active_cnt.set(left);
    if left == 0 {
      self.0.idle.notify_one();
    }
  }
}

type ObjMap<O> = HashMap<Box<str>, ObjHostAdapter<O>>;

/// Builds a fresh scoped object adapter map for one bundle deployment.
pub(crate) fn build_obj_adapters<O: ObjStore + Clone>(
  obj: &O,
  tenant_id: TenantId,
  bucket_binding_li: &[BucketBindingSpec],
) -> WorkerResult<ObjMap<O>> {
  let mut out = ObjMap::new();
  for spec in bucket_binding_li {
    let prefix = format!("tenant/{tenant_id}/{}", spec.prefix.trim_matches('/'));
    out.insert(
      spec.binding.clone(),
      ObjHostAdapter::scoped(obj.clone(), &prefix, spec.read_only)?,
    );
  }
  Ok(out)
}

/// Placeholder SQL transaction returned when `role-sql` is disabled.
pub struct NoSqlTx;

fn no_sql<T>() -> WorkerResult<T> {
  Err(WorkerErr::Db(Box::from("sql binding requires role-sql")))
}

impl SqlTx for NoSqlTx {
  async fn query_raw(&mut self, _: &SqlStmt) -> WorkerResult<Vec<Vec<OwnedDatum>>> {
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

/// Placeholder SQL host returned when `role-sql` is disabled.
pub struct NoSqlHost;

impl SqlHost for NoSqlHost {
  type Tx = NoSqlTx;

  async fn query_raw(&self, _: &SqlStmt) -> WorkerResult<Vec<Vec<OwnedDatum>>> {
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

/// Per-binding object handle returned by [`GenericWorkerHost::obj_binding`].
pub struct GenericObjBinding<O: ObjStore + Clone + 'static> {
  adapter: ObjHostAdapter<O>,
  op_gate: Rc<HostOpGate>,
}

impl<O: ObjStore + Clone + 'static> ObjHost for GenericObjBinding<O> {
  async fn head(&self, key: &str) -> WorkerResult<Option<ObjMeta>> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    self.adapter.head(key).await
  }

  async fn get(&self, key: &str, opt: ObjGetOpt) -> WorkerResult<ObjGetRes> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    self.adapter.get(key, opt).await
  }

  async fn put(&self, key: &str, data: &[u8], opt: ObjPutOpt) -> WorkerResult<Option<ObjMeta>> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    self.adapter.put(key, data, opt).await
  }

  async fn delete_batch(&self, key_li: &[&str]) -> WorkerResult<usize> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    self.adapter.delete_batch(key_li).await
  }

  async fn list(&self, opt: ObjListOpt) -> WorkerResult<ObjListRes> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    self.adapter.list(opt).await
  }
}

/// Per-core `!Send` host used by non-SQL generic worker topologies.
pub struct GenericWorkerHost<O: ObjStore + Clone + 'static> {
  obj: O,
  fetch: HioFetchHost,
  socket: HioSocketHost,
  active_obj_map: RefCell<ObjMap<O>>,
  op_gate: Rc<HostOpGate>,
}

impl<O: ObjStore + Clone + 'static> GenericWorkerHost<O> {
  /// Builds a generic worker host sharing the supplied [`HostOpGate`].
  pub fn new(obj: O, op_gate: Rc<HostOpGate>) -> WorkerResult<Self> {
    let egress = EgressPolicy::strict();
    Ok(Self {
      obj,
      fetch: HioFetchHost::new(egress.clone(), 4)?,
      socket: HioSocketHost::new(egress),
      active_obj_map: RefCell::new(HashMap::new()),
      op_gate,
    })
  }

  /// Replaces the active bundle's object bindings, revoking prior permissions and bounding memory.
  pub fn prepare_bundle(&self, bundle: &WorkerBundle) -> WorkerResult<()> {
    let next = build_obj_adapters(&self.obj, bundle.path.tenant_id, &bundle.bucket_binding_li)?;
    *self.active_obj_map.borrow_mut() = next;
    Ok(())
  }

  /// Returns the count of object bindings currently active on this host.
  #[inline]
  #[must_use]
  pub fn active_binding_cnt(&self) -> usize {
    self.active_obj_map.borrow().len()
  }
}

impl<O: ObjStore + Clone + 'static> FetchHost for GenericWorkerHost<O> {
  async fn fetch(
    &self,
    req: WorkerReq,
    timeout: Duration,
    max_res_byte: usize,
  ) -> WorkerResult<WorkerRes> {
    let _guard = HostOpGuard::enter(&self.op_gate);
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
    let _guard = HostOpGuard::enter(&self.op_gate);
    self.socket.connect_tcp(host, port, timeout).await
  }

  async fn connect_tls(
    &self,
    host: &str,
    port: u16,
    timeout: Duration,
  ) -> WorkerResult<Self::Stream> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    self.socket.connect_tls(host, port, timeout).await
  }
}

impl<O: ObjStore + Clone + 'static> WorkerHost for GenericWorkerHost<O> {
  type Obj<'a> = GenericObjBinding<O>;
  type Sql<'a> = NoSqlHost;

  fn obj_binding(&self, binding: &str) -> WorkerResult<Self::Obj<'_>> {
    let adapter = self
      .active_obj_map
      .borrow()
      .get(binding)
      .cloned()
      .ok_or_else(|| WorkerErr::Obj(format!("unknown obj binding `{binding}`").into()))?;
    Ok(GenericObjBinding {
      adapter,
      op_gate: Rc::clone(&self.op_gate),
    })
  }

  fn sql_binding(&self, _: &str) -> WorkerResult<Self::Sql<'_>> {
    no_sql()
  }
}
