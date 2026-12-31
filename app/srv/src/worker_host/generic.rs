//! Object adapter builder, per-core generic worker host, and generic core wiring.

use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{ObjMeta, ObjStore};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_tenant::{EventInputRef, TriggerCtx};
use anydb_spi_type::{EngineId, Epoch, TenantId};
use anydb_spi_worker::{
  BucketBindingSpec, FetchHost, ObjGetOpt, ObjGetRes, ObjHost, ObjListOpt, ObjListRes, ObjPutOpt,
  ScheduledEvent, SocketHost, SqlHost, SqlMeta, SqlRes, SqlStmt, SqlTx, TriggerEvent,
  TriggerOutcome, WorkerBundle, WorkerEngine, WorkerErr, WorkerHost, WorkerReq, WorkerRes,
  WorkerResult,
};
use anydb_tenant::{Error as TenantErr, TenantPlane};
use anydb_worker_host::{
  EgressPolicy, HioFetchHost, HioSocketHost, HioSocketStream, ObjHostAdapter,
};
use ihash::{HashMap, HashMapExt};

use super::{
  gate::{HostOpGate, HostOpGuard},
  s3_event::S3EventPayload,
};
use crate::{
  worker::WorkerdEngine,
  worker_runtime::{WorkerCoreFactory, WorkerCoreRunner},
};

type ObjMap<O> = HashMap<Box<str>, ObjHostAdapter<O>>;

/// Builds a fresh scoped object adapter map for one bundle deployment.
fn build_obj_adapters<O: ObjStore + Clone>(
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

/// Per-core `!Send` host shared by colocated SQL roles and standalone script roles.
///
/// The host owns the per-core tenant plane view, the causal trigger context, and
/// the transactional outbox write capability, so both role topologies stage the
/// same object trigger events for the same bundle bindings.
pub struct GenericWorkerHost<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  plane: Rc<TenantPlane<B>>,
  obj: O,
  fetch: HioFetchHost,
  socket: HioSocketHost,
  active_obj_map: RefCell<ObjMap<O>>,
  active_tenant: Cell<u64>,
  trigger_ctx: Cell<TriggerCtx>,
  trigger_ts: Cell<u64>,
  event_seq: Cell<u64>,
  op_gate: Rc<HostOpGate>,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> GenericWorkerHost<B, O> {
  /// Builds a host over the per-core tenant `plane`, object backend, and shared operation gate.
  pub fn new(plane: Rc<TenantPlane<B>>, obj: O, op_gate: Rc<HostOpGate>) -> WorkerResult<Self> {
    let egress = EgressPolicy::strict();
    Ok(Self {
      plane,
      obj,
      fetch: HioFetchHost::new(egress.clone(), 4)?,
      socket: HioSocketHost::new(egress),
      active_obj_map: RefCell::new(HashMap::new()),
      active_tenant: Cell::new(0),
      trigger_ctx: Cell::new(TriggerCtx::new(0)),
      trigger_ts: Cell::new(0),
      event_seq: Cell::new(0),
      op_gate,
    })
  }

  /// Builds a host that mounts its own per-core tenant plane over `backend`.
  pub fn from_kv(backend: B, obj: O, op_gate: Rc<HostOpGate>) -> WorkerResult<Self> {
    let plane =
      Rc::new(TenantPlane::new(backend).map_err(|err| WorkerErr::Db(err.to_string().into()))?);
    Self::new(plane, obj, op_gate)
  }

  /// Builds a host with the initial bundle object bindings already installed.
  pub(crate) fn with_initial_buckets(
    plane: Rc<TenantPlane<B>>,
    obj: O,
    init_tid: Option<TenantId>,
    bucket_binding_li: &[BucketBindingSpec],
    op_gate: Rc<HostOpGate>,
  ) -> WorkerResult<Self> {
    let host = Self::new(plane, obj, op_gate)?;
    if let Some(tid) = init_tid {
      // Build every adapter before publishing the map so a rejected spec keeps prior bindings.
      let next = build_obj_adapters(&host.obj, tid, bucket_binding_li)?;
      host.install_bindings(tid, next);
    }
    Ok(host)
  }

  /// Replaces the active bundle's object bindings, revoking prior permissions and bounding memory.
  pub fn prepare_bundle(&self, bundle: &WorkerBundle) -> WorkerResult<()> {
    let tid = bundle.path.tenant_id;
    // Build every adapter before publishing the map so a rejected spec keeps prior bindings.
    let next = build_obj_adapters(&self.obj, tid, &bundle.bucket_binding_li)?;
    self.install_bindings(tid, next);
    Ok(())
  }

  fn install_bindings(&self, tenant_id: TenantId, next: ObjMap<O>) {
    *self.active_obj_map.borrow_mut() = next;
    self.active_tenant.set(tenant_id.get());
  }

  /// Returns the count of object bindings currently active on this host.
  #[inline]
  #[must_use]
  pub fn active_binding_cnt(&self) -> usize {
    self.active_obj_map.borrow().len()
  }

  /// Borrows the per-core tenant plane shared with the engine and host.
  #[inline]
  pub fn tenant_plane(&self) -> &Rc<TenantPlane<B>> {
    &self.plane
  }

  /// Sets the causal context and commit timestamp of the active invocation.
  pub fn set_trigger_ctx(&self, ctx: TriggerCtx, ts_ms: u64) {
    self.trigger_ctx.set(ctx);
    self.trigger_ts.set(ts_ms);
  }

  /// Returns the causal trigger context of the active invocation.
  #[inline]
  #[must_use]
  pub fn trigger_ctx(&self) -> TriggerCtx {
    self.trigger_ctx.get()
  }

  /// Borrows the object backend shared by every scoped adapter on this host.
  #[inline]
  pub(crate) fn obj(&self) -> &O {
    &self.obj
  }

  /// Borrows the host operation gate shared with the owning core.
  #[inline]
  pub(crate) fn op_gate(&self) -> &Rc<HostOpGate> {
    &self.op_gate
  }

  fn active_tenant_raw(&self) -> u64 {
    self.active_tenant.get()
  }

  /// Stages one S3 outbox event for an object `put`/`delete` and commits it to KV.
  ///
  /// The object store write/delete and the KV outbox rows are two separate
  /// commits following the existing Outbox staging contract: they are not
  /// cross-store atomic. Outbox staging failures and the KV `write_batch`
  /// failure propagate as [`WorkerErr::Db`] so the caller observes a lost or
  /// rejected event instead of a silently successful object mutation.
  async fn emit_s3_event(
    &self,
    tenant_id: u64,
    binding: &str,
    key: &str,
    event_payload: &S3EventPayload,
  ) -> WorkerResult<()> {
    let event_kind = event_payload.event_kind()?.as_str();
    let Some(tenant) = TenantId::new(tenant_id) else {
      return Ok(());
    };
    let plane = self.tenant_plane();
    if plane.cached_tenant(tenant).is_none() || plane.cached_gate(tenant).epoch == Epoch::new(0) {
      match plane.prepare_tenant(tenant).await {
        Ok(()) => {}
        Err(TenantErr::NotFound) => return Ok(()),
        Err(err) => return Err(WorkerErr::Db(err.to_string().into())),
      }
    }
    if !plane.has_rules(tenant, EngineId::S3, false) {
      return Ok(());
    }
    let payload = event_payload.encode()?;
    let source_path = format!("s3/{binding}/{}", key.trim_start_matches('/'));
    let input = EventInputRef {
      engine_id: EngineId::S3,
      source_path: &source_path,
      event_kind,
      payload: &payload,
    };
    let occurred_ms = match self.trigger_ts.get() {
      0 => SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |dur| u64::try_from(dur.as_millis()).unwrap_or(u64::MAX)),
      ts => ts,
    };
    let occ_seq = self.event_seq.get().wrapping_add(1);
    self.event_seq.set(occ_seq);
    let mut sink = EventSink::default();
    let req = EventStageReq {
      origin_tenant_id: tenant,
      occurred_ms,
      occurrence_id: self.trigger_ctx.get().trace_id ^ occ_seq,
      input,
    };
    let ctx = self.trigger_ctx.get();
    match plane.stage_in_txn(&mut sink, &ctx, &req) {
      Ok(_) => {}
      Err(ProtoErr::EmitFailed(_)) => {
        match plane.prepare_tenant(tenant).await {
          Ok(()) => {}
          Err(TenantErr::NotFound) => return Ok(()),
          Err(err) => return Err(WorkerErr::Db(err.to_string().into())),
        }
        sink.puts.clear();
        plane
          .stage_in_txn(&mut sink, &ctx, &req)
          .map_err(|err| WorkerErr::Db(err.to_string().into()))?;
      }
      Err(err) => return Err(WorkerErr::Db(err.to_string().into())),
    }
    let item_li: Vec<WriteItem> = sink
      .puts
      .into_iter()
      .map(|(k, v)| WriteItem {
        key: k,
        op: WriteOp::Put(v),
        cond: WriteCond::None,
      })
      .collect();
    if !item_li.is_empty() {
      let store = plane.store();
      let mut fence_li = Vec::with_capacity(item_li.len());
      for item in &item_li {
        let fence = store
          .shard_fence(&item.key)
          .map_err(|err| WorkerErr::Db(err.to_string().into()))?;
        if !fence_li.contains(&fence) {
          fence_li.push(fence);
        }
      }
      store
        .write_batch(&fence_li, &item_li, None)
        .await
        .map_err(|err| WorkerErr::Db(err.to_string().into()))?;
    }
    Ok(())
  }
}

#[derive(Default)]
struct EventSink {
  puts: Vec<(Vec<u8>, Vec<u8>)>,
}

impl EventTxnSink for EventSink {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> ProtoResult<()> {
    self.puts.push((key, value));
    Ok(())
  }
}

/// Per-binding object handle returned by [`GenericWorkerHost::obj_binding`].
pub struct GenericObjBinding<'a, B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  host: &'a GenericWorkerHost<B, O>,
  binding: Box<str>,
  adapter: ObjHostAdapter<O>,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> ObjHost
  for GenericObjBinding<'_, B, O>
{
  async fn head(&self, key: &str) -> WorkerResult<Option<ObjMeta>> {
    let _guard = HostOpGuard::enter(self.host.op_gate());
    self.adapter.head(key).await
  }

  async fn get(&self, key: &str, opt: ObjGetOpt) -> WorkerResult<ObjGetRes> {
    let _guard = HostOpGuard::enter(self.host.op_gate());
    self.adapter.get(key, opt).await
  }

  async fn put(&self, key: &str, data: &[u8], opt: ObjPutOpt) -> WorkerResult<Option<ObjMeta>> {
    let _guard = HostOpGuard::enter(self.host.op_gate());
    let res = self.adapter.put(key, data, opt).await?;
    if res.is_some() {
      let payload = S3EventPayload::put(data.len() as u64);
      self
        .host
        .emit_s3_event(self.host.active_tenant_raw(), &self.binding, key, &payload)
        .await?;
    }
    Ok(res)
  }

  async fn delete_batch(&self, key_li: &[&str]) -> WorkerResult<usize> {
    let _guard = HostOpGuard::enter(self.host.op_gate());
    let deleted_idx_li = self.adapter.delete_batch_idx(key_li).await?;
    let deleted = deleted_idx_li.len();
    if deleted > 0 {
      let tenant_id = self.host.active_tenant_raw();
      let payload = S3EventPayload::delete();
      for idx in deleted_idx_li {
        if let Some(key) = key_li.get(idx) {
          self
            .host
            .emit_s3_event(tenant_id, &self.binding, key, &payload)
            .await?;
        }
      }
    }
    Ok(deleted)
  }

  async fn list(&self, opt: ObjListOpt) -> WorkerResult<ObjListRes> {
    let _guard = HostOpGuard::enter(self.host.op_gate());
    self.adapter.list(opt).await
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> FetchHost
  for GenericWorkerHost<B, O>
{
  async fn fetch(
    &self,
    req: WorkerReq,
    timeout: Duration,
    max_res_byte: usize,
  ) -> WorkerResult<WorkerRes> {
    let _guard = HostOpGuard::enter(self.op_gate());
    self.fetch.fetch(req, timeout, max_res_byte).await
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> SocketHost
  for GenericWorkerHost<B, O>
{
  type Stream = HioSocketStream;

  async fn connect_tcp(
    &self,
    host: &str,
    port: u16,
    timeout: Duration,
  ) -> WorkerResult<Self::Stream> {
    let _guard = HostOpGuard::enter(self.op_gate());
    self.socket.connect_tcp(host, port, timeout).await
  }

  async fn connect_tls(
    &self,
    host: &str,
    port: u16,
    timeout: Duration,
  ) -> WorkerResult<Self::Stream> {
    let _guard = HostOpGuard::enter(self.op_gate());
    self.socket.connect_tls(host, port, timeout).await
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> WorkerHost
  for GenericWorkerHost<B, O>
{
  type Obj<'a> = GenericObjBinding<'a, B, O>;
  type Sql<'a> = NoSqlHost;

  fn obj_binding(&self, binding: &str) -> WorkerResult<Self::Obj<'_>> {
    let adapter = self
      .active_obj_map
      .borrow()
      .get(binding)
      .cloned()
      .ok_or_else(|| WorkerErr::Obj(format!("unknown obj binding `{binding}`").into()))?;
    Ok(GenericObjBinding {
      host: self,
      binding: Box::from(binding),
      adapter,
    })
  }

  fn sql_binding(&self, _: &str) -> WorkerResult<Self::Sql<'_>> {
    no_sql()
  }
}

/// Resets the host causal context when one invocation ends or unwinds.
struct TriggerCtxGuard<'a, B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  host: &'a GenericWorkerHost<B, O>,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> Drop
  for TriggerCtxGuard<'_, B, O>
{
  fn drop(&mut self) {
    self.host.set_trigger_ctx(TriggerCtx::new(0), 0);
  }
}

/// Per-core embedded workerd runtime owning its generic host adapter and engine.
pub struct GenericWorkerdCore<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  engine: WorkerdEngine<GenericWorkerHost<B, O>>,
  host: Box<GenericWorkerHost<B, O>>,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> GenericWorkerdCore<B, O> {
  /// Borrows the generic worker host backing this core.
  #[inline]
  pub fn host(&self) -> &GenericWorkerHost<B, O> {
    self.host.as_ref()
  }

  /// Evicts cached isolates matching `(tenant_id, module)` after secret changes (`SO1_05`).
  pub fn evict_bundle(&mut self, tenant_id: TenantId, module: &str) -> usize {
    self.engine.evict(tenant_id, module)
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> WorkerCoreRunner
  for GenericWorkerdCore<B, O>
{
  fn prepare_bundle(&self, bundle: &WorkerBundle) -> WorkerResult<()> {
    self.host.prepare_bundle(bundle)
  }

  async fn call_trigger_batch(
    &mut self,
    bundle: &WorkerBundle,
    event_li: &[TriggerEvent],
  ) -> WorkerResult<Vec<TriggerOutcome>> {
    if event_li.is_empty() {
      return Ok(Vec::new());
    }
    let ctx_of = |ev: &TriggerEvent| (ev.trace_id, ev.hop_depth, ev.ts.physical_ms);
    let mut out_li = Vec::with_capacity(event_li.len());
    let mut start = 0_usize;
    while start < event_li.len() {
      let cur_ctx = ctx_of(&event_li[start]);
      let mut end = start + 1;
      while end < event_li.len() && ctx_of(&event_li[end]) == cur_ctx {
        end += 1;
      }
      let _reset = TriggerCtxGuard {
        host: self.host.as_ref(),
      };
      self.host.set_trigger_ctx(
        TriggerCtx {
          trace_id: cur_ctx.0,
          hop_depth: cur_ctx.1,
        },
        cur_ctx.2,
      );
      let slice = &event_li[start..end];
      let mut batch_out = self
        .engine
        .call_trigger_batch(bundle, slice, self.host.as_ref())
        .await?;
      batch_out.truncate(slice.len());
      while batch_out.len() < slice.len() {
        batch_out.push(TriggerOutcome::Retry {
          code: Box::from("BATCH_SHORT_REPLY"),
          msg: Box::from("worker engine returned short trigger outcome batch"),
        });
      }
      out_li.extend(batch_out);
      start = end;
    }
    Ok(out_li)
  }

  async fn call_fetch(&mut self, bundle: &WorkerBundle, req: WorkerReq) -> WorkerResult<WorkerRes> {
    let _reset = TriggerCtxGuard {
      host: self.host.as_ref(),
    };
    self.host.set_trigger_ctx(TriggerCtx::new(0), 0);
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
    let _reset = TriggerCtxGuard {
      host: self.host.as_ref(),
    };
    self
      .host
      .set_trigger_ctx(TriggerCtx::new(0), event.scheduled_time_ms);
    self
      .engine
      .call_scheduled(bundle, event, self.host.as_ref())
      .await
  }

  fn evict_bundle(&mut self, tenant_id: TenantId, module: &str) -> usize {
    Self::evict_bundle(self, tenant_id, module)
  }
}

/// [`WorkerCoreFactory`] creating generic cores backed by [`GenericWorkerHost`].
pub struct GenericCoreFactory<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  plane: Rc<TenantPlane<B>>,
  obj: O,
  memory_budget: u64,
  max_workers: usize,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> GenericCoreFactory<B, O> {
  /// Builds a factory sharing `plane` and cloning `obj` into every created core.
  pub fn new(plane: Rc<TenantPlane<B>>, obj: O, memory_budget: u64, max_workers: usize) -> Self {
    Self {
      plane,
      obj,
      memory_budget,
      max_workers,
    }
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> WorkerCoreFactory
  for GenericCoreFactory<B, O>
{
  type Core = GenericWorkerdCore<B, O>;
  type Gate = HostOpGate;

  fn build(&self) -> WorkerResult<(Self::Core, Rc<Self::Gate>)> {
    let gate = Rc::new(HostOpGate::default());
    let host = Box::new(GenericWorkerHost::new(
      Rc::clone(&self.plane),
      self.obj.clone(),
      Rc::clone(&gate),
    )?);
    let engine = WorkerdEngine::new(host.as_ref(), self.memory_budget, self.max_workers)?;
    Ok((GenericWorkerdCore { engine, host }, gate))
  }
}
