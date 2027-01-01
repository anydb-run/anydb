//! Object adapter builder, per-core generic worker host, and generic core wiring.

#[cfg(feature = "role-sql")]
use core::slice;
use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{ObjMeta, ObjStore, ObjStreamStore};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_tenant::{EventInputRef, TriggerCtx};
use anydb_spi_type::{EngineId, Epoch, TenantId};
use anydb_spi_worker::{
  BindingScope, BucketBindingSpec, FetchHost, ObjChunkSource, ObjGetExRes, ObjGetOpt, ObjGetRes,
  ObjHost, ObjListExOpt, ObjListExRes, ObjListOpt, ObjListRes, ObjPutExOpt, ObjPutOpt, ObjRichMeta,
  ScheduledEvent, SocketHost, TriggerEvent, TriggerOutcome, ValkeyCmd, ValkeyHost, ValkeyValue,
  WorkerBundle, WorkerEngine, WorkerErr, WorkerHost, WorkerReq, WorkerRes, WorkerResult,
};
use anydb_tenant::{Error as TenantErr, TenantPlane};
use anydb_worker_host::{
  EgressPolicy, HioFetchHost, HioSocketHost, HioSocketStream, ObjHostAdapter, ValkeyBindingTable,
  validate_valkey_cmd, validate_valkey_pipeline,
};
use ihash::{HashMap, HashMapExt};

pub use super::gate::NoSqlHost;
#[cfg(feature = "role-sql")]
use super::valkey::{ValkeyCoreState, exec_valkey_pipeline, exec_valkey_raw_into};
use super::{
  gate::{CommitTicket, HostOpGate, HostOpGuard, ScopedBindingGate, no_sql},
  s3_event::S3EventPayload,
};
use crate::{
  worker::WorkerdEngine,
  worker_runtime::{WorkerCoreFactory, WorkerCoreRunner},
};

type ObjMap<O> = HashMap<Box<str>, (ObjHostAdapter<O>, bool)>;

fn identity_adapter<O: ObjStore + Clone>(adapter: ObjHostAdapter<O>) -> ObjHostAdapter<O> {
  adapter
}

/// Builds a fresh scoped object adapter map for one bundle deployment.
fn build_obj_adapters<O: ObjStore + Clone>(
  obj: &O,
  tenant_id: TenantId,
  bucket_binding_li: &[BucketBindingSpec],
  stream_wrap: fn(ObjHostAdapter<O>) -> ObjHostAdapter<O>,
) -> WorkerResult<ObjMap<O>> {
  let mut out = ObjMap::new();
  for spec in bucket_binding_li {
    let prefix = format!("tenant/{tenant_id}/{}", spec.prefix.trim_matches('/'));
    let adapter = ObjHostAdapter::scoped(obj.clone(), &prefix, spec.read_only)?;
    out.insert(spec.binding.clone(), (stream_wrap(adapter), spec.read_only));
  }
  Ok(out)
}

/// Per-core `!Send` host shared by colocated SQL roles and standalone script roles.
///
/// The host owns the per-core [`ScopedBindingGate`], causal trigger context, and
/// transactional outbox write capability, so both role topologies stage the
/// same object trigger events and enforce the same tenant/engine policy.
pub struct GenericWorkerHost<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  gate: Rc<ScopedBindingGate<B>>,
  obj: O,
  stream_wrap: fn(ObjHostAdapter<O>) -> ObjHostAdapter<O>,
  fetch: HioFetchHost,
  socket: HioSocketHost,
  active_obj_map: RefCell<ObjMap<O>>,
  active_valkey_map: RefCell<ValkeyBindingTable>,
  #[cfg(feature = "role-sql")]
  valkey_state: ValkeyCoreState,
  event_seq: Cell<u64>,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> GenericWorkerHost<B, O> {
  /// Builds a host over the per-core tenant `plane`, object backend, and shared operation gate.
  pub fn new(plane: Rc<TenantPlane<B>>, obj: O, op_gate: Rc<HostOpGate>) -> WorkerResult<Self> {
    let egress = EgressPolicy::strict();
    Ok(Self {
      gate: Rc::new(ScopedBindingGate::new(plane, op_gate)),
      obj,
      stream_wrap: identity_adapter::<O>,
      fetch: HioFetchHost::new(egress.clone(), 4)?,
      socket: HioSocketHost::new(egress),
      active_obj_map: RefCell::new(HashMap::new()),
      active_valkey_map: RefCell::new(ValkeyBindingTable::default()),
      #[cfg(feature = "role-sql")]
      valkey_state: ValkeyCoreState::new(),
      event_seq: Cell::new(0),
    })
  }

  /// Enables chunked [`ObjStreamStore::put_stream`] support on adapters built by this host.
  #[must_use]
  pub fn with_stream_store(mut self) -> Self
  where
    O: ObjStreamStore + Clone + 'static,
  {
    self.stream_wrap = |adapter| adapter.with_stream_store();
    self
  }

  #[inline]
  pub(crate) fn set_stream_wrap(&mut self, wrap: fn(ObjHostAdapter<O>) -> ObjHostAdapter<O>) {
    self.stream_wrap = wrap;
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
      let next = build_obj_adapters(&host.obj, tid, bucket_binding_li, host.stream_wrap)?;
      host.install_bindings(tid, next, ValkeyBindingTable::default());
    }
    Ok(host)
  }

  /// Replaces the active bundle's object and Valkey bindings, revoking prior permissions.
  pub fn prepare_bundle(&self, bundle: &WorkerBundle) -> WorkerResult<()> {
    let _ = bundle.validate_bindings()?;
    let tid = bundle.path.tenant_id;
    // Build every binding table before publishing so a rejected spec keeps prior bindings.
    let next_obj = build_obj_adapters(&self.obj, tid, &bundle.bucket_binding_li, self.stream_wrap)?;
    let next_valkey = ValkeyBindingTable::build(tid, &bundle.valkey_binding_li)?;
    self.install_bindings(tid, next_obj, next_valkey);
    Ok(())
  }

  fn install_bindings(
    &self,
    tenant_id: TenantId,
    next_obj: ObjMap<O>,
    next_valkey: ValkeyBindingTable,
  ) {
    *self.active_obj_map.borrow_mut() = next_obj;
    *self.active_valkey_map.borrow_mut() = next_valkey;
    #[cfg(feature = "role-sql")]
    self.valkey_state.clear_sessions();
    self.gate.set_active_tenant(tenant_id);
  }

  /// Returns the count of object and Valkey bindings currently active on this host.
  #[inline]
  #[must_use]
  pub fn active_binding_cnt(&self) -> usize {
    self.active_obj_map.borrow().len() + self.active_valkey_map.borrow().len()
  }

  /// Borrows the per-core tenant plane shared with the engine and host.
  #[inline]
  pub fn tenant_plane(&self) -> &Rc<TenantPlane<B>> {
    self.gate.plane()
  }

  /// Borrows the unified per-core binding gate shared across protocols.
  #[inline]
  pub fn scoped_gate(&self) -> &Rc<ScopedBindingGate<B>> {
    &self.gate
  }

  /// Sets the causal context and commit timestamp of the active invocation.
  pub fn set_trigger_ctx(&self, ctx: TriggerCtx, ts_ms: u64) {
    self.gate.set_trigger_ctx(ctx, ts_ms);
  }

  /// Returns the causal trigger context of the active invocation.
  #[inline]
  #[must_use]
  pub fn trigger_ctx(&self) -> TriggerCtx {
    self.gate.trigger_ctx()
  }

  /// Borrows the object backend shared by every scoped adapter on this host.
  #[inline]
  pub(crate) fn obj(&self) -> &O {
    &self.obj
  }

  /// Borrows the host operation gate shared with the owning core.
  #[inline]
  pub(crate) fn op_gate(&self) -> &Rc<HostOpGate> {
    self.gate.op_gate()
  }

  fn active_tenant_raw(&self) -> u64 {
    self.gate.active_tenant_raw()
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
    let occurred_ms = match self.gate.trigger_ts() {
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
      occurrence_id: self.gate.trigger_ctx().trace_id ^ occ_seq,
      input,
    };
    let ctx = self.gate.trigger_ctx();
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
  read_only: bool,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> GenericObjBinding<'_, B, O> {
  async fn enter_s3(&self, is_write: bool) -> WorkerResult<CommitTicket> {
    let tid = TenantId::new(self.host.active_tenant_raw())
      .ok_or_else(|| WorkerErr::Obj(Box::from("no active tenant for object binding")))?;
    let scope = BindingScope::new(self.binding.clone(), tid, self.read_only);
    self
      .host
      .scoped_gate()
      .enter_scope(&scope, EngineId::S3, is_write)
      .await
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> ObjHost
  for GenericObjBinding<'_, B, O>
{
  async fn head(&self, key: &str) -> WorkerResult<Option<ObjMeta>> {
    let ticket = self.enter_s3(false).await?;
    let res = self.adapter.head(key).await?;
    ticket.meter(self.host.scoped_gate(), 1, 0);
    Ok(res)
  }

  async fn get(&self, key: &str, opt: ObjGetOpt) -> WorkerResult<ObjGetRes> {
    let ticket = self.enter_s3(false).await?;
    let res = self.adapter.get(key, opt).await?;
    let bytes = match &res {
      ObjGetRes::Body(body) => body.data.len() as u64,
      _ => 0,
    };
    ticket.meter(self.host.scoped_gate(), 1, bytes);
    Ok(res)
  }

  async fn put(&self, key: &str, data: &[u8], opt: ObjPutOpt) -> WorkerResult<Option<ObjMeta>> {
    let ticket = self.enter_s3(true).await?;
    let res = self.adapter.put(key, data, opt).await?;
    let bytes = if res.is_some() {
      let len = data.len() as u64;
      let payload = S3EventPayload::put(len);
      self
        .host
        .emit_s3_event(ticket.tenant_id().get(), &self.binding, key, &payload)
        .await?;
      len
    } else {
      0
    };
    ticket.meter(self.host.scoped_gate(), 1, bytes);
    Ok(res)
  }

  async fn delete_batch(&self, key_li: &[&str]) -> WorkerResult<usize> {
    let ticket = self.enter_s3(true).await?;
    let deleted_idx_li = self.adapter.delete_batch_idx(key_li).await?;
    let deleted = deleted_idx_li.len();
    if deleted > 0 {
      let tenant_id = ticket.tenant_id().get();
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
    ticket.meter(self.host.scoped_gate(), deleted.max(1) as u64, 0);
    Ok(deleted)
  }

  async fn list(&self, opt: ObjListOpt) -> WorkerResult<ObjListRes> {
    let ticket = self.enter_s3(false).await?;
    let res = self.adapter.list(opt).await?;
    ticket.meter(self.host.scoped_gate(), 1, 0);
    Ok(res)
  }

  async fn head_ex(&self, key: &str) -> WorkerResult<Option<ObjRichMeta>> {
    let ticket = self.enter_s3(false).await?;
    let res = self.adapter.head_ex(key).await?;
    ticket.meter(self.host.scoped_gate(), 1, 0);
    Ok(res)
  }

  async fn get_ex(&self, key: &str, opt: ObjGetOpt) -> WorkerResult<ObjGetExRes> {
    let ticket = self.enter_s3(false).await?;
    let res = self.adapter.get_ex(key, opt).await?;
    let bytes = match &res {
      ObjGetExRes::Inline { data, .. } => data.len() as u64,
      _ => 0,
    };
    ticket.meter(self.host.scoped_gate(), 1, bytes);
    Ok(res)
  }

  async fn read_chunk(&self, key: &str, offset: u64, len: usize) -> WorkerResult<Vec<u8>> {
    let ticket = self.enter_s3(false).await?;
    let res = self.adapter.read_chunk(key, offset, len).await?;
    ticket.meter(self.host.scoped_gate(), 1, res.len() as u64);
    Ok(res)
  }

  async fn put_ex(
    &self,
    key: &str,
    data: &[u8],
    opt: ObjPutExOpt,
  ) -> WorkerResult<Option<ObjRichMeta>> {
    let ticket = self.enter_s3(true).await?;
    let res = self.adapter.put_ex(key, data, opt).await?;
    let bytes = if let Some(rich) = &res {
      let len = rich.meta.size_byte;
      let payload = S3EventPayload::put(len);
      self
        .host
        .emit_s3_event(ticket.tenant_id().get(), &self.binding, key, &payload)
        .await?;
      len
    } else {
      0
    };
    ticket.meter(self.host.scoped_gate(), 1, bytes);
    Ok(res)
  }

  async fn put_stream<S: ObjChunkSource>(
    &self,
    key: &str,
    opt: ObjPutExOpt,
    src: &mut S,
  ) -> WorkerResult<Option<ObjRichMeta>> {
    let ticket = self.enter_s3(true).await?;
    let res = self.adapter.put_stream(key, opt, src).await?;
    let bytes = if let Some(rich) = &res {
      let len = rich.meta.size_byte;
      let payload = S3EventPayload::put(len);
      self
        .host
        .emit_s3_event(ticket.tenant_id().get(), &self.binding, key, &payload)
        .await?;
      len
    } else {
      0
    };
    ticket.meter(self.host.scoped_gate(), 1, bytes);
    Ok(res)
  }

  async fn list_ex(&self, opt: ObjListExOpt) -> WorkerResult<ObjListExRes> {
    let ticket = self.enter_s3(false).await?;
    let res = self.adapter.list_ex(opt).await?;
    ticket.meter(self.host.scoped_gate(), 1, 0);
    Ok(res)
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> ValkeyHost
  for GenericWorkerHost<B, O>
{
  async fn valkey_exec(&self, binding: &str, cmd: &ValkeyCmd) -> WorkerResult<ValkeyValue> {
    validate_valkey_cmd(cmd)?;
    let spec = self.active_valkey_map.borrow().resolve(binding)?.clone();
    #[cfg(feature = "role-sql")]
    {
      let replies =
        exec_valkey_pipeline(&self.gate, &self.valkey_state, &spec, slice::from_ref(cmd)).await?;
      replies
        .into_iter()
        .next()
        .ok_or_else(|| WorkerErr::Db(Box::from("empty valkey reply")))
    }
    #[cfg(not(feature = "role-sql"))]
    {
      let _ = spec;
      Err(WorkerErr::Db(Box::from("valkey binding requires role-sql")))
    }
  }

  async fn valkey_pipeline(
    &self,
    binding: &str,
    cmd_li: &[ValkeyCmd],
  ) -> WorkerResult<Vec<ValkeyValue>> {
    validate_valkey_pipeline(cmd_li)?;
    let spec = self.active_valkey_map.borrow().resolve(binding)?.clone();
    #[cfg(feature = "role-sql")]
    {
      exec_valkey_pipeline(&self.gate, &self.valkey_state, &spec, cmd_li).await
    }
    #[cfg(not(feature = "role-sql"))]
    {
      let _ = spec;
      Err(WorkerErr::Db(Box::from("valkey binding requires role-sql")))
    }
  }

  async fn valkey_exec_raw_into(
    &self,
    binding: &str,
    req_frame: &[u8],
    out: &mut Vec<u8>,
  ) -> WorkerResult<()> {
    let spec = self.active_valkey_map.borrow().resolve(binding)?.clone();
    #[cfg(feature = "role-sql")]
    {
      exec_valkey_raw_into(&self.gate, &self.valkey_state, &spec, req_frame, out).await
    }
    #[cfg(not(feature = "role-sql"))]
    {
      let _ = (spec, req_frame, out);
      Err(WorkerErr::Db(Box::from("valkey binding requires role-sql")))
    }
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
    let (adapter, read_only) = self
      .active_obj_map
      .borrow()
      .get(binding)
      .cloned()
      .ok_or_else(|| WorkerErr::Obj(format!("unknown obj binding `{binding}`").into()))?;
    Ok(GenericObjBinding {
      host: self,
      binding: Box::from(binding),
      adapter,
      read_only,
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
  stream_wrap: fn(ObjHostAdapter<O>) -> ObjHostAdapter<O>,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> GenericCoreFactory<B, O> {
  /// Builds a factory sharing `plane` and cloning `obj` into every created core.
  pub fn new(plane: Rc<TenantPlane<B>>, obj: O, memory_budget: u64, max_workers: usize) -> Self {
    Self {
      plane,
      obj,
      memory_budget,
      max_workers,
      stream_wrap: identity_adapter::<O>,
    }
  }

  /// Enables [`ObjStreamStore::put_stream`] backing on built cores.
  #[must_use]
  pub fn with_stream_store(mut self) -> Self
  where
    O: ObjStreamStore + Clone + 'static,
  {
    self.stream_wrap = |adapter| adapter.with_stream_store();
    self
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> WorkerCoreFactory
  for GenericCoreFactory<B, O>
{
  type Core = GenericWorkerdCore<B, O>;
  type Gate = HostOpGate;

  fn build(&self) -> WorkerResult<(Self::Core, Rc<Self::Gate>)> {
    let gate = Rc::new(HostOpGate::default());
    let mut host =
      GenericWorkerHost::new(Rc::clone(&self.plane), self.obj.clone(), Rc::clone(&gate))?;
    host.set_stream_wrap(self.stream_wrap);
    let host = Box::new(host);
    let engine =
      WorkerdEngine::new_with_valkey(host.as_ref(), self.memory_budget, self.max_workers)?;
    Ok((GenericWorkerdCore { engine, host }, gate))
  }
}
