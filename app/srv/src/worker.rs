//! Compile-time worker engine wiring for per-core daemon loops.

#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use core::any::Any;
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use std::rc::Rc;

#[cfg(all(feature = "worker_workerd", feature = "role-sql", feature = "role-obj"))]
use anydb_obj_pool::PoolCluster;
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use anydb_pg_engine::EngineCtx;
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use anydb_spi_obj::{ObjStore, ObjStreamStore};
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use anydb_spi_tenant::TriggerCtx;
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use anydb_spi_type::TenantId;
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use anydb_spi_worker::WorkerEngine;
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use anydb_spi_worker::{
  ScheduledEvent, TriggerEvent, TriggerOutcome, WorkerBundle, WorkerErr, WorkerReq, WorkerRes,
};
#[cfg(feature = "worker_workerd")]
use anydb_spi_worker::{WorkerHost, WorkerResult};
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use anydb_tenant::TenantPlane;
#[cfg(feature = "worker_workerd")]
pub use anydb_worker_workerd::WorkerdEngine;

#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use crate::server::obj_adapter::NodeObjStore;
#[cfg(all(feature = "worker_workerd", feature = "role-sql", feature = "role-obj"))]
use crate::server::obj_adapter::{LocalDiskObj, LocalObjTarget, NodeObjDrive, NodePoolMetaStore};
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use crate::worker_host::{HostOpGate, ServerWorkerHost};

/// Returns whether the embedded workerd engine was compiled in.
#[cfg(feature = "worker_workerd")]
pub const fn workerd_enabled() -> bool {
  true
}

/// Returns whether the embedded workerd engine was compiled in.
#[cfg(not(feature = "worker_workerd"))]
pub const fn workerd_enabled() -> bool {
  false
}

/// Constructs a per-core embedded workerd engine bound to `host`.
#[cfg(feature = "worker_workerd")]
pub fn new_workerd_engine<H>(
  host: &H,
  memory_budget: u64,
  max_workers: usize,
) -> WorkerResult<WorkerdEngine<H>>
where
  H: WorkerHost + 'static,
  H::Stream: 'static,
{
  WorkerdEngine::new(host, memory_budget, max_workers)
}

#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
fn try_enable_stream_for<
  B: anydb_spi_kv::KvStore + Clone + 'static,
  O: ObjStore + Clone + 'static,
  T: ObjStore + ObjStreamStore + Clone + 'static,
>(
  slot: &mut Option<ServerWorkerHost<B, O, TenantPlane<B>>>,
) {
  if let Some(typed_slot) =
    (slot as &mut dyn Any).downcast_mut::<Option<ServerWorkerHost<B, T, TenantPlane<B>>>>()
    && let Some(host) = typed_slot.take()
  {
    *typed_slot = Some(host.with_stream_store());
  }
}

#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
fn build_stream_host<B: anydb_spi_kv::KvStore + Clone + 'static, O: ObjStore + Clone + 'static>(
  engine: Rc<EngineCtx<B, TenantPlane<B>>>,
  obj: O,
  op_gate: Rc<HostOpGate>,
) -> WorkerResult<ServerWorkerHost<B, O, TenantPlane<B>>> {
  let host = ServerWorkerHost::with_gate(engine, obj, &[], &[], op_gate)?;
  let mut slot = Some(host);
  try_enable_stream_for::<B, O, NodeObjStore>(&mut slot);
  #[cfg(feature = "role-obj")]
  {
    try_enable_stream_for::<B, O, LocalObjTarget>(&mut slot);
    try_enable_stream_for::<B, O, LocalDiskObj>(&mut slot);
    try_enable_stream_for::<B, O, NodeObjDrive>(&mut slot);
    try_enable_stream_for::<B, O, PoolCluster<NodeObjDrive, NodePoolMetaStore>>(&mut slot);
  }
  slot.ok_or_else(|| WorkerErr::InvalidState(Box::from("worker host slot empty")))
}

/// Per-core embedded workerd runtime owning its host adapter and engine.
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
pub struct WorkerdCore<B: anydb_spi_kv::KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  engine: WorkerdEngine<ServerWorkerHost<B, O, TenantPlane<B>>>,
  _host: Box<ServerWorkerHost<B, O, TenantPlane<B>>>,
}

#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
impl<B: anydb_spi_kv::KvStore + Clone + 'static, O: ObjStore + Clone + 'static> WorkerdCore<B, O> {
  /// Builds one worker core bound to `engine`, `obj`, and its shared host gate.
  pub fn new(
    engine: Rc<EngineCtx<B, TenantPlane<B>>>,
    obj: O,
    memory_budget: u64,
    max_workers: usize,
    op_gate: Rc<HostOpGate>,
  ) -> anydb_spi_worker::WorkerResult<Self> {
    let host = Box::new(build_stream_host(engine, obj, op_gate)?);
    let engine =
      WorkerdEngine::new_with_email_and_valkey(host.as_ref(), memory_budget, max_workers)?;
    Ok(Self {
      engine,
      _host: host,
    })
  }

  /// Builds one worker core with [`ObjStreamStore`] chunked upload explicitly enabled.
  pub fn new_with_stream(
    engine: Rc<EngineCtx<B, TenantPlane<B>>>,
    obj: O,
    memory_budget: u64,
    max_workers: usize,
    op_gate: Rc<HostOpGate>,
  ) -> WorkerResult<Self>
  where
    O: ObjStreamStore + Clone + 'static,
  {
    let host =
      Box::new(ServerWorkerHost::with_gate(engine, obj, &[], &[], op_gate)?.with_stream_store());
    let engine =
      WorkerdEngine::new_with_email_and_valkey(host.as_ref(), memory_budget, max_workers)?;
    Ok(Self {
      engine,
      _host: host,
    })
  }

  /// Borrows the server worker host backing this core.
  #[inline]
  pub fn host(&self) -> &ServerWorkerHost<B, O, TenantPlane<B>> {
    self._host.as_ref()
  }

  /// Registers one bundle's SQL and object bindings on the per-core host.
  pub fn prepare_bundle(&self, bundle: &WorkerBundle) -> WorkerResult<()> {
    self._host.prepare_bundle(bundle)
  }

  /// Evicts all cached isolates matching `(tenant_id, module)` after secret changes (`SO1_05`).
  pub fn evict_bundle(&mut self, tenant_id: TenantId, module: &str) -> usize {
    self.engine.evict(tenant_id, module)
  }

  /// Runs one trigger micro-batch against `bundle`, isolating causal context per contiguous group (`IF178`).
  pub async fn call_trigger_batch(
    &mut self,
    bundle: &WorkerBundle,
    event_li: &[TriggerEvent],
  ) -> WorkerResult<Vec<TriggerOutcome>> {
    if event_li.is_empty() {
      return Ok(Vec::new());
    }
    let ctx_of = |ev: &TriggerEvent| (ev.trace_id, ev.hop_depth, ev.ts.physical_ms);
    let mut start = 0_usize;
    let first_ctx = ctx_of(&event_li[0]);
    if event_li.iter().all(|ev| ctx_of(ev) == first_ctx) {
      self._host.set_trigger_ctx(
        TriggerCtx {
          trace_id: first_ctx.0,
          hop_depth: first_ctx.1,
        },
        first_ctx.2,
      );
      let res = self
        .engine
        .call_trigger_batch(bundle, event_li, self._host.as_ref())
        .await;
      self._host.set_trigger_ctx(TriggerCtx::new(0), 0);
      return res;
    }

    let mut out_li = Vec::with_capacity(event_li.len());
    while start < event_li.len() {
      let cur_ctx = ctx_of(&event_li[start]);
      let mut end = start + 1;
      while end < event_li.len() && ctx_of(&event_li[end]) == cur_ctx {
        end += 1;
      }
      self._host.set_trigger_ctx(
        TriggerCtx {
          trace_id: cur_ctx.0,
          hop_depth: cur_ctx.1,
        },
        cur_ctx.2,
      );
      let slice = &event_li[start..end];
      let slice_res = self
        .engine
        .call_trigger_batch(bundle, slice, self._host.as_ref())
        .await;
      match slice_res {
        Ok(mut batch_out) => {
          batch_out.truncate(slice.len());
          while batch_out.len() < slice.len() {
            batch_out.push(TriggerOutcome::Retry {
              code: Box::from("BATCH_SHORT_REPLY"),
              msg: Box::from("worker engine returned short trigger outcome batch"),
            });
          }
          out_li.extend(batch_out);
        }
        Err(err) => {
          self._host.set_trigger_ctx(TriggerCtx::new(0), 0);
          return Err(err);
        }
      }
      start = end;
    }
    self._host.set_trigger_ctx(TriggerCtx::new(0), 0);
    Ok(out_li)
  }

  /// Runs one HTTP fetch invocation against `bundle` using the per-core host.
  pub async fn call_fetch(
    &mut self,
    bundle: &WorkerBundle,
    req: WorkerReq,
  ) -> WorkerResult<WorkerRes> {
    self._host.set_trigger_ctx(TriggerCtx::new(0), 0);
    self
      .engine
      .call_fetch(bundle, req, self._host.as_ref())
      .await
  }

  /// Runs one scheduled cron tick against `bundle` using the per-core host.
  pub async fn call_scheduled(
    &mut self,
    bundle: &WorkerBundle,
    event: &ScheduledEvent,
  ) -> WorkerResult<()> {
    self
      ._host
      .set_trigger_ctx(TriggerCtx::new(0), event.scheduled_time_ms);
    self
      .engine
      .call_scheduled(bundle, event, self._host.as_ref())
      .await
  }
}
