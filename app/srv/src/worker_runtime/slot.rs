//! Worker core/gate traits, SQL factory, and slot guard draining cancelled host ops.

use core::{cell::RefCell, future::Future};
use std::rc::Rc;

#[cfg(feature = "role-sql")]
use anydb_pg_engine::EngineCtx;
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_type::TenantId;
use anydb_spi_worker::{
  ScheduledEvent, TriggerEvent, TriggerOutcome, WorkerBundle, WorkerReq, WorkerRes, WorkerResult,
};
#[cfg(feature = "role-sql")]
use anydb_tenant::TenantPlane;

#[cfg(feature = "role-sql")]
use crate::worker::WorkerdCore;
use crate::worker_host::HostOpGate;

/// In-flight host operation gate used to drain cancelled cores before rebuild.
pub trait CoreOpGate {
  /// Returns the count of currently active async host operations.
  fn active_cnt(&self) -> usize;
  /// Waits until all in-flight host operations on this core have dropped.
  fn wait_idle(&self) -> impl Future<Output = ()>;
  /// Returns whether a cancelled invocation abandoned an in-flight commit,
  /// clearing the mark so it is reported only once.
  fn take_commit_unknown(&self) -> bool {
    false
  }
}

impl CoreOpGate for HostOpGate {
  fn active_cnt(&self) -> usize {
    HostOpGate::active_cnt(self)
  }
  async fn wait_idle(&self) {
    HostOpGate::wait_idle(self).await;
  }
  fn take_commit_unknown(&self) -> bool {
    HostOpGate::take_commit_unknown(self)
  }
}

/// Per-core worker engine wrapper parameterized by host binding implementation (`Sql` vs `NoSql`).
pub trait WorkerCoreRunner {
  /// Prepares tenant bundle bindings before invocation.
  fn prepare_bundle(&self, bundle: &WorkerBundle) -> WorkerResult<()>;
  /// Runs one trigger micro-batch.
  fn call_trigger_batch(
    &mut self,
    bundle: &WorkerBundle,
    event_li: &[TriggerEvent],
  ) -> impl Future<Output = WorkerResult<Vec<TriggerOutcome>>>;
  /// Runs one HTTP fetch invocation.
  fn call_fetch(
    &mut self,
    bundle: &WorkerBundle,
    req: WorkerReq,
  ) -> impl Future<Output = WorkerResult<WorkerRes>>;
  /// Runs one scheduled cron invocation.
  fn call_scheduled(
    &mut self,
    bundle: &WorkerBundle,
    event: &ScheduledEvent,
  ) -> impl Future<Output = WorkerResult<()>>;
  /// Evicts cached isolates for `(tenant_id, module)` after secret rotation or deletion (`SO1_05`).
  fn evict_bundle(&mut self, _tenant_id: TenantId, _module: &str) -> usize {
    0
  }
}

/// Factory building one isolated worker core and its host operation gate.
pub trait WorkerCoreFactory {
  /// Core runner instance owned by [`crate::worker_runtime::WorkerdRuntime`].
  type Core: WorkerCoreRunner;
  /// Gate tracking in-flight host operations on [`Self::Core`].
  type Gate: CoreOpGate + Default;
  /// Builds a fresh core alongside its operation gate.
  fn build(&self) -> WorkerResult<(Self::Core, Rc<Self::Gate>)>;
}

#[cfg(feature = "role-sql")]
impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> WorkerCoreRunner
  for WorkerdCore<B, O>
{
  fn prepare_bundle(&self, bundle: &WorkerBundle) -> WorkerResult<()> {
    WorkerdCore::prepare_bundle(self, bundle)
  }
  async fn call_trigger_batch(
    &mut self,
    bundle: &WorkerBundle,
    event_li: &[TriggerEvent],
  ) -> WorkerResult<Vec<TriggerOutcome>> {
    WorkerdCore::call_trigger_batch(self, bundle, event_li).await
  }
  async fn call_fetch(&mut self, bundle: &WorkerBundle, req: WorkerReq) -> WorkerResult<WorkerRes> {
    WorkerdCore::call_fetch(self, bundle, req).await
  }
  async fn call_scheduled(
    &mut self,
    bundle: &WorkerBundle,
    event: &ScheduledEvent,
  ) -> WorkerResult<()> {
    WorkerdCore::call_scheduled(self, bundle, event).await
  }
  fn evict_bundle(&mut self, tenant_id: TenantId, module: &str) -> usize {
    WorkerdCore::evict_bundle(self, tenant_id, module)
  }
}

/// SQL-backed [`WorkerCoreFactory`] creating [`WorkerdCore`] with [`crate::worker_host::ServerWorkerHost`].
#[cfg(feature = "role-sql")]
pub struct SqlCoreFactory<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  pub(super) engine: Rc<EngineCtx<B, TenantPlane<B>>>,
  pub(super) obj: O,
  pub(super) memory_budget: u64,
  pub(super) max_workers: usize,
}

#[cfg(feature = "role-sql")]
impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> WorkerCoreFactory
  for SqlCoreFactory<B, O>
{
  type Core = WorkerdCore<B, O>;
  type Gate = HostOpGate;

  fn build(&self) -> WorkerResult<(Self::Core, Rc<Self::Gate>)> {
    let gate = Rc::new(HostOpGate::default());
    let core = WorkerdCore::new(
      Rc::clone(&self.engine),
      self.obj.clone(),
      self.memory_budget,
      self.max_workers,
      Rc::clone(&gate),
    )?;
    Ok((core, gate))
  }
}

pub(super) enum CoreSlot<F: WorkerCoreFactory> {
  Ready { core: F::Core, gate: Rc<F::Gate> },
  Busy,
  Retiring { core: F::Core, gate: Rc<F::Gate> },
  Empty,
}

#[derive(Clone, Copy)]
pub(super) enum SlotMode {
  Ready,
  Armed,
  Retire,
  Empty,
}

pub(super) struct SlotGuard<'a, F: WorkerCoreFactory> {
  pub(super) slot: &'a RefCell<CoreSlot<F>>,
  pub(super) core: Option<F::Core>,
  pub(super) gate: Option<Rc<F::Gate>>,
  pub(super) mode: SlotMode,
}

impl<F: WorkerCoreFactory> Drop for SlotGuard<'_, F> {
  fn drop(&mut self) {
    let Some(core) = self.core.take() else {
      if matches!(self.mode, SlotMode::Empty) {
        let mut slot = self.slot.borrow_mut();
        if matches!(*slot, CoreSlot::Busy) {
          *slot = CoreSlot::Empty;
        }
      }
      return;
    };
    let gate = self.gate.take().unwrap_or_default();
    let next = match self.mode {
      SlotMode::Ready => CoreSlot::Ready { core, gate },
      SlotMode::Retire => CoreSlot::Retiring { core, gate },
      SlotMode::Empty => CoreSlot::Empty,
      SlotMode::Armed if gate.active_cnt() == 0 => CoreSlot::Empty,
      SlotMode::Armed => CoreSlot::Retiring { core, gate },
    };
    *self.slot.borrow_mut() = next;
  }
}
