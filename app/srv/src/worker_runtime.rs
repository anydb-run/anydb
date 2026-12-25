//! Per-core workerd runtime wiring cron ticks and durable trigger dispatch.

use core::{
  cell::{Cell, RefCell},
  future::pending,
  mem,
  slice::from_ref,
  time::Duration,
};
use std::{
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cron_sched::{KvCronStore, ShardCronSched};
use anydb_net::Shutdown;
#[cfg(feature = "role-sql")]
use anydb_pg_engine::EngineCtx;
use anydb_spi_cron::{CronAction, CronErr, CronJobMeta, CronResult, CronTarget};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_type::NodeId;
use anydb_spi_worker::{
  BundleLoader, FnPath, ScheduledEvent, TriggerEvent, TriggerOutcome, WorkerBundle, WorkerErr,
  WorkerReq, WorkerRes, WorkerResult,
};
use anydb_worker_trigger::{
  DispatchStats, KvTriggerOutbox, OutboxTenantHub, SysErrorSink, TriggerDispatcher, WorkerInvoker,
  outcome_pad,
};
use hio::{Either, select};
use hio_exec::sleep;

#[cfg(feature = "role-sql")]
use crate::{
  worker::WorkerdCore,
  worker_host::{HostOpGate, install_next_host_gate},
};
use crate::{
  admin::http::{DeployReply, DeployReq, DeployRx},
  worker_deploy::WorkerDeployService,
};

/// In-flight host operation gate used to drain cancelled cores before rebuild.
pub trait CoreOpGate {
  /// Returns the count of currently active async host operations.
  fn active_cnt(&self) -> usize;
  /// Waits until all in-flight host operations on this core have dropped.
  fn wait_idle(&self) -> impl core::future::Future<Output = ()>;
}

#[cfg(feature = "role-sql")]
impl CoreOpGate for HostOpGate {
  #[inline]
  fn active_cnt(&self) -> usize {
    HostOpGate::active_cnt(self)
  }

  async fn wait_idle(&self) {
    HostOpGate::wait_idle(self).await;
  }
}

/// Standalone per-core host operation gate for non-SQL worker hosts.
#[derive(Default)]
pub struct LocalOpGate {
  active_cnt: Cell<usize>,
  idle: hio_sync::Notify,
}

impl LocalOpGate {
  /// Enters one in-flight host operation and decrements the counter when dropped.
  pub fn enter(gate: &Rc<Self>) -> LocalOpGuard {
    gate.active_cnt.set(gate.active_cnt.get().saturating_add(1));
    LocalOpGuard {
      gate: Rc::clone(gate),
    }
  }
}

impl CoreOpGate for LocalOpGate {
  #[inline]
  fn active_cnt(&self) -> usize {
    self.active_cnt.get()
  }

  async fn wait_idle(&self) {
    while self.active_cnt.get() > 0 {
      self.idle.notified().await;
    }
  }
}

/// RAII guard tracking one active host operation on a [`LocalOpGate`].
pub struct LocalOpGuard {
  gate: Rc<LocalOpGate>,
}

impl Drop for LocalOpGuard {
  fn drop(&mut self) {
    let left = self.gate.active_cnt.get().saturating_sub(1);
    self.gate.active_cnt.set(left);
    if left == 0 {
      self.gate.idle.notify_one();
    }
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
  ) -> impl core::future::Future<Output = WorkerResult<Vec<TriggerOutcome>>>;
  /// Runs one HTTP fetch invocation.
  fn call_fetch(
    &mut self,
    bundle: &WorkerBundle,
    req: WorkerReq,
  ) -> impl core::future::Future<Output = WorkerResult<WorkerRes>>;
  /// Runs one scheduled cron invocation.
  fn call_scheduled(
    &mut self,
    bundle: &WorkerBundle,
    event: &ScheduledEvent,
  ) -> impl core::future::Future<Output = WorkerResult<()>>;
}

/// Factory building one isolated worker core and its host operation gate.
pub trait WorkerCoreFactory {
  /// Core runner instance owned by [`WorkerdRuntime`].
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

  fn call_trigger_batch(
    &mut self,
    bundle: &WorkerBundle,
    event_li: &[TriggerEvent],
  ) -> impl core::future::Future<Output = WorkerResult<Vec<TriggerOutcome>>> {
    WorkerdCore::call_trigger_batch(self, bundle, event_li)
  }

  fn call_fetch(
    &mut self,
    bundle: &WorkerBundle,
    req: WorkerReq,
  ) -> impl core::future::Future<Output = WorkerResult<WorkerRes>> {
    WorkerdCore::call_fetch(self, bundle, req)
  }

  fn call_scheduled(
    &mut self,
    bundle: &WorkerBundle,
    event: &ScheduledEvent,
  ) -> impl core::future::Future<Output = WorkerResult<()>> {
    WorkerdCore::call_scheduled(self, bundle, event)
  }
}

/// SQL-backed [`WorkerCoreFactory`] creating [`WorkerdCore`] with [`ServerWorkerHost`].
#[cfg(feature = "role-sql")]
pub struct SqlCoreFactory<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  engine: Rc<EngineCtx<B>>,
  obj: O,
  memory_budget: u64,
  max_workers: usize,
}

#[cfg(feature = "role-sql")]
impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> WorkerCoreFactory
  for SqlCoreFactory<B, O>
{
  type Core = WorkerdCore<B, O>;
  type Gate = HostOpGate;

  fn build(&self) -> WorkerResult<(Self::Core, Rc<Self::Gate>)> {
    let gate = Rc::new(HostOpGate::default());
    install_next_host_gate(Rc::clone(&gate));
    let core = WorkerdCore::new(
      Rc::clone(&self.engine),
      self.obj.clone(),
      &[],
      &[],
      self.memory_budget,
      self.max_workers,
    )?;
    Ok((core, gate))
  }
}

enum CoreSlot<F: WorkerCoreFactory> {
  Ready { core: F::Core, gate: Rc<F::Gate> },
  Busy,
  Retiring { core: F::Core, gate: Rc<F::Gate> },
  Empty,
}

struct RetiringSlotGuard<'a, F: WorkerCoreFactory> {
  slot: &'a RefCell<CoreSlot<F>>,
  core: Option<F::Core>,
  gate: Option<Rc<F::Gate>>,
}

impl<F: WorkerCoreFactory> Drop for RetiringSlotGuard<'_, F> {
  fn drop(&mut self) {
    if let (Some(core), Some(gate)) = (self.core.take(), self.gate.take()) {
      *self.slot.borrow_mut() = CoreSlot::Retiring { core, gate };
    }
  }
}

/// Restores `CoreSlot::Busy` back to `CoreSlot::Empty` if rebuilding fails or is cancelled.
struct EmptySlotGuard<'a, F: WorkerCoreFactory> {
  slot: &'a RefCell<CoreSlot<F>>,
  armed: bool,
}

impl<'a, F: WorkerCoreFactory> EmptySlotGuard<'a, F> {
  fn new(slot: &'a RefCell<CoreSlot<F>>) -> Self {
    Self { slot, armed: true }
  }

  fn disarm(&mut self) {
    self.armed = false;
  }
}

impl<F: WorkerCoreFactory> Drop for EmptySlotGuard<'_, F> {
  fn drop(&mut self) {
    if self.armed {
      let mut slot = self.slot.borrow_mut();
      if matches!(*slot, CoreSlot::Busy) {
        *slot = CoreSlot::Empty;
      }
    }
  }
}

struct CoreGuard<'a, B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory>
{
  invoker: &'a WorkerdInvoker<B, O, F>,
  core: Option<F::Core>,
  gate: Option<Rc<F::Gate>>,
  armed: bool,
}

impl<'a, B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory>
  CoreGuard<'a, B, O, F>
{
  fn new(invoker: &'a WorkerdInvoker<B, O, F>, core: F::Core, gate: Rc<F::Gate>) -> Self {
    Self {
      invoker,
      core: Some(core),
      gate: Some(gate),
      armed: false,
    }
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory> Drop
  for CoreGuard<'_, B, O, F>
{
  fn drop(&mut self) {
    let Some(core) = self.core.take() else {
      return;
    };
    let gate = self.gate.take().unwrap_or_default();
    if !self.armed {
      *self.invoker.core.borrow_mut() = CoreSlot::Ready { core, gate };
      return;
    }
    if gate.active_cnt() == 0 {
      drop(core);
      *self.invoker.core.borrow_mut() = CoreSlot::Empty;
    } else {
      *self.invoker.core.borrow_mut() = CoreSlot::Retiring { core, gate };
    }
  }
}

fn retry_batch(code: &str, msg: impl Into<Box<str>>, len: usize) -> Vec<TriggerOutcome> {
  vec![
    TriggerOutcome::Retry {
      code: Box::from(code),
      msg: msg.into(),
    };
    len
  ]
}

fn parse_cron_target(job: &CronJobMeta) -> CronResult<FnPath> {
  let CronAction::WorkerFn { target, .. } = &job.action else {
    return Err(CronErr::InvalidExpr(Box::from(
      "db cron action unsupported in worker runtime",
    )));
  };
  let (module_part, version) = match target.rsplit_once('@') {
    Some((m, v)) if !v.is_empty() => (m, Some(v)),
    _ => (target.as_ref(), None),
  };
  let module_name = module_part
    .strip_suffix("/__scheduled")
    .unwrap_or(module_part);
  FnPath::parse_single(job.tenant_id, module_name, version)
    .map_err(|err| CronErr::InvalidExpr(err.to_string().into()))
}

/// Per-core invoker owning one workerd core and resolving bundles from KV + ObjStore.
struct WorkerdInvoker<
  B: KvStore + Clone + 'static,
  O: ObjStore + Clone + 'static,
  F: WorkerCoreFactory,
> {
  factory: F,
  core: RefCell<CoreSlot<F>>,
  loader: WorkerDeployService<B, O>,
  core_build_cnt: Cell<u64>,
  peak_live_core_cnt: Cell<usize>,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory>
  WorkerdInvoker<B, O, F>
{
  fn new(factory: F, loader: WorkerDeployService<B, O>) -> WorkerResult<Self> {
    let (core, gate) = factory.build()?;
    Ok(Self {
      factory,
      core: RefCell::new(CoreSlot::Ready { core, gate }),
      loader,
      core_build_cnt: Cell::new(1),
      peak_live_core_cnt: Cell::new(1),
    })
  }

  fn build_core(&self) -> WorkerResult<(F::Core, Rc<F::Gate>)> {
    let built = self.factory.build()?;
    self
      .core_build_cnt
      .set(self.core_build_cnt.get().saturating_add(1));
    self
      .peak_live_core_cnt
      .set(self.peak_live_core_cnt.get().max(1));
    Ok(built)
  }

  async fn borrow_core(&self) -> Result<CoreGuard<'_, B, O, F>, String> {
    let slot = mem::replace(&mut *self.core.borrow_mut(), CoreSlot::Busy);
    match slot {
      CoreSlot::Ready { core, gate } => Ok(CoreGuard::new(self, core, gate)),
      CoreSlot::Busy => Err(String::from("worker core unavailable")),
      CoreSlot::Empty => {
        let mut empty_guard = EmptySlotGuard::new(&self.core);
        let (core, gate) = self.build_core().map_err(|err| err.to_string())?;
        empty_guard.disarm();
        Ok(CoreGuard::new(self, core, gate))
      }
      CoreSlot::Retiring { core, gate } => {
        let mut retiring = RetiringSlotGuard {
          slot: &self.core,
          core: Some(core),
          gate: Some(Rc::clone(&gate)),
        };
        gate.wait_idle().await;
        let old = retiring.core.take();
        let _ = retiring.gate.take();
        drop(retiring);
        let mut empty_guard = EmptySlotGuard::new(&self.core);
        drop(old);
        let (fresh_core, fresh_gate) = self.build_core().map_err(|err| err.to_string())?;
        empty_guard.disarm();
        Ok(CoreGuard::new(self, fresh_core, fresh_gate))
      }
    }
  }

  async fn resolve_bundle(&self, path: &FnPath) -> Result<WorkerBundle, String> {
    let pinned = if path.version.is_some() {
      path.clone()
    } else {
      let manifest = self
        .loader
        .load_current(path.tenant_id.get(), &path.module)
        .await?
        .ok_or_else(|| String::from("worker bundle is not deployed"))?;
      let mut next = path.clone();
      next.version = Some(manifest.etag.into_boxed_str());
      next
    };
    self
      .loader
      .load_bundle(&pinned)
      .await
      .map_err(|err| err.to_string())
  }

  async fn trigger_batch(&self, path: &FnPath, event_li: &[TriggerEvent]) -> Vec<TriggerOutcome> {
    let bundle = match self.resolve_bundle(path).await {
      Ok(bundle) => bundle,
      Err(msg) => return retry_batch("BUNDLE_LOAD_FAILED", msg, event_li.len()),
    };
    let Ok(mut guard) = self.borrow_core().await else {
      return retry_batch("ENGINE_BUSY", "worker core unavailable", event_li.len());
    };
    let Some(core) = guard.core.as_mut() else {
      return retry_batch("ENGINE_BUSY", "worker core unavailable", event_li.len());
    };
    if let Err(err) = core.prepare_bundle(&bundle) {
      return retry_batch("BINDING_FAILED", err.to_string(), event_li.len());
    }
    guard.armed = true;
    let res = match guard.core.as_mut() {
      Some(core) => core.call_trigger_batch(&bundle, event_li).await,
      None => Err(WorkerErr::InvalidState(Box::from("worker core missing"))),
    };
    guard.armed = false;
    match res {
      Ok(outcome_li) => outcome_pad(outcome_li, event_li.len()),
      Err(err) => retry_batch("ENGINE_ERROR", err.to_string(), event_li.len()),
    }
  }

  async fn fetch(&self, path: &FnPath, req: WorkerReq) -> Result<WorkerRes, String> {
    let bundle = self.resolve_bundle(path).await?;
    let mut guard = self.borrow_core().await?;
    if let Some(core) = guard.core.as_mut() {
      core
        .prepare_bundle(&bundle)
        .map_err(|err| err.to_string())?;
    }
    guard.armed = true;
    let res = match guard.core.as_mut() {
      Some(core) => core.call_fetch(&bundle, req).await,
      None => Err(WorkerErr::InvalidState(Box::from("worker core missing"))),
    };
    guard.armed = false;
    res.map_err(|err| err.to_string())
  }

  async fn scheduled(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    let CronAction::WorkerFn { payload, .. } = &job.action else {
      return Err(CronErr::InvalidExpr(Box::from(
        "db cron action unsupported in worker runtime",
      )));
    };
    let path = parse_cron_target(job)?;
    let bundle = self
      .resolve_bundle(&path)
      .await
      .map_err(|msg| CronErr::Target(msg.into()))?;
    let mut guard = self
      .borrow_core()
      .await
      .map_err(|msg| CronErr::Target(msg.into()))?;
    if let Some(core) = guard.core.as_mut() {
      core
        .prepare_bundle(&bundle)
        .map_err(|err| CronErr::Target(err.to_string().into()))?;
    }
    let event = ScheduledEvent {
      cron: job.expr.clone(),
      scheduled_time_ms: u64::try_from(fire_sec).unwrap_or(0).saturating_mul(1000),
      payload: payload.clone(),
    };
    guard.armed = true;
    let res = match guard.core.as_mut() {
      Some(core) => core.call_scheduled(&bundle, &event).await,
      None => Err(WorkerErr::InvalidState(Box::from("worker core missing"))),
    };
    guard.armed = false;
    res.map_err(|err| CronErr::Target(err.to_string().into()))
  }
}

struct InvokerRef<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory>(
  Rc<WorkerdInvoker<B, O, F>>,
);

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory> Clone
  for InvokerRef<B, O, F>
{
  fn clone(&self) -> Self {
    Self(Rc::clone(&self.0))
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory> WorkerInvoker
  for InvokerRef<B, O, F>
{
  async fn invoke_trigger(&self, path: &FnPath, event: &TriggerEvent) -> TriggerOutcome {
    let mut out_li = self.0.trigger_batch(path, from_ref(event)).await;
    out_li.remove(0)
  }

  async fn invoke_trigger_batch(
    &self,
    path: &FnPath,
    event_li: &[TriggerEvent],
  ) -> Vec<TriggerOutcome> {
    self.0.trigger_batch(path, event_li).await
  }
}

struct CronTargetRef<
  B: KvStore + Clone + 'static,
  O: ObjStore + Clone + 'static,
  F: WorkerCoreFactory,
> {
  backend: B,
  invoker: Option<Rc<WorkerdInvoker<B, O, F>>>,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory> Clone
  for CronTargetRef<B, O, F>
{
  fn clone(&self) -> Self {
    Self {
      backend: self.backend.clone(),
      invoker: self.invoker.as_ref().map(Rc::clone),
    }
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory> CronTarget
  for CronTargetRef<B, O, F>
{
  async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    match &self.invoker {
      Some(invoker) => invoker.scheduled(job, fire_sec).await,
      None => {
        #[cfg(any(
          feature = "role-cron",
          all(feature = "role-sql", feature = "worker_workerd")
        ))]
        {
          crate::server::node::enqueue_cron_worker_fn(&self.backend, job, fire_sec).await
        }
        #[cfg(not(any(
          feature = "role-cron",
          all(feature = "role-sql", feature = "worker_workerd")
        )))]
        {
          let _ = (&self.backend, job, fire_sec);
          Err(CronErr::Target(Box::from(
            "cron enqueue requires role-cron or role-sql",
          )))
        }
      }
    }
  }
}

type CronSched<B, O, F> = ShardCronSched<KvCronStore<B>, CronTargetRef<B, O, F>, SysErrorSink<B>>;
type TriggerDisp<B, O, F> =
  TriggerDispatcher<KvTriggerOutbox<B>, InvokerRef<B, O, F>, SysErrorSink<B>>;

/// Per-core embedded worker/cron runtime driving cron ticks and trigger dispatch independently (`IF15` + `IF116`).
pub struct WorkerdRuntime<
  B: KvStore + Clone + 'static,
  O: ObjStore + Clone + 'static,
  F: WorkerCoreFactory,
> {
  backend: B,
  deploy: Option<WorkerDeployService<B, O>>,
  invoker: Option<Rc<WorkerdInvoker<B, O, F>>>,
  cron: Option<CronSched<B, O, F>>,
  dispatcher: Option<TriggerDisp<B, O, F>>,
  outbox_probe: Option<KvTriggerOutbox<B>>,
}

#[cfg(feature = "role-sql")]
impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static>
  WorkerdRuntime<B, O, SqlCoreFactory<B, O>>
{
  /// Builds one worker+cron runtime bound to `engine`, its KV backend, and `obj`.
  pub fn new(
    engine: Rc<EngineCtx<B>>,
    obj: O,
    memory_budget: u64,
    max_workers: usize,
  ) -> WorkerResult<Self> {
    Self::with_roles(engine, Some(obj), memory_budget, max_workers, true, true)
  }

  /// Builds a SQL-backed runtime enabling cron scheduling and/or worker dispatch independently (`IF15`).
  pub fn with_roles(
    engine: Rc<EngineCtx<B>>,
    obj: Option<O>,
    memory_budget: u64,
    max_workers: usize,
    enable_cron: bool,
    enable_worker: bool,
  ) -> WorkerResult<Self> {
    let backend = engine.backend.clone();
    let owner_node = NodeId::new(engine.node_id.get());
    let factory = if enable_worker {
      let worker_obj = obj.clone().ok_or_else(|| {
        WorkerErr::InvalidState(Box::from(
          "worker runtime requires a configured local or remote ObjStore",
        ))
      })?;
      Some(SqlCoreFactory {
        engine,
        obj: worker_obj,
        memory_budget,
        max_workers,
      })
    } else {
      None
    };
    Self::from_factory(backend, owner_node, obj, factory, enable_cron, enable_worker)
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory>
  WorkerdRuntime<B, O, F>
{
  /// Builds a worker/cron runtime from any [`WorkerCoreFactory`] (`Sql` or `NoSql`) pinned to `owner_node`.
  pub fn from_factory(
    backend: B,
    owner_node: NodeId,
    obj: Option<O>,
    factory: Option<F>,
    enable_cron: bool,
    enable_worker: bool,
  ) -> WorkerResult<Self> {
    let (deploy, invoker, dispatcher, outbox_probe) = if enable_worker {
      let worker_obj = obj.ok_or_else(|| {
        WorkerErr::InvalidState(Box::from(
          "worker runtime requires a configured local or remote ObjStore",
        ))
      })?;
      let core_factory = factory.ok_or_else(|| {
        WorkerErr::InvalidState(Box::from("worker runtime requires a configured core factory"))
      })?;
      let deploy = WorkerDeployService::new(backend.clone(), worker_obj.clone());
      let loader = WorkerDeployService::new(backend.clone(), worker_obj);
      let inv = Rc::new(WorkerdInvoker::new(core_factory, loader)?);
      let outbox = KvTriggerOutbox::new(backend.clone()).with_owner_node(owner_node);
      let disp = TriggerDispatcher::new(
        outbox.clone(),
        InvokerRef(Rc::clone(&inv)),
        SysErrorSink::new(backend.clone()),
      );
      (Some(deploy), Some(inv), Some(disp), Some(outbox))
    } else {
      (None, None, None, None)
    };
    let cron = if enable_cron {
      let cron_store = KvCronStore::new(backend.clone());
      let epoch = backend.epoch().get();
      Some(ShardCronSched::new(
        epoch,
        owner_node,
        cron_store,
        CronTargetRef {
          backend: backend.clone(),
          invoker: invoker.as_ref().map(Rc::clone),
        },
        SysErrorSink::new(backend.clone()),
      ))
    } else {
      None
    };
    Ok(Self {
      backend,
      deploy,
      invoker,
      cron,
      dispatcher,
      outbox_probe,
    })
  }

  /// Parses and persists one worker deploy request.
  pub async fn deploy_json(&self, body: &[u8], now_sec: i64) -> Result<String, String> {
    let Some(deploy) = &self.deploy else {
      return Err(String::from("worker role is disabled on this node"));
    };
    deploy
      .deploy_json(body, now_sec)
      .await
      .map(|manifest| manifest.etag)
  }

  /// Invokes the deployed bundle's `fetch` handler for one tenant module.
  pub async fn call_fetch(
    &self,
    tenant_id: u64,
    module: &str,
    req: WorkerReq,
  ) -> Result<WorkerRes, String> {
    let Some(invoker) = &self.invoker else {
      return Err(String::from("worker role is disabled on this node"));
    };
    let tenant_id = anydb_spi_type::TenantId::new(tenant_id)
      .ok_or_else(|| String::from("invalid tenant_id 0"))?;
    let path = FnPath::parse_single(tenant_id, module, None).map_err(|err| err.to_string())?;
    invoker.fetch(&path, req).await
  }

  /// Invokes the deployed bundle's `trigger` handler for a batch sharing one target `FnPath`.
  pub async fn call_trigger_batch(
    &self,
    path: &FnPath,
    event_li: &[TriggerEvent],
  ) -> Vec<TriggerOutcome> {
    let Some(invoker) = &self.invoker else {
      return retry_batch(
        "WORKER_DISABLED",
        "worker role is disabled on this node",
        event_li.len(),
      );
    };
    invoker.trigger_batch(path, event_li).await
  }

  /// Invokes the deployed bundle's `scheduled` handler for one cron job metadata entry.
  pub async fn call_scheduled(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    let Some(invoker) = &self.invoker else {
      return Err(CronErr::Target(Box::from(
        "worker role is disabled on this node",
      )));
    };
    invoker.scheduled(job, fire_sec).await
  }

  /// Returns full-tenant outbox discovery count observed by this runtime's trigger outbox.
  #[must_use]
  pub fn outbox_full_discovery_cnt(&self) -> u64 {
    self
      .outbox_probe
      .as_ref()
      .map_or(0, KvTriggerOutbox::full_discovery_cnt)
  }

  /// Returns the shared per-store outbox tenant discovery hub, when worker dispatch is enabled.
  #[must_use]
  pub fn outbox_hub(&self) -> Option<OutboxTenantHub> {
    self.outbox_probe.as_ref().map(KvTriggerOutbox::hub)
  }

  /// Returns peak concurrent worker core instances ever alive on this runtime.
  #[must_use]
  pub fn peak_live_core_cnt(&self) -> usize {
    self
      .invoker
      .as_ref()
      .map_or(0, |inv| inv.peak_live_core_cnt.get())
  }

  /// Returns total worker core rebuild/init count and remaining pending host calls.
  #[must_use]
  pub fn core_diag(&self) -> (u64, usize) {
    let Some(inv) = &self.invoker else {
      return (0, 0);
    };
    let pending = match &*inv.core.borrow() {
      CoreSlot::Ready { gate, .. } | CoreSlot::Retiring { gate, .. } => gate.active_cnt(),
      CoreSlot::Busy | CoreSlot::Empty => 0,
    };
    (inv.core_build_cnt.get(), pending)
  }

  /// Runs one cron tick (syncing live shard epoch) and one trigger dispatch pass without cross-stage short-circuiting (`IF116`).
  pub async fn run_once(
    &self,
    now_sec: i64,
    cron_limit: usize,
    trigger_limit: usize,
  ) -> Result<(TickStats, DispatchStats), String> {
    let cron_res = if let Some(cron) = &self.cron {
      let live_epoch = self.backend.epoch().get();
      cron.set_owner_epoch(live_epoch);
      cron
        .tick(now_sec, cron_limit)
        .await
        .map_err(|err| err.to_string())
    } else {
      Ok(TickStats::default())
    };
    let now_ms = u64::try_from(now_sec).unwrap_or(0).saturating_mul(1000);
    let trig_res = if let Some(dispatcher) = &self.dispatcher {
      dispatcher
        .dispatch_once(now_ms, trigger_limit)
        .await
        .map_err(|err| err.to_string())
    } else {
      Ok(DispatchStats::default())
    };
    match (cron_res, trig_res) {
      (Ok(c), Ok(t)) => Ok((c, t)),
      (Err(ce), Ok(_)) => Err(format!("cron tick failed: {ce}")),
      (Ok(_), Err(te)) => Err(format!("trigger dispatch failed: {te}")),
      (Err(ce), Err(te)) => Err(format!(
        "cron tick failed: {ce}; trigger dispatch failed: {te}"
      )),
    }
  }

  async fn handle_deploy(&self, req: DeployReq) -> bool {
    let res = self.deploy_json(&req.body, req.now_sec).await;
    let ok = res.is_ok();
    let reply = match res {
      Ok(etag) => DeployReply::Ok(etag),
      Err(msg) => DeployReply::Err(msg),
    };
    let _ = req.reply.try_send(reply);
    ok
  }

  /// Runs the per-core worker loop until `stop` latches.
  pub async fn run(&self, stop: Shutdown, deploy_rx: Option<DeployRx>) {
    self.run_with_wake(stop, deploy_rx, None).await;
  }

  /// Runs the per-core worker loop, waking promptly on `commit_wake`, due timers, deploy requests, or `stop` (`IF15` + `IF175`).
  pub async fn run_with_wake(
    &self,
    stop: Shutdown,
    mut deploy_rx: Option<DeployRx>,
    commit_wake: Option<Rc<hio_sync::Notify>>,
  ) {
    let mut cron_dirty = self.cron.is_some();
    let mut trigger_dirty = self.dispatcher.is_some();
    let mut next_cron_due_ms: Option<u64> = None;
    let mut next_trigger_due_ms: Option<u64> = None;
    let mut last_epoch = self.backend.epoch();

    loop {
      if stop.hit() {
        break;
      }
      while let Some(rx) = deploy_rx.as_mut() {
        let Ok(req) = rx.try_recv() else {
          break;
        };
        if self.handle_deploy(req).await {
          cron_dirty |= self.cron.is_some();
          trigger_dirty |= self.dispatcher.is_some();
        }
      }

      let now_dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO);
      let now_sec = i64::try_from(now_dur.as_secs()).unwrap_or(i64::MAX);
      let now_ms = u64::try_from(now_dur.as_millis()).unwrap_or(u64::MAX);

      let cur_epoch = self.backend.epoch();
      if cur_epoch != last_epoch {
        last_epoch = cur_epoch;
        cron_dirty |= self.cron.is_some();
        trigger_dirty |= self.dispatcher.is_some();
      }

      if let Some(cron) = &self.cron
        && (cron_dirty || next_cron_due_ms.is_some_and(|due| now_ms >= due))
      {
        cron.set_owner_epoch(cur_epoch.get());
        match cron.tick(now_sec, 16).await {
          Ok(stats) => {
            if stats.succeeded > 0 && self.dispatcher.is_some() {
              trigger_dirty = true;
            }
            match cron.next_wake_ms().await {
              Ok(due_opt) => {
                next_cron_due_ms = due_opt;
                cron_dirty = stats.polled >= 16 && due_opt.is_some_and(|due| due <= now_ms);
              }
              Err(err) => {
                log::debug!("anydbd: worker runtime cron next_wake_ms failed: {err}");
                cron_dirty = false;
                next_cron_due_ms = Some(now_ms.saturating_add(1000));
              }
            }
          }
          Err(err) => {
            log::debug!("anydbd: worker runtime cron tick failed: {err}");
            cron_dirty = false;
            next_cron_due_ms = Some(now_ms.saturating_add(1000));
          }
        }
      }

      if let Some(dispatcher) = &self.dispatcher
        && (trigger_dirty || next_trigger_due_ms.is_some_and(|due| now_ms >= due))
      {
        match dispatcher.dispatch_once(now_ms, 16).await {
          Ok(stats) => match dispatcher.next_due_ms().await {
            Ok(due_opt) => {
              next_trigger_due_ms = due_opt;
              trigger_dirty = stats.polled > 0 && due_opt.is_some_and(|due| due <= now_ms);
            }
            Err(err) => {
              log::debug!("anydbd: worker runtime next_due_ms failed: {err}");
              trigger_dirty = false;
              next_trigger_due_ms = Some(now_ms.saturating_add(200));
            }
          },
          Err(err) => {
            log::debug!("anydbd: worker runtime trigger dispatch failed: {err}");
            trigger_dirty = false;
            next_trigger_due_ms = Some(now_ms.saturating_add(200));
          }
        }
      }

      if cron_dirty || trigger_dirty {
        continue;
      }

      let trigger_wait =
        next_trigger_due_ms.map(|due| Duration::from_millis(due.saturating_sub(now_ms)));
      let cron_wait =
        next_cron_due_ms.map(|due| Duration::from_millis(due.saturating_sub(now_ms)));
      let wait_dur = match (trigger_wait, cron_wait) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
      };

      let deploy_fut = async {
        match deploy_rx.as_mut() {
          Some(rx) => rx.recv().await,
          None => pending().await,
        }
      };
      let wake_fut = async {
        if let Some(wake) = commit_wake.as_ref() {
          wake.notified().await;
        } else {
          pending::<()>().await;
        }
      };
      let timer_fut = async {
        if let Some(dur) = wait_dur {
          sleep(dur).await;
        } else {
          pending::<()>().await;
        }
      };
      match select(stop.wait(), select(deploy_fut, select(wake_fut, timer_fut))).await {
        Either::Left(()) => break,
        Either::Right(Either::Left(Ok(req))) => {
          if self.handle_deploy(req).await {
            cron_dirty |= self.cron.is_some();
            trigger_dirty |= self.dispatcher.is_some();
          }
        }
        Either::Right(Either::Left(Err(_))) => deploy_rx = None,
        Either::Right(Either::Right(Either::Left(()))) => {
          cron_dirty |= self.cron.is_some();
          trigger_dirty |= self.dispatcher.is_some();
          if let Some(probe) = &self.outbox_probe {
            probe.refresh_tenants();
          }
        }
        Either::Right(Either::Right(Either::Right(()))) => {}
      }
    }
  }
}
