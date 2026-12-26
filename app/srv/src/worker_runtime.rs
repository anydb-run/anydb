//! Per-core workerd runtime wiring cron ticks and durable trigger dispatch.

use core::{
  cell::{Cell, RefCell},
  fmt::Display,
  future::{Future, pending},
  mem,
  slice::from_ref,
  time::Duration,
};
use std::{
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cron_sched::{KvCronStore, ShardCronSched, TickStats};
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
use crate::worker::WorkerdCore;
use crate::{
  admin::http::{DeployReply, DeployReq, DeployRx},
  worker_deploy::WorkerDeployService,
  worker_host::HostOpGate,
};

/// In-flight host operation gate used to drain cancelled cores before rebuild.
pub trait CoreOpGate {
  /// Returns the count of currently active async host operations.
  fn active_cnt(&self) -> usize;
  /// Waits until all in-flight host operations on this core have dropped.
  fn wait_idle(&self) -> impl Future<Output = ()>;
}

impl CoreOpGate for HostOpGate {
  fn active_cnt(&self) -> usize {
    HostOpGate::active_cnt(self)
  }
  async fn wait_idle(&self) {
    HostOpGate::wait_idle(self).await;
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

enum CoreSlot<F: WorkerCoreFactory> {
  Ready { core: F::Core, gate: Rc<F::Gate> },
  Busy,
  Retiring { core: F::Core, gate: Rc<F::Gate> },
  Empty,
}

#[derive(Clone, Copy)]
enum SlotMode {
  Ready,
  Armed,
  Retire,
  Empty,
}

struct SlotGuard<'a, F: WorkerCoreFactory> {
  slot: &'a RefCell<CoreSlot<F>>,
  core: Option<F::Core>,
  gate: Option<Rc<F::Gate>>,
  mode: SlotMode,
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

fn retry_batch(code: &str, msg: impl Into<Box<str>>, len: usize) -> Vec<TriggerOutcome> {
  vec![
    TriggerOutcome::Retry {
      code: Box::from(code),
      msg: msg.into(),
    };
    len
  ]
}

fn disabled_err() -> String {
  String::from("worker role is disabled on this node")
}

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
  async fn borrow_core(&self) -> Result<SlotGuard<'_, F>, String> {
    let slot = mem::replace(&mut *self.core.borrow_mut(), CoreSlot::Busy);
    let mut guard = match slot {
      CoreSlot::Ready { core, gate } => {
        return Ok(SlotGuard {
          slot: &self.core,
          core: Some(core),
          gate: Some(gate),
          mode: SlotMode::Ready,
        });
      }
      CoreSlot::Busy => return Err(String::from("worker core unavailable")),
      CoreSlot::Empty => SlotGuard {
        slot: &self.core,
        core: None,
        gate: None,
        mode: SlotMode::Empty,
      },
      CoreSlot::Retiring { core, gate } => {
        let mut retiring = SlotGuard {
          slot: &self.core,
          core: Some(core),
          gate: Some(Rc::clone(&gate)),
          mode: SlotMode::Retire,
        };
        gate.wait_idle().await;
        drop(retiring.core.take());
        drop(retiring.gate.take());
        retiring.mode = SlotMode::Empty;
        retiring
      }
    };
    let (core, gate) = self.factory.build().map_err(|err| err.to_string())?;
    self
      .core_build_cnt
      .set(self.core_build_cnt.get().saturating_add(1));
    self
      .peak_live_core_cnt
      .set(self.peak_live_core_cnt.get().max(1));
    guard.core = Some(core);
    guard.gate = Some(gate);
    guard.mode = SlotMode::Ready;
    Ok(guard)
  }

  async fn prepare_guard(
    &self,
    path: &FnPath,
  ) -> Result<(WorkerBundle, SlotGuard<'_, F>), (&'static str, String)> {
    let pinned = if path.version.is_some() {
      path.clone()
    } else {
      let m = self
        .loader
        .load_current(path.tenant_id.get(), &path.module)
        .await
        .map_err(|e| ("BUNDLE_LOAD_FAILED", e))?
        .ok_or_else(|| {
          (
            "BUNDLE_LOAD_FAILED",
            String::from("worker bundle is not deployed"),
          )
        })?;
      let mut next = path.clone();
      next.version = Some(m.etag_str().into_boxed_str());
      next
    };
    let bundle = self
      .loader
      .load_bundle(&pinned)
      .await
      .map_err(|e| ("BUNDLE_LOAD_FAILED", e.to_string()))?;
    let mut guard = self.borrow_core().await.map_err(|e| ("ENGINE_BUSY", e))?;
    if let Some(core) = guard.core.as_mut() {
      core
        .prepare_bundle(&bundle)
        .map_err(|err| ("BINDING_FAILED", err.to_string()))?;
    }
    guard.mode = SlotMode::Armed;
    Ok((bundle, guard))
  }

  async fn trigger_batch(&self, path: &FnPath, event_li: &[TriggerEvent]) -> Vec<TriggerOutcome> {
    let (bundle, mut guard) = match self.prepare_guard(path).await {
      Ok(pair) => pair,
      Err((code, msg)) => return retry_batch(code, msg, event_li.len()),
    };
    let res = match guard.core.as_mut() {
      Some(core) => core.call_trigger_batch(&bundle, event_li).await,
      None => Err(WorkerErr::InvalidState(Box::from("worker core missing"))),
    };
    guard.mode = SlotMode::Ready;
    match res {
      Ok(out_li) => outcome_pad(out_li, event_li.len()),
      Err(err) => retry_batch("ENGINE_ERROR", err.to_string(), event_li.len()),
    }
  }

  async fn fetch(&self, path: &FnPath, req: WorkerReq) -> Result<WorkerRes, String> {
    let (bundle, mut guard) = self.prepare_guard(path).await.map_err(|(_, e)| e)?;
    let res = match guard.core.as_mut() {
      Some(core) => core.call_fetch(&bundle, req).await,
      None => Err(WorkerErr::InvalidState(Box::from("worker core missing"))),
    };
    guard.mode = SlotMode::Ready;
    res.map_err(|err| err.to_string())
  }

  async fn scheduled(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    let CronAction::WorkerFn { target, payload } = &job.action else {
      return Err(CronErr::InvalidExpr(Box::from(
        "db cron action unsupported in worker runtime",
      )));
    };
    let (module_part, ver) = match target.rsplit_once('@') {
      Some((m, v)) if !v.is_empty() => (m, Some(v)),
      _ => (target.as_ref(), None),
    };
    let module = module_part
      .strip_suffix("/__scheduled")
      .unwrap_or(module_part);
    let path = FnPath::parse_single(job.tenant_id, module, ver)
      .map_err(|err| CronErr::InvalidExpr(err.to_string().into()))?;
    let (bundle, mut guard) = self
      .prepare_guard(&path)
      .await
      .map_err(|(_, m)| CronErr::Target(m.into()))?;
    let event = ScheduledEvent {
      cron: job.expr.clone(),
      scheduled_time_ms: u64::try_from(fire_sec).unwrap_or(0).saturating_mul(1000),
      payload: payload.clone(),
    };
    let res = match guard.core.as_mut() {
      Some(core) => core.call_scheduled(&bundle, &event).await,
      None => Err(WorkerErr::InvalidState(Box::from("worker core missing"))),
    };
    guard.mode = SlotMode::Ready;
    res.map_err(|err| CronErr::Target(err.to_string().into()))
  }
}

fn err_state(msg: &str) -> WorkerErr {
  WorkerErr::InvalidState(Box::from(msg))
}

type SharedInvoker<B, O, F> = Option<Rc<WorkerdInvoker<B, O, F>>>;

struct RuntimeRef<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory>(
  B,
  SharedInvoker<B, O, F>,
);

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory> Clone
  for RuntimeRef<B, O, F>
{
  fn clone(&self) -> Self {
    Self(self.0.clone(), self.1.as_ref().map(Rc::clone))
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory>
  WorkerInvoker for RuntimeRef<B, O, F>
{
  async fn invoke_trigger(&self, path: &FnPath, event: &TriggerEvent) -> TriggerOutcome {
    self
      .invoke_trigger_batch(path, from_ref(event))
      .await
      .remove(0)
  }
  async fn invoke_trigger_batch(
    &self,
    path: &FnPath,
    event_li: &[TriggerEvent],
  ) -> Vec<TriggerOutcome> {
    match &self.1 {
      Some(inv) => inv.trigger_batch(path, event_li).await,
      None => retry_batch("WORKER_DISABLED", "worker role disabled", event_li.len()),
    }
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory> CronTarget
  for RuntimeRef<B, O, F>
{
  async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    match &self.1 {
      Some(inv) => inv.scheduled(job, fire_sec).await,
      #[cfg(any(
        feature = "role-cron",
        all(feature = "role-sql", feature = "worker_workerd")
      ))]
      None => crate::server::node::enqueue_cron_worker_fn(&self.0, job, fire_sec).await,
      #[cfg(not(any(
        feature = "role-cron",
        all(feature = "role-sql", feature = "worker_workerd")
      )))]
      None => {
        let _ = (&self.0, job, fire_sec);
        Err(CronErr::Target(Box::from(
          "cron enqueue requires role-cron or role-sql",
        )))
      }
    }
  }
}

type CronSched<B, O, F> = ShardCronSched<KvCronStore<B>, RuntimeRef<B, O, F>, SysErrorSink<B>>;
type TriggerDisp<B, O, F> =
  TriggerDispatcher<KvTriggerOutbox<B>, RuntimeRef<B, O, F>, SysErrorSink<B>>;

/// Per-core embedded worker/cron runtime driving cron ticks and trigger dispatch independently (`IF15` + `IF116`).
pub struct WorkerdRuntime<
  B: KvStore + Clone + 'static,
  O: ObjStore + Clone + 'static,
  F: WorkerCoreFactory,
> {
  backend: B,
  invoker: SharedInvoker<B, O, F>,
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
    let factory = enable_worker
      .then(|| {
        obj.clone().map(|worker_obj| SqlCoreFactory {
          engine,
          obj: worker_obj,
          memory_budget,
          max_workers,
        })
      })
      .flatten();
    Self::from_factory(
      backend,
      owner_node,
      obj,
      factory,
      enable_cron,
      enable_worker,
    )
  }
}

fn retry_due(err: impl Display, now_ms: u64, delay_ms: u64) -> (bool, Option<u64>) {
  log::debug!("anydbd: worker runtime poll failed: {err}");
  (false, Some(now_ms.saturating_add(delay_ms)))
}

async fn wait_wake(wake: Option<&hio_sync::Notify>) {
  match wake {
    Some(n) => n.notified().await,
    None => pending().await,
  }
}

async fn wait_timer(dur: Option<Duration>) {
  match dur {
    Some(d) => sleep(d).await,
    None => pending().await,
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
    let (invoker, dispatcher, outbox_probe) = if enable_worker {
      let worker_obj = obj.ok_or_else(|| err_state("worker runtime requires ObjStore"))?;
      let core_factory =
        factory.ok_or_else(|| err_state("worker runtime requires core factory"))?;
      let (core, gate) = core_factory.build()?;
      let inv = Rc::new(WorkerdInvoker {
        factory: core_factory,
        core: RefCell::new(CoreSlot::Ready { core, gate }),
        loader: WorkerDeployService::new(backend.clone(), worker_obj),
        core_build_cnt: Cell::new(1),
        peak_live_core_cnt: Cell::new(1),
      });
      let outbox = KvTriggerOutbox::new(backend.clone()).with_owner_node(owner_node);
      let target = RuntimeRef(backend.clone(), Some(Rc::clone(&inv)));
      let disp = TriggerDispatcher::new(outbox.clone(), target, SysErrorSink::new(backend.clone()));
      (Some(inv), Some(disp), Some(outbox))
    } else {
      (None, None, None)
    };
    let cron = enable_cron.then(|| {
      let target = RuntimeRef(backend.clone(), invoker.as_ref().map(Rc::clone));
      ShardCronSched::new(
        backend.epoch().get(),
        owner_node,
        KvCronStore::new(backend.clone()),
        target,
        SysErrorSink::new(backend.clone()),
      )
    });
    Ok(Self {
      backend,
      invoker,
      cron,
      dispatcher,
      outbox_probe,
    })
  }

  /// Parses and persists one worker deploy request.
  pub async fn deploy_json(&self, body: &[u8], now_sec: i64) -> Result<String, String> {
    let inv = self.invoker.as_ref().ok_or_else(disabled_err)?;
    inv
      .loader
      .deploy_json(body, now_sec)
      .await
      .map(|m| m.etag_str())
  }

  /// Invokes the deployed bundle's `fetch` handler for one tenant module.
  pub async fn call_fetch(
    &self,
    tenant_id: u64,
    module: &str,
    req: WorkerReq,
  ) -> Result<WorkerRes, String> {
    let inv = self.invoker.as_ref().ok_or_else(disabled_err)?;
    let tid = anydb_spi_type::TenantId::new(tenant_id)
      .ok_or_else(|| String::from("invalid tenant_id 0"))?;
    let path = FnPath::parse_single(tid, module, None).map_err(|err| err.to_string())?;
    inv.fetch(&path, req).await
  }

  /// Invokes the deployed bundle's `trigger` handler for a batch sharing one target `FnPath`.
  pub async fn call_trigger_batch(
    &self,
    path: &FnPath,
    event_li: &[TriggerEvent],
  ) -> Vec<TriggerOutcome> {
    match &self.invoker {
      Some(inv) => inv.trigger_batch(path, event_li).await,
      None => retry_batch(
        "WORKER_DISABLED",
        "worker role is disabled on this node",
        event_li.len(),
      ),
    }
  }

  /// Invokes the deployed bundle's `scheduled` handler for one cron job metadata entry.
  pub async fn call_scheduled(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    match &self.invoker {
      Some(inv) => inv.scheduled(job, fire_sec).await,
      None => Err(CronErr::Target(Box::from(
        "worker role is disabled on this node",
      ))),
    }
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
    let cron_res = match &self.cron {
      Some(c) => {
        c.set_owner_epoch(self.backend.epoch().get());
        c.tick(now_sec, cron_limit).await.map_err(|e| e.to_string())
      }
      None => Ok(TickStats::default()),
    };
    let now_ms = u64::try_from(now_sec).unwrap_or(0).saturating_mul(1000);
    let trig_res = match &self.dispatcher {
      Some(d) => d
        .dispatch_once(now_ms, trigger_limit)
        .await
        .map_err(|e| e.to_string()),
      None => Ok(DispatchStats::default()),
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
    let has_cron = self.cron.is_some();
    let has_trig = self.dispatcher.is_some();
    let (mut cron_dirty, mut trig_dirty) = (has_cron, has_trig);
    let (mut next_cron, mut next_trig) = (None::<u64>, None::<u64>);
    let mut last_epoch = self.backend.epoch();

    loop {
      if stop.hit() {
        break;
      }
      while let Some(rx) = deploy_rx.as_mut() {
        let Ok(req) = rx.try_recv() else { break };
        if self.handle_deploy(req).await {
          cron_dirty |= has_cron;
          trig_dirty |= has_trig;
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
        cron_dirty |= has_cron;
        trig_dirty |= has_trig;
      }
      if let Some(cron) = &self.cron
        && (cron_dirty || next_cron.is_some_and(|d| now_ms >= d))
      {
        cron.set_owner_epoch(cur_epoch.get());
        (cron_dirty, next_cron) = match cron.tick(now_sec, 16).await {
          Ok(tk) => {
            trig_dirty |= tk.succeeded > 0 && has_trig;
            cron.next_wake_ms().await.map_or_else(
              |e| retry_due(e, now_ms, 1000),
              |d| (tk.polled >= 16 && d.is_some_and(|t| t <= now_ms), d),
            )
          }
          Err(e) => retry_due(e, now_ms, 1000),
        };
      }
      if let Some(d) = &self.dispatcher
        && (trig_dirty || next_trig.is_some_and(|t| now_ms >= t))
      {
        (trig_dirty, next_trig) = match d.dispatch_once(now_ms, 16).await {
          Ok(ds) => d.next_due_ms().await.map_or_else(
            |e| retry_due(e, now_ms, 200),
            |due| (ds.polled > 0 && due.is_some_and(|t| t <= now_ms), due),
          ),
          Err(e) => retry_due(e, now_ms, 200),
        };
      }
      if cron_dirty || trig_dirty {
        continue;
      }
      let wait_dur = [next_trig, next_cron]
        .into_iter()
        .flatten()
        .min()
        .map(|due| Duration::from_millis(due.saturating_sub(now_ms)));
      let deploy_fut = async {
        match deploy_rx.as_mut() {
          Some(rx) => rx.recv().await,
          None => pending().await,
        }
      };
      match select(
        stop.wait(),
        select(
          deploy_fut,
          select(wait_wake(commit_wake.as_deref()), wait_timer(wait_dur)),
        ),
      )
      .await
      {
        Either::Left(()) => break,
        Either::Right(Either::Left(Ok(req))) => {
          if self.handle_deploy(req).await {
            cron_dirty |= has_cron;
            trig_dirty |= has_trig;
          }
        }
        Either::Right(Either::Left(Err(_))) => deploy_rx = None,
        Either::Right(Either::Right(Either::Left(()))) => {
          cron_dirty |= has_cron;
          trig_dirty |= has_trig;
          if let Some(probe) = &self.outbox_probe {
            probe.refresh_tenants();
          }
        }
        Either::Right(Either::Right(Either::Right(()))) => {}
      }
    }
  }
}
