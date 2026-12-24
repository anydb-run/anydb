//! Per-core workerd runtime wiring cron ticks and durable trigger dispatch.

use core::{cell::{Cell, RefCell}, mem, slice::from_ref, time::Duration};
use std::{
  rc::Rc,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_cron_sched::{KvCronStore, ShardCronSched, TickStats};
use anydb_net::Shutdown;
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
  DispatchStats, KvTriggerOutbox, SysErrorSink, TriggerDispatcher, WorkerInvoker, outcome_pad,
};
use hio::{Either, select};
use hio_exec::sleep;

use crate::{
  admin::http::{DeployReply, DeployReq, DeployRx},
  server::node::enqueue_cron_worker_fn,
  worker::WorkerdCore,
  worker_deploy::WorkerDeployService,
  worker_host::{HostOpGate, install_next_host_gate},
};

type CoreWithGate<B, O> = (WorkerdCore<B, O>, Rc<HostOpGate>);

enum CoreSlot<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  Ready {
    core: WorkerdCore<B, O>,
    gate: Rc<HostOpGate>,
  },
  Busy,
  Retiring {
    core: WorkerdCore<B, O>,
    gate: Rc<HostOpGate>,
  },
  Empty,
}

struct RetiringSlotGuard<'a, B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  slot: &'a RefCell<CoreSlot<B, O>>,
  core: Option<WorkerdCore<B, O>>,
  gate: Option<Rc<HostOpGate>>,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> Drop
  for RetiringSlotGuard<'_, B, O>
{
  fn drop(&mut self) {
    if let (Some(core), Some(gate)) = (self.core.take(), self.gate.take()) {
      *self.slot.borrow_mut() = CoreSlot::Retiring { core, gate };
    }
  }
}

/// Restores `CoreSlot::Busy` back to `CoreSlot::Empty` if rebuilding fails or is cancelled.
struct EmptySlotGuard<'a, B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  slot: &'a RefCell<CoreSlot<B, O>>,
  armed: bool,
}

impl<'a, B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> EmptySlotGuard<'a, B, O> {
  fn new(slot: &'a RefCell<CoreSlot<B, O>>) -> Self {
    Self { slot, armed: true }
  }

  fn disarm(&mut self) {
    self.armed = false;
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> Drop
  for EmptySlotGuard<'_, B, O>
{
  fn drop(&mut self) {
    if self.armed {
      let mut slot = self.slot.borrow_mut();
      if matches!(*slot, CoreSlot::Busy) {
        *slot = CoreSlot::Empty;
      }
    }
  }
}

struct CoreGuard<'a, B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  invoker: &'a WorkerdInvoker<B, O>,
  core: Option<WorkerdCore<B, O>>,
  gate: Option<Rc<HostOpGate>>,
  armed: bool,
}

impl<'a, B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> CoreGuard<'a, B, O> {
  fn new(
    invoker: &'a WorkerdInvoker<B, O>,
    core: WorkerdCore<B, O>,
    gate: Rc<HostOpGate>,
  ) -> Self {
    Self {
      invoker,
      core: Some(core),
      gate: Some(gate),
      armed: false,
    }
  }

  fn core_mut(&mut self) -> Option<&mut WorkerdCore<B, O>> {
    self.core.as_mut()
  }

  fn arm(&mut self) {
    self.armed = true;
  }

  fn disarm(&mut self) {
    self.armed = false;
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> Drop for CoreGuard<'_, B, O> {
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

/// Per-core invoker owning one workerd core and resolving bundles from KV + ObjStore.
struct WorkerdInvoker<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  engine: Rc<EngineCtx<B>>,
  obj: O,
  memory_budget: u64,
  max_workers: usize,
  core: RefCell<CoreSlot<B, O>>,
  loader: WorkerDeployService<B, O>,
  core_build_cnt: Cell<u64>,
  peak_live_core_cnt: Cell<usize>,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> WorkerdInvoker<B, O> {
  fn new(
    engine: Rc<EngineCtx<B>>,
    obj: O,
    memory_budget: u64,
    max_workers: usize,
    loader: WorkerDeployService<B, O>,
  ) -> WorkerResult<Self> {
    let gate = Rc::new(HostOpGate::default());
    install_next_host_gate(Rc::clone(&gate));
    let core = WorkerdCore::new(
      Rc::clone(&engine),
      obj.clone(),
      &[],
      &[],
      memory_budget,
      max_workers,
    )?;
    Ok(Self {
      engine,
      obj,
      memory_budget,
      max_workers,
      core: RefCell::new(CoreSlot::Ready { core, gate }),
      loader,
      core_build_cnt: Cell::new(1),
      peak_live_core_cnt: Cell::new(1),
    })
  }

  fn build_core(&self) -> WorkerResult<CoreWithGate<B, O>> {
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
    self.core_build_cnt.set(self.core_build_cnt.get().saturating_add(1));
    self.peak_live_core_cnt.set(self.peak_live_core_cnt.get().max(1));
    Ok((core, gate))
  }

  async fn borrow_core(&self) -> Result<CoreGuard<'_, B, O>, String> {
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
      Err(msg) => {
        return vec![
          TriggerOutcome::Retry {
            code: Box::from("BUNDLE_LOAD_FAILED"),
            msg: msg.into(),
          };
          event_li.len()
        ];
      }
    };
    let Ok(mut guard) = self.borrow_core().await else {
      return vec![
        TriggerOutcome::Retry {
          code: Box::from("ENGINE_BUSY"),
          msg: Box::from("worker core unavailable"),
        };
        event_li.len()
      ];
    };
    let Some(core) = guard.core_mut() else {
      return vec![
        TriggerOutcome::Retry {
          code: Box::from("ENGINE_BUSY"),
          msg: Box::from("worker core unavailable"),
        };
        event_li.len()
      ];
    };
    if let Err(err) = core.prepare_bundle(&bundle) {
      return vec![
        TriggerOutcome::Retry {
          code: Box::from("BINDING_FAILED"),
          msg: err.to_string().into(),
        };
        event_li.len()
      ];
    }
    guard.arm();
    let res = match guard.core_mut() {
      Some(core) => core.call_trigger_batch(&bundle, event_li).await,
      None => Err(WorkerErr::InvalidState(Box::from("worker core missing"))),
    };
    guard.disarm();
    match res {
      Ok(outcome_li) => outcome_pad(outcome_li, event_li.len()),
      Err(err) => vec![
        TriggerOutcome::Retry {
          code: Box::from("ENGINE_ERROR"),
          msg: err.to_string().into(),
        };
        event_li.len()
      ],
    }
  }

  async fn fetch(&self, path: &FnPath, req: WorkerReq) -> Result<WorkerRes, String> {
    let bundle = self.resolve_bundle(path).await?;
    let mut guard = self.borrow_core().await?;
    if let Some(core) = guard.core_mut() {
      core.prepare_bundle(&bundle).map_err(|err| err.to_string())?;
    }
    guard.arm();
    let res = match guard.core_mut() {
      Some(core) => core.call_fetch(&bundle, req).await,
      None => Err(WorkerErr::InvalidState(Box::from("worker core missing"))),
    };
    guard.disarm();
    res.map_err(|err| err.to_string())
  }

  async fn scheduled(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    let CronAction::WorkerFn { target, payload } = &job.action else {
      return Err(CronErr::InvalidExpr(Box::from(
        "db cron action unsupported in worker runtime",
      )));
    };
    let (module_part, version) = match target.rsplit_once('@') {
      Some((m, v)) if !v.is_empty() => (m, Some(v)),
      _ => (target.as_ref(), None),
    };
    let module_name = module_part.strip_suffix("/__scheduled").unwrap_or(module_part);
    let path = FnPath::parse_single(job.tenant_id, module_name, version)
      .map_err(|err| CronErr::InvalidExpr(err.to_string().into()))?;
    let bundle = self
      .resolve_bundle(&path)
      .await
      .map_err(|msg| CronErr::Target(msg.into()))?;
    let mut guard = self
      .borrow_core()
      .await
      .map_err(|msg| CronErr::Target(msg.into()))?;
    if let Some(core) = guard.core_mut() {
      core
        .prepare_bundle(&bundle)
        .map_err(|err| CronErr::Target(err.to_string().into()))?;
    }
    let event = ScheduledEvent {
      cron: job.expr.clone(),
      scheduled_time_ms: u64::try_from(fire_sec).unwrap_or(0).saturating_mul(1000),
      payload: payload.clone(),
    };
    guard.arm();
    let res = match guard.core_mut() {
      Some(core) => core.call_scheduled(&bundle, &event).await,
      None => Err(WorkerErr::InvalidState(Box::from("worker core missing"))),
    };
    guard.disarm();
    res.map_err(|err| CronErr::Target(err.to_string().into()))
  }
}

struct InvokerRef<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static>(
  Rc<WorkerdInvoker<B, O>>,
);

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> Clone for InvokerRef<B, O> {
  fn clone(&self) -> Self {
    Self(Rc::clone(&self.0))
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> WorkerInvoker
  for InvokerRef<B, O>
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

struct CronTargetRef<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  backend: B,
  invoker: Option<Rc<WorkerdInvoker<B, O>>>,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> Clone for CronTargetRef<B, O> {
  fn clone(&self) -> Self {
    Self {
      backend: self.backend.clone(),
      invoker: self.invoker.as_ref().map(Rc::clone),
    }
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> CronTarget
  for CronTargetRef<B, O>
{
  async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    match &self.invoker {
      Some(invoker) => invoker.scheduled(job, fire_sec).await,
      None => enqueue_cron_worker_fn(&self.backend, job, fire_sec).await,
    }
  }
}

type CronSched<B, O> = ShardCronSched<KvCronStore<B>, CronTargetRef<B, O>, SysErrorSink<B>>;
type TriggerDisp<B, O> = TriggerDispatcher<KvTriggerOutbox<B>, InvokerRef<B, O>, SysErrorSink<B>>;

/// Per-core embedded worker/cron runtime driving cron ticks and trigger dispatch independently (`IF15` + `IF116`).
pub struct WorkerdRuntime<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  backend: B,
  deploy: Option<WorkerDeployService<B, O>>,
  invoker: Option<Rc<WorkerdInvoker<B, O>>>,
  cron: Option<CronSched<B, O>>,
  dispatcher: Option<TriggerDisp<B, O>>,
  outbox_probe: Option<KvTriggerOutbox<B>>,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> WorkerdRuntime<B, O> {
  /// Builds one worker+cron runtime bound to `engine`, its KV backend, and `obj`.
  pub fn new(
    engine: Rc<EngineCtx<B>>,
    obj: O,
    memory_budget: u64,
    max_workers: usize,
  ) -> WorkerResult<Self> {
    Self::with_roles(engine, Some(obj), memory_budget, max_workers, true, true)
  }

  /// Builds a runtime enabling cron scheduling and/or worker dispatch independently (`IF15`).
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
    let (deploy, invoker, dispatcher, outbox_probe) = if enable_worker {
      let worker_obj = obj.ok_or_else(|| {
        WorkerErr::InvalidState(Box::from(
          "worker runtime requires a configured local or remote ObjStore",
        ))
      })?;
      let deploy = WorkerDeployService::new(backend.clone(), worker_obj.clone());
      let loader = WorkerDeployService::new(backend.clone(), worker_obj.clone());
      let inv = Rc::new(WorkerdInvoker::new(
        engine,
        worker_obj,
        memory_budget,
        max_workers,
        loader,
      )?);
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
    deploy.deploy_json(body, now_sec).await.map(|manifest| manifest.etag)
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
      return vec![
        TriggerOutcome::Retry {
          code: Box::from("WORKER_DISABLED"),
          msg: Box::from("worker role is disabled on this node"),
        };
        event_li.len()
      ];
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

  /// Returns peak concurrent `WorkerdCore` instances ever alive on this runtime.
  #[must_use]
  pub fn peak_live_core_cnt(&self) -> usize {
    self
      .invoker
      .as_ref()
      .map_or(0, |inv| inv.peak_live_core_cnt.get())
  }

  /// Returns total `WorkerdCore` rebuild/init count and remaining pending host calls.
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
      cron.tick(now_sec, cron_limit).await.map_err(|err| err.to_string())
    } else {
      Ok(TickStats::default())
    };
    let now_ms = u64::try_from(now_sec).unwrap_or(0).saturating_mul(1000);
    let trig_res = if let Some(dispatcher) = &self.dispatcher {
      dispatcher.dispatch_once(now_ms, trigger_limit).await.map_err(|err| err.to_string())
    } else {
      Ok(DispatchStats::default())
    };
    match (cron_res, trig_res) {
      (Ok(c), Ok(t)) => Ok((c, t)),
      (Err(ce), Ok(_)) => Err(format!("cron tick failed: {ce}")),
      (Ok(_), Err(te)) => Err(format!("trigger dispatch failed: {te}")),
      (Err(ce), Err(te)) => Err(format!("cron tick failed: {ce}; trigger dispatch failed: {te}")),
    }
  }

  async fn handle_deploy(&self, req: DeployReq) {
    let res = self.deploy_json(&req.body, req.now_sec).await;
    let reply = match res {
      Ok(etag) => DeployReply::Ok(etag),
      Err(msg) => DeployReply::Err(msg),
    };
    let _ = req.reply.try_send(reply);
  }

  /// Runs the per-core worker loop until `stop` latches.
  pub async fn run(&self, stop: Shutdown, deploy_rx: Option<DeployRx>) {
    self.run_with_wake(stop, deploy_rx, None).await;
  }

  /// Runs the per-core worker loop, waking promptly on `commit_wake`, due timers, or `stop` (`IF15` + `IF175`).
  pub async fn run_with_wake(
    &self,
    stop: Shutdown,
    mut deploy_rx: Option<DeployRx>,
    commit_wake: Option<Rc<hio_sync::Notify>>,
  ) {
    let cron_interval = Duration::from_secs(1);
    let mut trigger_dirty = self.dispatcher.is_some();
    let mut next_trigger_due_ms: Option<u64> = None;
    let mut last_epoch = self.backend.epoch();
    let mut next_cron_at = self.cron.as_ref().map(|_| Instant::now());

    loop {
      if stop.hit() {
        break;
      }
      let now_dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO);
      let now_sec = i64::try_from(now_dur.as_secs()).unwrap_or(i64::MAX);
      let now_ms = u64::try_from(now_dur.as_millis()).unwrap_or(u64::MAX);

      let cur_epoch = self.backend.epoch();
      if cur_epoch != last_epoch {
        last_epoch = cur_epoch;
        if self.dispatcher.is_some() {
          trigger_dirty = true;
        }
      }

      if let (Some(cron), Some(cron_at)) = (&self.cron, next_cron_at)
        && Instant::now() >= cron_at
      {
        cron.set_owner_epoch(cur_epoch.get());
        match cron.tick(now_sec, 16).await {
          Ok(stats) => {
            if stats.succeeded > 0 && self.dispatcher.is_some() {
              trigger_dirty = true;
            }
          }
          Err(err) => log::debug!("anydbd: worker runtime cron tick failed: {err}"),
        }
        next_cron_at = Some(Instant::now() + cron_interval);
      }

      if let Some(dispatcher) = &self.dispatcher
        && (trigger_dirty || next_trigger_due_ms.is_some_and(|due| now_ms >= due))
      {
        match dispatcher.dispatch_once(now_ms, 16).await {
          Ok(stats) => match dispatcher.next_due_ms().await {
            Ok(due_opt) => {
              next_trigger_due_ms = due_opt;
              trigger_dirty =
                stats.polled > 0 && due_opt.is_some_and(|due| due <= now_ms);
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

      if trigger_dirty {
        if let Some(rx) = deploy_rx.as_mut()
          && let Ok(req) = rx.try_recv()
        {
          self.handle_deploy(req).await;
        }
        continue;
      }

      let trigger_wait =
        next_trigger_due_ms.map(|due| Duration::from_millis(due.saturating_sub(now_ms)));
      let cron_wait =
        next_cron_at.map(|at| at.saturating_duration_since(Instant::now()));
      let wait_dur = match (trigger_wait, cron_wait) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
      };

      match (deploy_rx.as_mut(), commit_wake.as_ref(), wait_dur) {
        (Some(rx), Some(wake), Some(dur)) => {
          match select(stop.wait(), select(rx.recv(), select(wake.notified(), sleep(dur)))).await {
            Either::Left(()) => break,
            Either::Right(Either::Left(Ok(req))) => self.handle_deploy(req).await,
            Either::Right(Either::Left(Err(_))) => deploy_rx = None,
            Either::Right(Either::Right(Either::Left(()))) => trigger_dirty = true,
            Either::Right(Either::Right(Either::Right(()))) => {}
          }
        }
        (Some(rx), Some(wake), None) => {
          match select(stop.wait(), select(rx.recv(), wake.notified())).await {
            Either::Left(()) => break,
            Either::Right(Either::Left(Ok(req))) => self.handle_deploy(req).await,
            Either::Right(Either::Left(Err(_))) => deploy_rx = None,
            Either::Right(Either::Right(())) => trigger_dirty = true,
          }
        }
        (Some(rx), None, Some(dur)) => {
          match select(stop.wait(), select(rx.recv(), sleep(dur))).await {
            Either::Left(()) => break,
            Either::Right(Either::Left(Ok(req))) => self.handle_deploy(req).await,
            Either::Right(Either::Left(Err(_))) => deploy_rx = None,
            Either::Right(Either::Right(())) => {}
          }
        }
        (Some(rx), None, None) => match select(stop.wait(), rx.recv()).await {
          Either::Left(()) => break,
          Either::Right(Ok(req)) => self.handle_deploy(req).await,
          Either::Right(Err(_)) => deploy_rx = None,
        },
        (None, Some(wake), Some(dur)) => {
          match select(stop.wait(), select(wake.notified(), sleep(dur))).await {
            Either::Left(()) => break,
            Either::Right(Either::Left(())) => trigger_dirty = true,
            Either::Right(Either::Right(())) => {}
          }
        }
        (None, Some(wake), None) => match select(stop.wait(), wake.notified()).await {
          Either::Left(()) => break,
          Either::Right(()) => trigger_dirty = true,
        },
        (None, None, Some(dur)) => match select(stop.wait(), sleep(dur)).await {
          Either::Left(()) => break,
          Either::Right(()) => {}
        },
        (None, None, None) => {
          stop.wait().await;
          break;
        }
      }
    }
  }
}
