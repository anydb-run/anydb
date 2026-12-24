//! Per-core workerd runtime wiring cron ticks and durable trigger dispatch.

use core::{cell::RefCell, slice::from_ref, time::Duration};
use std::{
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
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
};

/// Per-core invoker owning one workerd core and resolving bundles from KV + ObjStore.
struct WorkerdInvoker<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  core: RefCell<Option<WorkerdCore<B, O>>>,
  loader: WorkerDeployService<B, O>,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> WorkerdInvoker<B, O> {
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
    let Some(mut core) = self.core.borrow_mut().take() else {
      return vec![
        TriggerOutcome::Retry {
          code: Box::from("ENGINE_BUSY"),
          msg: Box::from("worker core unavailable"),
        };
        event_li.len()
      ];
    };
    if let Err(err) = core.prepare_bundle(&bundle) {
      *self.core.borrow_mut() = Some(core);
      return vec![
        TriggerOutcome::Retry {
          code: Box::from("BINDING_FAILED"),
          msg: err.to_string().into(),
        };
        event_li.len()
      ];
    }
    let res = core.call_trigger_batch(&bundle, event_li).await;
    *self.core.borrow_mut() = Some(core);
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
    let Some(mut core) = self.core.borrow_mut().take() else {
      return Err(String::from("worker core unavailable"));
    };
    if let Err(err) = core.prepare_bundle(&bundle) {
      *self.core.borrow_mut() = Some(core);
      return Err(err.to_string());
    }
    let res = core.call_fetch(&bundle, req).await;
    *self.core.borrow_mut() = Some(core);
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
    let Some(mut core) = self.core.borrow_mut().take() else {
      return Err(CronErr::Target(Box::from("worker core unavailable")));
    };
    if let Err(err) = core.prepare_bundle(&bundle) {
      *self.core.borrow_mut() = Some(core);
      return Err(CronErr::Target(err.to_string().into()));
    }
    let event = ScheduledEvent {
      cron: job.expr.clone(),
      scheduled_time_ms: u64::try_from(fire_sec).unwrap_or(0).saturating_mul(1000),
      payload: payload.clone(),
    };
    let res = core.call_scheduled(&bundle, &event).await;
    *self.core.borrow_mut() = Some(core);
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
    let (deploy, invoker, dispatcher) = if enable_worker {
      let worker_obj = obj.ok_or_else(|| {
        WorkerErr::InvalidState(Box::from(
          "worker runtime requires a configured local or remote ObjStore",
        ))
      })?;
      let deploy = WorkerDeployService::new(backend.clone(), worker_obj.clone());
      let core = WorkerdCore::new(engine, worker_obj.clone(), &[], &[], memory_budget, max_workers)?;
      let inv = Rc::new(WorkerdInvoker {
        core: RefCell::new(Some(core)),
        loader: WorkerDeployService::new(backend.clone(), worker_obj),
      });
      let disp = TriggerDispatcher::new(
        KvTriggerOutbox::new(backend.clone()),
        InvokerRef(Rc::clone(&inv)),
        SysErrorSink::new(backend.clone()),
      );
      (Some(deploy), Some(inv), Some(disp))
    } else {
      (None, None, None)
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

  /// Runs the per-core worker loop, waking promptly when `commit_wake` or `stop` fires (`IF15`).
  pub async fn run_with_wake(
    &self,
    stop: Shutdown,
    mut deploy_rx: Option<DeployRx>,
    commit_wake: Option<Rc<hio_sync::Notify>>,
  ) {
    let tick = Duration::from_millis(200);
    loop {
      if stop.hit() {
        break;
      }
      let now_sec = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|dur| i64::try_from(dur.as_secs()).unwrap_or(i64::MAX))
        .unwrap_or(0);
      if let Err(err) = self.run_once(now_sec, 16, 16).await {
        log::debug!("anydbd: worker runtime tick failed: {err}");
      }
      match (deploy_rx.as_mut(), commit_wake.as_ref()) {
        (Some(rx), Some(wake)) => {
          match select(stop.wait(), select(rx.recv(), select(wake.notified(), sleep(tick)))).await {
            Either::Left(()) => break,
            Either::Right(Either::Left(Ok(req))) => self.handle_deploy(req).await,
            Either::Right(Either::Left(Err(_))) => deploy_rx = None,
            Either::Right(Either::Right(_)) => {}
          }
        }
        (Some(rx), None) => match select(stop.wait(), select(rx.recv(), sleep(tick))).await {
          Either::Left(()) => break,
          Either::Right(Either::Left(Ok(req))) => self.handle_deploy(req).await,
          Either::Right(Either::Left(Err(_))) => deploy_rx = None,
          Either::Right(Either::Right(())) => {}
        },
        (None, Some(wake)) => match select(stop.wait(), select(wake.notified(), sleep(tick))).await {
          Either::Left(()) => break,
          Either::Right(_) => {}
        },
        (None, None) => match select(stop.wait(), sleep(tick)).await {
          Either::Left(()) => break,
          Either::Right(()) => {}
        },
      }
    }
  }
}
