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
use anydb_spi_worker::{
  BundleLoader, FnPath, ScheduledEvent, TriggerEvent, TriggerOutcome, WorkerBundle, WorkerReq,
  WorkerRes, WorkerResult,
};
use anydb_worker_host::KvErrorSink;
use anydb_worker_trigger::{
  DispatchStats, KvTriggerOutbox, SysErrorSink, TriggerDispatcher, WorkerInvoker, outcome_pad,
};
use hio::{Either, select};
use hio_exec::sleep;

use crate::{
  admin::http::{DeployReply, DeployReq, DeployRx},
  worker::WorkerdCore,
  worker_deploy::WorkerDeployService,
};

/// Per-core invoker owning one workerd core and resolving bundles from KV.
struct WorkerdInvoker<B: KvStore + Clone + 'static> {
  core: RefCell<Option<WorkerdCore<B>>>,
  loader: WorkerDeployService<B>,
}

impl<B: KvStore + Clone + 'static> WorkerdInvoker<B> {
  async fn resolve_bundle(&self, path: &FnPath) -> Result<WorkerBundle, String> {
    let pinned = if path.version.is_some() {
      path.clone()
    } else {
      let manifest = self
        .loader
        .load_current(path.tenant_id, &path.module)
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
    let path = FnPath::parse_single(job.tenant_id.get(), module_name, version)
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

struct InvokerRef<B: KvStore + Clone + 'static>(Rc<WorkerdInvoker<B>>);

impl<B: KvStore + Clone + 'static> Clone for InvokerRef<B> {
  fn clone(&self) -> Self {
    Self(Rc::clone(&self.0))
  }
}

impl<B: KvStore + Clone + 'static> WorkerInvoker for InvokerRef<B> {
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

impl<B: KvStore + Clone + 'static> CronTarget for InvokerRef<B> {
  async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    self.0.scheduled(job, fire_sec).await
  }
}

type CronSched<B> = ShardCronSched<KvCronStore<B>, InvokerRef<B>, KvErrorSink<B>>;
type TriggerDisp<B> = TriggerDispatcher<KvTriggerOutbox<B>, InvokerRef<B>, SysErrorSink<B>>;

/// Per-core embedded worker runtime driving cron ticks and trigger dispatch.
pub struct WorkerdRuntime<B: KvStore + Clone + 'static> {
  deploy: WorkerDeployService<B>,
  invoker: Rc<WorkerdInvoker<B>>,
  cron: CronSched<B>,
  dispatcher: TriggerDisp<B>,
}

impl<B: KvStore + Clone + 'static> WorkerdRuntime<B> {
  /// Builds one worker runtime bound to `engine` and its KV backend.
  pub fn new(
    engine: Rc<EngineCtx<B>>,
    memory_budget: u64,
    max_workers: usize,
  ) -> WorkerResult<Self> {
    let backend = engine.backend.clone();
    let deploy = WorkerDeployService::new(backend.clone());
    let core = WorkerdCore::new(engine, &[], &[], memory_budget, max_workers)?;
    let invoker = Rc::new(WorkerdInvoker {
      core: RefCell::new(Some(core)),
      loader: WorkerDeployService::new(backend.clone()),
    });
    let cron_store = KvCronStore::new(backend.clone());
    let epoch = cron_store.epoch();
    let cron = ShardCronSched::new(
      epoch,
      cron_store,
      InvokerRef(Rc::clone(&invoker)),
      KvErrorSink::new(backend.clone()),
    );
    let dispatcher = TriggerDispatcher::new(
      KvTriggerOutbox::new(backend.clone()),
      InvokerRef(Rc::clone(&invoker)),
      SysErrorSink::new(backend),
    );
    Ok(Self {
      deploy,
      invoker,
      cron,
      dispatcher,
    })
  }

  /// Parses and persists one worker deploy request.
  pub async fn deploy_json(&self, body: &[u8], now_sec: i64) -> Result<String, String> {
    self
      .deploy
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
    let path = FnPath::parse_single(tenant_id, module, None).map_err(|err| err.to_string())?;
    self.invoker.fetch(&path, req).await
  }

  /// Runs one cron tick followed by one trigger dispatch pass.
  pub async fn run_once(
    &self,
    now_sec: i64,
    cron_limit: usize,
    trigger_limit: usize,
  ) -> Result<(TickStats, DispatchStats), String> {
    let cron = self
      .cron
      .tick(now_sec, cron_limit)
      .await
      .map_err(|err| err.to_string())?;
    let now_ms = u64::try_from(now_sec).unwrap_or(0).saturating_mul(1000);
    let trigger = self
      .dispatcher
      .dispatch_once(now_ms, trigger_limit)
      .await
      .map_err(|err| err.to_string())?;
    Ok((cron, trigger))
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
  pub async fn run(&self, stop: Shutdown, mut deploy_rx: Option<DeployRx>) {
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
      if let Some(rx) = deploy_rx.as_mut() {
        match select(rx.recv(), sleep(tick)).await {
          Either::Left(Ok(req)) => self.handle_deploy(req).await,
          Either::Left(Err(_)) => deploy_rx = None,
          Either::Right(()) => {}
        }
      } else {
        match select(sleep(tick), stop.wait()).await {
          Either::Left(()) | Either::Right(()) => {}
        }
      }
    }
  }
}
