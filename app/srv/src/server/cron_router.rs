//! Unified multi-engine [`CronDispatchRouter`] assembly for PG, worker, and trigger outbox.

#[cfg(not(feature = "role-sql"))]
use core::marker::PhantomData;
use core::{future::Future, result::Result as CoreResult};
use std::rc::Rc;

use anydb_cron_sched::CronDispatchRouter;
#[cfg(feature = "role-cron")]
use anydb_cron_sched::{KvCronStore, ShardCronSched};
#[cfg(feature = "role-cron")]
use anydb_net::Shutdown;
#[cfg(feature = "role-sql")]
use anydb_pg_engine::EngineCtx;
use anydb_spi_cron::{
  CronAction, CronEngineExecutor, CronErr, CronExecOutcome, CronJobMeta, CronResult, cron_shard_key,
};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_tenant::{EventInputRef, TriggerCtx};
use anydb_spi_type::EngineId;
#[cfg(feature = "role-cron")]
use anydb_spi_type::NodeId;
use anydb_spi_worker::{FnPath, TriggerEvent};
use anydb_tenant::{Error as TenantErr, TenantPlane};
#[cfg(feature = "role-cron")]
use anydb_worker_trigger::SysErrorSink;
use anydb_worker_trigger::{KvTriggerOutbox, OutboxItem, OutboxTenantHub, TriggerOutbox};
#[cfg(feature = "role-cron")]
use hio_exec::{cold_pin, try_spawn_local_in};
use hlc_clock::HlcTs;

#[cfg(feature = "role-cron")]
use super::{bootstrap::ListenerHandle, sched::BACKGROUND_GROUP};
#[cfg(feature = "role-cron")]
use crate::{
  config::CronModuleCfg,
  error::{Error, Result},
  role::{DEFAULT_CRON_MAX_CONCURRENT, DEFAULT_CRON_REFRESH_MS, DEFAULT_CRON_TICK_MS},
};

/// Static [`CronDispatchRouter`] assembled from PG, worker, and trigger-outbox executors.
pub type AppCronRouter<B, W> =
  CronDispatchRouter<PgCronDispatcher<B>, WorkerCronExecutor<B, W>, TriggerOutboxExecutor<B>>;

/// Configuration inputs for assembling [`AppCronRouter`].
pub struct CronRouterOpts<B: KvStore + Clone + 'static, W> {
  backend: B,
  #[cfg(feature = "role-sql")]
  pg_engine: Option<Rc<EngineCtx<B, TenantPlane<B>>>>,
  worker_invoker: Option<W>,
  outbox_hub: Option<OutboxTenantHub>,
}

impl<B: KvStore + Clone + 'static, W> CronRouterOpts<B, W> {
  /// Starts router assembly over `backend` with optional engine integrations disabled.
  #[must_use]
  pub fn new(backend: B) -> Self {
    Self {
      backend,
      #[cfg(feature = "role-sql")]
      pg_engine: None,
      worker_invoker: None,
      outbox_hub: None,
    }
  }

  /// Registers the embedded PostgreSQL engine used by [`PgCronDispatcher`].
  #[cfg(feature = "role-sql")]
  #[must_use]
  pub fn with_pg_engine(mut self, engine: Option<Rc<EngineCtx<B, TenantPlane<B>>>>) -> Self {
    self.pg_engine = engine;
    self
  }

  /// Registers the local worker runtime invoker used by [`WorkerCronExecutor`].
  #[must_use]
  pub fn with_worker_invoker(mut self, invoker: Option<W>) -> Self {
    self.worker_invoker = invoker;
    self
  }

  /// Attaches a shared [`OutboxTenantHub`] notified after durable outbox commits.
  #[must_use]
  pub fn with_outbox_hub(mut self, hub: Option<OutboxTenantHub>) -> Self {
    self.outbox_hub = hub;
    self
  }
}

/// Assembles the unified [`AppCronRouter`] for the compiled features and active node roles.
#[must_use]
pub fn build_cron_router<B, W>(opts: CronRouterOpts<B, W>) -> AppCronRouter<B, W>
where
  B: KvStore + Clone + 'static,
  W: WorkerCronInvoker,
{
  let init_plane = || {
    TenantPlane::new(opts.backend.clone())
      .map(Rc::new)
      .map_err(|err| {
        let msg: Box<str> =
          format!("failed to initialize TenantPlane for cron trigger outbox: {err}")
            .into_boxed_str();
        log::error!("{msg}");
        msg
      })
  };
  #[cfg(feature = "role-sql")]
  let plane = match opts.pg_engine.as_ref() {
    Some(engine) => Ok(Rc::clone(engine.tenant_plane())),
    None => init_plane(),
  };
  #[cfg(not(feature = "role-sql"))]
  let plane = init_plane();

  let pg = PgCronDispatcher {
    #[cfg(feature = "role-sql")]
    engine: opts.pg_engine,
    #[cfg(not(feature = "role-sql"))]
    _marker: PhantomData,
  };
  let worker = WorkerCronExecutor {
    backend: opts.backend.clone(),
    invoker: opts.worker_invoker,
    outbox_hub: opts.outbox_hub.clone(),
  };
  let trigger = TriggerOutboxExecutor {
    backend: opts.backend,
    plane,
    outbox_hub: opts.outbox_hub,
  };
  CronDispatchRouter::new(pg, worker, trigger)
}

/// PostgreSQL cron executor dispatching SQL actions through `EngineCtx::cron_executor`.
pub struct PgCronDispatcher<B: KvStore + Clone + 'static> {
  #[cfg(feature = "role-sql")]
  engine: Option<Rc<EngineCtx<B, TenantPlane<B>>>>,
  #[cfg(not(feature = "role-sql"))]
  _marker: PhantomData<B>,
}

impl<B: KvStore + Clone + 'static> CronEngineExecutor for PgCronDispatcher<B> {
  async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<CronExecOutcome> {
    #[cfg(feature = "role-sql")]
    if let Some(engine) = &self.engine {
      return engine
        .cron_executor(job.tenant_id)
        .execute(job, fire_sec)
        .await;
    }
    let _ = (job, fire_sec);
    Err(CronErr::Target(Box::from(
      "db cron action requires sql role",
    )))
  }
}

/// Statically dispatched local worker invocation hook for [`WorkerCronExecutor`].
pub trait WorkerCronInvoker {
  /// Executes one claimed [`CronAction::WorkerFn`] job in the local worker runtime.
  fn execute_worker(
    &self,
    job: &CronJobMeta,
    fire_sec: i64,
  ) -> impl Future<Output = CronResult<CronExecOutcome>>;
}

/// Placeholder worker invoker used on cron nodes that enqueue `worker:///` jobs into outbox.
#[derive(Clone, Copy, Default)]
pub struct OutboxOnlyWorkerInvoker;

impl WorkerCronInvoker for OutboxOnlyWorkerInvoker {
  async fn execute_worker(
    &self,
    _job: &CronJobMeta,
    _fire_sec: i64,
  ) -> CronResult<CronExecOutcome> {
    Err(CronErr::Target(Box::from(
      "worker runtime is unavailable on outbox-only cron node",
    )))
  }
}

/// Worker cron executor that invokes local workers when compiled/enabled or enqueues into outbox.
pub struct WorkerCronExecutor<B: KvStore + Clone + 'static, W> {
  backend: B,
  invoker: Option<W>,
  outbox_hub: Option<OutboxTenantHub>,
}

impl<B: KvStore + Clone + 'static, W: WorkerCronInvoker> CronEngineExecutor
  for WorkerCronExecutor<B, W>
{
  async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<CronExecOutcome> {
    if let Some(invoker) = &self.invoker {
      return invoker.execute_worker(job, fire_sec).await;
    }
    enqueue_cron_worker_fn(&self.backend, self.outbox_hub.as_ref(), job, fire_sec).await?;
    Ok(CronExecOutcome {
      job_pid: 0,
      return_message: Box::from("worker queued"),
    })
  }
}

/// Trigger-event cron executor staging rule-matched events or writing directly to trigger outbox.
pub struct TriggerOutboxExecutor<B: KvStore + Clone + 'static> {
  backend: B,
  plane: CoreResult<Rc<TenantPlane<B>>, Box<str>>,
  outbox_hub: Option<OutboxTenantHub>,
}

#[derive(Default)]
struct CronEventSink {
  puts: Vec<(Vec<u8>, Vec<u8>)>,
}

impl EventTxnSink for CronEventSink {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> ProtoResult<()> {
    self.puts.push((key, value));
    Ok(())
  }
}

fn cron_event_id(job: &CronJobMeta, fire_sec: i64) -> u64 {
  let mut hash_buf = Vec::with_capacity(24);
  hash_buf.extend_from_slice(&job.tenant_id.get().to_be_bytes());
  hash_buf.extend_from_slice(&job.job_id.get().to_be_bytes());
  hash_buf.extend_from_slice(&fire_sec.to_be_bytes());
  ihash::hash64(&hash_buf).max(1)
}

async fn commit_outbox_item<B: KvStore + Clone + 'static>(
  backend: &B,
  outbox_hub: Option<&OutboxTenantHub>,
  item: &OutboxItem,
) -> CronResult<()> {
  let outbox = KvTriggerOutbox::new(backend.clone());
  let fence = backend
    .shard_fence(&cron_shard_key(item.event.origin_tenant_id))
    .map_err(|err| CronErr::Store(err.to_string().into()))?;
  let mut txn = backend
    .begin(None)
    .await
    .map_err(|err| CronErr::Store(err.to_string().into()))?;
  outbox
    .enqueue_in_txn(&mut txn, item)
    .map_err(|err| CronErr::Store(err.to_string().into()))?;
  txn
    .commit(&[fence], None)
    .await
    .map_err(|err| CronErr::Store(err.to_string().into()))?;
  if let Some(hub) = outbox_hub {
    hub.notify_tenant_committed(item.event.origin_tenant_id);
  }
  Ok(())
}

async fn enqueue_cron_worker_fn<B: KvStore + Clone + 'static>(
  backend: &B,
  outbox_hub: Option<&OutboxTenantHub>,
  job: &CronJobMeta,
  fire_sec: i64,
) -> CronResult<()> {
  let CronAction::WorkerFn { target, payload } = &job.action else {
    return Err(CronErr::Target(Box::from(
      "worker executor requires WorkerFn action",
    )));
  };
  let (module_part, version) = match target.rsplit_once('@') {
    Some((m, v)) if !v.is_empty() => (m, Some(v)),
    _ => (target.as_ref(), None),
  };
  let module_name = module_part
    .strip_suffix("/__scheduled")
    .map_or(module_part, |prefix| prefix);
  let target_path = FnPath::parse_single(job.tenant_id, module_name, version)
    .map_err(|err| CronErr::InvalidExpr(err.to_string().into()))?;
  let event_id = cron_event_id(job, fire_sec);
  let fire_ms = u64::try_from(fire_sec).unwrap_or(0).saturating_mul(1000);
  let item = OutboxItem {
    event: TriggerEvent {
      event_id,
      source: EngineId::WORKER,
      origin_tenant_id: job.tenant_id,
      runner_tenant_id: job.tenant_id,
      trace_id: event_id,
      hop_depth: 0,
      truncated: false,
      locator: None,
      source_path: Box::from("cron/schedule"),
      event_kind: Box::from("scheduled"),
      ts: HlcTs::new(fire_ms, 0),
      attempt: 1,
      payload: payload.clone(),
    },
    tenant_id: job.tenant_id,
    target_path,
    is_alert_rule: false,
    next_attempt_ms: fire_ms,
    max_attempts: 3,
    base_backoff_ms: 100,
  };
  commit_outbox_item(backend, outbox_hub, &item).await
}

impl<B: KvStore + Clone + 'static> CronEngineExecutor for TriggerOutboxExecutor<B> {
  async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<CronExecOutcome> {
    let CronAction::TriggerEvent { topic, payload } = &job.action else {
      return Err(CronErr::Target(Box::from(
        "trigger outbox executor requires TriggerEvent action",
      )));
    };
    let (source_path, event_kind) = match topic.split_once('#') {
      Some((path, kind)) => (path.trim(), kind.trim()),
      None => (topic.as_ref().trim(), "scheduled"),
    };
    if source_path.is_empty() || event_kind.is_empty() {
      return Err(CronErr::InvalidExpr(Box::from(
        "trigger event topic must not be empty",
      )));
    }
    let event_id = cron_event_id(job, fire_sec);
    let fire_ms = u64::try_from(fire_sec).unwrap_or(0).saturating_mul(1000);

    let plane = match &self.plane {
      Ok(plane) => plane,
      Err(err) => return Err(CronErr::Store(err.clone())),
    };
    let engine_id = if source_path.starts_with("sys/") {
      EngineId::SYS
    } else {
      EngineId::WORKER
    };
    let is_sys = engine_id.get() == EngineId::SYS.get();
    let prepared = if plane.cached_tenant(job.tenant_id).is_some()
      && plane.has_rules(job.tenant_id, engine_id, is_sys)
    {
      true
    } else {
      match plane.prepare_tenant(job.tenant_id).await {
        Ok(()) => true,
        Err(TenantErr::NotFound) => false,
        Err(err) => return Err(CronErr::Store(err.to_string().into())),
      }
    };
    if prepared && plane.has_rules(job.tenant_id, engine_id, is_sys) {
      let mut sink = CronEventSink::default();
      let staged = plane
        .stage_in_txn(
          &mut sink,
          &TriggerCtx::new(event_id),
          &EventStageReq {
            origin_tenant_id: job.tenant_id,
            occurred_ms: fire_ms,
            occurrence_id: event_id,
            input: EventInputRef {
              engine_id,
              source_path,
              event_kind,
              payload,
            },
          },
        )
        .map_err(|err| CronErr::Store(err.to_string().into()))?;
      if staged > 0 {
        let fence = self
          .backend
          .shard_fence(&cron_shard_key(job.tenant_id))
          .map_err(|err| CronErr::Store(err.to_string().into()))?;
        let mut txn = self
          .backend
          .begin(None)
          .await
          .map_err(|err| CronErr::Store(err.to_string().into()))?;
        for (key, val) in sink.puts {
          txn
            .put(key, val)
            .map_err(|err| CronErr::Store(err.to_string().into()))?;
        }
        txn
          .commit(&[fence], None)
          .await
          .map_err(|err| CronErr::Store(err.to_string().into()))?;
        if let Some(hub) = &self.outbox_hub {
          hub.notify_tenant_committed(job.tenant_id);
        }
        return Ok(CronExecOutcome {
          job_pid: 0,
          return_message: Box::from("trigger staged"),
        });
      }
    }

    let target_path = FnPath::parse_single(job.tenant_id, source_path, None)
      .map_err(|err| CronErr::InvalidExpr(err.to_string().into()))?;
    let item = OutboxItem {
      event: TriggerEvent {
        event_id,
        source: EngineId::WORKER,
        origin_tenant_id: job.tenant_id,
        runner_tenant_id: job.tenant_id,
        trace_id: event_id,
        hop_depth: 0,
        truncated: false,
        locator: None,
        source_path: Box::from(source_path),
        event_kind: Box::from(event_kind),
        ts: HlcTs::new(fire_ms, 0),
        attempt: 1,
        payload: payload.clone(),
      },
      tenant_id: job.tenant_id,
      target_path,
      is_alert_rule: false,
      next_attempt_ms: fire_ms,
      max_attempts: 3,
      base_backoff_ms: 100,
    };
    commit_outbox_item(&self.backend, self.outbox_hub.as_ref(), &item).await?;
    Ok(CronExecOutcome {
      job_pid: 0,
      return_message: Box::from("trigger queued"),
    })
  }
}

/// Spawns standalone cron scheduling loop backed by [`build_cron_router`].
#[cfg(feature = "role-cron")]
pub(crate) fn spawn_cron_loop<B: KvStore + Clone + 'static>(
  backend: &B,
  node_id: u32,
  cron: Option<&CronModuleCfg>,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  #[cfg(feature = "role-sql")]
  {
    spawn_cron_loop_inner(backend, node_id, cron, stop, None)
  }
  #[cfg(not(feature = "role-sql"))]
  {
    spawn_cron_loop_inner(backend, node_id, cron, stop)
  }
}

/// Spawns standalone cron scheduling loop with a local PostgreSQL engine for SQL jobs.
#[cfg(all(feature = "role-cron", feature = "role-sql"))]
pub(crate) fn spawn_cron_loop_with_pg<B: KvStore + Clone + 'static>(
  backend: &B,
  node_id: u32,
  cron: Option<&CronModuleCfg>,
  stop: &Shutdown,
  pg_engine: Option<Rc<EngineCtx<B, TenantPlane<B>>>>,
) -> Result<ListenerHandle> {
  spawn_cron_loop_inner(backend, node_id, cron, stop, pg_engine)
}

/// Shared standalone cron loop implementation with optional local PG engine wiring.
#[cfg(feature = "role-cron")]
fn spawn_cron_loop_inner<B: KvStore + Clone + 'static>(
  backend: &B,
  node_id: u32,
  cron: Option<&CronModuleCfg>,
  stop: &Shutdown,
  #[cfg(feature = "role-sql")] pg_engine: Option<Rc<EngineCtx<B, TenantPlane<B>>>>,
) -> Result<ListenerHandle> {
  let (tick_ms, max_concurrent, refresh_ms) = match cron {
    Some(cfg) => {
      if cfg.tick_ms == 0 || cfg.max_concurrent == 0 || cfg.refresh_ms == 0 {
        return Err(Error::Invalid(String::from(
          "cron.nt tick_ms, max_concurrent, and refresh_ms must be > 0",
        )));
      }
      (cfg.tick_ms, cfg.max_concurrent, cfg.refresh_ms)
    }
    None => (
      DEFAULT_CRON_TICK_MS,
      DEFAULT_CRON_MAX_CONCURRENT,
      DEFAULT_CRON_REFRESH_MS,
    ),
  };

  let (kv, task_stop) = (backend.clone(), stop.clone());
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      #[cfg(feature = "role-sql")]
      let opts =
        CronRouterOpts::<B, OutboxOnlyWorkerInvoker>::new(kv.clone()).with_pg_engine(pg_engine);
      #[cfg(not(feature = "role-sql"))]
      let opts = CronRouterOpts::<B, OutboxOnlyWorkerInvoker>::new(kv.clone());
      let router = build_cron_router(opts);
      let sched = ShardCronSched::routed(
        NodeId::new(u64::from(node_id.max(1))),
        KvCronStore::new(kv.clone()),
        router,
        SysErrorSink::new(kv.clone()),
      );
      // Remote commits do not push invalidations to this store handle; the service
      // loop watches local epochs and refreshes remote discovery on its own deadline.
      let stop_tok = task_stop.abort_token();
      sched
        .run_service_loop(&stop_tok, max_concurrent, tick_ms, refresh_ms, || {
          kv.epoch().get()
        })
        .await;
      Ok(())
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn standalone cron loop: {err}")))
}
