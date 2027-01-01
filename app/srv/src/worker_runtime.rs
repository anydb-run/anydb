//! Per-core workerd runtime wiring cron ticks and durable trigger dispatch.

mod invoker;
mod poll;
mod secrets;
mod slot;

use core::{
  cell::{Cell, RefCell},
  str::from_utf8,
  time::Duration,
};
use std::{fs::read_to_string, io::ErrorKind, rc::Rc};

use anydb_cron_sched::{KvCronStore, ShardCronSched, TickStats};
#[cfg(feature = "role-sql")]
use anydb_pg_engine::EngineCtx;
use anydb_spi_cron::{CronErr, CronJobMeta, CronResult};
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{NodeId, TenantId};
use anydb_spi_worker::{FnPath, TriggerEvent, TriggerOutcome, WorkerReq, WorkerRes, WorkerResult};
#[cfg(feature = "role-sql")]
use anydb_tenant::TenantPlane;
use anydb_worker_host::WorkerSecretKeyring;
use anydb_worker_trigger::{
  DispatchStats, KvTriggerOutbox, OutboxTenantHub, SysErrorSink, TriggerDispatcher,
};

use self::{
  invoker::{RuntimeRef, SharedInvoker, WorkerdInvoker, err_state, retry_batch},
  secrets::WorkerSecretHolder,
  slot::CoreSlot,
};
pub use self::{
  poll::{FetchReply, FetchReq, FetchRx, FetchTx, fetch_channel, next_wait},
  slot::{CoreOpGate, SqlCoreFactory, WorkerCoreFactory, WorkerCoreRunner},
};
use crate::{
  config::DaemonCfg,
  error::Result as AppResult,
  role::{DEFAULT_WORKER_TIMEOUT_MS, ResolvedRoles},
  server::cron_router::{AppCronRouter, CronRouterOpts, build_cron_router},
  worker_deploy::WorkerDeployService,
};

/// Failure message reported by a node without the worker role.
const DISABLED_MSG: &str = "worker role is disabled on this node";

/// Loads the platform `worker_secret` master keyring from `<conf_dir>/worker_secret.nt`.
///
/// The file uses the same `v<version>: <64-hex-key>` syntax as `dkim.nt`; a
/// missing file yields an empty keyring so nodes without worker secrets keep
/// starting while secret writes fail closed until a master key is configured.
pub fn load_worker_secret_keyring(cfg: &DaemonCfg) -> AppResult<WorkerSecretKeyring> {
  use crate::error::Error;

  let path = cfg.conf_dir.join("worker_secret.nt");
  let text = match read_to_string(&path) {
    Ok(text) => text,
    Err(err) if err.kind() == ErrorKind::NotFound => {
      return Ok(WorkerSecretKeyring::new());
    }
    Err(err) => {
      return Err(Error::Invalid(format!(
        "worker_secret.nt: failed to read `{}`: {err}",
        path.display()
      )));
    }
  };
  let mut ring = WorkerSecretKeyring::new();
  let mut seen = Vec::new();
  for raw_line in text.lines() {
    let line = raw_line.trim();
    if line.is_empty() || line.starts_with('#') {
      continue;
    }
    let Some((key, value)) = line.split_once(':') else {
      return Err(Error::Invalid(String::from(
        "worker_secret.nt: expected key: value entry",
      )));
    };
    let key = key.trim();
    let ver_raw = key
      .strip_prefix('v')
      .or_else(|| key.strip_prefix("key_"))
      .ok_or_else(|| Error::Invalid(format!("worker_secret.nt: invalid key `{key}`")))?;
    let ver = ver_raw
      .parse::<u32>()
      .ok()
      .filter(|&v| v > 0)
      .ok_or_else(|| Error::Invalid(format!("worker_secret.nt: invalid version `{key}`")))?;
    if seen.contains(&ver) {
      return Err(Error::Invalid(format!(
        "worker_secret.nt: duplicate key version v{ver}"
      )));
    }
    seen.push(ver);
    let hex = value.trim().as_bytes();
    if hex.len() != 64 {
      return Err(Error::Invalid(String::from(
        "worker_secret.nt: master key must be 64 hex characters",
      )));
    }
    let mut master = [0_u8; 32];
    let (pairs, _) = hex.as_chunks::<2>();
    for (idx, pair) in pairs.iter().enumerate() {
      let pair = from_utf8(pair)
        .map_err(|_| Error::Invalid(String::from("worker_secret.nt: invalid UTF-8")))?;
      master[idx] = u8::from_str_radix(pair, 16)
        .map_err(|_| Error::Invalid(String::from("worker_secret.nt: invalid hex")))?;
    }
    if master == [0_u8; 32] {
      return Err(Error::Invalid(String::from(
        "worker_secret.nt: master key must not be all zeros",
      )));
    }
    ring
      .insert(ver, master)
      .map_err(|_| Error::Invalid(String::from("worker_secret.nt: keyring insert failed")))?;
  }
  Ok(ring)
}

type CronSched<B, O, F> =
  ShardCronSched<KvCronStore<B>, AppCronRouter<B, Rc<WorkerdInvoker<B, O, F>>>, SysErrorSink<B>>;
type TriggerDisp<B, O, F> =
  TriggerDispatcher<KvTriggerOutbox<B>, RuntimeRef<B, O, F>, SysErrorSink<B>>;

#[derive(Clone, Copy)]
pub(crate) enum WorkerKv {
  Local,
  Remote { probe: bool },
}

impl WorkerKv {
  // Mirror boot_node_kv_with_mesh: a KV host may also list peers. Only a
  // compute-only client competes for remote work, with one timer per node.
  pub(crate) fn for_node(cfg: &DaemonCfg, roles: ResolvedRoles, first: bool) -> Self {
    if !roles.kv && !cfg.node.kv_peer_li.is_empty() {
      Self::Remote { probe: first }
    } else {
      Self::Local
    }
  }
}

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
  remote_probe: bool,
  remote_refresh: Duration,
}

#[cfg(feature = "role-sql")]
impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static>
  WorkerdRuntime<B, O, SqlCoreFactory<B, O>>
{
  /// Builds one worker+cron runtime bound to `engine`, its KV backend, and `obj`.
  pub fn new(
    engine: Rc<EngineCtx<B, TenantPlane<B>>>,
    obj: O,
    memory_budget: u64,
    max_workers: usize,
  ) -> WorkerResult<Self> {
    Self::with_roles(engine, Some(obj), memory_budget, max_workers, true, true)
  }

  /// Builds a SQL-backed runtime enabling cron scheduling and/or worker dispatch independently (`IF15`).
  pub fn with_roles(
    engine: Rc<EngineCtx<B, TenantPlane<B>>>,
    obj: Option<O>,
    memory_budget: u64,
    max_workers: usize,
    enable_cron: bool,
    enable_worker: bool,
  ) -> WorkerResult<Self> {
    Self::with_node_roles(
      engine,
      obj,
      memory_budget,
      max_workers,
      enable_cron,
      enable_worker.then_some(WorkerKv::Local),
    )
  }

  pub(crate) fn with_node_roles(
    engine: Rc<EngineCtx<B, TenantPlane<B>>>,
    obj: Option<O>,
    memory_budget: u64,
    max_workers: usize,
    enable_cron: bool,
    worker: Option<WorkerKv>,
  ) -> WorkerResult<Self> {
    let backend = engine.backend.clone();
    let owner_node = NodeId::new(engine.node_id.get());
    let pg_engine = Rc::clone(&engine);
    let factory = worker.and_then(|_| {
      obj.clone().map(|worker_obj| SqlCoreFactory {
        engine,
        obj: worker_obj,
        memory_budget,
        max_workers,
      })
    });
    let mut rt = Self::from_node(backend, owner_node, obj, factory, false, worker)?;
    if enable_cron {
      let opts = CronRouterOpts::new(rt.backend.clone())
        .with_worker_invoker(rt.invoker.as_ref().map(Rc::clone))
        .with_outbox_hub(rt.outbox_probe.as_ref().map(KvTriggerOutbox::hub))
        .with_pg_engine(Some(pg_engine));
      rt.cron = Some(
        ShardCronSched::routed(
          owner_node,
          KvCronStore::new(rt.backend.clone()),
          build_cron_router(opts),
          SysErrorSink::new(rt.backend.clone()),
        )
        .with_max_concurrency(1),
      );
    }
    Ok(rt)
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
    Self::from_node(
      backend,
      owner_node,
      obj,
      factory,
      enable_cron,
      enable_worker.then_some(WorkerKv::Local),
    )
  }

  pub(crate) fn from_node(
    backend: B,
    owner_node: NodeId,
    obj: Option<O>,
    factory: Option<F>,
    enable_cron: bool,
    worker: Option<WorkerKv>,
  ) -> WorkerResult<Self> {
    let (invoker, dispatcher, outbox_probe) = if let Some(mode) = worker {
      let worker_obj = obj.ok_or_else(|| err_state("worker runtime requires ObjStore"))?;
      let core_factory =
        factory.ok_or_else(|| err_state("worker runtime requires core factory"))?;
      let (core, gate) = core_factory.build()?;
      let inv = Rc::new(WorkerdInvoker {
        backend: backend.clone(),
        factory: core_factory,
        core: RefCell::new(CoreSlot::Ready { core, gate }),
        loader: WorkerDeployService::new(backend.clone(), worker_obj),
        secrets: WorkerSecretHolder::new(backend.epoch()),
        core_build_cnt: Cell::new(1),
        peak_live_core_cnt: Cell::new(1),
        exec_timeout: Cell::new(Duration::from_millis(DEFAULT_WORKER_TIMEOUT_MS)),
      });
      let outbox = KvTriggerOutbox::new(backend.clone());
      let outbox = match mode {
        WorkerKv::Local => outbox.with_owner_node(owner_node),
        WorkerKv::Remote { .. } => outbox.with_worker_node(owner_node),
      };
      let target = RuntimeRef(Some(Rc::clone(&inv)));
      let disp = TriggerDispatcher::new(outbox.clone(), target, SysErrorSink::new(backend.clone()))
        .with_max_concurrency(1);
      (Some(inv), Some(disp), Some(outbox))
    } else {
      (None, None, None)
    };
    let cron = enable_cron.then(|| {
      let opts = CronRouterOpts::new(backend.clone())
        .with_worker_invoker(invoker.as_ref().map(Rc::clone))
        .with_outbox_hub(outbox_probe.as_ref().map(KvTriggerOutbox::hub));
      ShardCronSched::routed(
        owner_node,
        KvCronStore::new(backend.clone()),
        build_cron_router(opts),
        SysErrorSink::new(backend.clone()),
      )
      .with_max_concurrency(1)
    });
    Ok(Self {
      backend,
      invoker,
      cron,
      dispatcher,
      outbox_probe,
      remote_probe: matches!(worker, Some(WorkerKv::Remote { probe: true })),
      remote_refresh: Duration::from_secs(1),
    })
  }

  /// Overrides the remote tenant scan refresh interval in milliseconds.
  #[must_use]
  pub fn with_refresh_ms(mut self, refresh_ms: u64) -> Self {
    self.remote_refresh = Duration::from_millis(refresh_ms.max(1));
    self
  }

  /// Overrides the per-invocation execution timeout in milliseconds.
  #[must_use]
  pub fn with_exec_timeout(self, timeout_ms: u64) -> Self {
    if let Some(inv) = self.invoker.as_ref() {
      inv
        .exec_timeout
        .set(Duration::from_millis(timeout_ms.max(1)));
    }
    self
  }

  /// Installs the platform master keyring used to decrypt `worker_secret` rows (`SO1_05`).
  #[must_use]
  pub fn with_secret_keyring(self, keyring: WorkerSecretKeyring) -> Self {
    if let Some(inv) = self.invoker.as_ref() {
      inv.secrets.set_keyring(keyring);
      inv.evict_pending_on_ready_core();
    }
    self
  }

  /// Polls `worker_secret` CDC updates, refreshes in-memory decrypted secrets, and evicts stale isolates.
  pub async fn sync_secret_cdc_once(&self) -> WorkerResult<usize>
  where
    B: CdcSource,
  {
    match &self.invoker {
      Some(inv) => inv.poll_secret_cdc().await,
      None => Ok(0),
    }
  }

  fn invoker_ref(&self) -> Result<&WorkerdInvoker<B, O, F>, String> {
    self
      .invoker
      .as_deref()
      .ok_or_else(|| String::from(DISABLED_MSG))
  }

  /// Parses and persists one worker deploy request.
  pub async fn deploy_json(&self, body: &[u8], now_sec: i64) -> Result<String, String> {
    let manifest = self
      .invoker_ref()?
      .loader
      .deploy_json(body, now_sec)
      .await?;
    Ok(manifest.etag_str())
  }

  /// Invokes the deployed bundle's `fetch` handler for one tenant module.
  pub async fn call_fetch(
    &self,
    tenant_id: u64,
    module: &str,
    req: WorkerReq,
  ) -> Result<WorkerRes, String> {
    let tid = TenantId::new(tenant_id).ok_or_else(|| String::from("invalid tenant_id 0"))?;
    let path = FnPath::parse_single(tid, module, None).map_err(|err| err.to_string())?;
    self.invoker_ref()?.fetch(&path, req).await
  }

  /// Invokes the deployed bundle's `trigger` handler for a batch sharing one target `FnPath`.
  pub async fn call_trigger_batch(
    &self,
    path: &FnPath,
    event_li: &[TriggerEvent],
  ) -> Vec<TriggerOutcome> {
    match &self.invoker {
      Some(inv) => inv.trigger_batch(path, event_li).await,
      None => retry_batch("WORKER_DISABLED", DISABLED_MSG, event_li.len()),
    }
  }

  /// Invokes the deployed bundle's `scheduled` handler for one cron job metadata entry.
  pub async fn call_scheduled(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    match &self.invoker {
      Some(inv) => inv.scheduled(job, fire_sec).await.map(|_| ()),
      None => Err(CronErr::Target(Box::from(DISABLED_MSG))),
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

  /// Clones this runtime's trigger outbox handle for per-core stat sampling.
  #[must_use]
  pub(crate) fn outbox_probe(&self) -> Option<KvTriggerOutbox<B>> {
    self.outbox_probe.clone()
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

  /// Runs one tenant-routed cron tick and one trigger dispatch pass without cross-stage short-circuiting (`IF116`).
  pub async fn run_once(
    &self,
    now_sec: i64,
    cron_limit: usize,
    trigger_limit: usize,
  ) -> Result<(TickStats, DispatchStats), String> {
    let cron_res = match &self.cron {
      Some(c) => c.tick(now_sec, cron_limit).await.map_err(|e| e.to_string()),
      None => Ok(TickStats::default()),
    };
    let now_ms = u64::try_from(now_sec).map_or(0, |sec| sec.saturating_mul(1000));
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
}
