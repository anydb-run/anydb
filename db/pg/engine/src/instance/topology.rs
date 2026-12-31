//! Pinned `N + 1` topology: one Infra core plus the SQL worker cores.

use core::{
  future::{Future, Ready},
  num::NonZeroU16,
  result::Result as CoreResult,
  time::Duration,
};
use std::{env, rc::Rc};

use anydb_base::{TimeoutBudget, now_instant};
use anydb_catalog::CatalogInvalidation;
use anydb_cdc::WatchWorker;
use anydb_exec::parallel::ParallelEndpoint;
use anydb_pg_server::runtime::{
  CoreCtx, CoreIoCtxCfg, NetBufPoolCfg, PlatTopo, RuntimeBuilder, run_each_resolved,
  run_each_unpinned_with,
};
pub(crate) use anydb_pg_server::runtime::{PlatWake, pin_verify, probe};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use hio_chan::{AsyncRx, MAsyncRx, RecvErr, mpmc, spsc};
use hio_exec::{Either, select};
use hio_trait::{CpuInfo, Placement, PollMode, Topology};

use super::{CoreBoot, TopologyRuntime};
mod coordinator;
mod core_loop;
mod usage_batch;

pub use coordinator::{
  CoreReport, CoreReportRx, CoreReportTx, NodeCoordinator, NodeWatermarkSummary,
  SnapshotPublishAck, SummaryRx, SummaryTx,
};
use core_loop::{CoreRunCtx, TopologyBus, pick_root_failure, run_core_task};

use crate::{
  AnyDbConfig, Error, Result,
  cdc_feed::{CdcFeedSpi, CdcOpen},
  cluster::NodeSignalRx,
  engine::{EngineCtx, RuntimeInvalidation},
};

/// Ring depth of the cross-core invalidation rings.
pub(crate) const MESH_RING_CAP: usize = 2048;
/// Ring depth of the worker-to-Infra control queue.
pub(crate) const CONTROL_RING_CAP: usize = 256;
/// Depth of the worker usage flush queue.
pub(crate) const USAGE_RING_CAP: usize = 65_536;
/// Bounded deadline granted to one usage flush pass.
const USAGE_FLUSH_TIMEOUT_MS: u64 = 5_000;
/// Extended deadline granted to final graceful-shutdown usage persistence.
const USAGE_SHUTDOWN_FLUSH_TIMEOUT_MS: u64 = 20_000;
/// Error message used when the resolved core count cannot host one Infra plus SQL cores.
const MIN_CORES_ERR: &str = "the N + 1 topology needs one Infra and at least one SQL core";

/// Builds a bounded statement budget for one usage flush round.
pub(crate) fn usage_flush_budget() -> TimeoutBudget {
  TimeoutBudget::new(
    Some(now_instant() + Duration::from_millis(USAGE_FLUSH_TIMEOUT_MS)),
    None,
    None,
  )
}

/// Builds a bounded statement budget for graceful-shutdown usage persistence.
pub(crate) fn usage_shutdown_flush_budget() -> TimeoutBudget {
  TimeoutBudget::new(
    Some(now_instant() + Duration::from_millis(USAGE_SHUTDOWN_FLUSH_TIMEOUT_MS)),
    None,
    None,
  )
}

/// Builds a periodic or graceful-shutdown usage flush budget according to `shutdown`.
pub(crate) fn usage_flush_budget_for(shutdown: bool) -> TimeoutBudget {
  if shutdown {
    usage_shutdown_flush_budget()
  } else {
    usage_flush_budget()
  }
}

/// Worker invalidation endpoint owned by one SQL core.
pub struct InvalidationRx {
  watch: WatchWorker,
  user_rx: AsyncRx<spsc::Ring<RuntimeInvalidation>>,
  signal_rx: Option<NodeSignalRx>,
  parallel: Option<ParallelEndpoint>,
}

impl InvalidationRx {
  /// Builds one worker endpoint over its watch stream and user-revoke stream.
  #[must_use]
  const fn new(watch: WatchWorker, user_rx: AsyncRx<spsc::Ring<RuntimeInvalidation>>) -> Self {
    Self {
      watch,
      user_rx,
      signal_rx: None,
      parallel: None,
    }
  }

  /// Attaches the Infra core's lock-free notify/cancel fanout receiver.
  #[must_use]
  fn with_signal_rx(mut self, signal_rx: NodeSignalRx) -> Self {
    self.signal_rx = Some(signal_rx);
    self
  }

  /// Attaches this SQL core's cross-core parallel scheduling endpoint.
  #[must_use]
  fn with_parallel_endpoint(mut self, endpoint: ParallelEndpoint) -> Self {
    self.parallel = Some(endpoint);
    self
  }

  /// Takes the Infra core's lock-free notify/cancel fanout receiver once.
  pub fn take_signal_rx(&mut self) -> Option<NodeSignalRx> {
    self.signal_rx.take()
  }

  /// Takes the cross-core parallel scheduling endpoint once.
  pub fn take_parallel_endpoint(&mut self) -> Option<ParallelEndpoint> {
    self.parallel.take()
  }

  /// Receives the next invalidation or targeted user revocation.
  ///
  /// # Errors
  ///
  /// Returns the receive error only once both streams are closed.
  pub async fn recv(&mut self) -> CoreResult<RuntimeInvalidation, RecvErr> {
    // User revocations are left-biased so a disabled user's termination is
    // applied before any queued cache invalidation from the same batch.
    match select(self.user_rx.recv(), self.watch.recv()).await {
      Either::Left(Ok(invalidation)) => Ok(invalidation),
      Either::Left(Err(err)) => Err(err),
      Either::Right(Ok(event)) => Ok(RuntimeInvalidation::from(event)),
      Either::Right(Err(err)) => Err(err),
    }
  }
}

/// Shutdown receiver paired with a `CloseHandle`.
type StopRx = MAsyncRx<mpmc::Null>;

/// Managed receive buffer count per SQL worker core.
const SQL_WORKER_NET_BUF_CAP: NonZeroU16 = match NonZeroU16::new(256) {
  Some(cap) => cap,
  None => NonZeroU16::MIN,
};

/// Builds the enlarged per-core receive buffer pool for SQL worker cores.
#[inline]
#[must_use]
pub const fn sql_worker_net_buf_pool_cfg() -> NetBufPoolCfg {
  NetBufPoolCfg::new().with_driver_buf_cap(SQL_WORKER_NET_BUF_CAP)
}

/// Resolves the optional SQL-core busy-poll budget from `ANYDB_BUSY_POLL_US`.
fn sql_poll_mode_from_env() -> PollMode {
  env::var("ANYDB_BUSY_POLL_US")
    .ok()
    .and_then(|raw| raw.trim().parse::<u32>().ok())
    .filter(|&us| us > 0)
    .map_or(PollMode::Interrupt, |us| PollMode::BusyPoll { us })
}

/// Pinning mode requested for one topology run.
pub enum TopologyMode<'a> {
  /// Validate the configuration, then resolve the CPU plan before booting.
  Pinned,
  /// Boot over an already resolved `(PlatTopo, CpuInfo)` plan.
  Resolved {
    /// Probed platform topology.
    topo: &'a PlatTopo,
    /// Ordered core placement, index zero being the Infra core.
    cpu_li: &'a [CpuInfo],
  },
  /// Boot without hard OS CPU pinning for multi-core local tests.
  Unpinned,
}

/// Pinning mode resolved for topology execution.
enum TopoRunMode<'a> {
  /// Hard-pinned execution using a pre-resolved `(PlatTopo, Vec<CpuInfo>)` slice.
  Resolved {
    topo: &'a PlatTopo,
    cpu_li: &'a [CpuInfo],
  },
  /// Unpinned execution reserved for multi-core local tests without hard CPU pinning.
  Unpinned { core_cnt: usize },
}

/// Boot-readiness signal shared with topology cores waiting on the boot gate.
#[derive(Clone)]
pub struct BootReadySignal {
  /// Receiver closed once core 0 reaches boot readiness.
  pub ready_rx: StopRx,
  /// Receiver closed when boot fails or is cancelled before readiness.
  pub cancel_rx: StopRx,
}

impl BootReadySignal {
  /// Builds a readiness signal from its ready and cancellation close receivers.
  #[must_use]
  pub fn new(ready_rx: StopRx, cancel_rx: StopRx) -> Self {
    Self {
      ready_rx,
      cancel_rx,
    }
  }
}

/// Resolved execution parameters shared across `run_topology_with_mode` calls.
struct TopoRunOpts<'a> {
  mode: TopoRunMode<'a>,
  io_cfg: CoreIoCtxCfg,
  seed: bool,
  boot_ready: Option<BootReadySignal>,
}

/// Execution options consumed by [`run_topology`].
pub struct TopologyOpts<'a> {
  /// Pinning mode selected for this run.
  pub mode: TopologyMode<'a>,
  /// Per-core I/O context configuration.
  pub io_cfg: CoreIoCtxCfg,
  /// Whether the catalog seed pass runs during boot.
  pub seed: bool,
  /// Optional boot-readiness signal gating background topology tasks.
  boot_ready: Option<BootReadySignal>,
}

impl<'a> TopologyOpts<'a> {
  /// Options that validate the configuration and resolve the CPU plan once.
  #[must_use]
  pub fn pinned() -> Self {
    Self {
      mode: TopologyMode::Pinned,
      io_cfg: CoreIoCtxCfg::new(),
      seed: true,
      boot_ready: None,
    }
  }

  /// Options that boot without hard OS CPU pinning.
  #[must_use]
  pub fn unpinned() -> Self {
    Self {
      mode: TopologyMode::Unpinned,
      io_cfg: CoreIoCtxCfg::new(),
      seed: true,
      boot_ready: None,
    }
  }

  /// Options that boot over an already resolved CPU plan (`IF01` + `IF44`).
  #[must_use]
  pub fn resolved(topo: &'a PlatTopo, cpu_li: &'a [CpuInfo]) -> Self {
    Self {
      mode: TopologyMode::Resolved { topo, cpu_li },
      io_cfg: CoreIoCtxCfg::new(),
      seed: true,
      boot_ready: None,
    }
  }

  /// Overrides the per-core I/O context configuration.
  #[must_use]
  pub fn with_io_cfg(mut self, io_cfg: CoreIoCtxCfg) -> Self {
    self.io_cfg = io_cfg;
    self
  }

  /// Selects whether the catalog seed pass runs during boot.
  #[must_use]
  pub fn with_seed(mut self, seed: bool) -> Self {
    self.seed = seed;
    self
  }

  /// Attaches the boot-readiness signal used to gate background tasks.
  #[must_use]
  pub fn with_boot_ready(mut self, boot_ready: BootReadySignal) -> Self {
    self.boot_ready = Some(boot_ready);
    self
  }
}

/// Post-flush stop hook type used when a caller needs no backend shutdown hook.
pub type NoopPostStop = fn(usize, CoreResult<(), String>) -> Ready<CoreResult<(), String>>;

/// Per-core callbacks of one topology run.
pub struct TopologyHooks<W, PostStop = NoopPostStop> {
  /// SQL worker body invoked on every worker core.
  pub worker: W,
  /// Optional backend shutdown hook run after usage flush completes.
  pub post_flush_stop: Option<PostStop>,
}

impl<W> TopologyHooks<W, NoopPostStop> {
  /// Hooks carrying only a worker body.
  #[must_use]
  pub const fn new(worker: W) -> Self {
    Self {
      worker,
      post_flush_stop: None,
    }
  }
}

impl<W, PostStop> TopologyHooks<W, PostStop> {
  /// Hooks carrying a worker body and a per-core post-flush backend shutdown hook.
  #[must_use]
  pub const fn with_stop(worker: W, post_flush_stop: PostStop) -> Self {
    Self {
      worker,
      post_flush_stop: Some(post_flush_stop),
    }
  }
}

/// Resolves the ordered `(PlatTopo, Vec<CpuInfo>)` core plan once before creating
/// topology channels, peer mailboxes, or cancellation hubs (`IF01`).
///
/// # Errors
///
/// Returns an error if topology probing fails, explicit CPUs are duplicated or
/// unavailable, or the core count is less than 2.
pub fn resolve_topology_plan(cfg: &AnyDbConfig) -> Result<(PlatTopo, Vec<CpuInfo>)> {
  let place = if cfg.shared.pin_cpu_li.is_empty() {
    Placement::Auto
  } else {
    Placement::PinList(cfg.shared.pin_cpu_li.clone())
  };
  let topo =
    probe().map_err(|err| Error::Runtime(Box::new(format!("topology probe failed: {err}"))))?;
  let cpu_li = topo
    .resolve_core_li(cfg.core_cnt(), &place)
    .map_err(|err| Error::Runtime(Box::new(format!("CPU topology resolution failed: {err}"))))?;
  if cpu_li.len() < 2 {
    return Err(Error::Runtime(Box::new(String::from(MIN_CORES_ERR))));
  }
  Ok((topo, cpu_li))
}

/// Validates an unpinned configuration and returns `(inner_cfg, core_cnt)`.
fn validate_unpinned_cfg(cfg: AnyDbConfig) -> Result<(AnyDbConfig, usize)> {
  let cfg = cfg.validate()?;
  let core_cnt = cfg.core_cnt();
  if core_cnt < 2 {
    return Err(Error::Runtime(Box::new(String::from(MIN_CORES_ERR))));
  }
  Ok((cfg.into_inner(), core_cnt))
}

/// Broadcast stop and invalidation source channels shared by every core.
struct TopoBroadcast<'a> {
  /// Shutdown receiver paired with the topology close handle.
  stop: &'a StopRx,
  /// Local catalog invalidation source drained by the Infra core.
  source: &'a MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
}

/// Boots the `N + 1` topology from one option and hook bundle.
///
/// Callers that construct cross-core mailboxes or cancel hubs indexed by worker
/// core id resolve the plan once with [`resolve_topology_plan`], build those
/// tables from `cpu_li.len() - 1`, and pass the exact same slice through
/// [`TopologyMode::Resolved`].
///
/// # Errors
///
/// Returns a configuration, topology, CPU pinning, engine, watcher, worker or
/// backend shutdown failure.
pub fn run_topology<B, P, S, Boot, Bf, W, Fut, PostStop, Pfut>(
  cfg: AnyDbConfig,
  opts: TopologyOpts<'_>,
  runtime: TopologyRuntime<'_, Boot>,
  stop: &StopRx,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  hooks: TopologyHooks<W, PostStop>,
) -> Result<Vec<CoreBoot>>
where
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  S: CdcFeedSpi + CdcOpen<B>,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B, P>>>,
  W: Fn(usize, Rc<EngineCtx<B, P>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
  PostStop: Fn(usize, CoreResult<(), String>) -> Pfut + Sync,
  Pfut: Future<Output = CoreResult<(), String>>,
{
  let TopologyOpts {
    mode,
    io_cfg,
    seed,
    boot_ready,
  } = opts;
  match mode {
    TopologyMode::Pinned => {
      let cfg = cfg.validate()?;
      let (topo, cpu_li) = resolve_topology_plan(&cfg)?;
      run_topology_with_mode::<B, P, S, _, _, _, _, _, _>(
        cfg.into_inner(),
        TopoRunOpts {
          mode: TopoRunMode::Resolved {
            topo: &topo,
            cpu_li: &cpu_li,
          },
          io_cfg,
          seed,
          boot_ready,
        },
        runtime,
        TopoBroadcast { stop, source },
        hooks,
      )
    }
    TopologyMode::Resolved { topo, cpu_li } => run_topology_with_mode::<B, P, S, _, _, _, _, _, _>(
      cfg,
      TopoRunOpts {
        mode: TopoRunMode::Resolved { topo, cpu_li },
        io_cfg,
        seed,
        boot_ready,
      },
      runtime,
      TopoBroadcast { stop, source },
      hooks,
    ),
    TopologyMode::Unpinned => {
      let (cfg, core_cnt) = validate_unpinned_cfg(cfg)?;
      run_topology_with_mode::<B, P, S, _, _, _, _, _, _>(
        cfg,
        TopoRunOpts {
          mode: TopoRunMode::Unpinned { core_cnt },
          io_cfg,
          seed,
          boot_ready,
        },
        runtime,
        TopoBroadcast { stop, source },
        hooks,
      )
    }
  }
}

fn run_topology_with_mode<B, P, S, Boot, Bf, W, Fut, PostStop, Pfut>(
  cfg: AnyDbConfig,
  opts: TopoRunOpts<'_>,
  runtime: TopologyRuntime<'_, Boot>,
  broadcast: TopoBroadcast<'_>,
  hooks: TopologyHooks<W, PostStop>,
) -> Result<Vec<CoreBoot>>
where
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  S: CdcFeedSpi + CdcOpen<B>,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B, P>>>,
  W: Fn(usize, Rc<EngineCtx<B, P>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
  PostStop: Fn(usize, CoreResult<(), String>) -> Pfut + Sync,
  Pfut: Future<Output = CoreResult<(), String>>,
{
  let TopoRunOpts {
    mode,
    io_cfg,
    seed,
    boot_ready,
  } = opts;
  let (core_cnt, require_pin) = match &mode {
    TopoRunMode::Resolved { cpu_li, .. } => (cpu_li.len(), true),
    TopoRunMode::Unpinned { core_cnt } => (*core_cnt, false),
  };
  if core_cnt < 2 {
    return Err(Error::Runtime(Box::new(String::from(MIN_CORES_ERR))));
  }
  let worker_cnt = core_cnt.saturating_sub(1);
  let bus = TopologyBus::new(worker_cnt)?;
  let TopologyHooks {
    worker,
    post_flush_stop,
  } = hooks;
  let TopoBroadcast { stop, source } = broadcast;
  let run_ctx = CoreRunCtx {
    cfg: &cfg,
    plugin_set: runtime.plugin_set,
    boot: &runtime.boot,
    worker: &worker,
    post_flush_stop: post_flush_stop.as_ref(),
    stop,
    source,
    worker_cnt,
    require_pin,
    seed,
    boot_ready: boot_ready.as_ref(),
  };
  let sql_poll_mode = sql_poll_mode_from_env();
  let sql_buf_cfg = sql_worker_net_buf_pool_cfg();
  let configure = |core_idx: usize, _cpu: &CpuInfo, builder: RuntimeBuilder| {
    let builder = builder.io_ctx_cfg(io_cfg.clone());
    if core_idx == 0 {
      builder.poll_mode(PollMode::Interrupt)
    } else {
      builder
        .numa_local(true)
        .net_buf_pool_cfg(sql_buf_cfg)
        .poll_mode(sql_poll_mode)
    }
  };
  let body = |ctx: CoreCtx| run_core_task::<B, P, S, _, _, _, _, _, _>(ctx, &bus, &run_ctx);
  let result = match mode {
    TopoRunMode::Resolved { topo, cpu_li } => run_each_resolved(topo, cpu_li, configure, body),
    TopoRunMode::Unpinned { core_cnt } => run_each_unpinned_with(core_cnt, configure, body),
  }
  .map_err(|err| Error::Runtime(Box::new(format!("topology boot failed: {err}"))))?;
  if result.len() != core_cnt {
    return Err(Error::Runtime(Box::new(format!(
      "topology started {} of {core_cnt} cores",
      result.len()
    ))));
  }
  let (boot_li, failure) = pick_root_failure(result);
  match failure {
    Some(err) => Err(Error::Runtime(Box::new(err))),
    None => Ok(boot_li),
  }
}
