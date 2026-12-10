//! Pinned `N + 1` topology: one Infra core plus the SQL worker cores.

use core::{future::Future, result::Result as CoreResult, time::Duration};
use std::{env, rc::Rc, time::Instant};

use anydb_base::{LeaseOwnerId, TimeoutBudget, Tso};
use anydb_catalog::CatalogInvalidation;
use anydb_cdc::{ChangeWatcher, DEFAULT_PENDING_CAP, InvalidationKey, WatchRouter, WatchWorker};
use anydb_ddl::{GcAdvance, GcQueue};
use anydb_engine_spi::UsageSinkSpi;
use anydb_kv::{GcCoordinator, KvClient, TiKvClient};
use anydb_pg_proto::ServerSecret;
use anydb_plugin_spi::PluginSet;
use anydb_runtime::{
  AnyDbConfig, Error, Result,
  runtime::{CdcFeedSpi, CdcOpen, GrpcFeed, advance_gc_with_pd, coalesce_batch_invalidation_li},
};
use anydb_usage::{
  DAY_MS, DEFAULT_FLUSH_DRAIN_LIMIT, HOUR_MS, UsageReceiver, UsageSender, channel_pair,
};
use hio::{
  CoreCtx, CoreState, Either,
  chan::{MAsyncRx, MAsyncTx, TryRecvErr, mpmc},
  rt::PlatWake,
  select, spawn_local,
  time::{sleep, timeout},
  topo::{Placement, Topology, pin_verify, probe},
};
use hio_sync::AbortSource;

use super::{
  DEFAULT_DATABASE, DEFAULT_PG_DATABASE, DEFAULT_ROLE, DEFAULT_TENANT, DEFAULT_TEST_DATABASE,
  GC_ADVANCE_TTL_MS, GC_LEASE_RENEW_INTERVAL_MS, GC_LEASE_TTL_MS, TopologyRuntime,
  USAGE_PRUNE_INTERVAL_MS, cdc,
};
use crate::{
  cluster::NODE_LEASE_TTL_MS,
  engine::{ADVISORY_LOCK_TTL_MS, EngineCtx, RuntimeInvalidation},
  sql::util::unix_now_ms,
};

/// One pinned core of the instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoreSpec {
  /// Dense core index; zero is the Infra core.
  pub idx: usize,
  /// Logical CPU the core pins to.
  pub cpu_id: u16,
}

impl CoreSpec {
  /// Whether this is the dedicated Infra/CDC/GC core.
  #[inline]
  pub const fn is_infra(self) -> bool {
    self.idx == 0
  }
}

/// Role of one pinned core in the `N + 1` topology.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoreRole {
  /// Dedicated Infra / CDC / GC core.
  Infra,
  /// SQL worker core.
  Sql,
}

/// Boot record of one pinned core.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoreBoot {
  /// Dense core index; zero is the Infra core.
  pub core_idx: usize,
  /// Logical CPU the core pinned to.
  pub cpu_id: u16,
  /// Whether `pin_verify` accepted the affinity of this thread.
  pub pinned: bool,
  /// Core role.
  pub role: CoreRole,
}

/// Ring depth of the cross-core invalidation rings.
pub(crate) const MESH_RING_CAP: usize = 2048;
/// Ring depth of the worker-to-Infra control queue.
pub(crate) const CONTROL_RING_CAP: usize = 256;
/// Depth of the worker usage flush queue.
pub(crate) const USAGE_RING_CAP: usize = 8192;
/// Bounded deadline granted to one usage flush pass.
pub(crate) const USAGE_FLUSH_TIMEOUT_MS: u64 = 5_000;
/// Bounded deadline granted to one Infra-core control RPC.
///
/// The heartbeat and GC lease must never block the loop on a slow peer during
/// a failover, because that would also stall CDC and `input.source` delivery.
const INFRA_RPC_TIMEOUT_MS: u64 = 5_000;
/// Attempts granted to the default catalog bootstrap on a shared cluster.
///
/// A fresh TiKV cluster needs its directory initialized by whichever core wins
/// the race; with 8+ cores booting concurrently, three attempts are exhausted
/// before the directory is ready.
const BOOTSTRAP_ATTEMPT_CNT: usize = 16;
/// Delay between two conflicting catalog bootstrap attempts.
const BOOTSTRAP_RETRY_DELAY: Duration = Duration::from_millis(200);
/// Salt of the default login verifier.
const DEFAULT_PASSWORD_SALT: &[u8] = b"anydb-salt";
/// Iteration count of the default login verifier.
const DEFAULT_PASSWORD_ITERATION: u32 = 4096;

/// Builds a bounded statement budget for one usage flush round.
pub(crate) fn usage_flush_budget(interval_ms: u64) -> TimeoutBudget {
  let wait_ms = interval_ms.max(USAGE_FLUSH_TIMEOUT_MS);
  TimeoutBudget::new(
    Some(Instant::now() + Duration::from_millis(wait_ms)),
    None,
    None,
  )
}

/// Builds the bounded budget of one Infra-core control RPC.
fn infra_rpc_budget() -> TimeoutBudget {
  TimeoutBudget::new(
    Some(Instant::now() + Duration::from_millis(INFRA_RPC_TIMEOUT_MS)),
    None,
    None,
  )
}

/// Worker invalidation endpoint owned by one SQL core.
pub type InvalidationRx = WatchWorker;
/// Completion sender of one worker invalidation endpoint.
type EndpointTx = MAsyncTx<mpmc::Ring<InvalidationRx>>;
/// Live wake handle, executor state and invalidation endpoint sender of one SQL core.
type WakePair = (usize, PlatWake, CoreState, EndpointTx);
/// Wake-pair receiver of the Infra core.
type WakeRx = MAsyncRx<mpmc::Ring<WakePair>>;
/// Single-slot channel routing the usage receiver to the Infra core.
type UsageRecvRx = MAsyncRx<mpmc::Ring<UsageReceiver>>;
/// Completion sender of one SQL worker.
type DoneTx = MAsyncTx<mpmc::Ring<()>>;
/// Completion receiver of the Infra core.
type DoneRx = MAsyncRx<mpmc::Ring<()>>;
/// One worker core state reported to the Infra core, stored by dense core index.
type ReportedWake = Option<(PlatWake, CoreState, EndpointTx)>;
/// Shutdown receiver paired with a `CloseHandle`.
type StopRx = MAsyncRx<mpmc::Null>;

/// Control channels handed to one SQL worker core.
struct SqlChannel<'a> {
  usage: &'a UsageSender,
  wake: &'a MAsyncTx<mpmc::Ring<WakePair>>,
  done: &'a DoneTx,
  /// Shutdown receiver observed by the core's background advisory renewal.
  stop: &'a StopRx,
}

/// Inputs of the dedicated Infra core.
struct InfraInput<'a> {
  stop: &'a StopRx,
  source: &'a MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  worker_cnt: usize,
  wake_rx: &'a WakeRx,
  usage_recv: &'a UsageRecvRx,
  usage_mirror: Option<&'a UsageSender>,
  done_rx: &'a DoneRx,
  origin_wake: &'a PlatWake,
  origin_state: &'a CoreState,
}

/// Runs a real `worker_core_cnt + 1` pinned topology on `hio::run_each` with default plugins.
///
/// Core zero owns the Infra loop: it drains invalidations and usage slices,
/// wakes the SQL gates built from each worker's live [`CoreState`], and advances
/// the GC safe point when the engine targets a real PD cluster. Cores
/// `1..=N` build their own engine and hand it to `worker`. `pin_verify` runs on
/// the pinned OS thread, never on the unpinned caller.
///
/// # Errors
///
/// Returns a configuration, topology, engine, watcher or worker failure.
pub fn run_topology<W, Fut>(
  cfg: AnyDbConfig,
  stop: &StopRx,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  worker: W,
) -> Result<Vec<CoreBoot>>
where
  W: Fn(usize, Rc<EngineCtx>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  let plugins = anydb_plugin::builtin_plugin_set();
  run_topology_with_plugin_set(cfg, &plugins, stop, source, worker)
}

/// Runs the `worker_core_cnt + 1` pinned topology applying `plugin_set` to every SQL worker core.
///
/// # Errors
///
/// Returns a configuration, topology, engine, watcher or worker failure.
pub fn run_topology_with_plugin_set<W, Fut>(
  cfg: AnyDbConfig,
  plugin_set: &PluginSet,
  stop: &StopRx,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  worker: W,
) -> Result<Vec<CoreBoot>>
where
  W: Fn(usize, Rc<EngineCtx>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  run_topology_with_plugin_set_and_usage(cfg, plugin_set, stop, source, None, worker)
}

/// Runs the pinned topology and mirrors every usage slice to `usage_mirror`.
///
/// # Errors
///
/// Returns a configuration, topology, engine, watcher or worker failure.
pub fn run_topology_with_plugin_set_and_usage<W, Fut>(
  cfg: AnyDbConfig,
  plugin_set: &PluginSet,
  stop: &StopRx,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  usage_mirror: Option<UsageSender>,
  worker: W,
) -> Result<Vec<CoreBoot>>
where
  W: Fn(usize, Rc<EngineCtx>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  run_topology_with_boot::<TiKvClient, GrpcFeed, _, _, _, _>(
    cfg,
    TopologyRuntime {
      plugin_set,
      usage_mirror,
      boot: |cfg, core| async move { EngineCtx::new_real_for_core(&cfg, core).await },
    },
    stop,
    source,
    worker,
  )
}

/// Boots the pinned topology with an injected per-core engine factory.
///
/// The factory owns every connection detail, so an embedded or test caller can
/// hand in a static backend while the Infra core, invalidation watcher and usage
/// ring keep their production behaviour.
///
/// # Errors
///
/// Returns a configuration, topology, engine, watcher or worker failure.
pub fn run_topology_with_boot<B, S, Boot, Bf, W, Fut>(
  cfg: AnyDbConfig,
  runtime: TopologyRuntime<'_, Boot>,
  stop: &StopRx,
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  worker: W,
) -> Result<Vec<CoreBoot>>
where
  B: KvClient,
  S: CdcFeedSpi + CdcOpen<B>,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B>>>,
  W: Fn(usize, Rc<EngineCtx<B>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  let cfg = cfg.validate()?;
  let place = if cfg.pin_cpu_li.is_empty() {
    Placement::Auto
  } else {
    Placement::PinList(cfg.pin_cpu_li.clone())
  };
  let topo = probe().map_err(|err| Error::Runtime(format!("topology probe failed: {err}")))?;
  let core_cnt = topo.select_core_li(cfg.core_cnt(), place.clone()).len();
  if core_cnt < 2 {
    return Err(Error::Runtime(String::from(
      "the N + 1 topology needs one Infra and at least one SQL core",
    )));
  }
  let worker_cnt = core_cnt.saturating_sub(1);
  let (usage_sender, usage_receiver) = channel_pair(USAGE_RING_CAP);
  let (usage_recv_tx, usage_recv_rx) = mpmc::bounded_async::<UsageReceiver>(1);
  let _ = usage_recv_tx.try_send(usage_receiver);
  let (wake_tx, wake_rx) = mpmc::bounded_async::<WakePair>(core_cnt);
  let (done_tx, done_rx) = mpmc::bounded_async::<()>(core_cnt);
  let usage_mirror = runtime.usage_mirror.as_ref();
  let result = hio::run_each(core_cnt, place, |ctx| {
    let cfg = &cfg;
    let worker = &worker;
    let runtime = &runtime;
    let boot_engine = &runtime.boot;
    let usage_sender = &usage_sender;
    let wake_tx = &wake_tx;
    let done_tx = &done_tx;
    let done_rx = &done_rx;
    let wake_rx = &wake_rx;
    let usage_recv_rx = &usage_recv_rx;
    async move {
      let pinned = pin_verify(ctx.cpu.id);
      let role = if ctx.core_idx == 0 {
        CoreRole::Infra
      } else {
        CoreRole::Sql
      };
      let boot = CoreBoot {
        core_idx: ctx.core_idx,
        cpu_id: ctx.cpu.id,
        pinned,
        role,
      };
      let outcome = if role == CoreRole::Infra {
        let origin_wake = ctx.local_wake();
        let origin_state = ctx.core_state().clone();
        let input = InfraInput {
          stop,
          source,
          worker_cnt,
          wake_rx,
          usage_recv: usage_recv_rx,
          usage_mirror,
          done_rx,
          origin_wake: &origin_wake,
          origin_state: &origin_state,
        };
        Box::pin(infra_core::<B, S, _, _>(cfg, &input, boot_engine)).await
      } else {
        let channel = SqlChannel {
          usage: usage_sender,
          wake: wake_tx,
          done: done_tx,
          stop,
        };
        Box::pin(sql_core(
          cfg,
          runtime.plugin_set,
          &ctx,
          worker,
          &channel,
          boot_engine,
        ))
        .await
      };
      (boot, outcome)
    }
  })
  .map_err(|err| Error::Runtime(format!("topology boot failed: {err}")))?;
  if result.len() != core_cnt {
    return Err(Error::Runtime(format!(
      "topology started {} of {core_cnt} cores",
      result.len()
    )));
  }
  let mut boot_li = Vec::with_capacity(result.len());
  let mut failure = None;
  for (boot, outcome) in result {
    boot_li.push(boot);
    if let Err(err) = outcome
      && (failure.is_none() || boot.role == CoreRole::Sql)
    {
      failure = Some(err);
    }
  }
  match failure {
    Some(err) => Err(Error::Runtime(err)),
    None => Ok(boot_li),
  }
}

/// Seeds the default tenant, database, login role and verifier on one core.
///
/// Sibling cores bootstrap concurrently against the same cluster, so a
/// conflicting write is retried until the winning commit becomes visible.
async fn bootstrap_default_catalog<B: KvClient>(engine: &EngineCtx<B>) -> Result<()> {
  let mut attempt = 1;
  loop {
    match seed_default_catalog(engine).await {
      Ok(()) => return Ok(()),
      Err(_) if attempt < BOOTSTRAP_ATTEMPT_CNT => {
        attempt += 1;
        sleep(BOOTSTRAP_RETRY_DELAY).await;
      }
      Err(err) => return Err(err),
    }
  }
}

/// Performs one idempotent default catalog bootstrap pass.
async fn seed_default_catalog<B: KvClient>(engine: &EngineCtx<B>) -> Result<()> {
  let (tenant, _, mut role) = engine
    .seed(
      DEFAULT_TENANT,
      DEFAULT_DATABASE,
      DEFAULT_ROLE,
      engine.default_tenant_timeout,
    )
    .await?;
  // Seed standard `/postgres` and `/test` databases alongside `DEFAULT_DATABASE`.
  engine
    .ensure_database(tenant.tenant_id, DEFAULT_PG_DATABASE, role.role_id)
    .await?;
  engine
    .ensure_database(tenant.tenant_id, DEFAULT_TEST_DATABASE, role.role_id)
    .await?;
  if role.scram_verifier().is_none() {
    let pass = env::var("ANYDB_PASSWORD").unwrap_or_else(|_| String::from("secret"));
    let secret = ServerSecret::from_password(
      pass.as_bytes(),
      DEFAULT_PASSWORD_SALT,
      DEFAULT_PASSWORD_ITERATION,
    )
    .map_err(|err| Error::Session(err.to_string()))?;
    role.set_scram_verifier(Some(secret.encode().into_bytes()));
    engine.alter_role(&role).await?;
  }
  Ok(())
}

/// Runs one SQL worker core.
async fn sql_core<B, Boot, Bf, W, Fut>(
  cfg: &AnyDbConfig,
  plugin_set: &PluginSet,
  ctx: &CoreCtx,
  worker: &W,
  channel: &SqlChannel<'_>,
  boot: &Boot,
) -> CoreResult<(), String>
where
  B: KvClient,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B>>>,
  W: Fn(usize, Rc<EngineCtx<B>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  let (endpoint_tx, endpoint_rx) = mpmc::bounded_async::<InvalidationRx>(1);
  if channel
    .wake
    .send((
      ctx.core_idx,
      ctx.local_wake(),
      ctx.core_state().clone(),
      endpoint_tx,
    ))
    .await
    .is_err()
  {
    let _ = channel.done.send(()).await;
    return Err(String::from("Infra core closed the wake channel"));
  }
  let engine = match boot(cfg.clone(), ctx.core_idx).await {
    Ok(engine) => {
      if let Err(err) = engine.apply_plugin_set(plugin_set) {
        let _ = channel.done.send(()).await;
        return Err(err.to_string());
      }
      Rc::new(engine)
    }
    Err(err) => {
      let _ = channel.done.send(()).await;
      return Err(err.to_string());
    }
  };
  engine.set_usage_sink(channel.usage.sink());
  if let Err(err) = bootstrap_default_catalog(&engine).await {
    let _ = channel.done.send(()).await;
    return Err(err.to_string());
  }
  {
    let renew_engine = Rc::clone(&engine);
    let renew_stop = channel.stop.clone();
    spawn_local(async move {
      loop {
        match select(
          sleep(Duration::from_millis(ADVISORY_LOCK_TTL_MS / 3)),
          renew_stop.recv(),
        )
        .await
        {
          Either::Right(_) => break,
          Either::Left(()) => {
            if renew_engine.advisory.held_cnt() > 0 {
              let _ = renew_engine
                .advisory
                .renew_all(TimeoutBudget::empty())
                .await;
            }
          }
        }
      }
    });
  }
  let invalidation = match timeout(Duration::from_secs(5), endpoint_rx.recv()).await {
    Ok(Ok(endpoint)) => endpoint,
    Ok(Err(err)) => {
      let _ = channel.done.send(()).await;
      return Err(format!(
        "Infra core closed the invalidation endpoint: {err}"
      ));
    }
    Err(_) => {
      let _ = channel.done.send(()).await;
      return Err(String::from(
        "Infra core did not publish the invalidation endpoint",
      ));
    }
  };
  // Databases are loaded lazily by the first session that names them, at a TSO
  // at or after the feed's start timestamp, so no eager cluster scan is needed.
  let outcome = worker(ctx.core_idx, engine, invalidation).await;
  let _ = channel.done.send(()).await;
  outcome
}

/// Drains every locally submitted invalidation into the engine and the watcher.
///
/// A local DDL wakes the Infra core through `source`, so draining it before
/// every wait publishes the change to the workers without the periodic RPC
/// delay.
fn drain_source_invalidation<B: KvClient>(
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  engine: &EngineCtx<B>,
  watch: &mut WatchRouter<PlatWake>,
) {
  while let Ok(msg) = source.try_recv() {
    let invalidation = RuntimeInvalidation::from(msg);
    let _ = engine.apply_invalidation(invalidation);
    let _ = watch.publish_invalidation(invalidation.key, invalidation.commit_ts);
  }
  if watch.has_pending() {
    let _ = watch.pump(DEFAULT_PENDING_CAP);
  }
}

/// Runs the dedicated Infra core until the stop channel closes.
async fn infra_core<B, S, Boot, Bf>(
  cfg: &AnyDbConfig,
  input: &InfraInput<'_>,
  boot: &Boot,
) -> CoreResult<(), String>
where
  B: KvClient,
  S: CdcFeedSpi + CdcOpen<B>,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B>>>,
{
  let engine = boot(cfg.clone(), 0).await.map_err(|err| err.to_string())?;
  let mut reported_li: Vec<ReportedWake> = (0..input.worker_cnt).map(|_| None).collect();
  let mut reported_cnt = 0_usize;
  while reported_cnt < input.worker_cnt {
    let (core, wake, state, endpoint_tx) = timeout(Duration::from_secs(5), input.wake_rx.recv())
      .await
      .map_err(|_| {
        format!(
          "SQL worker did not report its core state ({}/{})",
          reported_cnt, input.worker_cnt
        )
      })?
      .map_err(|err| err.to_string())?;
    let slot = core
      .checked_sub(1)
      .and_then(|index| reported_li.get_mut(index))
      .ok_or_else(|| format!("SQL core {core} reported an out-of-range index"))?;
    if slot.is_some() {
      return Err(format!("SQL core {core} reported its core state twice"));
    }
    *slot = Some((wake, state, endpoint_tx));
    reported_cnt = reported_cnt.saturating_add(1);
  }
  let mut endpoint_tx_li: Vec<EndpointTx> = Vec::with_capacity(input.worker_cnt);
  let mut wake_state_li = Vec::with_capacity(input.worker_cnt + 1);
  wake_state_li.push((input.origin_wake.clone(), input.origin_state.clone()));
  for pair in reported_li {
    let (wake, state, endpoint_tx) =
      pair.ok_or_else(|| String::from("missing SQL worker core state"))?;
    wake_state_li.push((wake, state));
    endpoint_tx_li.push(endpoint_tx);
  }
  let watcher = ChangeWatcher::new_with_state(0, wake_state_li, MESH_RING_CAP)
    .map_err(|err| format!("invalidation watcher: {err}"))?;
  let (mut watch, worker_li) = watcher
    .split()
    .map_err(|err| format!("invalidation watcher split: {err}"))?;
  for worker in &worker_li {
    watch
      .watch_sys_meta(worker.core(), Vec::new())
      .map_err(|err| format!("invalidation watcher subscription: {err}"))?;
  }
  // Capture the feed start before publishing worker endpoints, so the SQL
  // workers' initial catalog snapshots never precede the CDC replay window.
  let start_ts = if !cfg.cdc_enabled {
    Tso::ZERO
  } else {
    Tso::new(
      engine
        .tso
        .tso()
        .await
        .map_err(|err| format!("infra feed start timestamp: {err}"))?,
    )
  };
  for worker in worker_li {
    let core = worker.core();
    let tx = endpoint_tx_li
      .get_mut(core.saturating_sub(1))
      .ok_or_else(|| format!("missing invalidation endpoint for core {core}"))?;
    tx.send(worker)
      .await
      .map_err(|_| format!("SQL core {core} dropped its invalidation endpoint"))?;
  }
  let backend = engine.kv_backend();
  let keyspace_id = engine.keyspace.id().get();
  let mut cdc_checkpoint = start_ts.get();
  let mut cdc = cdc::build_feed::<B, S>(cfg, &engine, start_ts);
  let receiver = input
    .usage_recv
    .try_recv()
    .map_err(|_| String::from("usage receiver was not routed to the Infra core"))?;
  let mut collector = receiver.into_collector(u64::from(engine.node_id), unix_now_ms());
  let usage_store = engine.usage_store().map_err(|err| err.to_string())?;
  let mirror_sink = input.usage_mirror.map(UsageSender::sink);
  let usage_abort = AbortSource::new();
  let usage_abort_tok = usage_abort.token();
  let stop_rx = input.stop.clone();
  spawn_local(async move {
    let _ = stop_rx.recv().await;
    usage_abort.abort();
  });
  let mut mirror = |slice| {
    if let Some(sink) = &mirror_sink {
      let _ = sink.record_slice(slice);
    }
  };
  let mut done_cnt = 0_usize;
  let mut gc_epoch = 1_u64;
  let gc_owner_id = LeaseOwnerId::generate().map_err(|err| err.to_string())?;
  let usage_flush_ms = cfg.usage_flush_interval_ms.max(1);
  let mut last_usage_flush_ms = unix_now_ms();
  let mut last_prune_ms = last_usage_flush_ms;
  let mut last_gc_ms = 0_u64;
  let mut last_node_lease_ms = 0_u64;
  let mut coalesced_li: Vec<(InvalidationKey, Tso)> = Vec::new();
  // A dropped source only wakes the loop once; after that the plain sleep keeps
  // the core from busy-spinning on a permanently closed receiver.
  let mut source_open = true;
  loop {
    if matches!(input.stop.try_recv(), Err(TryRecvErr::Closed)) {
      break;
    }
    while input.done_rx.try_recv().is_ok() {
      done_cnt = done_cnt.saturating_add(1);
    }
    if done_cnt >= input.worker_cnt {
      break;
    }
    let polled = match cdc.as_mut() {
      Some(feed) => feed.next().await,
      None => Ok(None),
    };
    match polled {
      Ok(Some(batch)) => {
        coalesce_batch_invalidation_li(&batch.change_li, &mut coalesced_li);
        for &(key, commit_ts) in &coalesced_li {
          engine.apply_cdc_invalidation(key, None, commit_ts);
          let _ = watch.publish_invalidation(key, commit_ts);
        }
        cdc_checkpoint = cdc_checkpoint.max(batch.resolved_ts.get());
      }
      Ok(None) => {}
      Err(err) => {
        let ts = Tso::new(cdc_checkpoint);
        log::warn!(
          "anydb: infra catalog CDC feed failed, rebuilding from checkpoint {}: {err}",
          ts.get()
        );
        let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(InvalidationKey::All, ts));
        let _ = watch.publish_invalidation(InvalidationKey::All, ts);
        cdc = cdc::build_feed::<B, S>(cfg, &engine, ts);
      }
    }
    drain_source_invalidation(input.source, &engine, &mut watch);
    collector.drain_limit_with(DEFAULT_FLUSH_DRAIN_LIMIT, &mut mirror);
    let now_ms = unix_now_ms();
    // A slow RPC below must not hold a local DDL wakeup back, so the source is
    // drained again once the periodic block finishes.
    let mut ran_rpc = false;
    if now_ms.saturating_sub(last_usage_flush_ms) >= usage_flush_ms {
      last_usage_flush_ms = now_ms;
      ran_rpc = true;
      if let Err(err) = collector
        .flush_with(
          &usage_store,
          usage_flush_budget(usage_flush_ms),
          &usage_abort_tok,
          &mut mirror,
        )
        .await
      {
        log::debug!("anydb: infra periodic usage flush failed: {err}");
      }
    }
    if last_node_lease_ms == 0 || now_ms.saturating_sub(last_node_lease_ms) >= NODE_LEASE_TTL_MS / 3
    {
      last_node_lease_ms = now_ms;
      ran_rpc = true;
      if let Err(err) = engine.publish_node_lease(infra_rpc_budget()).await {
        log::warn!("anydb: infra node lease heartbeat failed: {err}");
      }
    }
    if now_ms.saturating_sub(last_prune_ms) >= USAGE_PRUNE_INTERVAL_MS {
      last_prune_ms = now_ms;
      let min_hour = (now_ms / HOUR_MS)
        .saturating_sub(u64::from(cfg.usage_hourly_retention_day).saturating_mul(24));
      let min_day = (now_ms / DAY_MS)
        .saturating_sub(u64::from(cfg.usage_daily_retention_month).saturating_mul(30));
      collector.prune_before(min_hour, min_day);
    }
    if last_gc_ms == 0 || now_ms.saturating_sub(last_gc_ms) >= GC_LEASE_RENEW_INTERVAL_MS {
      last_gc_ms = now_ms;
      ran_rpc = true;
      let lease_held = match GcQueue::acquire_lease(
        &engine.catalog,
        keyspace_id,
        gc_owner_id,
        gc_epoch,
        GC_LEASE_TTL_MS,
        infra_rpc_budget(),
      )
      .await
      {
        Ok(lease) => lease.is_some(),
        Err(err) => {
          log::warn!("anydb: infra GC lease renewal failed: {err}");
          false
        }
      };
      if lease_held {
        gc_epoch = gc_epoch.saturating_add(1);
        if let Ok(ts) = engine.tso.tso().await {
          let policy = GcAdvance {
            lease_held: true,
            candidate: ts,
            ttl: GC_ADVANCE_TTL_MS,
          };
          if let Some(pd) = engine.gc.as_deref() {
            let coord = GcCoordinator::new(
              &engine.keyspace,
              u16::try_from(anydb_catalog::SYS_GC_LEASE).unwrap_or(u16::MAX),
            );
            let _ = advance_gc_with_pd(
              engine.gc_queue(),
              &coord,
              pd,
              &backend,
              policy,
              &usage_abort_tok,
            )
            .await;
          }
        }
      }
    }
    if ran_rpc {
      drain_source_invalidation(input.source, &engine, &mut watch);
    }
    if source_open {
      // Wait for either the periodic tick or a local invalidation, so a DDL on
      // any worker reaches the SQL cores without a full sleep interval.
      match select(sleep(Duration::from_millis(10)), input.source.recv()).await {
        Either::Left(()) => {}
        Either::Right(Ok(msg)) => {
          let invalidation = RuntimeInvalidation::from(msg);
          let _ = engine.apply_invalidation(invalidation);
          let _ = watch.publish_invalidation(invalidation.key, invalidation.commit_ts);
          drain_source_invalidation(input.source, &engine, &mut watch);
        }
        Either::Right(Err(_)) => source_open = false,
      }
    } else {
      sleep(Duration::from_millis(10)).await;
    }
  }
  // A clean shutdown drops the node heartbeat immediately instead of leaving
  // it to expire after the lease TTL.
  let _ = engine.release_node_lease(TimeoutBudget::empty()).await;
  if let Some(feed) = cdc.as_mut() {
    feed.abort();
  }
  collector.drain_limit_with(usize::MAX, &mut mirror);
  let shutdown_abort = AbortSource::new();
  let shutdown_tok = shutdown_abort.token();
  let shutdown_res = collector
    .flush_with(
      &usage_store,
      usage_flush_budget(usage_flush_ms),
      &shutdown_tok,
      &mut mirror,
    )
    .await
    .map_err(|err| format!("infra shutdown usage flush failed: {err}"));
  shutdown_abort.abort();
  shutdown_res?;
  Ok(())
}
