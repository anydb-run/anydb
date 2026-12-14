//! Pinned `N + 1` topology: one Infra core plus the SQL worker cores.

use core::{
  future::{Future, pending},
  result::Result as CoreResult,
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use anydb_base::{LeaseOwnerId, TimeoutBudget, Tso};
use anydb_catalog::CatalogInvalidation;
use anydb_cdc::{ChangeWatcher, InvalidationKey, WatchWorker};
use anydb_ddl::{GcAdvance, GcQueue, GcRun};
use anydb_engine_spi::UsageSinkSpi;
use anydb_kv::{GcCoordinator, KvClient, TiKvClient};
use anydb_plugin_spi::PluginSet;
use anydb_runtime::{
  AnyDbConfig, Error, Result,
  runtime::{CdcFeedSpi, CdcOpen, GrpcFeed, advance_gc_with_pd, coalesce_batch_invalidation_li},
};
use anydb_usage::{
  DAY_MS, DEFAULT_FLUSH_DRAIN_LIMIT, HOUR_MS, UsageReceiver, UsageSender, channel_pair,
};
use hio::{
  CoreCtx, Either,
  chan::{MAsyncRx, MAsyncTx, TryRecvErr, mpmc},
  rt::{PlatWake, tuning::CoreState},
  select, spawn_local,
  time::{sleep, timeout},
  topo::{Placement, Topology, pin_verify, probe},
};
use hio_sync::AbortSource;

use super::{
  CoreBoot, CoreRole, GC_ADVANCE_TTL_SEC, GC_LEASE_RENEW_INTERVAL_MS, GC_LEASE_TTL_MS,
  TopologyRuntime, USAGE_PRUNE_INTERVAL_MS, builder, cdc, infra_rpc_budget,
};
use crate::{
  cluster::NODE_LEASE_TTL_MS,
  engine::{EngineCtx, RuntimeInvalidation},
  sql::util::unix_now_ms,
};

/// Ring depth of the cross-core invalidation rings.
pub(crate) const MESH_RING_CAP: usize = 2048;
/// Ring depth of the worker-to-Infra control queue.
pub(crate) const CONTROL_RING_CAP: usize = 256;
/// Depth of the worker usage flush queue.
pub(crate) const USAGE_RING_CAP: usize = 8192;
/// Bounded deadline granted to one usage flush pass.
pub(crate) const USAGE_FLUSH_TIMEOUT_MS: u64 = 5_000;

/// Builds a bounded statement budget for one usage flush round.
pub(crate) fn usage_flush_budget(interval_ms: u64) -> TimeoutBudget {
  let wait_ms = interval_ms.max(USAGE_FLUSH_TIMEOUT_MS);
  TimeoutBudget::new(
    Some(Instant::now() + Duration::from_millis(wait_ms)),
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
  let topo =
    probe().map_err(|err| Error::Runtime(Box::new(format!("topology probe failed: {err}"))))?;
  let core_cnt = topo.select_core_li(cfg.core_cnt(), place.clone()).len();
  if core_cnt < 2 {
    return Err(Error::Runtime(Box::new(String::from(
      "the N + 1 topology needs one Infra and at least one SQL core",
    ))));
  }
  let worker_cnt = core_cnt.saturating_sub(1);
  let (usage_sender, usage_receiver) = channel_pair(USAGE_RING_CAP);
  let (usage_recv_tx, usage_recv_rx) = mpmc::bounded_async::<UsageReceiver>(1);
  usage_recv_tx
    .try_send(usage_receiver)
    .map_err(|_| Error::Runtime(Box::new(String::from("usage receiver routing failed"))))?;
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
  .map_err(|err| Error::Runtime(Box::new(format!("topology boot failed: {err}"))))?;
  if result.len() != core_cnt {
    return Err(Error::Runtime(Box::new(format!(
      "topology started {} of {core_cnt} cores",
      result.len()
    ))));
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
    Some(err) => Err(Error::Runtime(Box::new(err))),
    None => Ok(boot_li),
  }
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
    if channel.done.send(()).await.is_err() {
      log::warn!("anydb: Infra core closed the done channel before worker completion");
    }
    return Err(String::from("Infra core closed the wake channel"));
  }
  let engine = match boot(cfg.clone(), ctx.core_idx).await {
    Ok(engine) => {
      if let Err(err) = engine.apply_plugin_set(plugin_set) {
        if channel.done.send(()).await.is_err() {
          log::warn!("anydb: Infra core closed the done channel before worker completion");
        }
        return Err(err.to_string());
      }
      Rc::new(engine)
    }
    Err(err) => {
      if channel.done.send(()).await.is_err() {
        log::warn!("anydb: Infra core closed the done channel before worker completion");
      }
      return Err(err.to_string());
    }
  };
  engine.set_usage_sink(channel.usage.sink());
  if let Err(err) = builder::bootstrap_default_catalog(&engine).await {
    if channel.done.send(()).await.is_err() {
      log::warn!("anydb: Infra core closed the done channel before worker completion");
    }
    return Err(err.to_string());
  }
  {
    let renew_engine = Rc::clone(&engine);
    let renew_stop = channel.stop.clone();
    spawn_local(super::renew::run_advisory_renewal(
      renew_engine,
      async move {
        let _ = renew_stop.recv().await;
      },
    ));
  }
  let invalidation = match timeout(Duration::from_secs(5), endpoint_rx.recv()).await {
    Ok(Ok(endpoint)) => endpoint,
    Ok(Err(err)) => {
      if channel.done.send(()).await.is_err() {
        log::warn!("anydb: Infra core closed the done channel before worker completion");
      }
      return Err(format!(
        "Infra core closed the invalidation endpoint: {err}"
      ));
    }
    Err(_) => {
      if channel.done.send(()).await.is_err() {
        log::warn!("anydb: Infra core closed the done channel before worker completion");
      }
      return Err(String::from(
        "Infra core did not publish the invalidation endpoint",
      ));
    }
  };
  // Databases are loaded lazily by the first session that names them, at a TSO
  // at or after the feed's start timestamp, so no eager cluster scan is needed.
  let outcome = worker(ctx.core_idx, engine, invalidation).await;
  if channel.done.send(()).await.is_err() {
    log::warn!("anydb: Infra core closed the done channel before worker completion");
  }
  outcome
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
  let start_ts = Tso::new(
    engine
      .store
      .tso
      .tso()
      .await
      .map_err(|err| format!("infra feed start timestamp: {err}"))?,
  );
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
  let keyspace_id = engine.store.keyspace.id().get();
  let mut cdc_checkpoint = start_ts.get();
  let mut cdc = cdc::build_feed::<B, S>(&engine, start_ts).map_err(|err| err.to_string())?;
  let receiver = input
    .usage_recv
    .try_recv()
    .map_err(|_| String::from("usage receiver was not routed to the Infra core"))?;
  let mut collector = receiver.into_collector(engine.node_id.get(), unix_now_ms());
  let usage_store = engine.usage_store().map_err(|err| err.to_string())?;
  let mirror_sink = input.usage_mirror.map(UsageSender::sink);
  let usage_abort = AbortSource::new();
  let usage_abort_tok = usage_abort.token();
  let stop_rx = input.stop.clone();
  spawn_local(async move {
    // A closed sender is the normal graceful-stop signal of the stop bus, so
    // the abort must fire without reporting a spurious warning.
    if let Err(err) = stop_rx.recv().await {
      log::debug!("anydb: infra usage abort wait closed before shutdown: {err}");
    }
    usage_abort.abort();
  });
  let mut mirror = |slice| {
    if let Some(sink) = &mirror_sink {
      sink.record_slice(slice);
    }
  };
  let mut done_cnt = 0_usize;
  let mut gc_epoch = 1_u64;
  let gc_owner_id = LeaseOwnerId::generate().map_err(|err| err.to_string())?;
  let usage_flush_ms = cfg.usage_flush_interval_ms.max(1);
  let mut last_usage_flush_ms = unix_now_ms();
  // A failed persist leaves retry work behind even when the rollup is empty, so
  // the next attempt is scheduled instead of waiting for fresh usage.
  let mut usage_retry_at_ms = 0_u64;
  let mut last_prune_ms = last_usage_flush_ms;
  let mut last_gc_ms = 0_u64;
  let mut last_node_lease_ms = 0_u64;
  let mut last_node_lease_ver = 0_u64;
  let mut cdc_backoff_ms = 0_u64;
  let mut cdc_retry_at_ms = 0_u64;
  let mut coalesced_li: Vec<(InvalidationKey, Tso)> = Vec::new();
  // An injected static backend owns its GC control plane; a real cluster always
  // installs a PD source. Report the absent source once instead of silently
  // disabling every GC tick.
  let gc_pd = engine.runtime.gc.as_deref();
  if gc_pd.is_none() {
    log::warn!("anydb: infra GC control plane is unavailable; GC advance stays disabled");
  }
  // A dropped source only wakes the loop once; the pending branch below keeps
  // the core from busy-spinning on a permanently closed receiver.
  let mut source_open = true;
  // A feed body that reports nothing ready returns immediately, so only that
  // case caps the wait window; a parking feed wakes on its own branch.
  let mut cdc_idle = false;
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
    // One select drives CDC, local DDL wakeups, shutdown, worker completion and
    // the nearest lease/usage/GC deadline, so the core never runs two
    // independent timers with their own jitter.
    let now_ms = unix_now_ms();
    // Mount the usage deadline only when there is accumulated, unflushed usage
    // or a failed persist to retry. An idle engine never wakes for usage alone.
    let usage_due = if collector.rollup().is_empty() && usage_retry_at_ms == 0 {
      u64::MAX
    } else {
      let periodic = last_usage_flush_ms.saturating_add(usage_flush_ms);
      if usage_retry_at_ms == 0 {
        periodic
      } else {
        periodic.min(usage_retry_at_ms)
      }
    };
    let lease_due = if last_node_lease_ms == 0 {
      now_ms
    } else {
      last_node_lease_ms.saturating_add(NODE_LEASE_TTL_MS / 3)
    };
    let gc_due = if last_gc_ms == 0 {
      now_ms
    } else {
      last_gc_ms.saturating_add(GC_LEASE_RENEW_INTERVAL_MS)
    };
    let mut wait_ms = usage_due.min(lease_due).min(gc_due).saturating_sub(now_ms);
    // A saturated router ring must never park the core long enough to serve a
    // stale descriptor: keep pumping the pending mesh before the deadline.
    if watch.has_pending() {
      wait_ms = 0;
    }
    // A failed feed is retried after an exponential backoff instead of
    // spinning on the same terminal error, but the periodic control block
    // below still runs on every wake-up.
    if cdc_retry_at_ms > now_ms {
      wait_ms = wait_ms.min(cdc_retry_at_ms.saturating_sub(now_ms));
    }
    let source_next = async {
      if source_open {
        input.source.recv().await
      } else {
        pending().await
      }
    };
    // A feed body that already reported "nothing ready" is parked for the
    // bounded window instead of being polled again immediately.
    let cdc_next = async {
      if cdc_idle || unix_now_ms() < cdc_retry_at_ms {
        pending().await
      } else {
        cdc.next().await
      }
    };
    let event = select(
      select(
        select(cdc_next, source_next),
        select(input.stop.recv(), input.done_rx.recv()),
      ),
      sleep(Duration::from_millis(wait_ms)),
    )
    .await;
    match event {
      // The deadline branch wakes the periodic block and re-arms the idle feed.
      Either::Right(()) => cdc_idle = false,
      Either::Left(Either::Left(Either::Left(batch))) => match batch {
        Ok(Some(batch)) => {
          coalesce_batch_invalidation_li(&batch.change_li, &mut coalesced_li);
          for &(key, commit_ts) in &coalesced_li {
            engine.apply_cdc_invalidation(key, commit_ts);
            cdc::publish_invalidation(&mut watch, key, commit_ts)?;
          }
          cdc::apply_node_lease_change_li(&engine, &batch.change_li);
          cdc_checkpoint = cdc_checkpoint.max(batch.resolved_ts.get());
          cdc_idle = batch.change_li.is_empty();
          cdc_backoff_ms = 0;
          cdc_retry_at_ms = 0;
        }
        Ok(None) => cdc_idle = true,
        Err(err) => {
          let (feed, ts) = cdc::reconnect::<B, S>(&engine, cdc_checkpoint).await?;
          log::warn!("anydb: infra catalog CDC feed failed, rebuilding from {ts}: {err}");
          let ts = Tso::new(ts);
          engine.apply_invalidation(RuntimeInvalidation::from_key(InvalidationKey::All, ts));
          cdc::publish_invalidation(&mut watch, InvalidationKey::All, ts)?;
          cdc = feed;
          cdc_checkpoint = ts.get();
          cdc_idle = false;
          cdc_backoff_ms = cdc::next_backoff(cdc_backoff_ms);
          cdc_retry_at_ms = unix_now_ms().saturating_add(cdc_backoff_ms);
        }
      },
      Either::Left(Either::Left(Either::Right(src))) => match src {
        Ok(msg) => {
          let invalidation = RuntimeInvalidation::from(msg);
          engine.apply_invalidation(invalidation);
          cdc::publish_invalidation(&mut watch, invalidation.key, invalidation.commit_ts)?;
        }
        Err(_) => source_open = false,
      },
      // A shutdown notice or a closed stop channel ends the loop.
      Either::Left(Either::Right(Either::Left(_))) => break,
      Either::Left(Either::Right(Either::Right(done))) => match done {
        Ok(()) => done_cnt = done_cnt.saturating_add(1),
        // No sender remains, so no further completion can arrive.
        Err(_) => break,
      },
    }
    cdc::drain_source_invalidation(input.source, &engine, &mut watch)?;
    collector.drain_limit_with(DEFAULT_FLUSH_DRAIN_LIMIT, &mut mirror);
    let now_ms = unix_now_ms();
    // A slow RPC below must not hold a local DDL wakeup back, so the source is
    // drained again once the periodic block finishes.
    let mut ran_rpc = false;
    if usage_due <= now_ms {
      last_usage_flush_ms = now_ms;
      ran_rpc = true;
      match collector
        .flush_with(
          &usage_store,
          usage_flush_budget(usage_flush_ms),
          &usage_abort_tok,
          &mut mirror,
        )
        .await
      {
        Ok(_) => usage_retry_at_ms = 0,
        Err(err) => {
          // Retry on the flush interval instead of spinning on a failing store.
          usage_retry_at_ms = now_ms.saturating_add(usage_flush_ms);
          log::debug!("anydb: infra periodic usage flush failed: {err}");
        }
      }
    }
    // Publish as soon as the applied catalog version advances: schema
    // convergence barriers poll the lease row, so waiting for the periodic
    // heartbeat would stall every local DDL for up to a third of the TTL.
    let applied_ver = engine.applied_schema_epoch();
    if last_node_lease_ms == 0
      || applied_ver > last_node_lease_ver
      || now_ms.saturating_sub(last_node_lease_ms) >= NODE_LEASE_TTL_MS / 3
    {
      last_node_lease_ms = now_ms;
      last_node_lease_ver = applied_ver;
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
        &engine.catalog.kv,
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
        let ts = match engine.store.tso.tso().await {
          Ok(ts) => Some(ts),
          Err(err) => {
            log::warn!("anydb: infra GC advance timestamp failed: {err}");
            None
          }
        };
        if let Some(ts) = ts
          && let Some(pd) = gc_pd
        {
          let policy = GcAdvance {
            lease_held: true,
            candidate: ts,
            ttl: GC_ADVANCE_TTL_SEC,
          };
          let coord = GcCoordinator::new(
            &engine.store.keyspace,
            u16::try_from(anydb_catalog::SYS_GC_LEASE).unwrap_or(u16::MAX),
          );
          let run = GcRun {
            policy,
            budget: infra_rpc_budget(),
            abort: &usage_abort_tok,
          };
          if let Err(err) = advance_gc_with_pd(engine.gc_queue(), &coord, pd, &backend, run).await {
            log::warn!("anydb: infra GC advance failed: {err}");
          }
        }
      }
    }
    if ran_rpc {
      cdc::drain_source_invalidation(input.source, &engine, &mut watch)?;
    }
  }
  // A clean shutdown drops the node heartbeat immediately instead of leaving
  // it to expire after the lease TTL; a failed release is reported because the
  // row then lingers until it expires.
  if let Err(err) = engine.release_node_lease(TimeoutBudget::empty()).await {
    log::warn!("anydb: infra node lease release failed: {err}");
  }
  cdc.abort();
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

/// Merges one resolved timestamp into the per-core full-invalidation mark.
pub(crate) fn merge_dirty(dirty_li: &mut [Option<Tso>], core: usize, resolved_ts: Tso) {
  if let Some(slot) = dirty_li.get_mut(core) {
    *slot = Some(slot.map_or(resolved_ts, |prev| prev.max(resolved_ts)));
  }
}
