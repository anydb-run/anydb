//! SQL worker core startup, execution, and shutdown.

use anydb_exec::parallel::spawn_worker;
use anydb_usage_worker::LocalUsageTx;

use super::*;
use crate::{
  instance::{builder, run_advisory_renewal},
  sql::flush_engine_table_locks,
};

/// Depth of each Infra-to-worker watermark summary ring.
const WATERMARK_SUMMARY_CAP: usize = 64;
/// Bounded fallback wait for Infra flush after `stop` has already closed.
const INFRA_FLUSH_WAIT_TIMEOUT_MS: u64 =
  USAGE_FLUSH_TIMEOUT_MS * 2 + USAGE_SHUTDOWN_FLUSH_TIMEOUT_MS + 2_000;
/// Bounded wait for core 0 startup (query-gateway announce + coverage) to publish `InvalidationRx`.
const INVALIDATION_ENDPOINT_WAIT_TIMEOUT: Duration = Duration::from_secs(40);
/// Per-worker SPSC sender into the Infra wake multiplexer.
type WakeTx = AsyncTx<spsc::Ring<WakePair>>;
/// Per-worker SPSC sender into the Infra completion multiplexer.
type DoneTx = AsyncTx<spsc::Ring<()>>;

/// Control channels handed to one SQL worker core.
struct SqlChannel<'a> {
  usage: &'a UsageSender,
  usage_batch: Option<LocalUsageTx>,
  report: &'a CoreReportTx,
  wake: WakeTx,
  done: DoneTx,
  /// Shutdown receiver observed by the core's background advisory renewal.
  stop: &'a StopRx,
  /// Broadcast receiver closed by Infra after `collector.flush` completes.
  infra_flushed: &'a StopRx,
  /// Whether SQL core startup should seed the default org/db/role catalog.
  seed: bool,
  /// Optional boot-readiness signal gating background SQL tasks.
  boot_ready: Option<BootReadySignal>,
}

/// Routed SQL-core channels handed from `run_topology_with_mode`.
pub(super) struct SqlRoute<'a> {
  pub(super) usage: &'a UsageSender,
  pub(super) usage_batch_slot_li: &'a [UsageBatchSlotRx],
  pub(super) report: &'a CoreReportTx,
  pub(super) wake_slot_li: &'a [ChanSlotRx<WakePair>],
  pub(super) done_slot_li: &'a [ChanSlotRx<()>],
  pub(super) stop: &'a StopRx,
  pub(super) infra_flushed: &'a StopRx,
  pub(super) seed: bool,
  pub(super) ctx: &'a CoreCtx,
  pub(super) boot_ready: Option<&'a BootReadySignal>,
}

/// Flushes local usage, node core state, and signals completion on exit.
async fn finish_sql_core<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &Rc<EngineCtx<B, P>>,
  core_slot: impl Sized,
  done: &mut DoneTx,
) -> CoreResult<(), String> {
  let usage_err = engine
    .flush_local_usage_shutdown()
    .await
    .err()
    .map(|err| format!("worker local usage shutdown flush failed: {err}"));
  if let Err(err) = flush_engine_table_locks(engine, usage_flush_budget()).await {
    log::warn!(
      "anydb: worker table lock shutdown cleanup failed: {}",
      err.message
    );
  }
  engine.flush_core_exit().await;
  drop(core_slot);
  send_done(done).await;
  match usage_err {
    Some(err) => Err(err),
    None => Ok(()),
  }
}

/// Combines a worker's primary failure with any local usage shutdown flush failure.
fn merge_worker_shutdown(
  primary: CoreResult<(), String>,
  shutdown: CoreResult<(), String>,
) -> CoreResult<(), String> {
  match (primary, shutdown) {
    (Ok(()), Ok(())) => Ok(()),
    (Err(err), Ok(())) => Err(err),
    (Ok(()), Err(err)) => Err(err),
    (Err(primary), Err(shutdown)) => Err(format!("{primary}; {shutdown}")),
  }
}

/// Notifies the Infra core that this SQL worker finished.
async fn send_done(done: &mut DoneTx) {
  if done.send(()).await.is_err() {
    log::warn!("anydb: Infra core closed the done channel before worker completion");
  }
}

/// Waits until Infra closes `infra_flushed` after `collector.flush`.
///
/// While `stop` remains open (sibling workers are still draining under
/// `shutdown_grace_ms`), this waits without a short wall-clock timeout so early
/// exiting workers never close shared backends ahead of Infra's final flush.
/// Once `stop` closes, a bounded fallback guards against core 0 exiting without
/// dropping `infra_flushed_tx`.
async fn wait_infra_usage_flushed(core_idx: usize, stop: &StopRx, infra_flushed: &StopRx) {
  if matches!(
    select(infra_flushed.recv(), stop.recv()).await,
    Either::Left(_)
  ) {
    return;
  }
  if timeout(
    Duration::from_millis(INFRA_FLUSH_WAIT_TIMEOUT_MS),
    infra_flushed.recv(),
  )
  .await
  .is_err()
  {
    log::warn!(
      "anydb: SQL core {core_idx} timed out waiting for Infra usage flush after stop; closing backend"
    );
  }
}

/// Resolves routed SQL channels and runs one SQL core (or waits for Infra flush on routing failure).
pub(super) async fn run_sql_core_entry<B, P, Boot, Bf, W, Fut, PostStop, Pfut>(
  cfg: &AnyDbConfig,
  plugin_set: &PluginSet,
  hooks: (&W, Option<&PostStop>),
  route: SqlRoute<'_>,
  boot: &Boot,
) -> CoreResult<(), String>
where
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B, P>>>,
  W: Fn(usize, Rc<EngineCtx<B, P>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
  PostStop: Fn(usize, CoreResult<(), String>) -> Pfut + Sync,
  Pfut: Future<Output = CoreResult<(), String>>,
{
  let (_, post_flush_stop) = hooks;
  let slot_idx = route.ctx.core_idx.saturating_sub(1);
  let wake = route
    .wake_slot_li
    .get(slot_idx)
    .and_then(|rx| rx.try_recv().ok())
    .ok_or_else(|| String::from("wake sender was not routed to the SQL core"));
  let done = route
    .done_slot_li
    .get(slot_idx)
    .and_then(|rx| rx.try_recv().ok())
    .ok_or_else(|| String::from("done sender was not routed to the SQL core"));
  match (wake, done) {
    (Ok(wake), Ok(done)) => {
      let mut channel = SqlChannel {
        usage: route.usage,
        usage_batch: route
          .usage_batch_slot_li
          .get(slot_idx)
          .and_then(|rx| rx.try_recv().ok()),
        report: route.report,
        wake,
        done,
        stop: route.stop,
        infra_flushed: route.infra_flushed,
        seed: route.seed,
        boot_ready: route.boot_ready.cloned(),
      };
      pinned(|| sql_core(cfg, plugin_set, route.ctx, hooks, &mut channel, boot)).await
    }
    (Err(err), _) | (_, Err(err)) => {
      wait_infra_usage_flushed(route.ctx.core_idx, route.stop, route.infra_flushed).await;
      finish_with_post_stop(route.ctx.core_idx, Err(err), post_flush_stop).await
    }
  }
}

/// Runs one SQL worker core and waits for Infra's post-usage-flush signal before closing backends.
async fn sql_core<B, P, Boot, Bf, W, Fut, PostStop, Pfut>(
  cfg: &AnyDbConfig,
  plugin_set: &PluginSet,
  ctx: &CoreCtx,
  hooks: (&W, Option<&PostStop>),
  channel: &mut SqlChannel<'_>,
  boot: &Boot,
) -> CoreResult<(), String>
where
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B, P>>>,
  W: Fn(usize, Rc<EngineCtx<B, P>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
  PostStop: Fn(usize, CoreResult<(), String>) -> Pfut + Sync,
  Pfut: Future<Output = CoreResult<(), String>>,
{
  let (worker, post_flush_stop) = hooks;
  let outcome = run_sql_core_inner(cfg, plugin_set, ctx, worker, channel, boot).await;
  wait_infra_usage_flushed(ctx.core_idx, channel.stop, channel.infra_flushed).await;
  finish_with_post_stop(ctx.core_idx, outcome, post_flush_stop).await
}

async fn run_sql_core_inner<B, P, Boot, Bf, W, Fut>(
  cfg: &AnyDbConfig,
  plugin_set: &PluginSet,
  ctx: &CoreCtx,
  worker: &W,
  channel: &mut SqlChannel<'_>,
  boot: &Boot,
) -> CoreResult<(), String>
where
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B, P>>>,
  W: Fn(usize, Rc<EngineCtx<B, P>>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  let (endpoint_tx, endpoint_rx) = mpmc::one_async::<InvalidationRx>();
  let (summary_tx, summary_rx) = spsc::bounded_async::<NodeWatermarkSummary>(WATERMARK_SUMMARY_CAP);
  if channel
    .wake
    .send((
      ctx.core_idx,
      ctx.local_wake(),
      ctx.core_state().clone(),
      endpoint_tx,
      summary_tx,
    ))
    .await
    .is_err()
  {
    send_done(&mut channel.done).await;
    return Err(String::from("Infra core closed the wake channel"));
  }
  let engine = match boot(cfg.clone(), ctx.core_idx).await {
    Ok(engine) => {
      if let Err(err) = engine.apply_plugin_set(plugin_set) {
        send_done(&mut channel.done).await;
        return Err(err.to_string());
      }
      if let Err(err) = engine.set_core_id(ctx.core_idx) {
        send_done(&mut channel.done).await;
        return Err(err.to_string());
      }
      Rc::new(engine)
    }
    Err(err) => {
      send_done(&mut channel.done).await;
      return Err(err.to_string());
    }
  };
  let core_slot =
    engine.register_worker_node_core(ctx.core_idx, channel.report.clone(), summary_rx);
  engine.set_org_interest_tx(ctx.core_idx, channel.report.clone());
  engine.set_usage_sink(channel.usage.sink());
  if let Some(batch_tx) = channel.usage_batch.take() {
    engine.set_local_usage_tx(batch_tx);
  }
  if channel.seed
    && let Err(err) = pinned(|| builder::bootstrap_default_catalog(&engine)).await
  {
    let shutdown = finish_sql_core(&engine, core_slot, &mut channel.done).await;
    return merge_worker_shutdown(Err(err.to_string()), shutdown);
  }
  {
    let renew_engine = Rc::clone(&engine);
    let renew_stop = channel.stop.clone();
    let wait_stop = renew_stop.clone();
    let renew_boot = channel.boot_ready.clone();
    spawn_local(async move {
      if !wait_boot_ready(renew_boot.as_ref(), &wait_stop).await {
        return;
      }
      run_advisory_renewal(renew_engine, async move {
        let _ = renew_stop.recv().await;
      })
      .await;
    });
  }
  let mut invalidation = match select(
    channel.stop.recv(),
    timeout(INVALIDATION_ENDPOINT_WAIT_TIMEOUT, endpoint_rx.recv()),
  )
  .await
  {
    Either::Left(_) => return finish_sql_core(&engine, core_slot, &mut channel.done).await,
    Either::Right(Ok(Ok(endpoint))) => endpoint,
    Either::Right(Ok(Err(err))) => {
      let shutdown = finish_sql_core(&engine, core_slot, &mut channel.done).await;
      return merge_worker_shutdown(
        Err(format!(
          "Infra core closed the invalidation endpoint: {err}"
        )),
        shutdown,
      );
    }
    Either::Right(Err(_)) => {
      let shutdown = finish_sql_core(&engine, core_slot, &mut channel.done).await;
      return merge_worker_shutdown(
        Err(String::from(
          "Infra core did not publish the invalidation endpoint",
        )),
        shutdown,
      );
    }
  };
  if let Some(endpoint) = invalidation.take_parallel_endpoint() {
    let (client, worker_service) = endpoint.split();
    engine.install_parallel_client(Rc::new(client));
    spawn_worker(worker_service);
  }
  // Databases are loaded lazily by the first session that names them, at a TSO
  // at or after the feed's start timestamp, so no eager cluster scan is needed.
  let report_abort = AbortSource::new();
  let report_token = report_abort.token();
  spawn_local_usage_flusher(
    Rc::clone(&engine),
    report_token.clone(),
    channel.boot_ready.clone(),
    channel.stop.clone(),
  );
  // Mirror initial control watermark once; subsequent updates are pushed
  // event-driven after applying catalog invalidations.
  engine.report_applied_control_ts();
  let exit_engine = Rc::clone(&engine);
  let outcome = worker(ctx.core_idx, engine, invalidation).await;
  report_abort.abort();
  let shutdown = finish_sql_core(&exit_engine, core_slot, &mut channel.done).await;
  merge_worker_shutdown(outcome, shutdown)
}
