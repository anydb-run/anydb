use std::cell::RefCell;

use anydb_cdc::{DEFAULT_PENDING_CAP, InvalidationKey, WatchRouter};
use anydb_ddl::GcLeaseStamp;
use anydb_exec::parallel::{PARALLEL_QUEUE_CAP, ParallelEndpoint};
use anydb_plugin_core::PluginSet;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_usage::{
  HOUR_MS, SETTLE_GRACE_MS, UsageReceiver, UsageSender, channel_pair, settleable_hour_from_ms,
};
use hio_chan::{
  AsyncTx, CloseHandle, MAsyncRx, MAsyncTx, Mux, mpmc, mpsc, oneshot::OneshotTx, spsc,
};
use hio_exec::{CoreState, cold_pin, spawn_local, timeout};
use hio_sync::AbortSource;

use super::{usage_batch::*, *};
use crate::{
  engine::{LOCAL_USAGE_BATCH_RING_CAP, LOCAL_USAGE_FLUSH_INTERVAL_MS},
  instance::{
    CoreRole, cdc,
    gc_maint::{GcLeaseReq, MaintCursorState, ensure_gc_lease, run_holder_sweeps},
    index_recovery,
    infra::{CoreClient, SsiGcCursor, finish_node_shutdown, gc_ssi_epoch_tick},
  },
  sql::{pinned, util::unix_now_ms},
};

mod infra;
mod report;
mod sql;

use self::{
  infra::infra_core,
  report::{BootReportDrain, LeasePublishStamp, drain_report_li, wait_boot_gate},
  sql::{SqlRoute, run_sql_core_entry},
};

/// Depth of the worker-to-Infra watermark/snapshot report ring.
const CORE_REPORT_CAP: usize = 256;
/// Completion sender of one worker invalidation endpoint.
type EndpointTx = MAsyncTx<mpmc::One<InvalidationRx>>;
/// Live wake handle, executor state, invalidation endpoint sender and summary sender of one SQL core.
type WakePair = (usize, PlatWake, CoreState, EndpointTx, SummaryTx);
/// Infra multiplexer receiving one startup wake pair per SQL worker.
type WakeMux = Mux<spsc::Ring<WakePair>>;
/// Single-slot handoff routing the usage receiver to the Infra core.
type UsageRecvRx = MAsyncRx<mpmc::One<UsageReceiver>>;
/// Single-slot handoff routing the node report receiver to the Infra core.
type ReportRecvRx = MAsyncRx<mpmc::One<CoreReportRx>>;
/// Infra multiplexer receiving one exit notice per SQL worker.
type DoneMux = Mux<spsc::Ring<()>>;
/// One worker core state reported to the Infra core, stored by dense core index.
type ReportedWake = Option<(PlatWake, CoreState, EndpointTx, SummaryTx)>;

/// Inputs of the dedicated Infra core.
struct InfraInput<'a> {
  stop: &'a StopRx,
  source: &'a MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  worker_cnt: usize,
  wake_mux: WakeMux,
  usage_recv: &'a UsageRecvRx,
  usage_batch_recv: &'a UsageBatchMuxRx,
  report_recv: &'a ReportRecvRx,
  done_mux: DoneMux,
  /// Broadcast close handle released after `collector.flush` finishes.
  infra_flushed_tx: Option<CloseHandle<mpmc::Null>>,
  origin_wake: &'a PlatWake,
  origin_state: &'a CoreState,
  boot_ready: Option<&'a BootReadySignal>,
}

/// Cross-core channel bus allocated once per topology run.
pub(super) struct TopologyBus {
  usage_sender: UsageSender,
  usage_recv_rx: UsageRecvRx,
  report_tx: CoreReportTx,
  report_recv_rx: ReportRecvRx,
  wake_mux_rx: MuxSlotRx<WakePair>,
  wake_slot_li: Vec<ChanSlotRx<WakePair>>,
  done_mux_rx: MuxSlotRx<()>,
  done_slot_li: Vec<ChanSlotRx<()>>,
  infra_flushed_slot: MAsyncRx<mpmc::One<CloseHandle<mpmc::Null>>>,
  infra_flushed_rx: StopRx,
  usage_batch_mux_rx: UsageBatchMuxRx,
  usage_batch_slot_li: Vec<UsageBatchSlotRx>,
}

impl TopologyBus {
  pub(super) fn new(worker_cnt: usize) -> Result<Self> {
    let (usage_sender, usage_receiver) = channel_pair(USAGE_RING_CAP);
    let usage_recv_rx = handoff_one(usage_receiver, "usage receiver routing failed")?;
    // Retained on `mpsc::bounded_async`: `CoreReportTx` is cloned across tasks in
    // `cluster/lease.rs`, outside this change scope.
    let (report_tx, report_rx) = mpsc::bounded_async::<CoreReport>(CORE_REPORT_CAP);
    let report_recv_rx = handoff_one(report_rx, "node report receiver routing failed")?;
    let (wake_mux_rx, wake_slot_li) = spsc_mux_slots::<WakePair>(worker_cnt, "wake")?;
    let (done_mux_rx, done_slot_li) = spsc_mux_slots::<()>(worker_cnt, "done")?;
    let (infra_flushed_tx, infra_flushed_rx) = mpmc::null_async();
    let infra_flushed_slot = handoff_one(infra_flushed_tx, "infra flushed routing failed")?;
    let (usage_batch_mux_rx, usage_batch_slot_li) =
      spsc_batch_mux_slots(worker_cnt, LOCAL_USAGE_BATCH_RING_CAP, "usage_batch")?;
    Ok(Self {
      usage_sender,
      usage_recv_rx,
      report_tx,
      report_recv_rx,
      wake_mux_rx,
      wake_slot_li,
      done_mux_rx,
      done_slot_li,
      infra_flushed_slot,
      infra_flushed_rx,
      usage_batch_mux_rx,
      usage_batch_slot_li,
    })
  }
}

/// Shared read-only run configuration passed to each pinned or unpinned core.
pub(super) struct CoreRunCtx<'a, Boot, W, PostStop> {
  pub(super) cfg: &'a AnyDbConfig,
  pub(super) plugin_set: &'a PluginSet,
  pub(super) boot: &'a Boot,
  pub(super) worker: &'a W,
  pub(super) post_flush_stop: Option<&'a PostStop>,
  pub(super) stop: &'a StopRx,
  pub(super) source: &'a MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  pub(super) worker_cnt: usize,
  pub(super) require_pin: bool,
  pub(super) seed: bool,
  pub(super) boot_ready: Option<&'a BootReadySignal>,
}

/// Executes one core (Infra or SQL) and returns its boot record paired with its outcome.
pub(super) async fn run_core_task<B, P, S, Boot, Bf, W, Fut, PostStop, Pfut>(
  ctx: CoreCtx,
  bus: &TopologyBus,
  run: &CoreRunCtx<'_, Boot, W, PostStop>,
) -> CoreBootOutcome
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
  let core_pinned = pin_verify(ctx.cpu.id);
  let role = if ctx.core_idx == 0 {
    CoreRole::Infra
  } else {
    CoreRole::Sql
  };
  let mut infra_flushed_tx = if role == CoreRole::Infra {
    bus.infra_flushed_slot.try_recv().ok()
  } else {
    None
  };
  let boot = CoreBoot {
    core_idx: ctx.core_idx,
    cpu_id: ctx.cpu.id,
    pinned: core_pinned,
    role,
  };
  if run.require_pin && !core_pinned {
    drop(infra_flushed_tx.take());
    return (
      boot,
      Err(format!(
        "CPU pin verification failed for core {} on cpu {}",
        ctx.core_idx, ctx.cpu.id
      )),
    );
  }
  // Move the role dispatch future out of `try_block_on`'s pinned stack frame
  // and build it inside `#[inline(never)] cold_pin`'s transient frame.
  let outcome = cold_pin(|| async {
    if role == CoreRole::Infra {
      run_infra_core_entry::<B, P, S, _, _, _, _>(
        run.cfg,
        InfraRoute {
          stop: run.stop,
          source: run.source,
          worker_cnt: run.worker_cnt,
          wake_mux_rx: &bus.wake_mux_rx,
          done_mux_rx: &bus.done_mux_rx,
          usage_recv_rx: &bus.usage_recv_rx,
          usage_batch_mux_rx: &bus.usage_batch_mux_rx,
          report_recv_rx: &bus.report_recv_rx,
          infra_flushed_tx: infra_flushed_tx.take(),
          ctx: &ctx,
          boot_ready: run.boot_ready,
        },
        run.boot,
        run.post_flush_stop,
      )
      .await
    } else {
      run_sql_core_entry(
        run.cfg,
        run.plugin_set,
        (run.worker, run.post_flush_stop),
        SqlRoute {
          usage: &bus.usage_sender,
          usage_batch_slot_li: &bus.usage_batch_slot_li,
          report: &bus.report_tx,
          wake_slot_li: &bus.wake_slot_li,
          done_slot_li: &bus.done_slot_li,
          stop: run.stop,
          infra_flushed: &bus.infra_flushed_rx,
          seed: run.seed,
          ctx: &ctx,
          boot_ready: run.boot_ready,
        },
        run.boot,
      )
      .await
    }
  })
  .await;
  (boot, outcome)
}

/// Routed Infra-core channels handed from `run_topology_with_mode`.
struct InfraRoute<'a> {
  pub(super) stop: &'a StopRx,
  pub(super) source: &'a MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  pub(super) worker_cnt: usize,
  pub(super) wake_mux_rx: &'a MuxSlotRx<WakePair>,
  pub(super) done_mux_rx: &'a MuxSlotRx<()>,
  pub(super) usage_recv_rx: &'a UsageRecvRx,
  pub(super) usage_batch_mux_rx: &'a UsageBatchMuxRx,
  pub(super) report_recv_rx: &'a ReportRecvRx,
  pub(super) infra_flushed_tx: Option<CloseHandle<mpmc::Null>>,
  pub(super) ctx: &'a CoreCtx,
  pub(super) boot_ready: Option<&'a BootReadySignal>,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EngineCtx<B, P> {
  /// Latest GC lease leadership published by the Infra core.
  ///
  /// Returns `Some` for a multi-core worker or Infra engine, and `None` for a
  /// single-core local engine that has no cross-core summary ring.
  #[must_use]
  pub fn gc_lease_held_summary(&self) -> Option<bool> {
    self.lease.watermark.with_client_mut(|slot| match slot {
      Some(CoreClient::Worker(worker)) => {
        worker.drain_summary();
        Some(
          worker
            .last_summary
            .is_some_and(|summary| summary.gc_lease_held),
        )
      }
      Some(CoreClient::Infra(infra)) => Some(
        infra
          .coord
          .borrow()
          .summary()
          .is_some_and(|summary| summary.gc_lease_held),
      ),
      Some(CoreClient::Local(_)) | None => None,
    })
  }
}

/// Disk retention moves once per hour, so one sweep per hour is sufficient.
const USAGE_SWEEP_INTERVAL_MS: u64 = HOUR_MS;
/// Minimum window an idle catalog CDC feed stays parked so fresh rows stay fast.
const CDC_IDLE_POLL_MIN_MS: u64 = 50;
/// Maximum window reached by the idle catalog CDC exponential backoff.
const CDC_IDLE_POLL_MAX_MS: u64 = 10_000;
/// Maximum shift so `CDC_IDLE_POLL_MIN_MS << shift` reaches `CDC_IDLE_POLL_MAX_MS`.
const CDC_IDLE_POLL_MAX_SHIFT: u8 = 8;
/// Minimum interval between lease writes triggered solely by `active_oldest` drift.
const ACTIVE_OLDEST_SYNC_MS: u64 = 1_000;

/// Advances the idle CDC backoff shift and returns the next parking window in ms.
pub(super) fn next_cdc_idle_delay_ms(shift: &mut u8) -> u64 {
  let delay = CDC_IDLE_POLL_MIN_MS.saturating_mul(1_u64 << (*shift).min(CDC_IDLE_POLL_MAX_SHIFT));
  *shift = shift.saturating_add(1).min(CDC_IDLE_POLL_MAX_SHIFT);
  delay.min(CDC_IDLE_POLL_MAX_MS)
}

/// Returns the next idle CDC parking deadline, restarting the backoff when `busy`.
pub(super) fn next_cdc_idle_park_ms(shift: &mut u8, busy: bool, now_ms: u64) -> u64 {
  if busy {
    *shift = 0;
    return 0;
  }
  now_ms.saturating_add(next_cdc_idle_delay_ms(shift))
}

/// Records one published invalidation against the cores it was routed to.
fn record_published_invalidation(
  coordinator: &RefCell<NodeCoordinator>,
  key: InvalidationKey,
  ts: u64,
) {
  // `invalidation.rs` skips `note_control_ts` + `report_applied_control_ts` for
  // `NodeLease`, so tracking it as a broadcast dispatch would permanently trap
  // unsubscribed worker cores below `last_dispatched_ts`.
  if matches!(key, InvalidationKey::NodeLease) {
    return;
  }
  let mut coord = coordinator.borrow_mut();
  if let Some(org_id) = key.routing_org_id() {
    coord.advance_filtered_org_watermark(org_id, ts);
  } else {
    coord.record_broadcast_dispatched(ts);
  }
}

/// Drains locally submitted invalidations and records their routed targets.
fn drain_source_invalidation<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  source: &MAsyncRx<mpmc::Ring<CatalogInvalidation>>,
  engine: &EngineCtx<B, P>,
  watch: &mut WatchRouter<PlatWake>,
  coordinator: &RefCell<NodeCoordinator>,
) -> CoreResult<(), String> {
  let mut processed = false;
  while let Ok(msg) = source.try_recv() {
    processed = true;
    let invalidation = RuntimeInvalidation::from(msg);
    engine.apply_invalidation(invalidation);
    cdc::publish_invalidation(watch, invalidation.key, invalidation.commit_ts)?;
    record_published_invalidation(coordinator, invalidation.key, invalidation.commit_ts.get());
  }
  if !processed {
    return cdc::drain_source_invalidation(source, engine, watch);
  }
  if watch.has_pending() {
    watch
      .pump(DEFAULT_PENDING_CAP)
      .map_err(|err| format!("invalidation pump failed: {err}"))?;
  }
  Ok(())
}

/// One core boot record paired with its execution outcome.
type CoreBootOutcome = (CoreBoot, CoreResult<(), String>);

fn is_infra_symptom(err: &str) -> bool {
  err.contains("SQL worker did not report")
    || err.contains("dropped its invalidation endpoint")
    || err.contains("aborted on stop")
}

fn is_sql_symptom(err: &str) -> bool {
  err.contains("Infra core closed")
    || err.contains("Infra core did not publish")
    || (err.contains("org cache interest ") && err.contains(" closed"))
    || err.contains("aborted on stop")
}

fn failure_priority(role: CoreRole, err: &str) -> u8 {
  match role {
    CoreRole::Infra if !is_infra_symptom(err) => 0,
    CoreRole::Sql if !is_sql_symptom(err) => 1,
    CoreRole::Sql => 2,
    CoreRole::Infra => 3,
  }
}

/// Selects the highest-priority root failure across all topology cores.
pub(super) fn pick_root_failure(result: Vec<CoreBootOutcome>) -> (Vec<CoreBoot>, Option<String>) {
  let mut boot_li = Vec::with_capacity(result.len());
  let mut failure: Option<(u8, String)> = None;
  for (boot, outcome) in result {
    let role = boot.role;
    let core_idx = boot.core_idx;
    boot_li.push(boot);
    if let Err(err) = outcome {
      log::error!("anydb: {role:?} core {core_idx} failed: {err}");
      let prio = failure_priority(role, &err);
      if failure
        .as_ref()
        .is_none_or(|(best_prio, _)| prio < *best_prio)
      {
        failure = Some((prio, err));
      }
    }
  }
  (boot_li, failure.map(|(_, err)| err))
}

/// Merges a core loop outcome with its post-flush backend shutdown outcome.
fn merge_core_outcome(
  primary: CoreResult<(), String>,
  post_flush: CoreResult<(), String>,
) -> CoreResult<(), String> {
  match (primary, post_flush) {
    (Ok(()), Ok(())) => Ok(()),
    (Err(err), Ok(())) | (Ok(()), Err(err)) => Err(err),
    (Err(primary_err), Err(post_err)) => {
      log::error!("anydb: core post-flush backend shutdown also failed: {post_err}");
      Err(primary_err)
    }
  }
}

/// Runs the optional post-flush shutdown hook and merges its outcome with `primary`.
pub(super) async fn finish_with_post_stop<PostStop, Pfut>(
  core_idx: usize,
  primary: CoreResult<(), String>,
  post_flush_stop: Option<&PostStop>,
) -> CoreResult<(), String>
where
  PostStop: Fn(usize, CoreResult<(), String>) -> Pfut + Sync,
  Pfut: Future<Output = CoreResult<(), String>>,
{
  let post_outcome = match post_flush_stop {
    Some(hook) => pinned(|| hook(core_idx, primary.clone())).await,
    None => Ok(()),
  };
  merge_core_outcome(primary, post_outcome)
}

/// Waits until boot readiness is signalled or shutdown wins; no gate is always ready.
pub(super) async fn wait_boot_ready(boot: Option<&BootReadySignal>, stop: &StopRx) -> bool {
  let Some(boot) = boot else {
    return true;
  };
  if stop.is_closed() || boot.cancel_rx.is_closed() {
    return false;
  }
  if boot.ready_rx.is_closed() {
    return true;
  }
  match select(
    stop.recv(),
    select(boot.ready_rx.recv(), boot.cancel_rx.recv()),
  )
  .await
  {
    Either::Right(Either::Left(_)) => !stop.is_closed() && !boot.cancel_rx.is_closed(),
    Either::Left(_) | Either::Right(Either::Right(_)) => false,
  }
}

/// Resolves routed Infra channels and runs the Infra core (or post-flush stop on routing failure).
async fn run_infra_core_entry<B, P, S, Boot, Bf, PostStop, Pfut>(
  cfg: &AnyDbConfig,
  mut route: InfraRoute<'_>,
  boot: &Boot,
  post_flush_stop: Option<&PostStop>,
) -> CoreResult<(), String>
where
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  S: CdcFeedSpi + CdcOpen<B>,
  Boot: Fn(AnyDbConfig, usize) -> Bf + Sync,
  Bf: Future<Output = Result<EngineCtx<B, P>>>,
  PostStop: Fn(usize, CoreResult<(), String>) -> Pfut + Sync,
  Pfut: Future<Output = CoreResult<(), String>>,
{
  let wake_mux = route
    .wake_mux_rx
    .try_recv()
    .map_err(|_| String::from("wake mux was not routed to the Infra core"));
  let done_mux = route
    .done_mux_rx
    .try_recv()
    .map_err(|_| String::from("done mux was not routed to the Infra core"));
  match (wake_mux, done_mux) {
    (Ok(wake_mux), Ok(done_mux)) => {
      let origin_wake = route.ctx.local_wake();
      let origin_state = route.ctx.core_state().clone();
      let mut input = InfraInput {
        stop: route.stop,
        source: route.source,
        worker_cnt: route.worker_cnt,
        wake_mux,
        usage_recv: route.usage_recv_rx,
        usage_batch_recv: route.usage_batch_mux_rx,
        report_recv: route.report_recv_rx,
        done_mux,
        infra_flushed_tx: route.infra_flushed_tx.take(),
        origin_wake: &origin_wake,
        origin_state: &origin_state,
        boot_ready: route.boot_ready,
      };
      pinned(|| infra_core::<B, P, S, _, _, _, _>(cfg, &mut input, boot, post_flush_stop)).await
    }
    (Err(err), _) | (_, Err(err)) => {
      drop(route.infra_flushed_tx.take());
      finish_with_post_stop(0, Err(err), post_flush_stop).await
    }
  }
}

#[cfg(test)]
mod tests {
  use super::{CDC_IDLE_POLL_MAX_MS, next_cdc_idle_delay_ms, next_cdc_idle_park_ms};

  #[test]
  fn cdc_idle_backoff_reaches_10s_ceiling_and_resets_when_busy() {
    let mut shift = 0_u8;
    let expected = [50, 100, 200, 400, 800, 1_600, 3_200, 6_400, 10_000, 10_000];
    let got: Vec<u64> = (0..expected.len())
      .map(|_| next_cdc_idle_delay_ms(&mut shift))
      .collect();
    assert_eq!(got, expected);
    assert_eq!(CDC_IDLE_POLL_MAX_MS, 10_000);

    let now_ms = 1_000_000;
    assert_eq!(next_cdc_idle_park_ms(&mut shift, true, now_ms), 0);
    assert_eq!(shift, 0);
    assert_eq!(
      next_cdc_idle_park_ms(&mut shift, false, now_ms),
      now_ms + 50
    );
  }
}
