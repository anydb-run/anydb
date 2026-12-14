//! Usage forwarding and retention shared by every protocol engine.
//!
//! A worker or module core hands its billing slices to one in-memory rollup,
//! which the admin endpoint renders and which is pruned when a flush crosses
//! an hour boundary. Durable persistence remains the responsibility of the
//! engine that owns the slice, so this task never blocks a worker on storage.
//! Every loop here is event-driven: an idle cluster parks the collector on its
//! ring and arms no timer at all, and one billing event opens exactly one
//! bounded batch window that ends in a single flush.

use core::{cell::RefCell, time::Duration};
use std::rc::Rc;
#[cfg(all(feature = "valkey", not(feature = "pg")))]
use std::time::Instant;

use anydb_base::{TimeoutBudget, now_ms};
use anydb_net::Shutdown;
#[cfg(all(feature = "valkey", not(feature = "pg")))]
use anydb_usage::{UsageCollector, boot_epoch_from};
use anydb_usage::{UsageReceiver, UsageRollup};
#[cfg(any(feature = "valkey", feature = "mariadb"))]
use anydb_usage::{UsageSender, channel_pair};
#[cfg(all(feature = "valkey", not(feature = "pg")))]
use hio::sync::AbortToken;
#[cfg(all(feature = "valkey", not(feature = "pg")))]
use hio::time::sleep;
use hio::{Either, select, spawn_local, sync::AbortSource, time::timeout};

use crate::config::DaemonCfg;
#[cfg(any(feature = "valkey", feature = "mariadb"))]
use crate::server::scope::ModuleScope;

/// Milliseconds in one hour.
const HOUR_MS: u64 = 3_600_000;
/// Milliseconds in one day.
const DAY_MS: u64 = 86_400_000;
/// Messages one module-engine billing ring holds before a producer drops a slice.
#[cfg(any(feature = "valkey", feature = "mariadb"))]
const MODULE_USAGE_RING_CAP: usize = 4_096;
/// Upper bound of the post-stop drain that flushes the last billing slices.
const USAGE_TAIL_DRAIN_TIMEOUT: Duration = Duration::from_millis(1_000);

/// Spawns the usage forwarding and retention tasks of one worker core.
///
/// Returns the live rollup shared with the admin endpoint.
pub(crate) fn spawn_usage_rollup_task(
  cfg: &DaemonCfg,
  usage_rx: UsageReceiver,
  stop: &Shutdown,
) -> Rc<RefCell<UsageRollup>> {
  let usage_rollup = Rc::new(RefCell::new(UsageRollup::new()));
  spawn_usage_forward_task(cfg, usage_rx, Rc::clone(&usage_rollup), stop);
  usage_rollup
}

/// Opens one empty module-engine billing ring.
#[cfg(any(feature = "valkey", feature = "mariadb"))]
pub(crate) fn module_usage_ring() -> (UsageSender, UsageReceiver) {
  channel_pair(MODULE_USAGE_RING_CAP)
}

/// Builds the billing plane of one standalone module topology.
///
/// The producer is installed on `scope` before the listeners start, so every
/// engine session of that event loop reports into the returned rollup, which
/// the admin endpoint mounts. This mirrors the PostgreSQL topology wiring.
#[cfg(any(feature = "valkey", feature = "mariadb"))]
pub fn open_module_usage_ring(
  cfg: &DaemonCfg,
  scope: &ModuleScope,
  stop: &Shutdown,
) -> (UsageSender, Rc<RefCell<UsageRollup>>) {
  let (sender, receiver) = module_usage_ring();
  let rollup = spawn_usage_rollup_task(cfg, receiver, stop);
  scope.set_module_usage(sender.clone());
  (sender, rollup)
}

/// Opens one module-engine billing ring forwarding into an existing rollup.
#[cfg(all(feature = "valkey", feature = "pg"))]
pub(crate) fn open_module_usage_sink(
  cfg: &DaemonCfg,
  rollup: Rc<RefCell<UsageRollup>>,
  stop: &Shutdown,
) -> UsageSender {
  let (sender, receiver) = module_usage_ring();
  spawn_usage_forward_task(cfg, receiver, rollup, stop);
  sender
}

/// Builds the billing plane of one standalone module topology with durable
/// persistence.
///
/// The returned rollup reflects every slice after the periodic flush, and the
/// collector persists each batch through the Valkey cluster's usage store once
/// the data plane is installed on `scope`.
#[cfg(all(feature = "valkey", not(feature = "pg")))]
pub(crate) fn open_module_usage_persist_ring(
  cfg: &DaemonCfg,
  scope: &Rc<ModuleScope>,
  node_id: u32,
  stop: &Shutdown,
) -> (UsageSender, Rc<RefCell<UsageRollup>>) {
  let (sender, receiver) = module_usage_ring();
  let rollup = spawn_usage_persist_task(cfg, Rc::clone(scope), receiver, node_id, stop);
  scope.set_module_usage(sender.clone());
  (sender, rollup)
}

/// Drains one module billing ring into an admin rollup and the durable store.
///
/// The Valkey data plane is installed asynchronously after the listeners start,
/// so early windows only mirror into the rollup. Once the plane resolves, the
/// first window close merges the collected deltas into `TiKvUsageStore` under
/// one idempotent flush token per target. The task parks on its ring while no
/// billing event arrives, arms its only timer while a batch window is open,
/// and on shutdown awaits the ring close bounded by one timeout before one
/// final flush, so a restart never loses the tail of the billing window.
#[cfg(all(feature = "valkey", not(feature = "pg")))]
pub(crate) fn spawn_usage_persist_task(
  cfg: &DaemonCfg,
  scope: Rc<ModuleScope>,
  usage_rx: UsageReceiver,
  node_id: u32,
  stop: &Shutdown,
) -> Rc<RefCell<UsageRollup>> {
  let usage_rollup = Rc::new(RefCell::new(UsageRollup::new()));
  let mirror = Rc::clone(&usage_rollup);
  let flush_interval = Duration::from_millis(cfg.engine.usage_flush_interval_ms.max(1));
  let hourly_day = u64::from(cfg.engine.usage_hourly_retention_day);
  let daily_month = u64::from(cfg.engine.usage_daily_retention_month);
  let worker_stop = stop.clone();
  spawn_local(async move {
    // No abort source ever fires: a flush must survive a shutdown long enough
    // to persist the collected window.
    let abort_tok = AbortSource::new().token();
    let node_id = u64::from(node_id);
    // A writer that could not draw a boot epoch retries the draw on every
    // flush instead of reusing one sequence range of a previous boot.
    let boot_epoch = match boot_epoch_from(anydb_base::random_fill) {
      Ok(epoch) => Some(epoch),
      Err(err) => {
        log::warn!("anydbd: no boot epoch for usage persistence: {err}");
        None
      }
    };
    let mut collector = usage_rx.into_optional_collector(node_id, boot_epoch);
    'collect: loop {
      // The first billing event of a window opens the batch; an idle ring
      // keeps this task parked with no timer armed at all.
      match select(
        worker_stop.wait(),
        collector.recv(TimeoutBudget::empty(), &abort_tok),
      )
      .await
      {
        Either::Left(()) => break 'collect,
        Either::Right(Ok(Some(slice))) => {
          collector.ingest(slice);
          mirror.borrow_mut().ingest(slice);
        }
        // Module sessions only record slices, so a handshake never reaches
        // this ring; the arm stays defensive for one.
        Either::Right(Ok(None)) => continue,
        Either::Right(Err(_)) => break 'collect,
      }
      // Mirror and stage everything that lands inside the window, then flush
      // the whole batch once. The window deadline is the only timer this task
      // arms, and only while a batch is open.
      let deadline = Instant::now() + flush_interval;
      while let Some(remain) = deadline.checked_duration_since(Instant::now()) {
        match select(
          sleep(remain),
          collector.recv(TimeoutBudget::empty(), &abort_tok),
        )
        .await
        {
          Either::Left(()) => break,
          Either::Right(Ok(Some(slice))) => {
            collector.ingest(slice);
            mirror.borrow_mut().ingest(slice);
          }
          Either::Right(Ok(None)) => {}
          Either::Right(Err(_)) => break,
        }
      }
      flush_window(&scope, &mut collector, &mirror, &abort_tok).await;
      prune_mirror(&mirror, hourly_day, daily_month);
    }
    // Producers drop their sender as each worker core unwinds, and the ring
    // closes as soon as the last one does; awaiting that close is event-driven
    // and the bounded tail only caps a producer that outlives the daemon drain.
    let tail = async {
      loop {
        match collector.recv(TimeoutBudget::empty(), &abort_tok).await {
          Ok(Some(slice)) => {
            collector.ingest(slice);
            mirror.borrow_mut().ingest(slice);
          }
          Ok(None) | Err(_) => break,
        }
      }
    };
    if timeout(USAGE_TAIL_DRAIN_TIMEOUT, tail).await.is_err() {
      log::debug!("anydbd: usage persist tail drain outlived the shutdown grace");
    }
    flush_window(&scope, &mut collector, &mirror, &abort_tok).await;
  });
  usage_rollup
}

/// Persists every batch the collector currently holds.
///
/// The collector freezes one flush token per target before its first await and
/// keeps a failed batch in flight, so a partial chunk retry reuses the same
/// token and skips chunks already committed instead of charging them twice.
#[cfg(all(feature = "valkey", not(feature = "pg")))]
async fn flush_window(
  scope: &ModuleScope,
  collector: &mut UsageCollector,
  mirror: &Rc<RefCell<UsageRollup>>,
  abort_tok: &AbortToken,
) {
  let Some(cluster) = scope.valkey_plane.borrow().clone() else {
    return;
  };
  let Ok(store) = cluster.usage_store() else {
    log::warn!("anydbd: valkey usage store is unavailable; window stays staged");
    return;
  };
  if let Err(err) = collector
    .flush_with(&store, TimeoutBudget::empty(), abort_tok, |slice| {
      mirror.borrow_mut().ingest(slice);
    })
    .await
  {
    log::warn!("anydbd: valkey usage flush failed: {err}");
  }
}

/// Drops mirror buckets older than the configured retention floors.
#[cfg(all(feature = "valkey", not(feature = "pg")))]
fn prune_mirror(mirror: &Rc<RefCell<UsageRollup>>, hourly_day: u64, daily_month: u64) {
  let now = now_ms();
  let min_hour = (now / HOUR_MS).saturating_sub(hourly_day.saturating_mul(24));
  let min_day = (now / DAY_MS).saturating_sub(daily_month.saturating_mul(30));
  mirror.borrow_mut().prune_before(min_hour, min_day);
}

/// Spawns the forwarding and retention tasks of one ring into `usage_rollup`.
fn spawn_usage_forward_task(
  cfg: &DaemonCfg,
  mut usage_rx: UsageReceiver,
  usage_rollup: Rc<RefCell<UsageRollup>>,
  stop: &Shutdown,
) {
  let forward_rollup = Rc::clone(&usage_rollup);
  let abort_tok = AbortSource::new().token();
  let worker_stop = stop.clone();
  let hourly_day = u64::from(cfg.engine.usage_hourly_retention_day);
  let daily_month = u64::from(cfg.engine.usage_daily_retention_month);
  spawn_local(async move {
    // Pruning is write-driven: a bucket window only moves when a slice arrives
    // in a later hour, so an idle core never wakes just to discard old buckets.
    let mut last_prune_hour = now_ms() / HOUR_MS;
    loop {
      match select(
        worker_stop.wait(),
        usage_rx.recv(TimeoutBudget::empty(), &abort_tok),
      )
      .await
      {
        Either::Left(()) => break,
        Either::Right(Ok(Some(slice))) => {
          forward_rollup.borrow_mut().ingest(slice);
          let now = now_ms();
          let hour = now / HOUR_MS;
          if hour != last_prune_hour {
            last_prune_hour = hour;
            let min_hour = hour.saturating_sub(hourly_day.saturating_mul(24));
            let min_day = (now / DAY_MS).saturating_sub(daily_month.saturating_mul(30));
            forward_rollup.borrow_mut().prune_before(min_hour, min_day);
          }
        }
        Either::Right(Ok(None)) => {}
        Either::Right(Err(_)) => return,
      }
    }
    // Every producer must drop before the tail is complete. A ring with no
    // deadline closes as soon as the last sender unwinds; the outer timeout
    // bounds a sender that outlives the daemon drain.
    let tail = async {
      loop {
        match usage_rx.recv(TimeoutBudget::empty(), &abort_tok).await {
          Ok(Some(slice)) => {
            forward_rollup.borrow_mut().ingest(slice);
          }
          Ok(None) => {}
          Err(_) => break,
        }
      }
    };
    if timeout(USAGE_TAIL_DRAIN_TIMEOUT, tail).await.is_err() {
      log::debug!("anydbd: usage forward tail drain outlived the shutdown grace");
    }
  });
}
