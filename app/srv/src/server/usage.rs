//! Usage forwarding and retention shared by every protocol engine.
//!
//! A worker or module core hands its billing slices to one in-memory rollup,
//! which the admin endpoint renders and which is pruned on a fixed interval.
//! Durable persistence remains the responsibility of the engine that owns the
//! slice, so this task never blocks a worker on storage.

use core::{cell::RefCell, time::Duration};
use std::rc::Rc;

use anydb_base::{TimeoutBudget, now_ms};
use anydb_net::Shutdown;
use anydb_usage::{UsageReceiver, UsageRollup};
#[cfg(feature = "valkey")]
use anydb_usage::{UsageSender, channel_pair};
use hio::{Either, select, spawn_local, sync::AbortSource, time::sleep};

use crate::config::DaemonCfg;
#[cfg(feature = "valkey")]
use crate::server::scope::ModuleScope;

/// Interval between in-memory usage bucket prunes.
const USAGE_PRUNE_INTERVAL: Duration = Duration::from_secs(60);
/// Milliseconds in one hour.
const HOUR_MS: u64 = 3_600_000;
/// Milliseconds in one day.
const DAY_MS: u64 = 86_400_000;
/// Messages one module-engine billing ring holds before a producer drops a slice.
#[cfg(feature = "valkey")]
const MODULE_USAGE_RING_CAP: usize = 4_096;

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
#[cfg(feature = "valkey")]
pub(crate) fn module_usage_ring() -> (UsageSender, UsageReceiver) {
  channel_pair(MODULE_USAGE_RING_CAP)
}

/// Builds the billing plane of one standalone module topology.
///
/// The producer is installed on `scope` before the listeners start, so every
/// engine session of that event loop reports into the returned rollup, which
/// the admin endpoint mounts. This mirrors the PostgreSQL topology wiring.
#[cfg(feature = "valkey")]
pub fn open_module_usage_ring(
  cfg: &DaemonCfg,
  scope: &ModuleScope,
  stop: &Shutdown,
) -> (UsageSender, Rc<RefCell<UsageRollup>>) {
  let (sender, receiver) = module_usage_ring();
  let rollup = spawn_usage_rollup_task(cfg, receiver, stop);
  scope.set_valkey_usage(sender.clone());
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

/// Spawns the forwarding and retention tasks of one ring into `usage_rollup`.
fn spawn_usage_forward_task(
  cfg: &DaemonCfg,
  mut usage_rx: UsageReceiver,
  usage_rollup: Rc<RefCell<UsageRollup>>,
  stop: &Shutdown,
) {
  let forward_rollup = Rc::clone(&usage_rollup);
  let abort_src = AbortSource::new();
  let abort_tok = abort_src.token();
  let cancel_stop = stop.clone();
  spawn_local(async move {
    cancel_stop.wait().await;
    abort_src.abort();
  });
  spawn_local(async move {
    loop {
      match usage_rx.recv(TimeoutBudget::empty(), &abort_tok).await {
        Ok(Some(slice)) => {
          forward_rollup.borrow_mut().ingest(slice);
        }
        Ok(None) => {}
        Err(_) => break,
      }
    }
  });
  let prune_stop = stop.clone();
  let hourly_day = u64::from(cfg.engine.usage_hourly_retention_day);
  let daily_month = u64::from(cfg.engine.usage_daily_retention_month);
  spawn_local(async move {
    loop {
      match select(sleep(USAGE_PRUNE_INTERVAL), prune_stop.wait()).await {
        Either::Right(()) => break,
        Either::Left(()) => {
          let now = now_ms();
          let min_hour = (now / HOUR_MS).saturating_sub(hourly_day.saturating_mul(24));
          let min_day = (now / DAY_MS).saturating_sub(daily_month.saturating_mul(30));
          usage_rollup.borrow_mut().prune_before(min_hour, min_day);
        }
      }
    }
  });
}
