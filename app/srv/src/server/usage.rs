//! Usage forwarding and retention shared by every protocol engine.
use core::{cell::RefCell, time::Duration};
use std::rc::Rc;

use anydb_base::{TimeoutBudget, now_ms};
use anydb_net::Shutdown;
use anydb_usage::{UsageReceiver, UsageRollup};
use hio::{Either, select, spawn_local, sync::AbortSource, time::timeout};

use crate::config::DaemonCfg;

/// Milliseconds in one hour.
const HOUR_MS: u64 = 3_600_000;
/// Milliseconds in one day.
const DAY_MS: u64 = 86_400_000;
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
