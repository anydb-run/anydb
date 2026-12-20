//! Per-core stat publication shared by every daemon topology.
//!
//! Each SQL worker samples its own [`RuntimeMetric`] and listener counters and
//! pushes one [`CoreStatReport`] to the admin core, so `/metrics` aggregates
//! live per-core state instead of a disconnected snapshot. Sampling is driven
//! by the core's own wakeups: an idle core publishes nothing, and a busy core
//! coalesces its counters to at most one report per second.

use core::{cell::RefCell, time::Duration};
use std::rc::Rc;

use anydb::RuntimeMetric;
use anydb_net::{CoreStat as ServerStat, Shutdown};
use hio::{
  Either, WakeHookId,
  chan::{MAsyncTx, mpmc},
  register_wake_hook, select,
  sync::Notify,
  time::{sleep, wall_clock_us},
  try_spawn_local_in, unregister_wake_hook,
};

use super::pg::sched::BACKGROUND_GROUP;
use crate::admin::CoreStatReport;

/// Shortest spacing between two changed-sample publications.
const CORE_STAT_MIN_INTERVAL_US: u64 = 1_000_000;

/// Spawns the wake-driven per-core stat reporter.
pub fn spawn_stat_reporter(
  worker_idx: usize,
  metrics: &Rc<RuntimeMetric>,
  stat_li: &Rc<RefCell<Vec<ServerStat>>>,
  stat_tx: MAsyncTx<mpmc::Ring<CoreStatReport>>,
  stop: &Shutdown,
) {
  let report_metric = Rc::clone(metrics);
  let report_stat = Rc::clone(stat_li);
  let report_stop = stop.clone();
  if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
    let wake = Rc::new(Notify::new());
    let hook_wake = Rc::clone(&wake);
    let hook_id: WakeHookId = register_wake_hook(Rc::new(move || hook_wake.notify_one()));
    let mut last_report: Option<CoreStatReport> = None;
    let mut last_send_us = 0_u64;
    loop {
      let sample = CoreStatReport::from_worker(
        worker_idx,
        !report_stop.hit(),
        &report_metric,
        &report_stat.borrow(),
      );
      let now_us = wall_clock_us();
      let elapsed = now_us.saturating_sub(last_send_us);
      let changed = last_report != Some(sample);
      if changed && (last_send_us == 0 || elapsed >= CORE_STAT_MIN_INTERVAL_US) {
        last_report = Some(sample);
        last_send_us = now_us;
        let _ = stat_tx.try_send(sample);
      }
      if report_stop.hit() {
        let final_sample =
          CoreStatReport::from_worker(worker_idx, false, &report_metric, &report_stat.borrow());
        let _ = stat_tx.try_send(final_sample);
        break;
      }
      // A changed sample that was rate-limited still needs one wake after the
      // window closes, so arm one short timer only while that change is pending.
      let pending = changed && elapsed < CORE_STAT_MIN_INTERVAL_US && last_send_us != 0;
      let wait = async {
        if pending {
          let remaining = CORE_STAT_MIN_INTERVAL_US.saturating_sub(elapsed);
          let _ = select(wake.notified(), sleep(Duration::from_micros(remaining))).await;
        } else {
          wake.notified().await;
        }
      };
      if let Either::Left(()) = select(report_stop.wait(), wait).await {
        let final_sample =
          CoreStatReport::from_worker(worker_idx, false, &report_metric, &report_stat.borrow());
        let _ = stat_tx.try_send(final_sample);
        break;
      }
    }
    let _ = unregister_wake_hook(hook_id);
  }) {
    log::debug!("anydbd: failed to spawn stat reporter for worker {worker_idx}: {err}");
  }
}
