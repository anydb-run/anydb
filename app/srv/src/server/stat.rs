//! Per-core stat publication shared by every daemon topology.
//!
//! Each SQL worker samples its own [`RuntimeMetric`] and listener counters and
//! pushes one [`CoreStatReport`] to the admin core, so `/metrics` aggregates
//! live per-core state instead of a disconnected snapshot.

use core::{cell::RefCell, time::Duration};
use std::rc::Rc;

use anydb::RuntimeMetric;
use anydb_net::{CoreStat as ServerStat, Shutdown};
use hio::{
  Either,
  chan::{MAsyncTx, mpmc},
  select, spawn_local,
  time::sleep,
};

use crate::admin::CoreStatReport;

/// Period between per-core admin stat publications.
const CORE_STAT_INTERVAL: Duration = Duration::from_millis(50);

/// Spawns the periodic per-core stat reporter.
pub(crate) fn spawn_stat_reporter(
  worker_idx: usize,
  metrics: &Rc<RuntimeMetric>,
  stat_li: &Rc<RefCell<Vec<ServerStat>>>,
  stat_tx: MAsyncTx<mpmc::Ring<CoreStatReport>>,
  stop: &Shutdown,
) {
  let report_metric = Rc::clone(metrics);
  let report_stat = Rc::clone(stat_li);
  let report_stop = stop.clone();
  spawn_local(async move {
    loop {
      let sample = CoreStatReport::from_worker(
        worker_idx,
        !report_stop.hit(),
        &report_metric,
        &report_stat.borrow(),
      );
      let _ = stat_tx.try_send(sample);
      if report_stop.hit() {
        break;
      }
      if matches!(
        select(sleep(CORE_STAT_INTERVAL), report_stop.wait()).await,
        Either::Right(())
      ) {
        let final_sample =
          CoreStatReport::from_worker(worker_idx, false, &report_metric, &report_stat.borrow());
        let _ = stat_tx.try_send(final_sample);
        break;
      }
    }
  });
}
