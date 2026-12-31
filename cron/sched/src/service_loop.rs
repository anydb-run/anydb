//! Standalone service loop for the routed cron scheduler.

use std::time::Duration;

use anydb_spi_cron::CronTarget;
use anydb_spi_kv::KvStore;
use anydb_spi_worker::ErrorSink;
use hio_ctrl::ExpBackoff;
use hio_exec::{Deadline, Either, select, sleep_until};
use hio_sync::AbortToken;

use crate::{KvCronStore, ShardCronSched};

fn duration_ns(dur: Duration) -> u64 {
  u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX)
}

impl<S: KvStore + Clone, T, E> ShardCronSched<KvCronStore<S>, T, E> {
  /// Runs the standalone service loop until `stop` aborts.
  ///
  /// Tick and tenant-refresh deadlines live on the executor monotonic clock and the
  /// loop sleeps until the earlier one. Tick timestamps come from the same executor's
  /// cached wall clock, so freezing that clock keeps job and run seconds deterministic;
  /// the host clock is never read, and without an entered executor context the loop
  /// exits instead of stamping rows. A local epoch change or an expired refresh deadline
  /// invalidates tenant discovery and probes the store once so remote tenants are
  /// noticed without waiting for the next job tick.
  pub async fn run_service_loop<G>(
    &self,
    stop: &AbortToken,
    limit: usize,
    tick_ms: u64,
    refresh_ms: u64,
    mut current_epoch: G,
  ) where
    T: CronTarget,
    E: ErrorSink,
    G: FnMut() -> u64,
  {
    let tick_ns = tick_ms.max(1).saturating_mul(1_000_000);
    let refresh_max = Duration::from_millis(refresh_ms.max(1));
    let refresh_min = Duration::from_secs(1).min(refresh_max);
    let mut backoff = ExpBackoff::from_duration(refresh_min, refresh_max).state();
    let mut last_epoch = current_epoch();
    let start_ns = hio_exec::now_ns();
    let mut next_tick_ns = start_ns;
    let mut next_refresh_ns = start_ns.saturating_add(duration_ns(backoff.next_delay()));
    loop {
      if stop.is_aborted() {
        return;
      }
      let cur_epoch = current_epoch();
      let epoch_changed = cur_epoch != last_epoch;
      if epoch_changed {
        last_epoch = cur_epoch;
        backoff.reset();
      }
      let now_ns = hio_exec::now_ns();
      // A due tick performs discovery itself, so probing first would scan twice.
      if epoch_changed || now_ns >= next_refresh_ns {
        self.refresh_tenants();
        if now_ns < next_tick_ns
          && let Err(err) = self.next_wake_ms().await
        {
          log::debug!("cron service loop refresh probe failed: {err}");
        }
        next_refresh_ns = hio_exec::now_ns().saturating_add(duration_ns(backoff.next_delay()));
      }
      let now_ns = hio_exec::now_ns();
      if now_ns >= next_tick_ns {
        // Jobs and leases use Unix wall-clock milliseconds, never the monotonic wheel.
        let now_ms = match hio_exec::try_wall_clock_ms() {
          Ok(now_ms) => now_ms,
          Err(err) => {
            // The loop itself runs on the executor wheel, so a missing context
            // means the runtime contract is broken and no row can be stamped.
            log::debug!("cron service loop wall clock unavailable: {err}");
            return;
          }
        };
        match self.tick_at(now_ms, limit).await {
          Ok(tk) => {
            if tk.polled > 0 || tk.succeeded > 0 || tk.failed > 0 {
              backoff.reset();
            }
          }
          Err(err) => log::debug!("cron service loop tick failed: {err}"),
        }
        next_tick_ns = hio_exec::now_ns().saturating_add(tick_ns);
      }
      let sleep_ns = next_tick_ns.min(next_refresh_ns);
      if matches!(
        select(stop.aborted(), sleep_until(Deadline::Ns(sleep_ns))).await,
        Either::Left(())
      ) {
        return;
      }
    }
  }
}
