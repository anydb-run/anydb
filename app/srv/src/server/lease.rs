//! Tickless disconnect-grace sweeping for every engine auth plane.
//!
//! Connection slice liveness is bound directly to the compute node's
//! node lease, so steady-state active or idle connections require zero
//! periodic connection-lease RPCs.
//! This task only wakes when at least one disconnected scope awaits its
//! disconnect-grace flush; otherwise it parks on `WakeTap` with no timer.

use core::{future::Future, time::Duration};
use std::rc::Rc;

use anydb_net::Shutdown;
use anydb_spi_tenant::{LeasePlaneHost, LeaseRenewSpi, TenantResult};
use anydb_spi_type::DeadlineMs;
use hio_exec::{Either, cold_pin, select, sleep, try_spawn_local_in};
use hio_sync::{AbortSource, AbortToken};

use super::{hook::WakeTap, sched::BACKGROUND_GROUP};

/// Default disconnect grace window in milliseconds.
const DEFAULT_DISCONNECT_GRACE_MS: u64 = 10_000;
/// Minimum wait between disconnect-grace sweeps when pending rows exist.
const GRACE_SWEEP_STEP: Duration = Duration::from_millis(DEFAULT_DISCONNECT_GRACE_MS / 2);
/// Independent budget in milliseconds granted to each disconnect-grace sweep.
const GRACE_SWEEP_TIMEOUT_MS: u64 = 5_000;

/// Borrowed lease plane of one engine authentication adapter.
pub trait LeaseAuth {
  /// Number of quota scopes currently holding at least one connection.
  fn lease_cnt(&self) -> usize;

  /// Number of scopes currently waiting for a disconnect-grace release.
  fn pending_grace_cnt(&self) -> usize;

  /// Next sweep delay while pending disconnect-grace scopes remain.
  fn grace_sweep_step(&self) -> Duration {
    GRACE_SWEEP_STEP
  }

  /// Whether this adapter emits direct enqueue notifications instead of needing `WakeTap`.
  fn has_grace_notify(&self) -> bool {
    false
  }

  /// Waits until a disconnect-grace entry is enqueued (only awaited when `has_grace_notify()` is `true`).
  fn wait_grace_enqueued(&self) -> impl Future<Output = ()> {
    async {}
  }

  /// Independent deadline for the next `flush_grace` sweep.
  fn sweep_deadline(&self) -> Option<DeadlineMs> {
    hio_exec::try_now_ms()
      .ok()
      .map(|now_ms| DeadlineMs::new(now_ms.saturating_add(GRACE_SWEEP_TIMEOUT_MS)))
  }

  /// Releases every idle slice whose disconnect grace has elapsed.
  fn flush_grace(
    &self,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> impl Future<Output = TenantResult<usize>>;
}

impl<A: LeasePlaneHost> LeaseAuth for A {
  fn lease_cnt(&self) -> usize {
    self.lease_plane().lease_cnt()
  }

  fn pending_grace_cnt(&self) -> usize {
    self.lease_plane().pending_grace_cnt()
  }

  fn grace_sweep_step(&self) -> Duration {
    self
      .lease_plane()
      .next_grace_delay()
      .map_or(GRACE_SWEEP_STEP, |delay| delay.min(GRACE_SWEEP_STEP))
  }

  fn has_grace_notify(&self) -> bool {
    self.lease_plane().has_grace_notify()
  }

  fn wait_grace_enqueued(&self) -> impl Future<Output = ()> {
    self.lease_plane().wait_grace_enqueued()
  }

  fn sweep_deadline(&self) -> Option<DeadlineMs> {
    self
      .lease_plane()
      .lease_now_ms()
      .or_else(|| hio_exec::try_now_ms().ok())
      .map(|now_ms| DeadlineMs::new(now_ms.saturating_add(GRACE_SWEEP_TIMEOUT_MS)))
  }

  fn flush_grace(
    &self,
    deadline: Option<DeadlineMs>,
    abort: &AbortToken,
  ) -> impl Future<Output = TenantResult<usize>> {
    self.lease_plane().flush_grace(deadline, abort)
  }
}

/// Sweeps expired disconnect-grace rows until `stop` latches.
///
/// Active connections whose slices are heartbeat-bound never arm a timer here;
/// the task sleeps only while disconnected scopes are waiting to be flushed.
pub fn spawn_lease_renew_task<A: LeaseAuth + 'static>(
  auth: Rc<A>,
  engine: &'static str,
  stop: &Shutdown,
) {
  let abort_src = AbortSource::new();
  let abort_tok = abort_src.token();
  let sweep_stop = stop.clone();
  if let Err(err) = try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      let mut tap: Option<WakeTap> = None;
      loop {
        let pending = auth.pending_grace_cnt() > 0;
        let mut remain_pending = pending;
        if pending {
          let deadline = auth.sweep_deadline();
          if let Err(err) = auth.flush_grace(deadline, &abort_tok).await {
            log::debug!("anydbd: {engine} disconnect grace flush failed: {err}");
          }
          remain_pending = auth.pending_grace_cnt() > 0;
        }
        let stop_hit = if remain_pending {
          tap = None;
          matches!(
            select(sweep_stop.wait(), sleep(auth.grace_sweep_step())).await,
            Either::Left(())
          )
        } else if auth.has_grace_notify() {
          tap = None;
          matches!(
            select(sweep_stop.wait(), auth.wait_grace_enqueued()).await,
            Either::Left(())
          )
        } else {
          let idle_tap = tap.get_or_insert_with(WakeTap::register);
          matches!(
            select(sweep_stop.wait(), idle_tap.wait()).await,
            Either::Left(())
          )
        };
        if stop_hit {
          abort_src.abort();
          break;
        }
      }
    }),
  ) {
    log::debug!("anydbd: failed to spawn {engine} lease sweep task: {err}");
  }
}
