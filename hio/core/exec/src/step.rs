//! Non-blocking single-step executor bridge for UI event loops.

use core::time::Duration;

use hio_trait::{Clock, ErrorKind, IoDriver, WakeSink};

use crate::{
  exec::{BlockOnGuard, ExecutorWithClock},
  join::ExecResult,
  timer::RECLAIM_INTERVAL_NS,
};

/// Outcome of one non-blocking `Executor::poll_step` turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StepOutcome {
  /// Number of local tasks polled during this step.
  pub polled: usize,
  /// Whether local queued work or pending remote tickets remain after this step.
  pub has_more_work: bool,
  /// Earliest user timer deadline in nanoseconds, or `None` when no timer is armed.
  pub next_user_deadline_ns: Option<u64>,
  /// Next idle reclamation deadline in nanoseconds, or `None` when idle and clean.
  pub next_reclaim_deadline_ns: Option<u64>,
}

impl<D: IoDriver, C: Clock> ExecutorWithClock<D, C> {
  /// Advances one non-blocking executor round bounded by `budget` local task polls.
  ///
  /// The step shares the exact same [`CoreContext`](crate::CoreContext), ready
  /// queue, timing wheel and driver state as [`Self::block_on`], harvests I/O
  /// completions strictly with `Duration::ZERO` (never blocking the caller
  /// thread), and suppresses `next_reclaim_deadline_ns` to `None` when neither
  /// the context nor the driver holds dirty reclaimable state.
  ///
  /// # Panics
  ///
  /// Panics if invoked recursively from inside a task or future driven by the
  /// same executor.
  pub fn poll_step(&self, budget: usize) -> ExecResult<StepOutcome> {
    assert!(
      !self.in_block_on.replace(true),
      "nested poll_step/block_on on the same executor"
    );
    let _reset = BlockOnGuard {
      flag: &self.in_block_on,
    };
    let _enter = self.ctx.enter();

    if let Some(flag) = self.ui_disarm.borrow().as_ref() {
      flag.rearm_latch();
    }

    self.ctx.drain_remote_entered();

    let dirty = self.ctx.has_dirty_reclaim() || self.driver.has_dirty_reclaim();
    // A clean step with no armed timer has nothing to advance, so it skips the
    // wheel advance and leaves `time_stale` set while still refreshing the
    // cached clock snapshot once at the top of the step.
    self.advance_and_reclaim(dirty, true);
    if !dirty && self.ctx.next_deadline_ns().is_none() {
      self.ctx.set_cached_now_ns(self.clock.now_ns());
    }

    // The context was entered above and remote tickets were already drained
    // once this turn, so only the bounded poll runs here.
    let stat = self.ctx.drive_budget_entered(budget);

    match self.driver.submit_wait(Some(Duration::ZERO)) {
      Ok(_) => {}
      Err(err) if err.kind() == ErrorKind::Interrupted => {}
      #[cfg(feature = "std")]
      Err(err) => return Err(err.into()),
      #[cfg(not(feature = "std"))]
      Err(err) => return Err(err),
    }
    self.ctx.set_cached_now_ns(self.clock.now_ns());

    let has_more_work =
      self.ctx.has_queued() || self.ctx.wake_sink().has_pending() || stat.has_more;

    let next_user_deadline_ns = self.ctx.next_deadline_ns();
    let ctx_reclaim = match (self.ctx.next_reclaim_ns(), self.ctx.next_slab_reclaim_ns()) {
      (Some(hook), Some(slab)) => Some(hook.min(slab)),
      (hook, slab) => hook.or(slab),
    };
    let driver_reclaim = if self.driver.has_dirty_reclaim() {
      self.last_reclaim_ns.get().checked_add(RECLAIM_INTERVAL_NS)
    } else {
      None
    };
    let next_reclaim_deadline_ns = match (ctx_reclaim, driver_reclaim) {
      (Some(a), Some(b)) => Some(a.min(b)),
      (a, b) => a.or(b),
    };

    Ok(StepOutcome {
      polled: stat.polled,
      has_more_work,
      next_user_deadline_ns,
      next_reclaim_deadline_ns,
    })
  }
}
