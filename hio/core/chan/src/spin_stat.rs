//! Thread-local selector counters for measurement builds.
//!
//! Enabled only through the `spin-stats` feature. Every counter lives in one
//! thread-local [`Stats`] cell, so a measuring build pays a couple of
//! instructions per probe and the default build pays nothing at all. The
//! selector reports its own sweep, probe and arm counts here; the counters stay
//! in this crate because they describe `hio_chan` internals, not queue
//! primitives.

use core::cell::Cell;

use hio_queue::spin_stat::{stat_add, stat_take};

/// Selector counters collected by one thread.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
  /// Whole-selector polls (`try_select_into` calls).
  pub sel_poll_cnt: u64,
  /// Sweeps entered, homogeneous or per-slot.
  pub sel_sweep_cnt: u64,
  /// Individual slot probe attempts across all sweeps.
  pub sel_probe_cnt: u64,
  /// Sweeps that won on their very first probed slot.
  pub sel_start_win_cnt: u64,
  /// Winning slot indices summed, so dividing by the recorded wins gives the
  /// mean winning index.
  pub sel_win_idx_sum: u64,
  /// Probes spent retrying the previous winner (`hint`) before the rotation.
  pub sel_hint_probe_cnt: u64,
  /// Hint probes that won, i.e. how well the previous winner predicts.
  pub sel_hint_win_cnt: u64,
  /// Sweeps that found no ready slot.
  pub sel_miss_cnt: u64,
  /// Selector arm sweeps (`arm_all`, one per park attempt).
  pub sel_arm_cnt: u64,
  /// Async wait registrations (`arm_async`, one mutex plus a waker store each).
  pub sel_arm_async_cnt: u64,
  /// Async wait deregistrations (`cancel_async`).
  pub sel_cancel_async_cnt: u64,
  /// Closed-slot scans (`settle_closed`, one per failed poll).
  pub sel_settle_cnt: u64,
  /// Readiness notifications pushed into the selector (`notify_sc`).
  pub sel_notify_cnt: u64,
  /// Wakes taken from the selector's wait handle.
  pub sel_wake_cnt: u64,
  /// `select_async` future polls (the poll closure body), so `sel_poll_cnt`
  /// divided by this is the probes one poll costs.
  pub sel_async_poll_cnt: u64,
  /// Async polls that returned `Pending` after arming.
  pub sel_async_pending_cnt: u64,
  /// Async polls whose arm-time recheck already found readiness, i.e. polls
  /// the selector scheduled for itself with `wake_by_ref`.
  pub sel_async_self_wake_cnt: u64,
  /// `try_select_into` calls issued by the async entry path.
  pub sel_into_async_cnt: u64,
  /// `try_select_into` calls issued by `try_select_fast` (blocking entry).
  pub sel_into_fast_cnt: u64,
  /// `try_select_into` calls issued by the public `try_select`.
  pub sel_into_try_cnt: u64,
}

thread_local! {
  static STATS: Cell<Stats> = Cell::new(Stats::default());
}

/// Reads and resets this crate's counters.
pub fn take() -> Stats {
  stat_take(&STATS)
}

/// Records one whole-selector poll.
#[inline]
pub fn record_sel_poll() {
  stat_add(&STATS, |s| s.sel_poll_cnt = s.sel_poll_cnt.wrapping_add(1));
}

/// Records one sweep entry.
#[inline]
pub fn record_sel_sweep() {
  stat_add(&STATS, |s| {
    s.sel_sweep_cnt = s.sel_sweep_cnt.wrapping_add(1)
  });
}

/// Records slot probe attempts.
#[inline]
pub fn record_sel_probe(cnt: u64) {
  stat_add(&STATS, |s| {
    s.sel_probe_cnt = s.sel_probe_cnt.wrapping_add(cnt)
  });
}

/// Records a probe of the previous winner ahead of the rotation.
#[inline]
pub fn record_sel_hint_probe() {
  stat_add(&STATS, |s| {
    s.sel_hint_probe_cnt = s.sel_hint_probe_cnt.wrapping_add(1)
  });
}

/// Records a hint probe that won.
#[inline]
pub fn record_sel_hint_win() {
  stat_add(&STATS, |s| {
    s.sel_hint_win_cnt = s.sel_hint_win_cnt.wrapping_add(1)
  });
}

/// Records a sweep that found no ready slot.
#[inline]
pub fn record_sel_miss() {
  stat_add(&STATS, |s| s.sel_miss_cnt = s.sel_miss_cnt.wrapping_add(1));
}

/// Records a winning sweep and the slot that won it.
#[inline]
pub fn record_sel_win(idx: usize, start_idx: usize) {
  if idx == start_idx {
    stat_add(&STATS, |s| {
      s.sel_start_win_cnt = s.sel_start_win_cnt.wrapping_add(1)
    });
  }
  stat_add(&STATS, |s| {
    s.sel_win_idx_sum = s.sel_win_idx_sum.wrapping_add(idx as u64);
  });
}

/// Records one selector arm sweep.
#[inline]
pub fn record_sel_arm() {
  stat_add(&STATS, |s| s.sel_arm_cnt = s.sel_arm_cnt.wrapping_add(1));
}

/// Records one async wait registration.
#[inline]
pub fn record_sel_arm_async() {
  stat_add(&STATS, |s| {
    s.sel_arm_async_cnt = s.sel_arm_async_cnt.wrapping_add(1)
  });
}

/// Records one async wait deregistration.
#[inline]
pub fn record_sel_cancel_async() {
  stat_add(&STATS, |s| {
    s.sel_cancel_async_cnt = s.sel_cancel_async_cnt.wrapping_add(1)
  });
}

/// Records one closed-slot scan.
#[inline]
pub fn record_sel_settle() {
  stat_add(&STATS, |s| {
    s.sel_settle_cnt = s.sel_settle_cnt.wrapping_add(1)
  });
}

/// Records one readiness notification pushed into the selector.
#[inline]
pub fn record_sel_notify() {
  stat_add(&STATS, |s| {
    s.sel_notify_cnt = s.sel_notify_cnt.wrapping_add(1)
  });
}

/// Records one wake taken from the selector's wait handle.
#[inline]
pub fn record_sel_wake() {
  stat_add(&STATS, |s| s.sel_wake_cnt = s.sel_wake_cnt.wrapping_add(1));
}

/// Records one `select_async` future poll.
#[inline]
pub fn record_sel_async_poll() {
  stat_add(&STATS, |s| {
    s.sel_async_poll_cnt = s.sel_async_poll_cnt.wrapping_add(1)
  });
}

/// Records one async poll that armed and returned `Pending`.
#[inline]
pub fn record_sel_async_pending() {
  stat_add(&STATS, |s| {
    s.sel_async_pending_cnt = s.sel_async_pending_cnt.wrapping_add(1)
  });
}

/// Records one async poll that armed and immediately woke itself again.
#[inline]
pub fn record_sel_async_self_wake() {
  stat_add(&STATS, |s| {
    s.sel_async_self_wake_cnt = s.sel_async_self_wake_cnt.wrapping_add(1)
  });
}

/// Records one `try_select_into` from the async entry path.
#[inline]
pub fn record_sel_into_async() {
  stat_add(&STATS, |s| {
    s.sel_into_async_cnt = s.sel_into_async_cnt.wrapping_add(1)
  });
}

/// Records one `try_select_into` from `try_select_fast`.
#[inline]
pub fn record_sel_into_fast() {
  stat_add(&STATS, |s| {
    s.sel_into_fast_cnt = s.sel_into_fast_cnt.wrapping_add(1)
  });
}

/// Records one `try_select_into` from the public `try_select`.
#[inline]
pub fn record_sel_into_try() {
  stat_add(&STATS, |s| {
    s.sel_into_try_cnt = s.sel_into_try_cnt.wrapping_add(1)
  });
}
