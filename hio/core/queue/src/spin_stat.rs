//! Thread-local backoff and ring-read counters for measurement builds.
//!
//! Enabled only through the `spin-stats` feature. Every counter lives in one
//! thread-local [`Stats`] cell, so a measuring build pays a couple of
//! instructions per backoff step and the default build pays nothing at all.
//! `Backoff` reports its own pause and yield counts here, so a caller never has
//! to reconstruct the exponential ladder from step numbers; ring consumers
//! report inflight re-probes and the cold post-park probe on the same cell.
//!
//! The counters exist because aggregate `perf stat` cycles cannot tell waiting
//! from working: a harness reads its own thread's [`take`] and multiplies the
//! pause count by the measured pause cost on the host.

use core::cell::Cell;
use std::thread::LocalKey;

/// Counters collected by one thread.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
  /// Spin hint batches taken, including the spin phase of
  /// [`Backoff::snooze`](crate::Backoff::snooze).
  ///
  /// A snooze spends its first steps spinning before it escalates to a yield,
  /// so those batches belong here; each spin phase is counted once.
  pub backoff_spin_cnt: u64,
  /// `spin_loop` hints issued by `Backoff::spin` and by the spin phase of
  /// [`Backoff::snooze`](crate::Backoff::snooze), counted exactly.
  pub backoff_pause_cnt: u64,
  /// Calls into `Backoff::snooze`.
  pub backoff_snooze_cnt: u64,
  /// OS yields issued once `Backoff::snooze` exhausted its spin budget.
  pub backoff_yield_cnt: u64,
  /// Times the consumer found a claimed ticket without a published stamp.
  pub read_inflight_cnt: u64,
  /// Re-probe pauses spent on those tickets.
  pub read_inflight_pause_cnt: u64,
  /// Times the inflight budget ran out and the ring reported itself empty.
  pub read_inflight_exhausted_cnt: u64,
  /// Times the cold post-park probe reloaded the producer word unconditionally.
  pub read_final_probe_cnt: u64,
}

thread_local! {
  static STATS: Cell<Stats> = Cell::new(Stats::default());
}

/// Applies `f` to the calling thread's counter cell in one TLS access.
///
/// Shared by every `spin-stats` cell in the workspace, so `hio_queue` and
/// `hio_chan` keep only their own [`Stats`] layout and thin `record_*`
/// wrappers.
#[inline]
pub fn stat_add<T: Copy>(cell: &'static LocalKey<Cell<T>>, f: impl FnOnce(&mut T)) {
  cell.with(|c| {
    let mut stats = c.get();
    f(&mut stats);
    c.set(stats);
  });
}

/// Reads and resets the counters of the calling thread in one TLS access.
#[inline]
pub fn stat_take<T: Default>(cell: &'static LocalKey<Cell<T>>) -> T {
  cell.with(|c| c.replace(T::default()))
}

/// Reads and resets this crate's counters.
pub fn take() -> Stats {
  stat_take(&STATS)
}

/// Records one `Backoff::spin` call and its pause hint count.
#[inline]
pub fn record_spin(pause_cnt: u32) {
  stat_add(&STATS, |s| {
    s.backoff_spin_cnt = s.backoff_spin_cnt.wrapping_add(1);
    s.backoff_pause_cnt = s.backoff_pause_cnt.wrapping_add(u64::from(pause_cnt));
  });
}

/// Records one `Backoff::snooze` call.
#[inline]
pub fn record_snooze() {
  stat_add(&STATS, |s| {
    s.backoff_snooze_cnt = s.backoff_snooze_cnt.wrapping_add(1)
  });
}

/// Records one OS yield from `Backoff::snooze`.
#[inline]
pub fn record_yield() {
  stat_add(&STATS, |s| {
    s.backoff_yield_cnt = s.backoff_yield_cnt.wrapping_add(1)
  });
}

/// Records one consumer inflight re-probe and the pauses it spent.
#[inline]
pub(crate) fn record_read_inflight(pause_cnt: u32, exhausted: bool) {
  stat_add(&STATS, |s| {
    s.read_inflight_cnt = s.read_inflight_cnt.wrapping_add(1);
    s.read_inflight_pause_cnt = s.read_inflight_pause_cnt.wrapping_add(u64::from(pause_cnt));
  });
  if exhausted {
    stat_add(&STATS, |s| {
      s.read_inflight_exhausted_cnt = s.read_inflight_exhausted_cnt.wrapping_add(1);
    });
  }
}

/// Records one unconditional producer-word reload from the post-park probe.
#[inline]
pub(crate) fn record_read_final_probe() {
  stat_add(&STATS, |s| {
    s.read_final_probe_cnt = s.read_final_probe_cnt.wrapping_add(1);
  });
}
