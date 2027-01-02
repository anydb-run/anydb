//! Single-core scheduler kernel for hio.
//!
//! One OS thread drives one core, and every hot structure belongs to that
//! thread alone, so the kernel never takes a lock and never touches an atomic
//! on the scheduling path.
//!
//! - A task is one allocation: a fixed 56-byte header plus the future, the
//!   scheduler and the join awaiter. Small cells are carved from 16 KiB pages
//!   into five size classes, cached per core and released without an atomic; a
//!   page whose blocks are all free goes back to the allocator as a whole. The
//!   header keeps a plain `Cell<u32>` for owner-thread references and one remote
//!   counter for wakers cloned on another core.
//! - The ready queue is a fixed 2 KB ring resident in L1, one LIFO slot for
//!   self-waking tasks and an intrusive overflow chain threaded through the
//!   task header. A cooperative budget bounds each drive round so I/O and
//!   timers are harvested even while tasks keep re-queueing themselves.
//! - A four-level bitmap timing wheel occupies exactly 4 KB and answers the next
//!   deadline in O(1); its tick length is selectable, so a sub-millisecond wait
//!   stays exact while the level layout is unchanged. A 1 Hz reclaim tick lets a
//!   slab, a buffer pool or a driver release idle memory without a dedicated
//!   task.
//! - Blocking work runs on an off-core pool that creates its first worker on
//!   demand, lets idle workers exit, queues no job before the first call, and
//!   hands each result back through a lock-free `hio_queue::oneshot` slot.
//! - [`Executor`] closes the loop over an `IoDriver`: each round drains remote
//!   tickets, advances the wheel and the reclaim tick, polls the root future,
//!   drives one budget of tasks and harvests completions; it parks only when no
//!   queued task, no pending ticket and no woken root remain, after a short spin
//!   that only a wake crossing a core boundary can earn. Shutdown is ordered, so
//!   tasks, timers and workers are released while the driver still owns their
//!   completions.
//!
//! The crate compiles under `#![no_std]` with `alloc`. The `std` feature, on by
//! default, adds the host monotonic clock, the blocking worker pool and lossless
//! conversions into the standard library IO types; the scheduling kernel itself
//! names neither.

#![cfg_attr(not(feature = "std"), no_std)]
#![deny(clippy::disallowed_types)]
#![deny(unsafe_op_in_unsafe_fn)]
#![deny(clippy::undocumented_unsafe_blocks)]

extern crate alloc;

use core::task::Waker;

#[cfg(feature = "std")]
mod blocking;
#[cfg(feature = "std")]
mod blocking_job;
#[cfg(feature = "std")]
mod clock;
pub mod cold;
mod cold_mutex;
mod comb;
#[cfg(feature = "std")]
mod current_driver;
mod error;
mod exec;
mod fast_wake;
mod join;
mod portable;
mod queue;
#[cfg(feature = "std")]
pub mod salt;
mod sched;
mod slab;
#[cfg(feature = "std")]
mod stack;
mod step;
pub mod sync_wake;
mod task;
mod timer;
mod tls;
pub mod trampoline;
mod ui_wake;
mod waker;

/// Canonical no-op waker shared across crate and codegen-unit boundaries.
static NOOP_WAKER: &Waker = Waker::noop();

/// Returns a canonical no-op [`Waker`] recognized across crate boundaries.
///
/// `core::task::Waker::noop()` promotes a `const` vtable per crate/CGU, so
/// `will_wake(Waker::noop())` can return `false` across crate boundaries;
/// callers that want [`maybe_yield`], [`yield_now`], or combinators to treat
/// a dummy waker as no-op across crates should pass this handle.
#[inline]
#[must_use]
pub fn noop_waker() -> &'static Waker {
  NOOP_WAKER
}

/// Returns `true` when `waker` matches the core library's no-op waker.
#[inline]
pub(crate) fn is_noop_waker(waker: &Waker) -> bool {
  waker.will_wake(NOOP_WAKER) || waker.will_wake(Waker::noop())
}

#[cfg(feature = "std")]
pub use blocking::{
  BlockingCancel, BlockingCfg, BlockingHandle, BlockingPool, DEFAULT_IDLE_TIMEOUT,
  DEFAULT_MAX_THREAD, WorkerInit, spawn_blocking, try_spawn_blocking,
  try_spawn_blocking_cancellable,
};
#[cfg(feature = "std")]
pub use clock::{now_instant, try_cached_now_instant, try_now_instant};
pub use cold::{ColdStack, cold_pin, cold_stack, debug_cold_pin};
pub use comb::{Either, join, join_all, join_wave, select, try_join, try_join_all};
#[cfg(feature = "std")]
pub use current_driver::{swap_current_driver, try_current_driver};
pub use error::ExecError;
#[cfg(all(feature = "test-support", feature = "std"))]
#[doc(hidden)]
pub use exec::__test_exec;
#[cfg(feature = "std")]
pub use exec::SystemClock;
pub use exec::{Executor, MAX_BUSY_POLL_US, PollBudget, set_backoff_from_profile};
pub use fast_wake::{
  CORE_NOTIFIED, CORE_PENDING, CORE_RUNNING, CORE_SLEEPING, CoreState, GatedWake, TaskWakeRef,
};
#[cfg(feature = "std")]
pub use hio_queue::deadline_after;
pub use join::{ExecResult, JoinHandle, JoinResultExt};
pub use queue::{
  COOP_BUDGET, CoreContext, CoreGuard, DriveStat, YieldNow, group_share, sched_group,
  set_group_share, spawn_local, spawn_local_detached, spawn_local_in, try_group_share,
  try_set_group_share, try_spawn_local, try_spawn_local_detached, try_spawn_local_in, yield_now,
};
pub use sched::{
  DEFAULT_PREEMPT_SLICE_NS, DEFAULT_SHARE, MAX_SCHED_GROUP, MaybeYield, SchedGroup, maybe_yield,
  need_preempt, preempt_slice_ns, set_preempt_slice_ns,
};
#[cfg(feature = "std")]
pub use stack::worker_stack_byte;
pub use step::StepOutcome;
pub use task::{RawTask, TaskHdr, TaskSched, current_owner_id};
pub use timer::{
  Deadline, Elapsed, Interval, NS_PER_TICK, NS_PER_TICK_NZ, RECLAIM_INTERVAL_NS, ReclaimId,
  ReclaimSlot, Sleep, Timeout, TimerNode, TimerSlot, TimerStat, TimerWheel, WakeHookId,
  WeakReclaim, cached_now_ns, interval, now_ms, now_ns, register_reclaim, register_wake_hook,
  sleep, sleep_until, timeout, timeout_at, try_cached_now_ms, try_cached_now_ns, try_now_ms,
  try_now_ns, try_register_reclaim, try_register_wake_hook, unregister_reclaim,
  unregister_wake_hook,
};
#[cfg(feature = "std")]
pub use timer::{
  set_wall_clock_us, try_set_wall_clock_us, try_wall_clock_ms, try_wall_clock_us, wall_clock_ms,
  wall_clock_us,
};

/// Advances the entered context's timer wheel and cached monotonic reading to `now_ns`.
#[inline]
pub fn advance_current_time(now_ns: u64) {
  queue::advance_current_time(now_ns);
}

/// Restores automatic host wall-clock calibration on the entered context.
#[cfg(feature = "std")]
#[inline]
pub fn try_reset_wall_clock() -> Result<(), ExecError> {
  CoreContext::try_reset_current_wall_clock()
}

/// Restores automatic host wall-clock calibration on the entered context.
///
/// # Panics
///
/// Panics when no context is entered.
#[cfg(feature = "std")]
#[inline]
#[track_caller]
pub fn reset_wall_clock() {
  if let Err(err) = try_reset_wall_clock() {
    panic!("{err}");
  }
}
#[cfg(not(feature = "std"))]
pub use tls::{BareCoreTlsSlot, register_bare_tls_hook};
pub use tls::{current_core_id, set_current_core_id};
pub use trampoline::{ReplayBuffer, Trampoline};
#[cfg(feature = "std")]
pub use trampoline::{ScopedKeyFuture, scoped_key_future};
pub use ui_wake::UiWakeBridge;
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use waker::__test_waker;
pub use waker::{WakeDrainQueue, WakeReturn};
