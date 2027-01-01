//! Four-level bitmap timing wheel and zero-allocation timer primitives.
//!
//! The wheel keeps four levels of 64 slots resident, so every `IntrusiveList`
//! head together occupies exactly 4 KB. One `u64` bitmap per level answers
//! "which slot expires next" with a rotate and a `trailing_zeros`, which makes
//! [`TimerWheel::next_deadline_ns`] an O(1) query that skips every empty slot.
//!
//! A [`TimerNode`] lives inside the future that waits on it, so arming and
//! cancelling never allocate. Every field the wheel mutates while the node is
//! linked sits behind a `Cell` or an `UnsafeCell`, and the wheel only touches
//! the node through raw field projections. A `Sleep` that is polled, fired and
//! cancelled therefore never forms a `&mut TimerNode` that a wheel write could
//! invalidate.
//!
//! One `ReclaimHookList` rides along at 1 Hz, so a slab, a buffer pool or a
//! driver can release idle memory without owning a dedicated timer task.

mod entry;
mod reclaim;
mod slot;
mod wait;
mod wheel;

pub use entry::{
  cached_now_ns, interval, now_ms, now_ns, register_reclaim, register_wake_hook, sleep,
  sleep_until, timeout, timeout_at, try_cached_now_ms, try_cached_now_ns, try_now_ms, try_now_ns,
  try_register_reclaim, try_register_wake_hook, unregister_reclaim, unregister_wake_hook,
};
#[cfg(feature = "std")]
pub use entry::{
  set_wall_clock_us, try_set_wall_clock_us, try_wall_clock_ms, try_wall_clock_us, wall_clock_ms,
  wall_clock_us,
};
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use reclaim::__test_reclaim;
pub use reclaim::{RECLAIM_INTERVAL_NS, ReclaimId, ReclaimSlot, WakeHookId, WeakReclaim};
pub(crate) use reclaim::{ReclaimHookList, WakeHookList};
pub use slot::TimerSlot;
pub use wait::{Deadline, Elapsed, Interval, Sleep, Timeout};
pub(crate) use wait::{SleepPhase, SleepSpec, SleepWheel};
pub use wheel::{NS_PER_TICK, NS_PER_TICK_NZ, TimerNode, TimerStat, TimerWheel};
pub(crate) use wheel::{node_deadline_ns_set, node_mark_fired_immediate, node_take_waker};
