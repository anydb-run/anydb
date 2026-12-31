//! Per-core cooperative time-slice preemption and weighted fair queueing.
//!
//! Preemption deadlines live in a thread-local plain `Cell`, keeping hot checks
//! free of atomic operations across Linux, macOS and Windows. Tasks execute on
//! up to [`MAX_SCHED_GROUP`] scheduling groups per core; group `0` uses the
//! fast L1 `ReadyQueue`, while groups `1..8` use intrusive
//! FIFO/LIFO chains selected by minimum scaled virtual runtime (`vruntime`).

mod group;
mod preempt;

#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use group::__test_group;
pub(crate) use group::SchedGroupTable;
pub use group::{DEFAULT_SHARE, MAX_SCHED_GROUP, SchedGroup};
pub use preempt::{
  DEFAULT_PREEMPT_SLICE_NS, MaybeYield, maybe_yield, need_preempt, preempt_slice_ns,
  set_preempt_slice_ns,
};
pub(crate) use preempt::{PreemptState, preempt_arm_from_anchor};
