//! Single re-export list of the executor's scheduling tuning knobs.
//!
//! The hosted [`crate::rt::tuning`] path and the bare-metal inline `rt::tuning`
//! module both forward here, so a symbol change in `hio_exec` lands once.

pub use hio_exec::{
  CORE_NOTIFIED, CORE_RUNNING, CORE_SLEEPING, CoreState, DEFAULT_PREEMPT_SLICE_NS, DEFAULT_SHARE,
  MAX_SCHED_GROUP, SchedGroup, group_share, maybe_yield, need_preempt, preempt_slice_ns,
  sched_group, set_group_share, set_preempt_slice_ns, try_group_share, try_set_group_share,
};
