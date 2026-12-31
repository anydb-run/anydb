//! Task control block, biased reference counters and owner-confined handles.
//!
//! A task is one heap allocation holding a fixed 56-byte [`TaskHdr`] followed by
//! the scheduler, the future stage and the join awaiter. The header carries two
//! counters: `local_ref` is a plain `Cell<u32>` touched only by the
//! owning core, and `remote_ref` is a cross-core counter used only by
//! references that crossed a core boundary. The hot path therefore never issues
//! an atomic instruction while a waker captured by another thread still keeps
//! the allocation sound.

mod access;
mod handle;
mod tcb;
mod vtable;

pub(crate) use access::{
  ctx_id_of, is_owner, local_dec, local_inc, owner_of, queue_next_get, queue_next_set,
  remote_alive, remote_inc, remote_sub, sched_group_get, sched_group_set, schedule_from_owner,
  slot_flag_get, slot_flag_set, state_and, state_get, state_or, vtable_of,
  wake_consume_local_on_owner,
};
pub use handle::RawTask;
pub(crate) use tcb::{
  FLAG_YIELD_FIFO, REMOTE_LOCAL_DEAD, STATE_ACTIVE_LINKED, STATE_COMPLETED, STATE_REMOTE_CLEANUP,
  STATE_SCHEDULED, current_polled_task, next_owner_id, try_current_owner_id,
};
pub use tcb::{TaskHdr, TaskSched, current_owner_id};
