//! Zero-residue ready queue, cooperative drive budget and core-local context.
//!
//! The queue keeps one 2 KB ring resident in L1, one LIFO slot for self-waking
//! tasks and an intrusive overflow chain that reuses the `queue_next` field of
//! the task header. No path allocates, so a burst of a hundred thousand tiny
//! tasks leaves the queue at its fixed 2 KB footprint once it drains.
//!
//! A [`CoreContext`] owns one queue, one active task list and one remote ticket
//! inbox. Every value is single-core state built from `Cell` and `RefCell`: the
//! module never names an atomic type, because nothing here crosses a thread
//! boundary. Cross-core wake-ups arrive as tickets through
//! [`crate::WakeDrainQueue`], which performs the cross-thread handoff itself.

use alloc::{boxed::Box, rc::Rc, vec::Vec};
#[cfg(feature = "std")]
use core::cell::OnceCell;
use core::{
  cell::{Cell, RefCell, UnsafeCell},
  future::Future,
  marker::PhantomData,
  mem::{MaybeUninit, forget, size_of, take},
  num::{NonZeroU32, NonZeroU64},
  pin::Pin,
  ptr::{self, NonNull},
  task::{Context, Poll, Waker},
};
#[cfg(feature = "std")]
use std::time::Instant;

use hio_slab::IntrusiveList;
use hio_trait::{Clock, DropTicket, LocalSpawn, ReclaimHook, RemoteWake, WakeSink, assert_size};

#[cfg(feature = "std")]
use crate::blocking::{BlockingCancel, BlockingCfg, BlockingHandle, BlockingPool};
use crate::{
  error::ExecError,
  join::JoinHandle,
  sched::{
    DEFAULT_PREEMPT_SLICE_NS, PreemptState, SchedGroup, SchedGroupTable, preempt_arm_from_anchor,
  },
  slab::{TASK_SLAB_RECLAIM, TaskSlab},
  task::{
    FLAG_YIELD_FIFO, RawTask, STATE_ACTIVE_LINKED, STATE_COMPLETED, STATE_REMOTE_CLEANUP,
    STATE_SCHEDULED, TaskHdr, TaskSched, ctx_id_of, current_owner_id, current_polled_task,
    local_dec, local_inc, owner_of, queue_next_get, queue_next_set, sched_group_get,
    sched_group_set, slot_flag_get, slot_flag_set, state_and, state_get, state_or, vtable_of,
  },
  timer::{
    NS_PER_TICK_NZ, RECLAIM_INTERVAL_NS, ReclaimHookList, ReclaimId, SleepPhase, SleepSpec,
    SleepWheel, TimerNode, TimerStat, TimerWheel, WakeHookId, WakeHookList, node_deadline_ns_set,
    node_mark_fired_immediate, node_take_waker,
  },
  tls::{self, ExecTlsState},
  waker::{WakeDrainQueue, WakeHook, WakeInbox, local_waker_hdr},
};

/// Number of task slots in the fixed L1 ring.
pub const L1_RING_CAP: usize = 256;
mod ctx;
mod ctx_drop;
mod ctx_wall;
mod guard;
mod ready;
mod sched;
mod spawn;
mod yield_fut;

pub use ctx::CoreContext;
pub(crate) use ctx::CoreInner;
#[cfg(feature = "std")]
pub(crate) use guard::try_current_ctx_clock_anchor;
pub(crate) use guard::{
  advance_current_time, current_ctx_now_ns, try_current_ctx_cached_now_ns, try_current_ctx_now_ns,
  unlink_active_task,
};
#[cfg(feature = "std")]
pub(crate) use guard::{
  current_ctx_wall_clock_us, set_current_ctx_wall_clock_us, try_current_ctx_wall_clock_us,
};
pub(crate) use ready::release_queue_ref;
pub use ready::{COOP_BUDGET, DriveStat, ReadyQueue};
#[cfg(feature = "std")]
pub(crate) use sched::resolve_current_deadline_ns;
pub(crate) use sched::{
  CoreSched, arm_current_node, arm_current_sleep, register_reclaim_current,
  register_wake_hook_current, unregister_reclaim_owned, unregister_wake_hook_owned,
};
pub use sched::{
  group_share, sched_group, set_group_share, spawn_local, spawn_local_detached, spawn_local_in,
  try_group_share, try_set_group_share, try_spawn_local, try_spawn_local_detached,
  try_spawn_local_in, yield_now,
};
#[cfg(feature = "std")]
pub(crate) use sched::{spawn_blocking_current, spawn_blocking_current_cancellable};
pub use spawn::CoreGuard;
pub use yield_fut::YieldNow;

#[cfg(feature = "test-support")]
#[doc(hidden)]
pub mod __test_queue {
  pub use super::{L1_RING_CAP, ready::LIFO_STREAK_MAX};
  pub use crate::queue::ready::ReadyQueue;
}
