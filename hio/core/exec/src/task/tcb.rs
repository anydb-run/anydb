//! Task control block layout and scheduler contract.

use core::{
  any::TypeId,
  cell::{Cell, UnsafeCell},
  future::{Future, Ready},
  mem::offset_of,
  ptr::NonNull,
  task::Waker,
};

use hio_slab::{LinkNode, LinkTarget};
use hio_trait::{DropTicket, assert_align, assert_size};

use crate::{error::ExecError, tls};

/// Task is being polled right now.
pub(crate) const STATE_RUNNING: u8 = 1 << 0;
/// A queue entry already owns one local reference.
pub(crate) const STATE_SCHEDULED: u8 = 1 << 1;
/// The stage holds its final value or nothing at all.
pub(crate) const STATE_COMPLETED: u8 = 1 << 2;
/// Cancellation was requested before the task finished.
pub(crate) const STATE_CANCELLED: u8 = 1 << 3;
/// A join reference still exists, so the output must be retained.
pub(crate) const STATE_JOIN_ALIVE: u8 = 1 << 4;
/// The stage currently holds a live future or output.
pub(crate) const STATE_STAGE_ALIVE: u8 = 1 << 5;
/// The embedded node is linked into the owner core's active task table.
pub(crate) const STATE_ACTIVE_LINKED: u8 = 1 << 6;
/// The owner released every local reference and left cleanup to remote refs.
pub(crate) const STATE_REMOTE_CLEANUP: u8 = 1 << 7;

/// No slot flag is set.
const FLAG_NONE: u8 = 0;
/// The task yielded and must be re-queued at the FIFO end.
pub(crate) const FLAG_YIELD_FIFO: u8 = 1 << 0;
/// The stage payload of the task is being dropped in place right now.
///
/// The bit lives in the header hint byte instead of a separate `Cell<bool>`,
/// which keeps the task cell eight bytes smaller without another field.
pub(crate) const FLAG_STAGE_BUSY: u8 = 1 << 1;

/// Forwards a destructor ticket to a scheduler, returning it when refused.
type SendRemoteTicket = unsafe fn(NonNull<TaskHdr>, DropTicket) -> Result<(), DropTicket>;

/// Bit set once the owner core can no longer touch the task.
///
/// The bit is monotonic: the owner sets it exactly once, when its last local
/// reference goes away, and no path ever clears it.
pub(crate) const REMOTE_LOCAL_DEAD: u32 = 1 << 31;
/// Bits of the header remote counter that count live remote references.
pub(super) const REMOTE_CNT_MASK: u32 = !REMOTE_LOCAL_DEAD;
/// Highest remote reference count this design admits.
pub(super) const REMOTE_CNT_MAX: u32 = (1 << 30) - 1;
/// Highest local reference count this design admits.
pub(super) const LOCAL_REF_MAX: u32 = (1 << 30) - 1;

/// Cross-core identifier and reference count, confined to one cold module.
///
/// The module is the only place in the crate that spells an atomic type, so the
/// hot task code never sees an `Atomic*` name and the single allowed exception
/// stays visible next to the operation it enables.
pub(super) mod cold_remote {
  use hio_queue::{AtomicRefWord, IdSeq};

  /// Source of the next owner identifier, advanced once per observed OS thread.
  static NEXT_OWNER_ID: IdSeq = IdSeq::new(1);

  /// Allocates the owner identifier of a newly observed OS thread.
  ///
  /// The call runs once per OS thread, so it stays out of line and out of the
  /// spawn path that its caller otherwise inlines into.
  #[cold]
  #[inline(never)]
  pub(crate) fn alloc_owner_id() -> u64 {
    NEXT_OWNER_ID.next_relaxed()
  }

  /// Remote reference counter of one task.
  ///
  /// The newtype keeps the single cross-core counter out of every hot signature
  /// while preserving the header layout of a plain `u32`.
  #[repr(transparent)]
  pub(crate) struct RemoteWord(AtomicRefWord);

  impl RemoteWord {
    /// Builds a counter holding `val`.
    pub(crate) const fn new(val: u32) -> Self {
      Self(AtomicRefWord::new(val))
    }

    /// Acquire-loads the whole counter word.
    pub(crate) fn load_acquire(&self) -> u32 {
      self.0.load_acquire()
    }

    /// Adds one reference without ordering constraints.
    pub(crate) fn inc_relaxed(&self) -> u32 {
      self.0.inc_relaxed()
    }

    /// Removes one reference, publishing it before the release.
    pub(crate) fn dec_acqrel(&self) -> u32 {
      self.0.dec_acqrel()
    }

    /// Sets `flag` and publishes it before the release.
    pub(crate) fn flag_acqrel(&self, flag: u32) -> u32 {
      self.0.or_acqrel(flag)
    }
  }
}

/// Allocates the owner identifier of a newly observed OS thread.
///
/// Runs once per core thread, so later lookups read the plain `Cell` kept by the
/// thread-local state and issue no atomic instruction.
#[inline]
pub(crate) fn next_owner_id() -> u64 {
  cold_remote::alloc_owner_id()
}

/// Identifier of the calling OS thread, unique for the life of the process.
///
/// The value is resolved once per thread, so later calls read a thread-local
/// plain `u64` and issue no atomic instruction.
#[inline]
pub fn current_owner_id() -> u64 {
  tls::current_owner_id()
}

/// Identifier of the calling OS thread, or `None` once its locals are gone.
///
/// A root waker may fire from a thread-exit destructor, when the thread-local
/// owner identifier is already destroyed; the fallible form keeps that path
/// from panicking.
#[inline]
pub(crate) fn try_current_owner_id() -> Option<u64> {
  tls::try_current_owner_id()
}

/// Task currently polled on this thread, if any.
#[inline]
pub(crate) fn current_polled_task() -> Option<NonNull<TaskHdr>> {
  tls::current_polled_task()
}

/// Thread-local cell holding the currently polled task header.
pub(crate) type CurTaskCell = Cell<Option<NonNull<TaskHdr>>>;
/// Borrowed thread-local slot holding the currently polled task header.
pub(crate) type CurTaskSlot<'a> = Option<&'a CurTaskCell>;

/// Restores the previously polled task when a poll returns or unwinds.
pub(super) struct CurTaskGuard<'a> {
  /// Pre-fetched thread-local current-task cell on the drive fast path.
  slot: CurTaskSlot<'a>,
  /// Task that was marked as current before this poll.
  prev: Option<NonNull<TaskHdr>>,
}

impl<'a> CurTaskGuard<'a> {
  /// Marks `hdr` as the task currently polled on this thread.
  #[inline]
  pub(super) fn new(hdr: NonNull<TaskHdr>, slot: CurTaskSlot<'a>) -> Self {
    let prev = match slot {
      Some(cell) => cell.replace(Some(hdr)),
      None => tls::with_state(|state| state.cur_task().replace(Some(hdr))).flatten(),
    };
    Self { slot, prev }
  }
}

impl Drop for CurTaskGuard<'_> {
  #[inline]
  fn drop(&mut self) {
    let prev = self.prev;
    match self.slot {
      Some(cell) => cell.set(prev),
      None => {
        let _ = tls::with_state(|state| state.cur_task().set(prev));
      }
    }
  }
}

/// Fixed 56-byte control block placed at offset zero of every task cell.
///
/// Every mutating field sits behind a `Cell` or an atomic, so the owner reads
/// and writes its fields through raw projections without ever forming a
/// `&TaskHdr` that would alias a concurrent remote update.
#[repr(C)]
pub struct TaskHdr {
  /// Type-erased operations of the concrete future and scheduler.
  pub(crate) vtable: &'static TaskVtable,
  /// Owner thread of the task; every local access compares against it.
  pub(crate) owner_id: u64,
  /// Overflow chain of the owner core's mixed queue.
  pub(crate) queue_next: Cell<Option<NonNull<TaskHdr>>>,
  /// Intrusive node linking the task into the owner core's active table.
  pub active_node: LinkNode,
  /// Owner-thread reference count; every hot clone and drop touches only this.
  pub(crate) local_ref: Cell<u32>,
  /// Remote reference count in `REMOTE_CNT_MASK` plus the death bias bit.
  pub(super) remote_ref: cold_remote::RemoteWord,
  /// State bits such as `STATE_RUNNING` and `STATE_COMPLETED`.
  pub(crate) state: Cell<u8>,
  /// Slots for queue and scheduler hints such as `FLAG_YIELD_FIFO`.
  pub(crate) slot_flag: Cell<u8>,
  /// Zero-based scheduling group (`0..MAX_SCHED_GROUP`).
  pub(crate) sched_group: Cell<u8>,
  _pad: [u8; 1],
  /// Identifier of the context that owns the task; immutable after spawn.
  pub(crate) ctx_id: u32,
}

assert_size!(TaskHdr, 56);
assert_align!(TaskHdr, 8);
const _: () = assert!(offset_of!(TaskHdr, ctx_id) == 52);

// SAFETY: `active_node` is a `LinkNode` field fixed at the offset reported by
// `offset_of!` for the whole life of the value, and a boxed task never moves.
unsafe impl LinkTarget for TaskHdr {
  const NODE_OFFSET: usize = offset_of!(TaskHdr, active_node);
}

impl TaskHdr {
  /// Builds a header whose stage is live and whose local count is `local_ref`.
  pub(super) fn new(
    vtable: &'static TaskVtable,
    owner_id: u64,
    local_ref: u32,
    join_alive: bool,
    ctx_id: u32,
  ) -> Self {
    let mut state = STATE_STAGE_ALIVE;
    if join_alive {
      state |= STATE_JOIN_ALIVE;
    }
    Self {
      vtable,
      owner_id,
      queue_next: Cell::new(None),
      active_node: LinkNode::new(),
      local_ref: Cell::new(local_ref),
      remote_ref: cold_remote::RemoteWord::new(0),
      state: Cell::new(state),
      slot_flag: Cell::new(FLAG_NONE),
      sched_group: Cell::new(0),
      _pad: [0; 1],
      ctx_id,
    }
  }
}

/// Scheduler owned by the task and driven from the owner core.
///
/// `schedule_local` is only ever called on the owner thread, while
/// `send_remote_ticket` may run on any thread and must therefore be safe to
/// share. The ticket returned by `send_remote_ticket` must reach the very
/// thread that allocated the task: it runs `local_dec` and `schedule_local` in
/// that thread's context, so forwarding it to another core would touch a
/// `Cell` from two threads and break the non-atomic reference count.
pub trait TaskSched: Clone + Send + Sync + 'static {
  /// Pushes a task that already owns one queue reference onto the ready queue.
  fn schedule_local(&self, hdr: NonNull<TaskHdr>);

  /// Returns a destructor ticket to the owner core.
  ///
  /// On failure the ticket comes back so the caller can free immediately or keep
  /// it for a later attempt.
  fn send_remote_ticket(&self, ticket: DropTicket) -> Result<(), DropTicket>;

  /// Identifier of the core context that owns this scheduler.
  ///
  /// The default `0` marks a scheduler that is not attached to a
  /// [`crate::CoreContext`], so a task spawned through it is never linked into
  /// an active task list.
  #[inline]
  fn core_ctx_id(&self) -> u32 {
    0
  }
}

/// Type-erased operations of one concrete `TaskCell<F, S>`.
///
/// The table lives in static memory, so the header only stores a reference and
/// keeps its pinned 56-byte layout.
pub(crate) struct TaskVtable {
  /// Polls the future once, consuming the queue reference that scheduled it.
  pub(crate) poll: unsafe fn(NonNull<TaskHdr>, CurTaskSlot<'_>),
  /// Requests cancellation of a not yet completed task.
  pub(crate) cancel: unsafe fn(NonNull<TaskHdr>),
  /// Drops every owner-thread value and frees when no remote reference is left.
  pub(crate) release_local_last: unsafe fn(NonNull<TaskHdr>),
  /// Drops the scheduler and frees the allocation.
  pub(crate) dealloc: unsafe fn(NonNull<TaskHdr>),
  /// Forwards a scheduled task to the stored scheduler.
  pub(crate) schedule_local: unsafe fn(NonNull<TaskHdr>),
  /// Forwards a destructor ticket to the stored scheduler.
  pub(crate) send_remote_ticket: SendRemoteTicket,
  /// Stores or refreshes the join awaiter.
  pub(crate) set_awaiter: unsafe fn(NonNull<TaskHdr>, &Waker),
  /// Moves the finished output into a caller-provided slot.
  pub(crate) take_output: unsafe fn(NonNull<TaskHdr>, *mut ()),
  /// Drops the finished output retained for a join handle.
  pub(crate) consume_stage: unsafe fn(NonNull<TaskHdr>),
  /// Completes a task without ever re-queueing it, used during core shutdown.
  pub(crate) cancel_immediate: unsafe fn(NonNull<TaskHdr>),
  /// Concrete output type of the task, used to reject a mismatched join poll.
  pub(crate) out_type: TypeId,
}

/// Either the live future or the value it produced.
pub(crate) enum TaskStage<F: Future> {
  /// The future is still being polled.
  Running(F),
  /// The future finished, with its output or the panic that stopped it.
  Finished(Result<F::Output, ExecError>),
  /// Nothing is stored; the slot is safe to overwrite.
  Consumed,
}

/// One task allocation: header, scheduler, stage and join awaiter.
///
/// The header is the first field of a `#[repr(C)]` cell, so a `NonNull<TaskHdr>`
/// produced from `Box::into_raw` addresses the whole allocation.
#[repr(C)]
pub(crate) struct TaskCell<F: Future + 'static, S> {
  pub(super) hdr: TaskHdr,
  pub(super) sched: S,
  pub(super) stage: UnsafeCell<TaskStage<F>>,
  pub(super) awaiter: UnsafeCell<Option<Waker>>,
}

const _: () = assert!(offset_of!(TaskCell<Ready<()>, ()>, hdr) == 0);
