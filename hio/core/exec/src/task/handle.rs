//! Owner-confined task handle.

use core::{
  any::TypeId,
  cell::Cell,
  future::Future,
  mem,
  ptr::NonNull,
  task::{Context, Poll, RawWaker, Waker},
};

use super::{
  access::{local_dec, local_inc, state_get, state_set, vtable_of, wake_consume_local_on_owner},
  tcb::{
    STATE_CANCELLED, STATE_COMPLETED, STATE_JOIN_ALIVE, STATE_STAGE_ALIVE, TaskCell, TaskHdr,
    TaskSched, current_owner_id,
  },
};
use crate::{error::ExecError, waker::LOCAL_VTABLE};

/// Owner-confined handle owning one local reference to a task.
pub struct RawTask {
  hdr: NonNull<TaskHdr>,
  join: bool,
}

impl RawTask {
  /// Allocates a task and returns its queue reference and its join reference.
  pub fn new<F, S>(fut: F, sched: S) -> (Self, Self)
  where
    F: Future + 'static,
    S: TaskSched,
  {
    Self::new_on(fut, sched, current_owner_id())
  }

  /// Allocates a task owned by `owner_id` and returns its queue reference and
  /// its join reference.
  ///
  /// A caller that already knows the owner thread, such as a
  /// [`crate::CoreContext`], skips the thread-local owner probe and stores the
  /// identifier directly.
  pub(crate) fn new_on<F, S>(fut: F, sched: S, owner_id: u64) -> (Self, Self)
  where
    F: Future + 'static,
    S: TaskSched,
  {
    // The context identifier is copied into the header before the scheduler
    // moves into the cell, so task completion never calls back into it.
    let ctx_id = sched.core_ctx_id();
    let hdr = TaskCell::<F, S>::alloc(fut, sched, owner_id, ctx_id, 2, true);
    (Self { hdr, join: false }, Self { hdr, join: true })
  }

  /// Allocates a task with no join reference.
  pub fn new_detached<F, S>(fut: F, sched: S) -> Self
  where
    F: Future + 'static,
    S: TaskSched,
  {
    Self::new_detached_on(fut, sched, current_owner_id())
  }

  /// Allocates a detached task owned by `owner_id` with no join reference.
  ///
  /// Callers that already resolved the owner thread skip the thread-local
  /// probe and create only the single queue reference.
  pub(crate) fn new_detached_on<F, S>(fut: F, sched: S, owner_id: u64) -> Self
  where
    F: Future + 'static,
    S: TaskSched,
  {
    let ctx_id = sched.core_ctx_id();
    Self {
      hdr: TaskCell::<F, S>::alloc(fut, sched, owner_id, ctx_id, 1, false),
      join: false,
    }
  }

  /// Wraps an existing header pointer as a plain reference.
  ///
  /// # Safety
  ///
  /// `hdr` must address a live task cell, and the caller must transfer one
  /// reference to the returned handle.
  pub unsafe fn from_raw(hdr: NonNull<TaskHdr>) -> Self {
    Self { hdr, join: false }
  }

  /// Returns the header pointer of the task.
  #[inline]
  pub fn hdr_ptr(&self) -> NonNull<TaskHdr> {
    self.hdr
  }

  /// Releases the handle without decrementing the reference count.
  #[inline]
  pub fn into_raw(self) -> NonNull<TaskHdr> {
    if self.join {
      state_set(self.hdr, state_get(self.hdr) & !STATE_JOIN_ALIVE);
    }
    let hdr = self.hdr;
    mem::forget(self);
    hdr
  }

  /// Schedules the task, consuming this handle as the queue reference.
  ///
  /// The handle reference funds the queue entry one to one, so a task that is
  /// already scheduled, running or completed releases it without enqueuing a
  /// second time.
  pub fn schedule(self) {
    if self.join {
      state_set(self.hdr, state_get(self.hdr) & !STATE_JOIN_ALIVE);
    }
    let hdr = self.hdr;
    mem::forget(self);
    wake_consume_local_on_owner(hdr);
  }

  /// Polls the task once, consuming the queue reference it owns.
  #[inline]
  pub fn poll_once(self) {
    self.poll_once_with_cur(None);
  }

  /// Polls the task once using a pre-fetched thread-local `cur_task` slot.
  #[inline]
  pub(crate) fn poll_once_with_cur(self, cur_slot: Option<&Cell<Option<NonNull<TaskHdr>>>>) {
    if self.join {
      state_set(self.hdr, state_get(self.hdr) & !STATE_JOIN_ALIVE);
    }
    let hdr = self.hdr;
    mem::forget(self);
    let vtable = vtable_of(hdr);
    // SAFETY: the handle transfers its queue reference to the poll.
    unsafe { (vtable.poll)(hdr, cur_slot) };
  }

  /// Requests cancellation of the task.
  pub fn cancel(&self) {
    let vtable = vtable_of(self.hdr);
    // SAFETY: the handle proves the owner-thread context of the cell.
    unsafe { (vtable.cancel)(self.hdr) };
  }

  /// Drops the handle, clearing the join marker first when it is a join ref.
  #[inline]
  pub fn detach(self) {
    drop(self);
  }

  /// Whether the task already completed.
  #[inline]
  pub fn is_done(&self) -> bool {
    state_get(self.hdr) & STATE_COMPLETED != 0
  }

  /// Clones the task waker on the owner thread.
  pub fn waker(&self) -> Waker {
    local_inc(self.hdr);
    // SAFETY: the extra local reference funds the returned waker, whose data
    // pointer keeps the whole-allocation provenance.
    unsafe { Waker::from_raw(RawWaker::new(self.hdr.cast::<()>().as_ptr(), &LOCAL_VTABLE)) }
  }

  /// Polls the join side of the task.
  ///
  /// Returns `Pending` after registering the waker until the task completes,
  /// then the output, the panic marker or [`ExecError::Cancelled`].
  pub fn poll_output<T: 'static>(&self, cx: &mut Context<'_>) -> Poll<Result<T, ExecError>> {
    if !self.join {
      return Poll::Ready(Err(ExecError::Closed));
    }
    let hdr = self.hdr;
    let vtable = vtable_of(hdr);
    let state = state_get(hdr);
    if state & STATE_COMPLETED == 0 {
      // SAFETY: the owner thread registers the awaiter of its own task.
      unsafe { (vtable.set_awaiter)(hdr, cx.waker()) };
      return Poll::Pending;
    }
    if state & STATE_CANCELLED != 0 {
      // Cancellation consumed the stage, so no output was ever stored.
      return Poll::Ready(Err(ExecError::Cancelled));
    }
    if vtable.out_type != TypeId::of::<T>() {
      return Poll::Ready(Err(ExecError::Closed));
    }
    let mut out: Poll<Result<T, ExecError>> = Poll::Pending;
    // SAFETY: the type check above proved the stored output is a `T`.
    unsafe { (vtable.take_output)(hdr, (&raw mut out).cast::<()>()) };
    out
  }
}

impl Drop for RawTask {
  #[inline]
  fn drop(&mut self) {
    if self.join {
      let state = state_get(self.hdr);
      if state & (STATE_COMPLETED | STATE_STAGE_ALIVE) == (STATE_COMPLETED | STATE_STAGE_ALIVE) {
        let vtable = vtable_of(self.hdr);
        // SAFETY: the join handle owns a local reference, so the cell is live
        // and this thread may drop the retained output right now, even while a
        // local waker or wake handle still keeps the allocation alive.
        unsafe { (vtable.consume_stage)(self.hdr) };
        let state = state_get(self.hdr);
        state_set(self.hdr, state & !(STATE_JOIN_ALIVE | STATE_STAGE_ALIVE));
      } else {
        state_set(self.hdr, state & !STATE_JOIN_ALIVE);
      }
    }
    local_dec(self.hdr);
  }
}
