//! Header field and reference-count accessors.

use core::{cell::UnsafeCell, future::Future, ptr::NonNull, task::Waker};

use super::tcb::{
  FLAG_STAGE_BUSY, FLAG_YIELD_FIFO, LOCAL_REF_MAX, REMOTE_CNT_MASK, REMOTE_CNT_MAX,
  REMOTE_LOCAL_DEAD, STATE_COMPLETED, STATE_REMOTE_CLEANUP, STATE_RUNNING, STATE_SCHEDULED,
  TaskCell, TaskHdr, TaskStage, TaskVtable, cold_remote, try_current_owner_id,
};
use crate::portable::abort_on_overflow;

/// Reads the vtable reference stored in `hdr`.
#[inline]
pub(crate) fn vtable_of(hdr: NonNull<TaskHdr>) -> &'static TaskVtable {
  // SAFETY: `hdr` addresses a live header and `vtable` is immutable, so this
  // place read copies the static reference without forming `&TaskHdr`.
  unsafe { (*hdr.as_ptr()).vtable }
}

/// Reads the owner identifier stored in `hdr`.
#[inline]
pub(crate) fn owner_of(hdr: NonNull<TaskHdr>) -> u64 {
  // SAFETY: `hdr` addresses a live header and `owner_id` is immutable.
  unsafe { (*hdr.as_ptr()).owner_id }
}

/// Reads the context identifier stored in `hdr`.
#[inline]
pub(crate) fn ctx_id_of(hdr: NonNull<TaskHdr>) -> u32 {
  // SAFETY: `hdr` addresses a live header and `ctx_id` is immutable.
  unsafe { (*hdr.as_ptr()).ctx_id }
}

/// Whether the calling thread owns `hdr` (returns `false` during TLS teardown).
#[inline]
pub(crate) fn is_owner(hdr: NonNull<TaskHdr>) -> bool {
  try_current_owner_id() == Some(owner_of(hdr))
}

/// Reads the state byte of `hdr`.
#[inline]
pub(crate) fn state_get(hdr: NonNull<TaskHdr>) -> u8 {
  // SAFETY: `hdr` is live and `state` is a `Cell`, so the field place is
  // independent of every other header field.
  unsafe { (*hdr.as_ptr()).state.get() }
}

/// Writes the state byte of `hdr`.
#[inline]
pub(super) fn state_set(hdr: NonNull<TaskHdr>, state: u8) {
  // SAFETY: `hdr` is live and only the owner thread writes `state`.
  unsafe { (*hdr.as_ptr()).state.set(state) };
}

/// Sets every bit of `mask` in the state byte of `hdr`.
#[inline]
pub(crate) fn state_or(hdr: NonNull<TaskHdr>, mask: u8) {
  state_set(hdr, state_get(hdr) | mask);
}

/// Clears every state bit outside `mask`.
#[inline]
pub(crate) fn state_and(hdr: NonNull<TaskHdr>, mask: u8) {
  state_set(hdr, state_get(hdr) & mask);
}

/// Reads the overflow-chain link of `hdr`.
#[inline]
pub(crate) fn queue_next_get(hdr: NonNull<TaskHdr>) -> Option<NonNull<TaskHdr>> {
  // SAFETY: `hdr` is live and `queue_next` is a `Cell`.
  unsafe { (*hdr.as_ptr()).queue_next.get() }
}

/// Writes the overflow-chain link of `hdr`.
#[inline]
pub(crate) fn queue_next_set(hdr: NonNull<TaskHdr>, next: Option<NonNull<TaskHdr>>) {
  // SAFETY: `hdr` is live and only the owner thread writes `queue_next`.
  unsafe { (*hdr.as_ptr()).queue_next.set(next) };
}

/// Reads the queue hint byte of `hdr`.
#[inline]
pub(crate) fn slot_flag_get(hdr: NonNull<TaskHdr>) -> u8 {
  // SAFETY: `hdr` is live and `slot_flag` is a `Cell`.
  unsafe { (*hdr.as_ptr()).slot_flag.get() }
}

/// Writes the queue hint byte of `hdr`.
#[inline]
pub(crate) fn slot_flag_set(hdr: NonNull<TaskHdr>, flag: u8) {
  // SAFETY: `hdr` is live and only the owner thread writes `slot_flag`.
  unsafe { (*hdr.as_ptr()).slot_flag.set(flag) };
}

/// Reads the zero-based scheduling group stored in `hdr`.
#[inline]
pub(crate) fn sched_group_get(hdr: NonNull<TaskHdr>) -> u8 {
  // SAFETY: `hdr` is live and `sched_group` is a `Cell`.
  unsafe { (*hdr.as_ptr()).sched_group.get() }
}

/// Writes the zero-based scheduling group stored in `hdr`.
#[inline]
pub(crate) fn sched_group_set(hdr: NonNull<TaskHdr>, group: u8) {
  // SAFETY: `hdr` is live and only the owner thread writes `sched_group`.
  unsafe { (*hdr.as_ptr()).sched_group.set(group) };
}

/// Clears the FIFO yield hint of `hdr`, leaving every other slot flag intact.
#[inline]
pub(super) fn clear_yield_fifo(hdr: NonNull<TaskHdr>) {
  slot_flag_set(hdr, slot_flag_get(hdr) & !FLAG_YIELD_FIFO);
}

/// Reads the local reference count of `hdr`.
#[inline]
fn local_ref_get(hdr: NonNull<TaskHdr>) -> u32 {
  // SAFETY: `hdr` is live and `local_ref` is a `Cell`.
  unsafe { (*hdr.as_ptr()).local_ref.get() }
}

/// Writes the local reference count of `hdr`.
#[inline]
fn local_ref_set(hdr: NonNull<TaskHdr>, val: u32) {
  // SAFETY: `hdr` is live and only the owner thread writes `local_ref`.
  unsafe { (*hdr.as_ptr()).local_ref.set(val) };
}

/// Raw pointer to the remote word of `hdr`.
#[inline]
fn remote_atom(hdr: NonNull<TaskHdr>) -> *const cold_remote::RemoteWord {
  // SAFETY: `hdr` is live; the projection only forms a raw pointer.
  unsafe { &raw const (*hdr.as_ptr()).remote_ref }
}

/// Acquire-loads the remote counter.
#[inline]
pub(super) fn remote_load(hdr: NonNull<TaskHdr>) -> u32 {
  // SAFETY: `remote_atom` points at the live counter of `hdr`.
  unsafe { (*remote_atom(hdr)).load_acquire() }
}

/// Whether the owner is still allowed to schedule the task.
#[inline]
pub(crate) fn remote_alive(hdr: NonNull<TaskHdr>) -> bool {
  remote_load(hdr) & REMOTE_LOCAL_DEAD == 0
}

/// Adds one remote reference and returns the previous counter word.
#[inline]
pub(crate) fn remote_inc(hdr: NonNull<TaskHdr>) -> u32 {
  // SAFETY: `remote_atom` points at the live counter of `hdr`.
  let prev = unsafe { (*remote_atom(hdr)).inc_relaxed() };
  if prev & REMOTE_CNT_MASK == REMOTE_CNT_MAX {
    abort_on_overflow();
  }
  prev
}

/// Removes one remote reference and returns the previous counter word.
#[inline]
pub(crate) fn remote_sub(hdr: NonNull<TaskHdr>) -> u32 {
  // SAFETY: `remote_atom` points at the live counter of `hdr`.
  unsafe { (*remote_atom(hdr)).dec_acqrel() }
}

/// Sets the death flag in the remote counter and returns the previous word.
#[inline]
pub(super) fn remote_set_dead(hdr: NonNull<TaskHdr>) -> u32 {
  // SAFETY: `remote_atom` points at the live counter of `hdr`.
  unsafe { (*remote_atom(hdr)).flag_acqrel(REMOTE_LOCAL_DEAD) }
}

/// Adds one owner-thread reference.
///
/// The call touches only the thread-local `Cell<u32>` and never an atomic.
#[inline]
pub(crate) fn local_inc(hdr: NonNull<TaskHdr>) {
  let cur = local_ref_get(hdr);
  if cur == LOCAL_REF_MAX {
    abort_on_overflow();
  }
  local_ref_set(hdr, cur + 1);
}

/// Releases one owner-thread reference.
///
/// The last reference hands control to the concrete
/// `TaskVtable::release_local_last`, which is the only place that may touch a
/// cold atomic helper.
#[inline]
pub(crate) fn local_dec(hdr: NonNull<TaskHdr>) {
  let cur = local_ref_get(hdr);
  debug_assert!(cur > 0, "local reference count underflow");
  let next = cur - 1;
  local_ref_set(hdr, next);
  if next == 0 {
    let vtable = vtable_of(hdr);
    // SAFETY: this call owns the final local reference, so the header and the
    // concrete cell are still live for the whole release.
    unsafe { (vtable.release_local_last)(hdr) };
  }
}

/// Schedules `hdr` from the owner thread without consuming a caller reference.
///
/// A reference is added to fund the queue entry only when the task is neither
/// scheduled, running, nor completed.
pub(crate) fn schedule_from_owner(hdr: NonNull<TaskHdr>) {
  let state = state_get(hdr);
  // A remote waker may return to the owner thread after `release_local_last`
  // consumed the stage, so the cleanup bit forbids any new queue entry.
  if state & (STATE_COMPLETED | STATE_SCHEDULED | STATE_REMOTE_CLEANUP) != 0 {
    return;
  }
  state_set(hdr, state | STATE_SCHEDULED);
  if state & STATE_RUNNING != 0 {
    return;
  }
  local_inc(hdr);
  let vtable = vtable_of(hdr);
  // SAFETY: the owner thread just added the reference the queue entry owns.
  unsafe { (vtable.schedule_local)(hdr) };
}

/// Schedules `hdr` from the owner thread, consuming one caller reference.
///
/// When the task can be queued, the caller reference becomes the queue
/// reference, so the whole call is a single counter write and no atomic.
pub(crate) fn wake_consume_local_on_owner(hdr: NonNull<TaskHdr>) {
  let state = state_get(hdr);
  if state & (STATE_COMPLETED | STATE_SCHEDULED | STATE_REMOTE_CLEANUP) != 0 {
    local_dec(hdr);
    return;
  }
  state_set(hdr, state | STATE_SCHEDULED);
  if state & STATE_RUNNING != 0 {
    local_dec(hdr);
    return;
  }
  let vtable = vtable_of(hdr);
  // SAFETY: the consumed caller reference now funds the queue entry.
  unsafe { (vtable.schedule_local)(hdr) };
}

/// Returns the concrete cell pointer that owns `hdr`.
#[inline]
pub(super) fn cell_ptr<F: Future + 'static, S>(hdr: NonNull<TaskHdr>) -> *mut TaskCell<F, S> {
  hdr.as_ptr().cast::<TaskCell<F, S>>()
}

/// Raw pointer to the stage of `hdr`.
#[inline]
pub(super) fn stage_ptr<F: Future + 'static, S>(hdr: NonNull<TaskHdr>) -> *mut TaskStage<F> {
  // SAFETY: the caller guarantees `hdr` addresses a live `TaskCell<F, S>`, and
  // the projection only forms a raw pointer.
  unsafe { UnsafeCell::raw_get(&raw mut (*cell_ptr::<F, S>(hdr)).stage) }
}

/// Whether the stage payload of `hdr` is being dropped in place right now.
#[inline]
pub(super) fn stage_busy(hdr: NonNull<TaskHdr>) -> bool {
  slot_flag_get(hdr) & FLAG_STAGE_BUSY != 0
}

/// Sets or clears the stage-busy hint of `hdr`.
#[inline]
pub(super) fn stage_busy_set(hdr: NonNull<TaskHdr>, busy: bool) {
  let flag = slot_flag_get(hdr);
  slot_flag_set(
    hdr,
    if busy {
      flag | FLAG_STAGE_BUSY
    } else {
      flag & !FLAG_STAGE_BUSY
    },
  );
}

/// Raw pointer to the join awaiter of `hdr`.
#[inline]
pub(super) fn awaiter_ptr<F: Future + 'static, S>(hdr: NonNull<TaskHdr>) -> *mut Option<Waker> {
  // SAFETY: the caller guarantees a live `TaskCell<F, S>`, and the projection
  // only forms a raw pointer.
  unsafe { UnsafeCell::raw_get(&raw mut (*cell_ptr::<F, S>(hdr)).awaiter) }
}

/// Pointer to the scheduler stored beside `hdr`.
#[inline]
pub(super) fn sched_ptr<F: Future + 'static, S>(hdr: NonNull<TaskHdr>) -> *const S {
  // SAFETY: the caller guarantees a live `TaskCell<F, S>`, and the projection
  // only forms a raw pointer.
  unsafe { &raw const (*cell_ptr::<F, S>(hdr)).sched }
}
