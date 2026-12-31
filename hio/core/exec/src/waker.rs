//! Dual-path waker and the cold cross-core ticket inbox.
//!
//! A waker cloned on the owner thread keeps a plain thread-local reference and
//! resolves every later operation without an atomic instruction. A waker cloned
//! on another thread counts with the header remote counter and marks itself with
//! a sticky vtable, so it never turns back into a local waker: the allocation
//! must stay reachable from the core that produced it until the owner releases
//! every local value.
//!
//! One case cannot be closed: a waker that owns a local reference and is dropped
//! on another thread after its owner inbox closed. The local count is a
//! `Cell<u32>` only the owner thread may touch, so the foreign dropper can
//! neither decrement it nor decide whether it holds the last reference, and the
//! cell is abandoned instead. See [`drop_local_hdr`] for the full argument;
//! converting the reference to the remote counter only prevents losing the
//! count, it cannot free anything.

use core::{
  marker::PhantomData,
  mem::ManuallyDrop,
  ops::Deref,
  ptr::{self, NonNull},
  task::{RawWaker, RawWakerVTable, Waker},
};

use hio_trait::DropTicket;

use crate::task::{
  REMOTE_LOCAL_DEAD, STATE_REMOTE_CLEANUP, TaskHdr, is_owner, local_dec, local_inc, remote_alive,
  remote_inc, remote_sub, schedule_from_owner, state_get, vtable_of, wake_consume_local_on_owner,
};

/// Rebuilds the header pointer stored in a waker payload.
///
/// # Safety
///
/// `data` must be a header pointer produced by a live task cell.
#[inline]
unsafe fn hdr_of(data: *const ()) -> NonNull<TaskHdr> {
  // SAFETY: the caller guarantees a live header pointer, which is never null.
  unsafe { NonNull::new_unchecked(data.cast_mut().cast::<TaskHdr>()) }
}

/// Sends a destructor ticket to the owner core of `hdr`.
///
/// # Safety
///
/// The caller must own a reference that keeps `hdr` alive until the ticket is
/// executed or returned.
unsafe fn send_ticket(
  hdr: NonNull<TaskHdr>,
  on_owner: unsafe fn(NonNull<()>),
) -> Result<(), DropTicket> {
  let vtable = vtable_of(hdr);
  // SAFETY: the caller keeps the allocation alive for the ticket lifetime.
  let ticket = unsafe { DropTicket::new(hdr.cast::<()>(), on_owner) };
  // SAFETY: the scheduler is the only path that hands work back to the owner.
  unsafe { (vtable.send_remote_ticket)(hdr, ticket) }
}

/// Releases one local reference that was handed back through the inbox.
///
/// # Safety
///
/// Runs on the owner thread through a [`DropTicket`].
unsafe fn on_remote_drop_local(ptr: NonNull<()>) {
  local_dec(ptr.cast::<TaskHdr>());
}

/// Schedules a woken task and consumes the local reference its waker owned.
///
/// # Safety
///
/// Runs on the owner thread through a [`DropTicket`].
unsafe fn on_remote_wake_consume_local(ptr: NonNull<()>) {
  let hdr = ptr.cast::<TaskHdr>();
  if state_get(hdr) & STATE_REMOTE_CLEANUP == 0 {
    // The waker reference becomes the queue reference one to one, so no extra
    // counter write is needed.
    wake_consume_local_on_owner(hdr);
  } else {
    local_dec(hdr);
  }
}

/// Schedules a woken task and releases the remote reference its waker owned.
///
/// # Safety
///
/// Runs on the owner thread through a [`DropTicket`].
unsafe fn on_remote_wake_consume_remote(ptr: NonNull<()>) {
  let hdr = ptr.cast::<TaskHdr>();
  if state_get(hdr) & STATE_REMOTE_CLEANUP == 0 {
    schedule_from_owner(hdr);
  }
  remote_drop_on_owner(hdr);
}

/// Frees a task whose last remote reference just went away.
///
/// # Safety
///
/// Runs through a [`DropTicket`], or directly on a remote thread when the owner
/// inbox is closed. The owner already consumed the stage and awaiter, so only
/// the cross-core safe scheduler and the allocation remain.
unsafe fn on_final_dealloc(ptr: NonNull<()>) {
  let hdr = ptr.cast::<TaskHdr>();
  let vtable = vtable_of(hdr);
  // SAFETY: this is the last reference to the whole cell.
  unsafe { (vtable.dealloc)(hdr) };
}

/// Drops one remote reference from any thread.
pub(crate) fn remote_drop_impl(hdr: NonNull<TaskHdr>) {
  let prev = remote_sub(hdr);
  if prev == (1 | REMOTE_LOCAL_DEAD) {
    let vtable = vtable_of(hdr);
    // SAFETY: the caller owns the last remote reference, which keeps the cell
    // alive until the ticket executes or fails.
    let ticket = unsafe { DropTicket::new(hdr.cast::<()>(), on_final_dealloc) };
    // SAFETY: the scheduler accepts a ticket from any thread and keeps the
    // owner-side obligation recorded in it.
    match unsafe { (vtable.send_remote_ticket)(hdr, ticket) } {
      Ok(()) => {}
      // SAFETY: the owner inbox is closed, so the last reference frees here.
      // The stage and awaiter were consumed on the owner thread already, so the
      // drop only releases the cross-core safe scheduler and the memory.
      Err(_ticket) => unsafe { (vtable.dealloc)(hdr) },
    }
  }
}

/// Drops one remote reference on the owner thread.
pub(crate) fn remote_drop_on_owner(hdr: NonNull<TaskHdr>) {
  let prev = remote_sub(hdr);
  if prev == (1 | REMOTE_LOCAL_DEAD) {
    let vtable = vtable_of(hdr);
    // SAFETY: this is the last reference and it is released on the owner.
    unsafe { (vtable.dealloc)(hdr) };
  }
}

/// Clones a waker that started on the owner thread.
unsafe fn local_clone(data: *const ()) -> RawWaker {
  // SAFETY: every vtable payload is a live header pointer.
  let hdr = unsafe { hdr_of(data) };
  if is_owner(hdr) {
    local_inc(hdr);
    RawWaker::new(data, &LOCAL_VTABLE)
  } else {
    remote_inc(hdr);
    RawWaker::new(data, &REMOTE_VTABLE)
  }
}

/// Wakes a local task header from owner core (0 atomics) or dispatches a remote ticket.
///
/// When the owner inbox already closed, the ticket comes back and the local
/// reference it was meant to consume is abandoned: see [`drop_local_hdr`].
#[inline]
pub(crate) fn wake_local_hdr(hdr: NonNull<TaskHdr>) {
  if is_owner(hdr) {
    wake_consume_local_on_owner(hdr);
    return;
  }
  // The ref owns one local reference, which only the owner may release.
  // SAFETY: caller owns a local reference keeping `hdr` alive until the ticket runs.
  if unsafe { send_ticket(hdr, on_remote_wake_consume_local) }.is_err() {
    // Owner inbox closed; the local reference is abandoned, because releasing it
    // from this thread would touch non-atomic owner state. See `drop_local_hdr`.
  }
}

/// Drops a local task header reference from owner core (0 atomics) or dispatches a remote ticket.
///
/// # Abandoned reference
///
/// A local reference belongs to the non-atomic `Cell<u32>` of the header, which
/// only the owner core may read or write. When this call runs on another thread
/// and the owner inbox already closed (its [`crate::WakeDrainQueue`] dropped,
/// which happens only after every task the owner could still reach was
/// cancelled), the reference cannot be released:
///
/// - Transferring it to the remote counter (`remote_inc` followed by a remote
///   release) frees nothing. It keeps the count from vanishing, but the local
///   count that gates `release_local_last` stays above zero, so the owner path
///   that consumes the stage never runs, and deallocating from here would race
///   the other local references that no counter tracks.
/// - Decrementing the cell here is a data race with the owner thread dropping its
///   own local wakers, and a last decrement would run the stage destructor and
///   the join-awake path off the owner core, which the whole design forbids.
/// - Deferring the release to the owner thread needs a delivery channel that
///   outlives the context, and the inbox cannot stay out of the recycle pool for
///   an unbounded time: a later generation would execute a ticket against state
///   it does not own.
///
/// The cell is therefore left allocated, and any local reference abandoned this
/// way keeps it allocated for the rest of the process: the leak is not limited
/// to the last reference. Shutdown already released the live stage and the awaiter
/// of every task it could reach, so what the leak keeps is the task allocation
/// together with its scheduler; nothing user-facing stays alive. The leak is
/// bounded by the number of tasks whose waker outlived its executor and was then
/// dropped on another thread, and a waker dropped on the owner thread keeps the
/// `is_owner` path: it releases the cell normally even after the context is gone.
#[inline]
pub(crate) fn drop_local_hdr(hdr: NonNull<TaskHdr>) {
  if is_owner(hdr) {
    local_dec(hdr);
    return;
  }
  // SAFETY: caller owns a local reference keeping `hdr` alive until the ticket runs.
  if unsafe { send_ticket(hdr, on_remote_drop_local) }.is_err() {
    // Owner inbox closed: the reference is abandoned on purpose, as documented
    // above.
  }
}

/// Wakes a waker that started on the owner thread, consuming it.
unsafe fn local_wake(data: *const ()) {
  // SAFETY: every vtable payload is a live header pointer.
  let hdr = unsafe { hdr_of(data) };
  wake_local_hdr(hdr);
}

/// Wakes `hdr` without consuming a reference, crossing a core boundary if needed.
///
/// # Safety
///
/// `hdr` must point to a live task header the caller holds a reference to for
/// the whole call.
unsafe fn wake_hdr_by_ref(hdr: NonNull<TaskHdr>) {
  if is_owner(hdr) {
    schedule_from_owner(hdr);
    return;
  }
  if !remote_alive(hdr) {
    return;
  }
  remote_inc(hdr);
  // SAFETY: the reference just added keeps `hdr` alive until the ticket runs.
  if unsafe { send_ticket(hdr, on_remote_wake_consume_remote) }.is_err() {
    remote_drop_impl(hdr);
  }
}

/// Wakes a waker that started on the owner thread without consuming it.
unsafe fn local_wake_by_ref(data: *const ()) {
  // SAFETY: every vtable payload is a live header pointer.
  unsafe { wake_hdr_by_ref(hdr_of(data)) };
}

/// Drops a waker that started on the owner thread.
unsafe fn local_drop(data: *const ()) {
  // SAFETY: every vtable payload is a live header pointer.
  let hdr = unsafe { hdr_of(data) };
  drop_local_hdr(hdr);
}

/// Clones a waker that already crossed a core boundary.
unsafe fn remote_clone(data: *const ()) -> RawWaker {
  // SAFETY: every vtable payload is a live header pointer.
  let hdr = unsafe { hdr_of(data) };
  remote_inc(hdr);
  RawWaker::new(data, &REMOTE_VTABLE)
}

/// Wakes a remote waker, consuming it.
unsafe fn remote_wake(data: *const ()) {
  // SAFETY: every vtable payload is a live header pointer.
  let hdr = unsafe { hdr_of(data) };
  if is_owner(hdr) {
    schedule_from_owner(hdr);
    remote_drop_on_owner(hdr);
    return;
  }
  if !remote_alive(hdr) {
    remote_drop_impl(hdr);
    return;
  }
  // SAFETY: the waker reference is only released once the owner consumed it.
  if unsafe { send_ticket(hdr, on_remote_wake_consume_remote) }.is_err() {
    remote_drop_impl(hdr);
  }
}

/// Wakes a remote waker without consuming it.
unsafe fn remote_wake_by_ref(data: *const ()) {
  // SAFETY: every vtable payload is a live header pointer.
  unsafe { wake_hdr_by_ref(hdr_of(data)) };
}

/// Drops a remote waker.
unsafe fn remote_drop(data: *const ()) {
  // SAFETY: every vtable payload is a live header pointer.
  let hdr = unsafe { hdr_of(data) };
  if is_owner(hdr) {
    remote_drop_on_owner(hdr);
  } else {
    remote_drop_impl(hdr);
  }
}

/// Vtable of a waker that owns one owner-thread reference.
pub(crate) static LOCAL_VTABLE: RawWakerVTable =
  RawWakerVTable::new(local_clone, local_wake, local_wake_by_ref, local_drop);

/// Header carried by a waker that still owns an owner-thread reference.
///
/// Returns `None` for a foreign waker, a waker whose task already handed cleanup
/// to remote references, or a payload produced on another thread.
pub(crate) fn local_waker_hdr(waker: &Waker) -> Option<NonNull<TaskHdr>> {
  if !ptr::eq(waker.vtable(), &raw const LOCAL_VTABLE) {
    return None;
  }
  // SAFETY: every payload registered with `LOCAL_VTABLE` is a live header
  // pointer, and the borrowed waker keeps it alive for this call.
  let hdr = unsafe { NonNull::new_unchecked(waker.data().cast_mut().cast::<TaskHdr>()) };
  (is_owner(hdr) && state_get(hdr) & STATE_REMOTE_CLEANUP == 0).then_some(hdr)
}

/// Vtable of a waker that owns one remote reference.
///
/// The choice is sticky: a remote waker never turns back into a local one, even
/// when it returns to the owner thread.
pub(crate) static REMOTE_VTABLE: RawWakerVTable =
  RawWakerVTable::new(remote_clone, remote_wake, remote_wake_by_ref, remote_drop);

/// Borrowed waker that owns no reference.
///
/// The type is `!Send + !Sync`, so it can only be used on the thread that
/// created it. It exists to poll a task without bumping a counter.
pub(crate) struct WakerRef<'a> {
  waker: ManuallyDrop<Waker>,
  _marker: PhantomData<(&'a TaskHdr, *mut ())>,
}

impl<'a> WakerRef<'a> {
  /// Borrows `hdr` without adding a reference.
  pub(crate) fn new(hdr: NonNull<TaskHdr>) -> Self {
    // SAFETY: the borrowed waker never owns a reference, so the counters are
    // untouched; the caller keeps the task alive for `'a`.
    let waker = unsafe {
      ManuallyDrop::new(Waker::from_raw(RawWaker::new(
        hdr.cast::<()>().as_ptr(),
        &LOCAL_VTABLE,
      )))
    };
    Self {
      waker,
      _marker: PhantomData,
    }
  }
}

impl Deref for WakerRef<'_> {
  type Target = Waker;

  #[inline]
  fn deref(&self) -> &Waker {
    &self.waker
  }
}

mod inbox;

#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use inbox::__test_waker;
pub use inbox::{WakeDrainQueue, WakeReturn};
pub(crate) use inbox::{WakeHook, WakeHookSlot, WakeInbox};
