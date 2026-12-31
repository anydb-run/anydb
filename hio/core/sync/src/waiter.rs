//! Shared stack-pinned wait node and batch grant used by every primitive.
//!
//! The mutex, reader/writer lock, notification, gate, abort source and mpsc
//! sender all wait on the same shape: an intrusive link, one state byte and a
//! refreshable waker slot. Sharing the node keeps one `LinkTarget` layout and
//! one poll state machine instead of one copy per primitive.

use core::{
  cell::{Cell, RefCell},
  mem::{offset_of, size_of},
  pin::pin,
  ptr::NonNull,
  task::{Context, Waker},
};

use hio_slab::{DrainGuard, IntrusiveList, LinkNode, LinkTarget, WakerSlot};

use crate::IDLE_WAKER_MSG;

/// State of a wait node, shared by every primitive.
///
/// The discriminant is one byte, so a `Cell<WaiterState>` costs exactly the byte
/// the primitives were built around and no state transition changes shape.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum WaiterState {
  /// Not linked into any wait chain.
  Idle,
  /// Linked at the back of a wait chain.
  Queued,
  /// Owns, or is about to own, the released resource.
  Granted,
  /// A `close` drained the waiter with an error.
  Closed,
  /// A `notify_one` delivered one notification.
  NotifiedOne,
  /// A broadcast drained the waiter.
  NotifiedAll,
}

impl WaiterState {
  /// Whether the owning primitive already resolved this waiter.
  ///
  /// Such a waiter is no longer linked, so its owner only has to consume the
  /// result on its next poll; every state but `Idle` and `Queued` settles it.
  #[inline]
  pub(crate) const fn is_settled(self) -> bool {
    matches!(
      self,
      Self::Granted | Self::Closed | Self::NotifiedOne | Self::NotifiedAll
    )
  }
}

/// Stack-pinned wait node shared by the single-core primitives.
///
/// The primitive owning the wait chain moves the node between states while the
/// future only holds a shared borrow, so every mutated field is a `Cell` or
/// behind an `UnsafeCell`. `LinkNode` keeps the node `!Unpin` while linked.
#[repr(C)]
pub(crate) struct WaiterNode {
  /// Intrusive links used by a wait chain.
  pub(crate) link: LinkNode,
  /// Queue state owned by the primitive that links this node.
  pub(crate) state: Cell<WaiterState>,
  /// Waker of the polling task, refreshed on every re-poll.
  pub(crate) waker: WakerSlot,
}

// SAFETY: `link` is the sole `LinkNode` of `WaiterNode`, its offset is exactly
// `NODE_OFFSET`, and a waiter is pinned inside its future for as long as it can
// be linked.
unsafe impl LinkTarget for WaiterNode {
  const NODE_OFFSET: usize = offset_of!(WaiterNode, link);
}

impl WaiterNode {
  /// Creates an unlinked waiter in [`WaiterState::Idle`].
  #[inline]
  pub(crate) const fn new() -> Self {
    Self {
      link: LinkNode::new(),
      state: Cell::new(WaiterState::Idle),
      waker: WakerSlot::new(),
    }
  }

  /// Runs the idle-to-queue handshake: settle, clone the waker, settle again,
  /// then hand the clone to `queue`.
  ///
  /// Cloning may run user code that releases the resource, so the second
  /// `settle` decides whether the clone is still needed. `queue` receives the
  /// clone only on the all-`Pending` path; a ready result hands it back for the
  /// caller to drop after building its guard, and `before_queue` runs once the
  /// node is committed to queueing but before its state or link changes.
  ///
  /// # Safety
  ///
  /// `self` must stay pinned for as long as it can remain linked, which holds
  /// while the caller borrows it from a pinned future.
  #[inline]
  pub(crate) unsafe fn enqueue<T>(
    &self,
    cx: &Context<'_>,
    mut settle: impl FnMut() -> Settle<T>,
    before_queue: impl FnOnce(),
    queue: impl FnOnce(Waker),
  ) -> Enqueue<T> {
    match settle() {
      Settle::Ready(val) => return Enqueue::Ready(val, None),
      Settle::Pending => {}
    }
    let cloned = cx.waker().clone();
    match settle() {
      Settle::Ready(val) => Enqueue::Ready(val, Some(cloned)),
      Settle::Pending => {
        before_queue();
        queue(cloned);
        Enqueue::Queued
      }
    }
  }

  /// Publishes `WaiterState::Queued`, stores `waker` and links `node` at the
  /// back of `waiter_li`.
  ///
  /// The single-copy queue handshake: an idle node never holds a waker, and the
  /// state moves to queued before the link becomes visible to the chain. A
  /// `None` waker marks a waiter registered by `Notify::enable` that has not
  /// polled yet (`wake_front` handles it).
  ///
  /// # Safety
  ///
  /// The container `node` points to must stay pinned until it is unlinked or its
  /// future drops, and must be currently unlinked from every chain. That
  /// container must embed `self` as its `LinkNode` (`T::NODE_OFFSET` points at
  /// `self`), otherwise the chain would hold a node other than the waiter whose
  /// state and waker this call mutates.
  #[inline]
  pub(crate) unsafe fn link<T: LinkTarget>(
    &self,
    node: NonNull<T>,
    waiter_li: &RefCell<IntrusiveList<T>>,
    waker: Option<Waker>,
  ) {
    self.state.set(WaiterState::Queued);
    let old = self.waker.replace(waker);
    debug_assert!(old.is_none(), "{}", IDLE_WAKER_MSG);
    drop(old);
    // SAFETY: forwarded from this method's contract, which also covers the
    // unlinked and pinned requirements of `push_back`.
    unsafe { waiter_li.borrow_mut().push_back(node) };
  }

  /// Re-polls a queued waiter and rechecks readiness.
  ///
  /// The refresh replaces the stored waker before the old one drops, because
  /// dropping the old waker may run user code that grants or closes this
  /// waiter. The recheck afterwards observes that transition, so a wake lost to
  /// a previous waker cannot strand the task.
  #[inline]
  pub(crate) fn poll_queued(&self, cx: &Context<'_>, is_ready: impl Fn() -> bool) -> bool {
    let old = self.waker.refresh(cx.waker());
    drop(old);
    is_ready()
  }

  /// Marks the waiter idle and releases its stored waker.
  ///
  /// The caller must have ended any chain borrow, so a waker destructor may
  /// re-enter the owning primitive.
  #[inline]
  pub(crate) fn settle(&self) {
    self.state.set(WaiterState::Idle);
    drop(self.waker.take());
  }

  /// Unlinks the waiter from `waiter_li` when it is queued.
  ///
  /// Returns whether the link was removed; a granted or idle waiter is left
  /// untouched.
  ///
  /// # Safety
  ///
  /// `self` must stay pinned for as long as it can remain linked.
  #[inline]
  pub(crate) unsafe fn unlink(&self, waiter_li: &RefCell<IntrusiveList<WaiterNode>>) -> bool {
    // SAFETY: forwarded from this method's contract.
    unsafe { unlink_node(NonNull::from(self), &self.state, waiter_li) }
  }
}

/// Unlinks a queued waiter from `waiter_li`, leaving granted or idle nodes
/// untouched.
///
/// Returns whether the link was removed. The state moves to idle before the
/// removal, so a re-entrant callback never observes a node that is leaving the
/// chain, and the caller can run its own accounting only on `true`.
///
/// # Safety
///
/// `node` must stay pinned for as long as it can remain linked.
#[inline]
pub(crate) unsafe fn unlink_node<T: LinkTarget>(
  node: NonNull<T>,
  state: &Cell<WaiterState>,
  waiter_li: &RefCell<IntrusiveList<T>>,
) -> bool {
  if state.get() != WaiterState::Queued {
    return false;
  }
  state.set(WaiterState::Idle);
  // SAFETY: forwarded from this function's contract.
  unsafe { waiter_li.borrow_mut().remove(node) }
}

/// Result of one settle attempt inside [`WaiterNode::enqueue`].
pub(crate) enum Settle<T> {
  /// The resource is available; the value is the caller's ready payload.
  Ready(T),
  /// The resource is still busy.
  Pending,
}

/// Outcome of [`WaiterNode::enqueue`].
pub(crate) enum Enqueue<T> {
  /// Settled; the optional waker is the redundant clone to drop after the guard.
  Ready(T, Option<Waker>),
  /// The node is linked and the caller returns `Poll::Pending`.
  Queued,
}

/// Pops the front waiter, marks it `state` and wakes it outside the chain
/// borrow.
///
/// Returns whether a waiter was linked, so a caller with no waiter can run its
/// own fallback (store a permit, free the lock, ...). The state moves before the
/// pop is complete and the waker runs only after the borrow ends, so a re-entrant
/// callback never observes a half-released front node.
pub(crate) fn wake_front(
  waiter_li: &RefCell<IntrusiveList<WaiterNode>>,
  state: WaiterState,
) -> bool {
  let waker = {
    let mut waiter_li = waiter_li.borrow_mut();
    let Some(waiter) = waiter_li.pop_front() else {
      return false;
    };
    // SAFETY: a linked waiter lives in a pinned future until it unlinks or its
    // owning future is dropped, and both remove it from this chain first.
    let waiter = unsafe { waiter.as_ref() };
    waiter.state.set(state);
    waiter.waker.take()
  };
  // The chain borrow ended above, so a waker destructor may re-enter the owner.
  if let Some(waker) = waker {
    waker.wake();
  }
  true
}

/// Grants every waiter currently linked in `waiter_li`.
///
/// Each node is popped and marked granted before its waker runs, so a re-entrant
/// call from a wake callback drains the following nodes and the outer loop
/// never touches a node twice. A waker that panics leaves the remaining nodes
/// linked for the next call to finish, and the chain borrow ends before the
/// wake, so a waker destructor may re-enter the owning primitive.
pub(crate) fn grant_all(waiter_li: &RefCell<IntrusiveList<WaiterNode>>) {
  while wake_front(waiter_li, WaiterState::Granted) {}
}

/// Out-of-line multi-waiter sentinel drain so the single-waiter fast path in
/// [`notify_all`] keeps a minimal stack frame without reserving sentinel space.
#[inline(never)]
fn notify_many(waiter_li: &RefCell<IntrusiveList<WaiterNode>>) {
  let mut sentinel = pin!(LinkNode::new());
  // SAFETY: `sentinel` is pinned for the guard lifetime and starts unlinked,
  // and only one guard exists because `drain_active` guards the entry. The
  // cursor unlinks the sentinel in its destructor, including while a waker
  // panics below.
  let mut guard = unsafe { DrainGuard::new(waiter_li, sentinel.as_mut()) };
  while let Some(waiter) = guard.pop_next() {
    // SAFETY: `pop_next` unlinked the waiter but the owning pinned future
    // is still alive; every waiter is woken once and stays linked out.
    let waiter = unsafe { waiter.as_ref() };
    waiter.state.set(WaiterState::NotifiedAll);
    let waker = waiter.waker.take();
    // `pop_next` released the chain borrow, so a waker destructor may
    // re-enter the owner and push, remove or broadcast.
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}

/// Drains every waiter queued at entry, marking each `WaiterState::NotifiedAll`
/// and waking it outside the chain borrow.
///
/// A call made while another round owns the cursor only requests a retry
/// through `pending_broadcast`. Waiters
/// linked by a callback during a round land behind the cursor, so they are not
/// drained by that round. A callback that broadcasts again sets
/// `pending_broadcast`, and the outer loop starts a fresh round for them instead
/// of recursing.
///
/// The cursor and its sentinel are stack-pinned, so a broadcast never allocates,
/// and the guard clears `drain_active` even while a waker panics: an unwound
/// round drops its retry request instead of leaving a stale flag that would
/// grant an extra round to a waiter linked after the unwind.
pub(crate) fn notify_all(
  waiter_li: &RefCell<IntrusiveList<WaiterNode>>,
  drain_active: &Cell<bool>,
  pending_broadcast: &Cell<bool>,
) {
  if drain_active.get() {
    // Never create a second cursor, and never pop from the chain that the
    // active cursor owns.
    pending_broadcast.set(true);
    return;
  }
  // A previous drain that unwound may have left a stale retry request whose
  // waiters are already gone, so start from a clean round.
  pending_broadcast.set(false);
  loop {
    drain_active.set(true);
    // Declared before any guard, so it drops last: `DrainGuard` unlinks its
    // sentinel before `drain_active` is cleared for a re-entrant broadcast.
    let mut reset = DrainReset {
      drain_active,
      pending_broadcast,
      done: false,
    };
    let single = {
      let mut list = waiter_li.borrow_mut();
      match list.pop_front() {
        None => None,
        Some(first) if list.is_empty() => Some(Some(first)),
        Some(first) => {
          // SAFETY: `first` was just popped from `list`, so it stays pinned
          // and is currently unlinked.
          unsafe { list.push_front(first) };
          Some(None)
        }
      }
    };
    match single {
      None => {
        reset.done = true;
        break;
      }
      Some(Some(waiter)) => {
        // Single-waiter fast path: pop and wake directly without allocating a
        // stack sentinel or extra `RefCell::borrow_mut()`.
        // SAFETY: `waiter` was unlinked from `waiter_li` while its owning
        // pinned future stays alive.
        let waiter = unsafe { waiter.as_ref() };
        waiter.state.set(WaiterState::NotifiedAll);
        let waker = waiter.waker.take();
        if let Some(waker) = waker {
          waker.wake();
        }
        reset.done = true;
      }
      Some(None) => {
        notify_many(waiter_li);
        reset.done = true;
      }
    }
    drop(reset);
    if !pending_broadcast.replace(false) {
      break;
    }
  }
}

/// Clears the drain flag even when a waker panics out of [`notify_all`].
struct DrainReset<'a> {
  /// Flag telling the owner that a drain round owns the cursor.
  drain_active: &'a Cell<bool>,
  /// Flag requesting another round for waiters linked during this one.
  pending_broadcast: &'a Cell<bool>,
  /// Set once the round finished without unwinding.
  done: bool,
}

impl Drop for DrainReset<'_> {
  #[inline]
  fn drop(&mut self) {
    self.drain_active.set(false);
    if !self.done {
      // A waker panicked out of the drain, so a broadcast requested during this
      // round never reached its retry check. Drop that request instead of
      // leaving a stale flag that would grant an extra round and drain a waiter
      // linked after the unwind.
      self.pending_broadcast.set(false);
    }
  }
}

// The state byte must not grow the node: a 16-byte link, one state byte with
// seven bytes of padding, then the 16-byte waker slot. Only 64-bit targets are
// built, which matches the fixed-size assertions of the scheduler.
const _: () = assert!(size_of::<WaiterNode>() == 40);
