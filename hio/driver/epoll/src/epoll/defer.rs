//! Deferred interest and release queues of the epoll loop.
//!
//! A handle may drop, arm or release while its owning loop is borrowed, so the
//! work cannot run immediately. Every such entry lands in one thread-local
//! queue tagged with the owning loop, and the loop drains its own entries on
//! the next turn. Keeping all defer kinds in a single queue lets a clean turn
//! check for pending work with one TLS lookup and one empty-flag read.

#[cfg(feature = "net")]
use hio_reactor::host::{DeferredInterest, DeferredRelease};
#[cfg(any(feature = "net", feature = "watch"))]
use hio_slab::DeferQueue;

#[cfg(any(feature = "net", feature = "watch"))]
use super::*;

#[cfg(any(feature = "net", feature = "watch"))]
thread_local! {
  /// Work a handle queued while its owning loop was borrowed.
  pub(super) static DEFER: OwnerQueue<DeferOp> = const { OwnerQueue::new() };
}

/// Deferred work queued for the loop that owns it.
#[cfg(any(feature = "net", feature = "watch"))]
pub(super) type OwnerQueue<T> = DeferQueue<Weak<RefCell<DriverInner>>, T>;

/// One piece of work waiting for its owning loop's next turn.
#[cfg(any(feature = "net", feature = "watch"))]
pub(super) enum DeferOp {
  /// One queued writable-interest arming.
  #[cfg(feature = "net")]
  Interest(DeferredInterest),
  /// One queued slot release.
  #[cfg(feature = "net")]
  Release(DeferredRelease),
  /// One queued mount watch release.
  #[cfg(feature = "watch")]
  Mount {
    /// Slot the release frees.
    slot: ReadyKey,
    /// Descriptor that keeps its number taken until the release runs.
    fd: Rc<OwnedFd>,
  },
  /// One queued watch registration release.
  #[cfg(feature = "watch")]
  Watch {
    /// Watch token of the registration.
    token: u64,
    /// Private duplicate of the registration.
    fd: Rc<OwnedFd>,
  },
}

/// Queues one writable-interest arming for the next turn of its owning loop.
#[cfg(feature = "net")]
pub(crate) fn defer_write_interest(owner: &Weak<RefCell<DriverInner>>, key: ReadyKey) {
  let _ =
    DEFER.try_with(|queue| queue.push(owner.clone(), DeferOp::Interest(DeferredInterest { key })));
}

/// Queues one slot release for the next turn of its owning loop.
#[cfg(feature = "net")]
pub(crate) fn defer_release(owner: &Weak<RefCell<DriverInner>>, key: ReadyKey, fd: OwnedFd) {
  let _ = DEFER
    .try_with(|queue| queue.push(owner.clone(), DeferOp::Release(DeferredRelease { key, fd })));
}

/// Queues one mount watch release for the next turn of its owning loop.
///
/// The owning loop travels with the entry, so a loop that drains the queue
/// never removes a slot of another driver that happens to share the thread.
#[cfg(feature = "watch")]
pub(crate) fn defer_mount_release(
  owner: Weak<RefCell<DriverInner>>,
  slot: ReadyKey,
  fd: Rc<OwnedFd>,
) {
  let _ = DEFER.try_with(|queue| queue.push(owner, DeferOp::Mount { slot, fd }));
}

/// Queues one watch registration release for the next turn of its loop.
#[cfg(feature = "watch")]
pub(crate) fn defer_watch_release(owner: Weak<RefCell<DriverInner>>, token: u64, fd: Rc<OwnedFd>) {
  let _ = DEFER.try_with(|queue| queue.push(owner, DeferOp::Watch { token, fd }));
}
