//! Contract between the shared readiness engine and one concrete loop.

#[cfg(feature = "net")]
use std::{
  cell::RefCell,
  os::fd::{OwnedFd, RawFd},
  rc::{Rc, Weak},
};

#[cfg(feature = "net")]
use hio_slab::{ReadyKey, WeakHookList};
#[cfg(feature = "net")]
use hio_trait::{IoResult, ReclaimHook};
#[cfg(feature = "net")]
use libc::c_int;

#[cfg(feature = "net")]
use crate::ready::{SockReady, SockReadyTable};

/// One queued arming of the writable interest.
///
/// The descriptor is looked up from the live slot when the entry is drained, so
/// an arming queued for a socket that was released in the meantime is dropped
/// instead of touching a reused descriptor number.
#[cfg(feature = "net")]
pub struct DeferredInterest {
  /// Slot whose interest is armed.
  pub key: ReadyKey,
}

/// One queued slot release: slot and descriptor.
///
/// The descriptor stays open until the kernel registration and the slot are
/// gone, so no later adoption can reuse its number under a stale interest.
#[cfg(feature = "net")]
pub struct DeferredRelease {
  /// Slot the release frees.
  pub key: ReadyKey,
  /// Descriptor that stays open until the release runs.
  pub fd: OwnedFd,
}

/// Socket-layer state every readiness loop keeps.
///
/// The concrete loop owns this value beside its own backend state, so the
/// shared engine can register slots, hand out buffer pools and reclaim idle
/// memory without knowing how the loop waits for events.
pub struct ReactorInner {
  /// Generation-checked readiness table of the adopted socket handles.
  #[cfg(feature = "net")]
  pub ready: SockReadyTable,
  /// Reclaim hooks of the buffer pools owned by the loop.
  #[cfg(feature = "net")]
  pub reclaim_li: WeakHookList<dyn ReclaimHook>,
}

impl ReactorInner {
  /// Empty state for a freshly built loop.
  #[inline]
  pub fn new() -> Self {
    Self {
      #[cfg(feature = "net")]
      ready: SockReadyTable::new(),
      #[cfg(feature = "net")]
      reclaim_li: WeakHookList::new(),
    }
  }

  /// Adds one weak reclaim hook; dead hooks are pruned on the idle pass.
  #[cfg(feature = "net")]
  #[inline]
  pub fn add_reclaim(&mut self, hook: Weak<dyn ReclaimHook>) {
    self.reclaim_li.register(hook);
  }

  /// Prunes dead hooks and returns the live ones.
  ///
  /// The hooks are upgraded while the state is borrowed and handed back so the
  /// caller may run them after the borrow ended and a callback may re-enter
  /// the driver again. Live entries remain registered in place across passes.
  #[cfg(feature = "net")]
  pub fn reclaim_live(&mut self) -> Vec<Rc<dyn ReclaimHook>> {
    self.reclaim_li.upgrade_all()
  }

  /// Whether any reclaim hook was registered.
  #[cfg(feature = "net")]
  #[inline]
  pub fn has_reclaim(&self) -> bool {
    !self.reclaim_li.is_empty()
  }

  /// Whether any reclaim hook was registered.
  ///
  /// A buffer pool belongs to the socket layer, so a build without `net` never
  /// holds a reclaim hook.
  #[cfg(not(feature = "net"))]
  #[inline]
  pub const fn has_reclaim(&self) -> bool {
    false
  }
}

impl Default for ReactorInner {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// One readiness loop the shared socket engine drives.
///
/// Every method describes what differs between the `epoll` and `kqueue`
/// backends. The engine stores the loop cell, the readiness table and the
/// reclaim hooks in [`ReactorInner`]; this trait supplies the operating-system
/// calls and the few policy constants that cannot be shared.
#[cfg(feature = "net")]
pub trait ReactorHost: Sized {
  /// Loop state owned by the concrete backend.
  type Inner;

  /// Shared cell of the loop this driver owns.
  fn inner_rc(&self) -> &Rc<RefCell<Self::Inner>>;

  /// Registers a freshly adopted socket and returns its slot key.
  fn register_sock(inner: &mut Self::Inner, fd: RawFd, ready: &Rc<SockReady>)
  -> IoResult<ReadyKey>;

  /// Releases the registration of a closed socket.
  ///
  /// `fd` is absent once an earlier release took the descriptor, and
  /// `registered` reports whether the kernel already accepted the interest.
  fn unregister_sock(inner: &mut Self::Inner, key: ReadyKey, fd: Option<RawFd>, registered: bool);

  /// Releases the registration of a socket whose descriptor stays open after
  /// leaving this loop.
  #[inline]
  fn detach_sock(inner: &mut Self::Inner, key: ReadyKey, fd: RawFd, registered: bool) {
    Self::unregister_sock(inner, key, Some(fd), registered);
  }

  /// Queues a release for the next turn of the loop that owns `owner`.
  ///
  /// The descriptor travels with the entry, so it stays open until the queued
  /// release removed the kernel registration: a later adoption can never reuse
  /// its number under a stale interest.
  fn defer_unregister(owner: &Weak<RefCell<Self::Inner>>, key: ReadyKey, fd: OwnedFd);

  /// Registers the writable interest of one adopted socket.
  ///
  /// A backend arms it the first time a writer parks and leaves it registered
  /// until the handle is released, so steady-state write backpressure costs no
  /// interest change. The per-socket mode bit keeps a repeat call free.
  fn set_write_interest(inner: &mut Self::Inner, key: ReadyKey, fd: RawFd) -> IoResult<()>;

  /// Queues an arming of the writable interest for the next turn of the loop
  /// that owns `owner`.
  fn defer_write_interest(owner: &Weak<RefCell<Self::Inner>>, key: ReadyKey);

  /// Registers a pool reclaim hook with the loop.
  fn add_reclaim(inner: &mut Self::Inner, hook: Weak<dyn ReclaimHook>);

  /// Applies backend-specific tuning to a descriptor as it is adopted.
  ///
  /// Linux uses this to apply the loop's busy-poll budget and expected CPU;
  /// every other loop keeps the descriptor exactly as the kernel opened it.
  #[inline]
  fn tune_adopted(_driver: &Self, _fd: RawFd) {}

  /// Bits a write report accepts as writable.
  const WRITE_MASK: u8;
  /// Bits a plain read retry drops.
  const CLEAR_READ: u8;
  /// Bits a kernel-managed read retry drops.
  const CLEAR_READ_KERNEL: u8;
  /// Bits a write retry drops.
  const CLEAR_WRITE: u8;
  /// Send flag every stream or datagram message carries.
  const SEND_FLAG: c_int;
  /// Receive flag a descriptor-passing receive carries.
  const RECV_FLAG: c_int;

  /// Notes a completed stream read so an edge-triggered loop can update its
  /// cached read bits.
  ///
  /// A level-triggered loop reports readiness again while data remains, so the
  /// default keeps the cache untouched. An edge-triggered loop overrides this
  /// to clear the bits after a short read proved the socket drained, because
  /// the kernel will not repeat the edge for data it already reported.
  #[inline]
  fn note_stream_read(_ready: &SockReady, _read: usize, _cap: usize) {}
}
