#![expect(
  clippy::disallowed_types,
  reason = "the root future waker may be signalled from a remote thread or a blocking worker"
)]

use alloc::sync::Arc;
use core::{
  cell::Cell,
  ptr,
  sync::atomic::{AtomicBool, AtomicU32, Ordering},
  task::{RawWaker, RawWakerVTable, Waker},
};

use hio_queue::{CachePad, barrier};
use hio_trait::RemoteWake;

use crate::{
  portable::{abort_on_overflow, guard_unwind},
  task::try_current_owner_id,
  waker::{WakeHook, WakeHookSlot},
};

/// Bit of [`RootSignal::escaped`] marking that the owner closed the signal.
const CLOSED_BIT: u32 = 1 << 31;

/// Mask of the foreign-release count inside [`RootSignal::escaped`].
const ESCAPE_MASK: u32 = CLOSED_BIT - 1;

/// Local references tolerated before the owner reclaims foreign releases.
///
/// Every increment of [`OwnerState::local_cnt`] that reaches this mark drains
/// [`RootSignal::escaped`] into the local count, so both counters track the
/// live references instead of drifting toward [`CLOSED_BIT`].
#[cfg(not(miri))]
const ESCAPE_RECLAIM_THRESHOLD: u32 = 1 << 20;
/// Reduced drain mark that keeps the regression test cheap under Miri.
#[cfg(miri)]
const ESCAPE_RECLAIM_THRESHOLD: u32 = 1 << 4;

/// Hard cap of live local references, far below [`CLOSED_BIT`].
///
/// A signal that reaches it holds an implausible number of live root wakers,
/// so the process aborts before a wrapped counter could be mistaken for
/// [`CLOSED_BIT`].
const LOCAL_LIVE_CAP: u32 = 1 << 29;

/// Owner-thread state of one root signal.
///
/// Every field is touched only by the thread named by [`RootSignal::owner_id`];
/// each waker operation checks that identity before reaching it. A foreign
/// thread therefore never reads or writes these cells.
struct OwnerState {
  /// Root wakers alive that were created or cloned on the owner thread.
  local_cnt: Cell<u32>,
  /// Set while a local wake still owes the root future one poll.
  woken: Cell<bool>,
  /// Set once the owning thread started to close the signal.
  closing: Cell<bool>,
  /// Set once the owning executor closed the signal.
  closed: Cell<bool>,
}

// SAFETY: every field belongs to the owner thread alone, and the vtable
// entries reach it only after `is_owner` matched that thread. The fields a
// foreign thread does touch (`remote_woken`, `escaped`, `wake_hook`) are
// synchronized types, so sharing the enclosing signal across threads stays
// race free.
unsafe impl Sync for OwnerState {}

/// State shared by the root future waker and the executor owning it.
pub(crate) struct RootSignal {
  /// Thread allowed to wake the root future without signalling the loop.
  owner_id: u64,
  /// Cells reachable from the owner thread only.
  ///
  /// The state owns a cache line of its own, so a foreign store to
  /// `remote_woken` or `escaped` never invalidates the line the owner reads
  /// on every local wake.
  owner: CachePad<OwnerState>,
  /// Set by a wake raised on any other thread.
  remote_woken: AtomicBool,
  /// Number of local references released on another thread, plus
  /// [`CLOSED_BIT`] once the owner closed the signal.
  escaped: AtomicU32,
  /// Loop wake source signalled when a foreign thread raised the wake.
  ///
  /// A retired hook stays boxed until the owner closes the signal, so a foreign
  /// thread reads and calls the current one without taking a lock.
  hook: WakeHookSlot,
}

/// Owner-side handle of one [`RootSignal`].
pub(crate) struct RootWake {
  /// State reached by every cloned root waker.
  sig: Arc<RootSignal>,
}

/// Pending-poll mark consumed by [`RootWake::take_woken`].
pub(crate) struct TakenWake {
  /// Whether the root future owes one poll.
  pub(crate) woken: bool,
  /// Whether a thread other than the owner raised the mark.
  pub(crate) remote: bool,
}

/// Operation table of a root waker that owns one local reference.
static LOCAL_ROOT_VTABLE: RawWakerVTable = RawWakerVTable::new(
  local_root_clone,
  local_root_wake,
  root_wake_by_ref,
  local_root_drop,
);

/// Operation table of a root waker that owns one strong reference.
static REMOTE_ROOT_VTABLE: RawWakerVTable = RawWakerVTable::new(
  remote_root_clone,
  remote_root_wake,
  root_wake_by_ref,
  remote_root_drop,
);

/// Returns whether `waker` belongs to `Executor::block_on`'s root future.
#[inline]
pub(crate) fn is_root_waker(waker: &Waker) -> bool {
  ptr::eq(waker.vtable(), &raw const LOCAL_ROOT_VTABLE)
    || ptr::eq(waker.vtable(), &raw const REMOTE_ROOT_VTABLE)
}

/// Whether `sig` belongs to the calling thread.
#[inline]
fn is_owner(sig: &RootSignal) -> bool {
  try_current_owner_id() == Some(sig.owner_id)
}

/// Marks the root future woken and signals the loop.
///
/// On the owner thread only the local wake bit is set, so the call issues no
/// atomic instruction. A foreign thread sets the shared bit and signals the
/// loop through the wake hook; the hook is cloned under the lock and invoked
/// after it is released, so a hook destructor may re-enter the executor and
/// still take the lock.
fn signal_root(sig: &RootSignal) {
  if is_owner(sig) {
    sig.owner.woken.set(true);
    return;
  }
  // Sequential consistency pairs with the `SeqCst` woken check that
  // `RootWake::set_wake` runs after `heavy_barrier`. The mirrored fence below
  // keeps this call's woken store and hook load from reordering, so a wake
  // raised while the owner installs a fresh hook is either observed by that
  // check or signals the fresh hook. The owner-thread fast path above stays
  // atomic-free.
  if sig.remote_woken.swap(true, Ordering::SeqCst) {
    return;
  }
  barrier::heavy_barrier();
  // The slot keeps the box alive while this call reads and invokes it, and
  // contains a panicking driver wake so it cannot unwind through the raw waker
  // vtable.
  sig.hook.wake();
}

/// Adds one local reference to `sig` while its signal is open.
///
/// Crossing [`ESCAPE_RECLAIM_THRESHOLD`] drains the foreign releases
/// accumulated in [`RootSignal::escaped`] into the local count, so a
/// long-lived executor keeps both counters bounded well below [`CLOSED_BIT`].
/// Reaching [`LOCAL_LIVE_CAP`] after that drain means the signal retains an
/// implausible number of live root wakers, so the process aborts instead of
/// wrapping a count that a release could confuse with the close bit.
///
/// Runs on the owner thread alone, which owns [`OwnerState::local_cnt`].
fn add_local_ref(sig: &RootSignal) {
  let cnt = sig.owner.local_cnt.get().saturating_add(1);
  sig.owner.local_cnt.set(cnt);
  if cnt >= ESCAPE_RECLAIM_THRESHOLD {
    let escaped = sig.escaped.swap(0, Ordering::Acquire) & ESCAPE_MASK;
    sig.owner.local_cnt.set(cnt.saturating_sub(escaped));
  }
  if sig.owner.local_cnt.get() >= LOCAL_LIVE_CAP {
    abort_on_overflow();
  }
}

/// Releases the single reference owned by a root waker consumed on any thread.
///
/// A waker that never left the owner thread releases a local count with no
/// atomic. Once the signal is closed every surviving local reference was
/// converted into a strong count by [`RootWake::close`], so both the closed
/// local case and the foreign case release a strong reference instead.
///
/// # Safety
///
/// `ptr` must be the payload of a live root waker that owns exactly one
/// reference of its signal.
unsafe fn release_waker(ptr: *const RootSignal) {
  // SAFETY: the caller keeps the allocation alive until the release below.
  let sig = unsafe { &*ptr };
  if is_owner(sig) {
    if !sig.owner.closed.get() {
      sig.owner.local_cnt.set(sig.owner.local_cnt.get() - 1);
      return;
    }
    // SAFETY: `close` converted this local reference into a strong reference
    // because it was still alive when the signal closed.
    drop(unsafe { Arc::from_raw(ptr) });
    return;
  }
  let prev = sig.escaped.fetch_add(1, Ordering::AcqRel);
  if prev & CLOSED_BIT != 0 {
    // SAFETY: the release is ordered after `close` swapped in `CLOSED_BIT`,
    // which therefore converted this local reference into a strong reference.
    drop(unsafe { Arc::from_raw(ptr) });
  }
}

/// Clones a root waker that owns one local reference.
unsafe fn local_root_clone(data: *const ()) -> RawWaker {
  let ptr = data.cast::<RootSignal>();
  // SAFETY: every payload registered with a root vtable is a live
  // `RootSignal`, and the waker being cloned keeps it alive.
  let sig = unsafe { &*ptr };
  if is_owner(sig) && !sig.owner.closed.get() {
    add_local_ref(sig);
    RawWaker::new(data, &LOCAL_ROOT_VTABLE)
  } else {
    // SAFETY: a live local reference keeps the allocation alive, and a closed
    // signal already turned every local reference into a strong count.
    unsafe { Arc::increment_strong_count(ptr) };
    RawWaker::new(data, &REMOTE_ROOT_VTABLE)
  }
}

/// Signals the root future and releases the local reference of the waker.
unsafe fn local_root_wake(data: *const ()) {
  let ptr = data.cast::<RootSignal>();
  // SAFETY: every payload registered with a root vtable is a live
  // `RootSignal` that this consuming waker keeps alive.
  let sig = unsafe { &*ptr };
  signal_root(sig);
  // SAFETY: the waker owned exactly one reference, released here.
  unsafe { release_waker(ptr) };
}

/// Signals the root future while the waker keeps its reference.
///
/// # Safety
///
/// `data` must be the payload of a live root waker, which keeps the signal alive
/// for the whole call.
unsafe fn root_wake_by_ref(data: *const ()) {
  // SAFETY: forwarded from this function's contract.
  let sig = unsafe { &*data.cast::<RootSignal>() };
  signal_root(sig);
}

/// Releases the local reference of a root waker without signalling.
unsafe fn local_root_drop(data: *const ()) {
  // SAFETY: the waker owned exactly one reference, released here.
  unsafe { release_waker(data.cast::<RootSignal>()) };
}

/// Clones a root waker that owns one strong reference.
unsafe fn remote_root_clone(data: *const ()) -> RawWaker {
  // SAFETY: every payload registered with a remote root vtable is a live
  // `RootSignal` behind the strong reference of the waker being cloned.
  unsafe { Arc::increment_strong_count(data.cast::<RootSignal>()) };
  RawWaker::new(data, &REMOTE_ROOT_VTABLE)
}

/// Signals the root future and releases the strong reference of the waker.
unsafe fn remote_root_wake(data: *const ()) {
  let ptr = data.cast::<RootSignal>();
  // SAFETY: every payload registered with a remote root vtable is a live
  // `RootSignal` that this consuming waker keeps alive.
  let sig = unsafe { &*ptr };
  signal_root(sig);
  // SAFETY: the waker owned exactly one strong reference.
  drop(unsafe { Arc::from_raw(ptr) });
}

/// Releases the strong reference of a root waker without signalling.
unsafe fn remote_root_drop(data: *const ()) {
  // SAFETY: the waker owned exactly one strong reference.
  drop(unsafe { Arc::from_raw(data.cast::<RootSignal>()) });
}

impl RootWake {
  /// Creates the signal of `owner_id` with `wake` as its loop wake source.
  pub(crate) fn new<W: RemoteWake>(owner_id: u64, wake: W) -> Self {
    Self {
      sig: Arc::new(RootSignal {
        owner_id,
        owner: CachePad::new(OwnerState {
          local_cnt: Cell::new(0),
          woken: Cell::new(false),
          closing: Cell::new(false),
          closed: Cell::new(false),
        }),
        remote_woken: AtomicBool::new(false),
        escaped: AtomicU32::new(0),
        hook: WakeHookSlot::new(WakeHook::new(wake)),
      }),
    }
  }

  /// Builds a waker that owns one reference of this signal.
  ///
  /// The reference is a plain local count until the signal is closed, so a
  /// root waker never pays an atomic on the owner thread.
  pub(crate) fn waker(&self) -> Waker {
    if self.sig.owner.closed.get() {
      let raw = Arc::into_raw(Arc::clone(&self.sig)).cast::<()>();
      // SAFETY: `Arc::into_raw` never yields a null pointer, and the waker
      // takes over the strong reference added by the clone.
      unsafe { Waker::from_raw(RawWaker::new(raw, &REMOTE_ROOT_VTABLE)) }
    } else {
      add_local_ref(&self.sig);
      let raw = Arc::as_ptr(&self.sig).cast::<()>();
      // SAFETY: `Arc::as_ptr` never yields a null pointer, and the local
      // reference counted above keeps the allocation alive.
      unsafe { Waker::from_raw(RawWaker::new(raw, &LOCAL_ROOT_VTABLE)) }
    }
  }

  /// Marks the root future as needing a poll without signalling the loop.
  pub(crate) fn mark_woken(&self) {
    self.sig.owner.woken.set(true);
  }

  /// Whether the root future is marked as needing a poll.
  pub(crate) fn is_woken(&self) -> bool {
    self.sig.owner.woken.get() || self.sig.remote_woken.load(Ordering::Acquire)
  }

  /// Takes the pending-poll mark, clearing it for the coming round.
  ///
  /// The report says whether any mark was pending and, separately, whether a
  /// thread other than the owner raised it. Only the remote case tells the loop
  /// that a producer is active and a short spin before parking may pay off.
  pub(crate) fn take_woken(&self) -> TakenWake {
    let local = self.sig.owner.woken.replace(false);
    let remote = self.sig.remote_woken.load(Ordering::Acquire)
      && self.sig.remote_woken.swap(false, Ordering::AcqRel);
    TakenWake {
      woken: local || remote,
      remote,
    }
  }

  /// Replaces the underlying loop wake hook without closing the signal.
  pub(crate) fn set_wake<W: RemoteWake>(&self, wake: W) {
    let fresh = self.sig.hook.replace(WakeHook::new(wake));
    // Close the Dekker pair with `signal_root`: both sides run a `SeqCst` fence
    // between their own store and their read of the other's word, so at least
    // one of them observes the race. Either this check sees the foreign wake and
    // replays it onto the fresh hook, or the producer's fenced hook load sees
    // the fresh hook and signals it directly.
    barrier::heavy_barrier();
    if self.sig.owner.woken.get() || self.sig.remote_woken.load(Ordering::SeqCst) {
      // SAFETY: the slot owns `fresh` until the close.
      let hook = unsafe { &*fresh };
      let _ = guard_unwind(|| hook.wake());
    }
  }

  /// Drops the loop wake source and retires the surviving local references.
  ///
  /// The hook drops first, while the signal is still open, so a local waker
  /// released by a hook destructor only decrements the local count instead of
  /// releasing a strong reference that close has not added yet. The surviving
  /// local references then become strong counts before the close bit is
  /// published, so a foreign release racing with the conversion only bumps
  /// [`RootSignal::escaped`] and never drops a count the loop has not added.
  /// The releases counted during the conversion are dropped once every
  /// surviving local reference owns its strong count.
  pub(crate) fn close(&self) {
    // A hook destructor must not re-enter the conversion half done, so the
    // outer call keeps ownership of the close and publishes the bit last.
    if self.sig.owner.closing.replace(true) {
      return;
    }
    // Retire the current hook and every replaced one, then wait for the
    // foreign signals that already loaded a pointer. The boxes drop while the
    // signal is still open, so a local waker a payload owns releases a local
    // count instead of a strong reference, and a panicking destructor stays
    // contained so it cannot unwind through `Executor::drop`.
    // A foreign signal stuck in the user hook keeps its slot counted, so the
    // boxes are leaked and the close reports `None`; teardown then proceeds
    // without unboxing memory that caller may still touch.
    if let Some(retired) = self.sig.hook.close() {
      // Drop each hook on its own: dropping the whole Vec would let a panic at
      // element k leak every hook scheduled after it.
      for hook in retired {
        let _ = guard_unwind(|| drop(hook));
      }
    }
    // Convert every surviving local reference into a strong count while the
    // close bit is still clear: a foreign release racing here only increments
    // `escaped` and never releases a strong count this loop has not added.
    let escaped = self.sig.escaped.swap(0, Ordering::AcqRel) & ESCAPE_MASK;
    let live = self.sig.owner.local_cnt.get().saturating_sub(escaped);
    self.sig.owner.local_cnt.set(0);
    let ptr = Arc::as_ptr(&self.sig);
    for _ in 0..live {
      // SAFETY: the owning handle keeps one strong reference alive for the
      // whole loop, so the count can be raised for every local reference that
      // outlived the close.
      unsafe { Arc::increment_strong_count(ptr) };
    }
    // Publish the close bit and take the releases that raced with the loop
    // above. Each of them already owns a strong count added by the conversion.
    self.sig.owner.closed.set(true);
    let released = self.sig.escaped.swap(CLOSED_BIT, Ordering::AcqRel) & ESCAPE_MASK;
    for _ in 0..released {
      // SAFETY: the conversion added one strong count per local reference,
      // including these released while the close bit was still clear, and the
      // owning handle keeps the allocation alive throughout.
      drop(unsafe { Arc::from_raw(ptr) });
    }
  }
}

impl Drop for RootWake {
  fn drop(&mut self) {
    self.close();
  }
}

#[cfg(all(feature = "test-support", feature = "std"))]
#[doc(hidden)]
pub mod __test_exec {
  use alloc::sync::Arc;
  use core::{sync::atomic::Ordering, task::Waker};

  use hio_trait::RemoteWake;

  use super::{CLOSED_BIT, ESCAPE_RECLAIM_THRESHOLD, RootWake};
  use crate::task::current_owner_id;

  pub const __CLOSED_BIT: u32 = CLOSED_BIT;
  pub const __ESCAPE_RECLAIM_THRESHOLD: u32 = ESCAPE_RECLAIM_THRESHOLD;

  pub struct TestRootWake(RootWake);

  impl TestRootWake {
    pub fn new<W: RemoteWake>(wake: W) -> Self {
      Self(RootWake::new(current_owner_id(), wake))
    }

    pub fn waker(&self) -> Waker {
      self.0.waker()
    }

    pub fn set_wake<W: RemoteWake>(&self, wake: W) {
      self.0.set_wake(wake);
    }

    pub fn take_woken(&self) -> bool {
      self.0.take_woken().woken
    }

    pub fn close(&self) {
      self.0.close();
    }

    pub fn local_cnt(&self) -> u32 {
      self.0.sig.owner.local_cnt.get()
    }

    pub fn escaped(&self) -> u32 {
      self.0.sig.escaped.load(Ordering::Acquire)
    }
  }

  pub fn drop_arc_root<W: RemoteWake>(_w: Arc<W>) {}
}
