//! Reference-count-free single-value handoff shared by channels, blocking jobs, and spawns.
//!
//! The sender publishes the value and its exit with one `fetch_or`; the
//! receiver takes the value and frees or recycles the kernel with the same
//! protocol word. Lifetime is settled by two exit flags instead of an `Arc`
//! count, so an uncontended round costs one RMW on each side. The kernel is one
//! `Box` that whichever side finishes last reclaims, and the inline waker slot
//! is guarded by a single protocol bit, so an async poll installs a waker
//! without a heap allocation.

use core::{
  cell::{Cell, UnsafeCell},
  error::Error,
  fmt::{self, Debug, Formatter},
  future::Future,
  mem::{ManuallyDrop, MaybeUninit},
  pin::Pin,
  ptr::NonNull,
  sync::atomic::{AtomicU32, Ordering},
  task::{Context, Poll, Waker},
};

use crate::{Backoff, park};

mod rx;
pub use rx::RxCore;

/// Guards the `waker` and optional extension sidecar cells.
const OS_LOCK: u32 = 1 << 0;
/// Receiver parked with an async waker.
const OS_ASYNC_WAIT: u32 = 1 << 1;
/// Receiver parked on the futex word.
const OS_FUTEX_WAIT: u32 = 1 << 2;
/// Receiver bound an extension UI wake hook.
const OS_UI_HOOK: u32 = 1 << 3;
/// Sender wrote the value.
const OS_EXIST: u32 = 1 << 4;
/// Sender is done with `val`, but may still be waking the receiver.
const OS_TX_EXIT: u32 = 1 << 5;
/// Sender will never touch the kernel again when waiters were armed.
const OS_TX_FIN: u32 = 1 << 6;
/// Receiver consumed the value, met a dropped sender, or was dropped.
const OS_RX_EXIT: u32 = 1 << 7;
/// Receiver ever armed a waiter or UI hook prior to observing `OS_TX_EXIT` (sticky).
const OS_ARMED: u32 = 1 << 8;
/// Kernel carries a cold sidecar (e.g. pool handle or UI wake hook).
const OS_COLD: u32 = 1 << 9;

const WAIT_MASK: u32 = OS_ASYNC_WAIT | OS_FUTEX_WAIT;
const WAKE_MASK: u32 = WAIT_MASK | OS_UI_HOOK;

#[inline]
const fn can_rx_free(s: u32) -> bool {
  s & OS_TX_FIN != 0 || (s & (OS_TX_EXIT | OS_ARMED) == OS_TX_EXIT)
}

/// Waker handle stored inline in a oneshot kernel.
pub trait OneshotWaker: Send + Sized {
  /// Installs `waker` into `slot`, returning the replaced handle only when it changed.
  fn replace(slot: &mut Option<Self>, waker: &Waker) -> Option<Self>;
  /// Dispatches this wake handle.
  fn wake(self);
}

impl OneshotWaker for Waker {
  #[inline]
  fn replace(slot: &mut Option<Self>, waker: &Waker) -> Option<Self> {
    if slot.as_ref().is_some_and(|old| old.will_wake(waker)) {
      return None;
    }
    slot.replace(waker.clone())
  }

  #[inline]
  fn wake(self) {
    Waker::wake(self);
  }
}

/// Zero-cost extension hook for optional kernel recycling and UI wake sidecars.
///
/// # Safety
///
/// Implementations must guarantee that when `Self::HAS_EXT` is `false`, `Self`
/// requires neither `Drop` nor custom [`OneshotExt::release`] cleanup; and when
/// `Self::HAS_EXT` is `true` and [`oneshot_from_kernel`] was invoked with
/// `cold == false`, `ext` stays in an empty state needing neither `Drop` nor
/// [`OneshotExt::release`] as long as `OS_COLD` remains clear.
pub unsafe trait OneshotExt<T: Send, W: OneshotWaker>: Send + Sync + Sized {
  /// Whether this extension can hold cold sidecar state (`false` for `()`).
  const HAS_EXT: bool = false;
  /// UI wake adapter token taken under `OS_LOCK` and dispatched after unlock.
  type UiWake: Send;

  /// Arms an attached UI wake hook while `OS_LOCK` is held.
  #[inline]
  fn arm_ui(&self) {}

  /// Resets an attached UI wake hook back to idle while `OS_LOCK` is held.
  #[inline]
  fn reset_ui(&self) {}

  /// Takes a pending UI wake adapter while `OS_LOCK` is held.
  #[inline]
  fn take_ui_wake(&self) -> Option<Self::UiWake> {
    None
  }

  /// Fires a previously taken UI wake adapter after releasing `OS_LOCK`.
  #[inline]
  fn fire_ui_wake(_wake: Self::UiWake) {}

  /// Frees or recycles a completed kernel owned exclusively by the last exiting side.
  #[inline]
  fn release(kernel: Box<OneshotKernel<T, W, Self>>) {
    drop(kernel);
  }
}

// SAFETY: `()` holds no state, requires no drop, and needs no custom release.
unsafe impl<T: Send, W: OneshotWaker> OneshotExt<T, W> for () {
  type UiWake = ();
}

/// Kernel of one single-value handoff, parameterized by waker representation and cold extension.
pub struct OneshotKernel<T: Send, W: OneshotWaker = Waker, E: OneshotExt<T, W> = ()> {
  state: AtomicU32,
  /// Set once the receiver moved `val` out, so a later free knows whether to drop it.
  taken: Cell<bool>,
  waker: UnsafeCell<Option<W>>,
  ext: E,
  val: UnsafeCell<MaybeUninit<T>>,
}

// SAFETY: `val` is written by the single sender before `OS_EXIST` (`Release`)
// and read by the single receiver after observing it (`Acquire`); `waker` and
// `ext` serialize on `OS_LOCK`; `taken` is published through `OS_RX_EXIT`.
unsafe impl<T: Send, W: OneshotWaker, E: OneshotExt<T, W>> Send for OneshotKernel<T, W, E> {}
// SAFETY: every cross-thread transition serializes through `state` and `OS_LOCK`.
unsafe impl<T: Send, W: OneshotWaker, E: OneshotExt<T, W>> Sync for OneshotKernel<T, W, E> {}

impl<T: Send, W: OneshotWaker, E: OneshotExt<T, W>> OneshotKernel<T, W, E> {
  /// Constructs a fresh unshared kernel with extension state `ext`.
  #[inline]
  pub fn new_with_ext(ext: E) -> Self {
    Self {
      state: AtomicU32::new(0),
      taken: Cell::new(false),
      waker: UnsafeCell::new(None),
      ext,
      val: UnsafeCell::new(MaybeUninit::uninit()),
    }
  }

  /// Borrows the extension state attached to this kernel.
  #[inline]
  pub fn ext(&self) -> &E {
    &self.ext
  }

  /// Mutably borrows the extension state of an exclusively owned kernel.
  #[inline]
  pub fn ext_mut(&mut self) -> &mut E {
    &mut self.ext
  }

  /// Drops any unconsumed value and clears all protocol bits so a pooled kernel can be reused.
  pub fn reset_for_reuse(&mut self) {
    if (*self.state.get_mut() & OS_EXIST) != 0 && !self.taken.get() {
      // SAFETY: the sender wrote `val` and nobody took it.
      unsafe { (*self.val.get_mut()).assume_init_drop() };
    }
    *self.state.get_mut() = 0;
    self.taken.set(false);
    self.waker = UnsafeCell::new(None);
  }

  /// Acquires `OS_LOCK`, spinning with backoff.
  #[inline]
  fn lock_state(&self) -> u32 {
    let mut backoff = Backoff::new();
    loop {
      let prev = self.state.fetch_or(OS_LOCK, Ordering::AcqRel);
      if (prev & OS_LOCK) == 0 {
        return prev;
      }
      while (self.state.load(Ordering::Relaxed) & OS_LOCK) != 0 {
        backoff.spin();
      }
    }
  }

  /// Releases `OS_LOCK` without modifying any bit a lock-free peer set.
  #[inline]
  fn unlock_plain(&self) {
    self.state.fetch_and(!OS_LOCK, Ordering::Release);
  }

  /// Releases `OS_LOCK`, arming `set_mask | OS_ARMED` only while `OS_TX_EXIT` is still clear.
  ///
  /// `OS_COLD` is always preserved so a post-send cold install cannot trigger the raw
  /// `dealloc` shortcut and leak extension state.
  #[inline]
  fn unlock_arm_if_open(&self, set_mask: u32, clear_mask: u32) -> u32 {
    let mut cur = self.state.load(Ordering::Relaxed);
    let cold_bit = set_mask & OS_COLD;
    loop {
      let arm = if (cur & OS_TX_EXIT) == 0 && (set_mask & !OS_COLD) != 0 {
        set_mask | OS_ARMED
      } else {
        cold_bit
      };
      let next = (cur & !(OS_LOCK | clear_mask)) | arm;
      match self
        .state
        // AcqRel: the receiver reads `val` right after seeing `OS_EXIST` in the
        // value this CAS returns.
        .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Relaxed)
      {
        Ok(_) => return next,
        Err(observed) => cur = observed,
      }
    }
  }

  /// Publishes the sender's exit with a single atomic `fetch_or` and returns
  /// the prior protocol word.
  ///
  /// # Safety
  ///
  /// `inner` points to the kernel of the calling sender, which has not exited yet.
  #[inline]
  unsafe fn tx_exit(inner: NonNull<Self>, exist: bool) -> u32 {
    let flag_mask = OS_TX_EXIT | if exist { OS_EXIST } else { 0 };
    // SAFETY: the caller owns the sender side, so the kernel is alive here.
    unsafe {
      (*inner.as_ptr())
        .state
        .fetch_or(flag_mask, Ordering::AcqRel)
    }
  }

  /// Wakes an async waiter without taking `OS_LOCK`, then publishes `OS_TX_FIN`.
  ///
  /// # Safety
  ///
  /// `inner` holds a live kernel where `OS_TX_EXIT` was just published with
  /// `OS_LOCK == 0 && OS_UI_HOOK == 0 && OS_FUTEX_WAIT == 0 && OS_ASYNC_WAIT != 0`.
  #[inline]
  unsafe fn wake_async_lockless(inner: NonNull<Self>) -> bool {
    // SAFETY: `OS_TX_EXIT` and `OS_ARMED` are both set and `OS_TX_FIN` is clear,
    // so neither `poll_wait` nor receiver teardown can touch `waker` or free `inner`.
    let waker = unsafe { (*(*inner.as_ptr()).waker.get()).take() };
    // Publish `OS_TX_FIN` before calling `waker.wake()` so fast receiver
    // teardown can reclaim cleanly once notified.
    // SAFETY: sender still owes `OS_TX_FIN`, so `inner` stays allocated.
    let fin_prev = unsafe {
      (*inner.as_ptr())
        .state
        .fetch_or(OS_TX_FIN, Ordering::AcqRel)
    };
    if let Some(waker) = waker {
      waker.wake();
    }
    fin_prev & OS_RX_EXIT != 0
  }

  /// Slow wake path when futex, UI hook, or contended lock bits are present,
  /// then publishes `OS_TX_FIN` through a raw pointer.
  ///
  /// # Safety
  ///
  /// `inner` points to a live kernel whose sender has published `OS_TX_EXIT`
  /// and still owes `OS_TX_FIN`, so no free can race the accesses below.
  #[cold]
  #[inline(never)]
  unsafe fn wake_rx_slow(inner: NonNull<Self>, wake: u32) -> bool {
    // SAFETY: `OS_TX_FIN` is still clear, so the receiver cannot free yet.
    let kernel = unsafe { inner.as_ref() };
    if (wake & OS_FUTEX_WAIT) != 0 {
      park::wake_all(&kernel.state);
    }
    if (wake & (OS_ASYNC_WAIT | OS_UI_HOOK)) != 0 {
      let _ = kernel.lock_state();
      // SAFETY: `OS_LOCK` held exclusively.
      let waker = unsafe { (*kernel.waker.get()).take() };
      let ui_wake = if E::HAS_EXT && (wake & OS_UI_HOOK) != 0 {
        kernel.ext.take_ui_wake()
      } else {
        None
      };
      kernel.unlock_plain();
      if let Some(waker) = waker {
        waker.wake();
      }
      if let Some(adapter) = ui_wake {
        E::fire_ui_wake(adapter);
      }
    }
    // SAFETY: still the sender's kernel; the same argument as above applies.
    let fin_prev = unsafe {
      (*inner.as_ptr())
        .state
        .fetch_or(OS_TX_FIN, Ordering::AcqRel)
    };
    fin_prev & OS_RX_EXIT != 0
  }

  /// Wakes the receiver after the sender published `OS_TX_EXIT` and reports
  /// whether the kernel became freeable.
  ///
  /// # Safety
  ///
  /// `inner` points to a live kernel whose sender has published `OS_TX_EXIT`
  /// and still owes `OS_TX_FIN`.
  #[inline]
  unsafe fn wake_rx_after_tx_exit(inner: NonNull<Self>, prev: u32) -> bool {
    if (prev & (OS_LOCK | OS_UI_HOOK | OS_FUTEX_WAIT | OS_ASYNC_WAIT)) == OS_ASYNC_WAIT {
      // SAFETY: the lockless bit pattern above matches `wake_async_lockless`.
      unsafe { Self::wake_async_lockless(inner) }
    } else if (prev & OS_ARMED) != 0 {
      // SAFETY: the sender still owes `OS_TX_FIN`, so the kernel cannot be freed yet.
      unsafe { Self::wake_rx_slow(inner, prev & WAKE_MASK) }
    } else {
      false
    }
  }

  /// Marks the receiver gone through a raw pointer and returns `true` when the
  /// sender already finished.
  ///
  /// # Safety
  ///
  /// `inner` points to a live kernel whose receiver has not exited yet.
  #[inline]
  unsafe fn exit_rx(inner: NonNull<Self>) -> bool {
    // SAFETY: the caller owns the receiver side, so the kernel is alive here.
    let prev = unsafe {
      (*inner.as_ptr())
        .state
        .fetch_or(OS_RX_EXIT, Ordering::AcqRel)
    };
    can_rx_free(prev)
  }

  /// Closes the receiving side and wakes any installed async waiter.
  fn rx_cancel(inner: NonNull<Self>) {
    // SAFETY: the caller owns the receiver side, so the kernel is alive here.
    let kernel = unsafe { inner.as_ref() };
    let prev = kernel.lock_state();
    // A concurrent `tx_exit` is a lock-free RMW, so reload the protocol word
    // instead of trusting the snapshot taken before the lock was acquired.
    let cur = kernel.state.load(Ordering::Acquire);
    if cur & OS_TX_EXIT != 0 {
      kernel.unlock_plain();
      exit_rx_or_release(inner, cur);
      return;
    }
    let waker = if prev & OS_ASYNC_WAIT != 0 {
      // SAFETY: `OS_LOCK` is held and the sender has not exited yet, so this
      // receiver owns `waker`.
      unsafe { (*kernel.waker.get()).take() }
    } else {
      None
    };
    let post = kernel
      .state
      .fetch_and(!(OS_LOCK | OS_ASYNC_WAIT), Ordering::AcqRel);
    if let Some(waker) = waker {
      waker.wake();
    }
    exit_rx_or_release(inner, post & !(OS_LOCK | OS_ASYNC_WAIT));
  }
}

impl<T: Send, W: OneshotWaker, E: OneshotExt<T, W>> Drop for OneshotKernel<T, W, E> {
  fn drop(&mut self) {
    if (*self.state.get_mut() & OS_EXIST) != 0 && !self.taken.get() {
      // SAFETY: the sender wrote `val` and nobody took it.
      unsafe { (*self.val.get_mut()).assume_init_drop() };
    }
  }
}

impl<T: Send, W: OneshotWaker, E: OneshotExt<T, W>> Debug for OneshotKernel<T, W, E> {
  fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
    f.debug_struct("OneshotKernel")
      .field("state", &self.state.load(Ordering::Relaxed))
      .finish()
  }
}

/// Frees or recycles a kernel whose sender and receiver are both done with it.
#[cold]
#[inline(never)]
fn release_slow<T: Send, W: OneshotWaker, E: OneshotExt<T, W>>(
  inner: NonNull<OneshotKernel<T, W, E>>,
) {
  // SAFETY: the caller observed the peer finished or gone, so it owns the allocation.
  E::release(unsafe { Box::from_raw(inner.as_ptr()) });
}

/// Retires an exiting receiver, freeing or recycling `inner` when the sender is done too.
#[inline]
fn exit_rx_or_release<T: Send, W: OneshotWaker, E: OneshotExt<T, W>>(
  inner: NonNull<OneshotKernel<T, W, E>>,
  s: u32,
) {
  // SAFETY: the caller owns the receiver side, so the kernel is alive.
  if can_rx_free(s) || unsafe { OneshotKernel::exit_rx(inner) } {
    release_slow(inner);
  }
}

/// Raw single-use sender core supporting custom wakers and cold extensions.
pub struct RawOneshotTx<T: Send, W: OneshotWaker = Waker, E: OneshotExt<T, W> = ()> {
  inner: NonNull<OneshotKernel<T, W, E>>,
}

// SAFETY: moving the unique `RawOneshotTx` across threads moves single-writer ownership.
unsafe impl<T: Send, W: OneshotWaker, E: OneshotExt<T, W>> Send for RawOneshotTx<T, W, E> {}
// SAFETY: `&RawOneshotTx` only loads the protocol state.
unsafe impl<T: Send, W: OneshotWaker, E: OneshotExt<T, W>> Sync for RawOneshotTx<T, W, E> {}

impl<T: Send, W: OneshotWaker, E: OneshotExt<T, W>> RawOneshotTx<T, W, E> {
  /// Publishes `val` with a single atomic RMW and wakes the receiver.
  ///
  /// Returns `Err(val)` when the receiver already dropped or cancelled.
  #[inline]
  pub fn send(self, val: T) -> Result<(), T> {
    let this = ManuallyDrop::new(self);
    let inner = this.inner;
    // SAFETY: `send` consumes the only sender handle, so no other sender writes `val`.
    unsafe { (*(*inner.as_ptr()).val.get()).write(val) };
    // SAFETY: `inner` still holds the sender side of the kernel here.
    let prev = unsafe { OneshotKernel::tx_exit(inner, true) };
    if (prev & OS_RX_EXIT) != 0 {
      let ptr = inner.as_ptr();
      // SAFETY: the receiver exited before `OS_EXIST`, so it never took `val`
      // and this sender exclusively owns the kernel until `release_slow`.
      let val = unsafe { (*(*ptr).val.get()).assume_init_read() };
      // SAFETY: same exclusive sender ownership; suppress the kernel's own drop.
      unsafe { (*ptr).taken.set(true) };
      release_slow(inner);
      return Err(val);
    }
    // SAFETY: the sender still owes `OS_TX_FIN`, so the kernel cannot be freed yet.
    if unsafe { OneshotKernel::wake_rx_after_tx_exit(inner, prev) } {
      release_slow(inner);
    }
    Ok(())
  }

  /// Returns `true` when the receiver already dropped or cancelled.
  #[inline]
  pub fn is_closed(&self) -> bool {
    // SAFETY: the kernel outlives every live `RawOneshotTx`.
    unsafe { self.inner.as_ref() }.state.load(Ordering::Acquire) & OS_RX_EXIT != 0
  }
}

impl<T: Send, W: OneshotWaker, E: OneshotExt<T, W>> Drop for RawOneshotTx<T, W, E> {
  fn drop(&mut self) {
    let inner = self.inner;
    // SAFETY: `inner` still holds the sender side of the kernel here.
    let prev = unsafe { OneshotKernel::tx_exit(inner, false) };
    // SAFETY: the sender still owes `OS_TX_FIN`, so the kernel cannot be freed yet.
    if (prev & OS_RX_EXIT) != 0 || unsafe { OneshotKernel::wake_rx_after_tx_exit(inner, prev) } {
      release_slow(inner);
    }
  }
}

/// Raw oneshot sender/receiver pair produced from a prepared kernel.
pub type RawOneshotPair<T, W = Waker, E = ()> = (RawOneshotTx<T, W, E>, RxCore<T, W, E>);

/// Constructs a raw oneshot pair from a prepared kernel and initial protocol flags.
#[inline]
pub fn oneshot_from_kernel<T: Send, W: OneshotWaker, E: OneshotExt<T, W>>(
  mut kernel: Box<OneshotKernel<T, W, E>>,
  cold: bool,
) -> RawOneshotPair<T, W, E> {
  if cold {
    *kernel.state.get_mut() = OS_COLD;
  }
  let inner = NonNull::from(Box::leak(kernel));
  (RawOneshotTx { inner }, RxCore::Open(inner))
}

/// Single-value sender; publishing consumes it.
pub struct OneshotTx<T: Send> {
  raw: RawOneshotTx<T, Waker, ()>,
}

impl<T: Send> OneshotTx<T> {
  /// Publishes `val` with a single atomic RMW and wakes the receiver.
  ///
  /// Returns `Err(val)` when the receiver already dropped or cancelled.
  #[inline]
  pub fn send(self, val: T) -> Result<(), T> {
    self.raw.send(val)
  }

  /// Returns `true` when the receiver already dropped or cancelled.
  #[inline]
  pub fn is_closed(&self) -> bool {
    self.raw.is_closed()
  }
}

/// Single-value receiver; retires itself once it takes the value or observes
/// the sender's exit.
pub struct OneshotRx<T: Send> {
  core: Cell<RxCore<T, Waker, ()>>,
}

impl<T: Send> OneshotRx<T> {
  /// Non-blocking check consuming the value on arrival with a single `Acquire`
  /// load on a hit.
  #[inline]
  pub fn try_recv(&self) -> Result<T, TryRecvErr> {
    let mut core = self.core.get();
    let res = core.try_recv();
    self.core.set(core);
    res
  }

  /// Cancels the handoff, waking an async waiter if one is registered.
  #[inline]
  pub fn cancel(&self) {
    if let RxCore::Open(inner) = self.core.get() {
      self.core.set(RxCore::Closed);
      RxCore::cancel_open(inner);
    }
  }

  /// Returns `true` once the sender published or dropped.
  #[inline]
  pub fn is_ready(&self) -> bool {
    self.core.get().is_ready()
  }
}

impl<T: Send> Future for OneshotRx<T> {
  type Output = Result<T, RecvErr>;

  #[inline]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    self.get_mut().core.get_mut().poll_async(cx)
  }
}

impl<T: Send> Drop for OneshotRx<T> {
  fn drop(&mut self) {
    self.core.get_mut().retire_on_drop();
  }
}

/// Creates a single-value handoff pair.
#[inline]
pub fn oneshot<T: Send>() -> (OneshotTx<T>, OneshotRx<T>) {
  let (raw, core) = oneshot_from_kernel(Box::new(OneshotKernel::new_with_ext(())), false);
  (
    OneshotTx { raw },
    OneshotRx {
      core: Cell::new(core),
    },
  )
}

/// Non-blocking receive failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TryRecvErr {
  /// No value and no cancellation yet.
  Empty,
  /// The handoff already completed (value consumed, or sender exited without a value).
  Closed,
}

impl fmt::Display for TryRecvErr {
  fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      Self::Empty => "channel is empty",
      Self::Closed => "channel is closed",
    })
  }
}

impl Error for TryRecvErr {}

/// Async or non-blocking receive failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecvErr {
  /// The sender cancelled or dropped without a value.
  Closed,
}

impl fmt::Display for RecvErr {
  fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
    f.write_str("channel is closed")
  }
}

impl Error for RecvErr {}

/// Deadline-bounded blocking receive failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecvTimeoutErr {
  /// The sender cancelled or dropped without a value.
  Closed,
  /// The deadline elapsed before a value arrived.
  Timeout,
}

impl fmt::Display for RecvTimeoutErr {
  fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      Self::Closed => "channel is closed",
      Self::Timeout => "channel recv timed out",
    })
  }
}

impl Error for RecvTimeoutErr {}
