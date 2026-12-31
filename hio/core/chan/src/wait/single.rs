//! Single-waiter and dummy registries.

use core::{
  cell::UnsafeCell,
  mem::{offset_of, size_of},
  sync::atomic::{AtomicU8, AtomicU32, Ordering},
  task::Waker,
  time::Duration,
};

use hio_queue::{CachePad, barrier, park};

use super::{WaitHandle, WaitReg, current_tid, probe_has_waiter, replace_wait_handle};
#[cfg(feature = "rt")]
use crate::ui_wake::UiWakeHook;
use crate::{
  bit_lock,
  sel_state::{SelHandle, SelState},
};

pub(crate) const FUTEX_PARKED: u32 = 0;
pub(crate) const FUTEX_DONE: u32 = 2;
pub(crate) const FUTEX_INIT: u32 = 3;

const SW_KIND_MASK: u8 = 0b0000_0011;
pub(super) const SW_EMPTY: u8 = 0;
pub(super) const SW_FUTEX: u8 = 1;
const SW_ASYNC: u8 = 2;
const SW_SEL_BIT: u8 = 0b0000_0100;
const SW_CLOSED_BIT: u8 = 0b0000_1000;
const SW_UI_BIT: u8 = 0b0001_0000;
/// A waker already consumed the current async registration.
///
/// `wake_one` publishes it together with the cleared kind bits, so the woken
/// owner can cancel without taking [`SW_LOCK_BIT`]: the slot it would empty is
/// already empty and the state it would publish is already published. Mirrors
/// `MultiWait`'s `NODE_WOKEN` fast path.
///
/// The token is sticky: no path clears it, because clearing it would need a
/// lock-free read-modify-write on the hot word of every woken cancel. It never
/// reports a stale wake because the fast path also requires the kind bits, the
/// closed bit and the lock bit to be clear, and the only transition that
/// empties those under this registry is a `wake_one` that took this
/// registration's waker out of the slot. A block that assumes the token was
/// cleared on re-registration, and drops that kind check, re-reports a wake.
const SW_WOKEN_BIT: u8 = 0b0010_0000;
/// Mirrored from `ChanShared::close_rx_and_drain` when the last receiver drops.
const SW_RX_CLOSED_BIT: u8 = 0b0100_0000;
const SW_LOCK_BIT: u8 = 0b1000_0000;
/// Any bit that can require a wake: waiter, selector, or UI gate.
const SW_WAIT_MASK: u8 = SW_KIND_MASK | SW_SEL_BIT | SW_UI_BIT;

/// Cold half of [`SingleWait`]: park word, async waker, selector and UI hooks.
///
/// Only a parked waiter, a waking producer, or an armed selector touches these
/// slots, so they sit on a line of their own behind the hot `state` probe.
struct SingleWaitWake {
  futex: AtomicU32,
  waker: UnsafeCell<Option<WaitHandle>>,
  tid: UnsafeCell<u64>,
  sel: UnsafeCell<Option<SelHandle>>,
  #[cfg(feature = "rt")]
  ui_hook: UnsafeCell<Option<Box<UiWakeHook>>>,
}

/// Hot line of [`SingleWait`]: the probe word and the wake-protocol mode.
///
/// Both fields share one padded line so the per-message probe never touches a
/// second line just to learn the protocol mode.
#[repr(C)]
pub(super) struct SwHot {
  pub(super) st: AtomicU8,
  sc: bool,
  local: bool,
}

/// Split cache-line storage for [`SingleWait`]: hot wait byte followed by cold park state.
#[repr(C)]
pub(super) struct SingleWaitInner {
  /// Hot wait-state probe read by every sender, on the first 64B hardware line.
  pub(super) state: SwHot,
  /// Separates the hot probe line from cold park/waker slots on the second 64B line.
  _pad: [u8; 61],
  /// Cold park word and waiter slots on `[64..128)`.
  wake: SingleWaitWake,
}

/// Zero-heap-allocation registry specialized for single-producer / single-consumer ends.
///
/// # One waiter at a time
///
/// The registry holds a single waker slot, so it is only correct while at most
/// one async waiter is registered at a time. The end types carry that: a
/// channel end converts between its blocking and async halves by value
/// (`into_async` / `into_blocking`), so a `SendFut` and a blocked `send` can
/// never share this registry.
///
/// The exclusive async halves ([`crate::AsyncTx`], [`crate::AsyncRx`],
/// [`crate::LocalTx`], [`crate::LocalRx`]) return their waits from `&mut self`,
/// so the borrow checker rejects a second pending future on the same end and
/// the replace path below only serves re-polls of one future. A caller that
/// needs several concurrent waiters must use the multi-waiter registry
/// (`MultiWait`) instead.
#[repr(C, align(128))]
pub struct SingleWait {
  /// Padded inner state keeping the hot probe line separate from cold wait slots.
  pub(super) inner: CachePad<SingleWaitInner>,
}

const _: () = assert!(offset_of!(SingleWaitInner, wake) == 64);
const _: () = assert!(size_of::<SingleWait>() == 128);
// The probe word and both protocol flags must share the hot half of that line.
const _: () = assert!(size_of::<SwHot>() <= 16);

// SAFETY: `wake` slots are serialized by `SW_LOCK_BIT` in `state`; `futex` and `state` are atomic.
unsafe impl Send for SingleWait {}
// SAFETY: `SW_LOCK_BIT` grants mutual exclusion over slots without allocation.
unsafe impl Sync for SingleWait {}

impl Default for SingleWait {
  fn default() -> Self {
    Self::new()
  }
}

impl SingleWait {
  /// Constructs an empty single-waiter registry.
  #[inline]
  pub const fn new() -> Self {
    Self {
      inner: CachePad::new(SingleWaitInner {
        state: SwHot {
          st: AtomicU8::new(SW_EMPTY),
          sc: false,
          local: false,
        },
        _pad: [0; 61],
        wake: SingleWaitWake {
          futex: AtomicU32::new(FUTEX_INIT),
          waker: UnsafeCell::new(None),
          tid: UnsafeCell::new(0),
          sel: UnsafeCell::new(None),
          #[cfg(feature = "rt")]
          ui_hook: UnsafeCell::new(None),
        },
      }),
    }
  }

  #[inline]
  fn lock_state(&self) -> u8 {
    bit_lock::lock_bit(&self.inner.state.st, SW_LOCK_BIT)
  }

  /// Drops the lock and publishes an ordinary state transition.
  #[inline]
  fn unlock_state(&self, val: u8) {
    bit_lock::unlock_store(&self.inner.state.st, SW_LOCK_BIT, val);
  }

  /// Drops the lock and publishes a registration a waker must see before it rechecks.
  ///
  /// `Release`, paired with the waiter-side closing edge: `sc_edge` on SC-mode
  /// channels (where the producer runs the matching `sc_edge`) or `heavy_barrier`
  /// under the asymmetric membarrier protocol with the producer's `light_barrier`.
  #[inline]
  fn publish_state(&self, val: u8) {
    self
      .inner
      .state
      .st
      .store(val & !SW_LOCK_BIT, Ordering::Release);
  }

  /// Wake path executed when `try_wake_one` or `wake_one` observes a waiter bit.
  #[inline(never)]
  fn wake_one_with(&self, fast: u8) -> Option<bool> {
    if (fast & SW_WAIT_MASK) == 0 {
      return None;
    }
    let sc = self.sc();
    let prev = self.lock_state();
    let kind = prev & SW_KIND_MASK;
    let (waker, waiter_tid) = if kind == SW_ASYNC {
      // SAFETY: `SW_LOCK_BIT` held exclusively.
      unsafe {
        (
          (*self.inner.wake.waker.get()).take(),
          *self.inner.wake.tid.get(),
        )
      }
    } else {
      (None, 0)
    };
    // Take the bound selector out to notify after the unlock: `SelState::notify`
    // publishes a bit, wakes a futex and, under `rt`, runs a user wake hook, none
    // of which may run under this lock.
    let mut notify_sel = None;
    // Preserve the armed bit only when the locked state actually carried it, so
    // waking a selector-free state lands back on `SW_EMPTY` instead of leaving a
    // phantom `SW_SEL_BIT` that pins `has_waiter` on the slow path forever.
    let mut keep_sel = prev & SW_SEL_BIT;
    if (prev & SW_SEL_BIT) != 0 {
      // SAFETY: `SW_LOCK_BIT` held exclusively; the bit implies a stored handle.
      if let Some(s) = unsafe { (*self.inner.wake.sel.get()).as_ref() } {
        if s.is_waiting_after_rmw(sc) {
          notify_sel = Some(s.clone());
        }
        // Keep the armed bit while the selector is explicitly armed. `arm_all(true)`
        // sets it before `wait_blocking` / `arm_async` publish the wait state, so a
        // sender in that window must not clear it: doing so would permanently lose
        // every later wake. The selector's own `arm_all(false)` clears it.
        // Intent, not published wait state: `arm_all(true)` runs before
        // `wait_blocking` / `arm_async` publish the wait kind, and clearing the
        // bit in that window would lose every later wake.
        if !s.intent_armed() {
          keep_sel = 0;
        }
      } else {
        keep_sel = 0;
      }
    }
    #[cfg(feature = "rt")]
    let ui_wake = if (prev & SW_UI_BIT) != 0 {
      // SAFETY: `SW_LOCK_BIT` held exclusively.
      unsafe {
        (*self.inner.wake.ui_hook.get())
          .as_deref()
          .and_then(UiWakeHook::try_take_wake)
      }
    } else {
      None
    };
    let need_wake =
      kind == SW_FUTEX && self.inner.wake.futex.swap(FUTEX_DONE, Ordering::AcqRel) == FUTEX_PARKED;
    // Leave the consumed-wake token for the woken async owner to observe. A
    // futex waiter has no node to cancel, so it must not set the bit.
    let woken = if kind == SW_ASYNC { SW_WOKEN_BIT } else { 0 };
    let next = (prev & !(SW_KIND_MASK | SW_SEL_BIT)) | keep_sel | woken;
    self.unlock_state(next);

    let mut all_local = !need_wake;
    let mut woke = need_wake;
    if need_wake {
      park::wake_one(&self.inner.wake.futex);
    }
    if let Some(s) = notify_sel {
      all_local &= s.waiter_is_local();
      s.notify_sc(sc);
      woke = true;
    }
    if let Some(w) = waker {
      w.wake();
      all_local &= waiter_tid != 0 && waiter_tid == current_tid();
      woke = true;
    }
    #[cfg(feature = "rt")]
    if let Some(adapter) = ui_wake {
      adapter.wake_ui();
      all_local = false;
      woke = true;
    }
    woke.then_some(all_local)
  }

  /// Probes waiter visibility once and optionally wakes the single waiter plus `rx_closed`.
  #[inline]
  fn probe_wake_pub(&self, after_rmw: bool) -> (Option<bool>, bool) {
    let fast = if after_rmw {
      super::probe_wait_u8_after_rmw(
        self.inner.state.local,
        self.inner.state.sc,
        &self.inner.state.st,
      )
    } else {
      super::probe_wait_u8(
        self.inner.state.local,
        self.inner.state.sc,
        &self.inner.state.st,
      )
    };
    let wake = if (fast & SW_WAIT_MASK) != 0 {
      self.wake_one_with(fast)
    } else {
      None
    };
    (wake, (fast & SW_RX_CLOSED_BIT) != 0)
  }

  /// Registers the caller as the active blocking waiter unless closed.
  #[inline]
  fn reg_blocking_impl(&self) -> bool {
    let prev = self.lock_state();
    if (prev & SW_CLOSED_BIT) != 0 {
      self.unlock_state(prev);
      return false;
    }
    self.inner.wake.futex.store(FUTEX_INIT, Ordering::Release);
    // A previous async wake leaves `SW_WOKEN_BIT` behind so its owner can cancel
    // without the lock. A blocking registration has no async owner to observe it.
    let next = (prev & !(SW_KIND_MASK | SW_WOKEN_BIT)) | SW_FUTEX;
    self.publish_state(next);
    true
  }

  /// Parks the blocking waiter on the futex until woken or timed out.
  #[inline]
  fn park_blocking_impl(&self, timeout: Option<Duration>) {
    if self
      .inner
      .wake
      .futex
      .compare_exchange(
        FUTEX_INIT,
        FUTEX_PARKED,
        Ordering::AcqRel,
        Ordering::Acquire,
      )
      .is_ok()
    {
      match timeout {
        None => park::wait(&self.inner.wake.futex, FUTEX_PARKED),
        Some(dur) => {
          let _ = park::wait_timeout(&self.inner.wake.futex, FUTEX_PARKED, dur);
        }
      }
    }
  }

  /// Unlinks the blocking waiter and reports whether it observed a wake before closing.
  #[inline]
  fn finish_blocking_impl(&self) -> bool {
    // Fast path: once `wake_one_with` / `close` clears `SW_KIND_MASK` and releases
    // `SW_LOCK_BIT`, the sole blocker needs no spinlock round-trip to unlink.
    let st = self.inner.state.st.load(Ordering::Acquire);
    if (st & (SW_LOCK_BIT | SW_KIND_MASK)) == SW_EMPTY {
      return (st & SW_CLOSED_BIT) == 0;
    }
    let prev = self.lock_state();
    let was_woken = (prev & SW_KIND_MASK) == SW_EMPTY;
    let next = prev & !SW_KIND_MASK;
    self.unlock_state(next);
    was_woken && (prev & SW_CLOSED_BIT) == 0
  }
}

impl WaitReg for SingleWait {
  type AsyncNode = ();

  #[inline]
  fn new_async_node() {}

  unsafe fn reg_async(&self, _node: &(), waker: &Waker) -> bool {
    let prev = self.lock_state();
    if (prev & SW_CLOSED_BIT) != 0 {
      // Drop any waker written by a speculative lockless attempt before losing
      // the CAS to `close`.
      // SAFETY: `SW_LOCK_BIT` held exclusively.
      let stale = unsafe { (*self.inner.wake.waker.get()).take() };
      self.unlock_state(prev);
      drop(stale);
      return false;
    }
    // SAFETY: `SW_LOCK_BIT` held exclusively.
    let slot = unsafe { &mut *self.inner.wake.waker.get() };
    let old = replace_wait_handle(slot, waker);
    // SAFETY: `SW_LOCK_BIT` held exclusively.
    unsafe { *self.inner.wake.tid.get() = current_tid() };
    #[cfg(feature = "rt")]
    if (prev & SW_UI_BIT) != 0 {
      // SAFETY: `SW_LOCK_BIT` held exclusively.
      if let Some(hook) = unsafe { (*self.inner.wake.ui_hook.get()).as_deref() } {
        hook.arm();
      }
    }
    // `SW_WOKEN_BIT` is deliberately left as it is: it stays set after the woken
    // waiter cancels, and it never misleads the next cancel because the guard
    // below also requires the kind bits to be empty. Keeping the token sticky
    // means `cancel_async` needs no lock-free read-modify-write to clear it, and
    // it keeps the guard the single load-bearing condition.
    let next = (prev & !SW_KIND_MASK) | SW_ASYNC;
    self.publish_state(next);
    drop(old);
    true
  }

  #[inline]
  unsafe fn reg_async_edge(&self, _node: &(), waker: &Waker) -> bool {
    let fast = self.inner.state.st.load(Ordering::Acquire);
    if (fast & (SW_LOCK_BIT | SW_KIND_MASK | SW_CLOSED_BIT | SW_UI_BIT)) == 0 {
      // Single-waiter contract: `wake_one_with` and `close` only touch `waker`/`tid`
      // when `kind == SW_ASYNC`, so writing them while `SW_KIND_MASK == 0` has
      // exclusive access until the CAS below publishes `SW_ASYNC`.
      // SAFETY: `SW_KIND_MASK == 0` and at most one waiter uses `SingleWait`.
      let old = unsafe { replace_wait_handle(&mut *self.inner.wake.waker.get(), waker) };
      // SAFETY: same exclusive access before `SW_ASYNC` is published.
      unsafe { *self.inner.wake.tid.get() = current_tid() };
      drop(old);
      let is_sc = self.inner.state.sc && !self.inner.state.local;
      let next = fast | SW_ASYNC;
      let res = if is_sc {
        self
          .inner
          .state
          .st
          .compare_exchange(fast, next, Ordering::SeqCst, Ordering::Acquire)
      } else {
        self
          .inner
          .state
          .st
          .compare_exchange(fast, next, Ordering::Release, Ordering::Acquire)
      };
      if res.is_ok() {
        if !self.inner.state.local {
          if self.inner.state.sc {
            barrier::sc_fence_after_rmw();
          } else {
            barrier::heavy_barrier();
          }
        }
        return true;
      }
    }
    // SAFETY: forwarded from this method's contract.
    if unsafe { self.reg_async(&(), waker) } {
      self.park_edge();
      true
    } else {
      false
    }
  }

  unsafe fn cancel_async(&self, _node: &()) -> bool {
    // A waker already consumed this registration: `wake_one` took the handle
    // out of the slot and published the cleared kind bits together with
    // `SW_WOKEN_BIT` before waking, so there is no slot to empty and no state
    // to publish. Skipping the lock here is the park-dense steady state: the
    // waiter is only ever cancelled after it was woken.
    let st = self.inner.state.st.load(Ordering::Acquire);
    if (st & SW_WOKEN_BIT) != 0 && (st & (SW_LOCK_BIT | SW_KIND_MASK | SW_CLOSED_BIT)) == 0 {
      return true;
    }
    let prev = self.lock_state();
    // SAFETY: `SW_LOCK_BIT` held exclusively.
    let old = unsafe { (*self.inner.wake.waker.get()).take() };
    let next = prev & !SW_KIND_MASK;
    self.unlock_state(next);
    drop(old);
    (prev & SW_KIND_MASK) == SW_EMPTY && (prev & SW_CLOSED_BIT) == 0
  }

  type BlockSlot = ();

  #[inline]
  fn new_block_slot() {}

  #[inline]
  unsafe fn reg_blocking(&self, _slot: &()) -> bool {
    self.reg_blocking_impl()
  }

  #[inline]
  unsafe fn park_blocking(&self, _slot: &(), timeout: Option<Duration>) {
    self.park_blocking_impl(timeout);
  }

  #[inline]
  unsafe fn finish_blocking(&self, _slot: &()) -> bool {
    self.finish_blocking_impl()
  }

  const TRACK_WAITER: bool = true;
  const HAS_MULTI_WAITER: bool = false;

  #[inline]
  fn sc(&self) -> bool {
    self.inner.state.sc
  }

  #[inline]
  fn set_sc(&mut self, sc: bool) {
    self.inner.state.sc = sc;
  }

  #[inline]
  fn local(&self) -> bool {
    self.inner.state.local
  }

  #[inline]
  fn set_local(&mut self, local: bool) {
    self.inner.state.local = local;
  }

  #[inline]
  fn has_waiter(&self) -> bool {
    probe_has_waiter(
      &self.inner.state.st,
      self.inner.state.local,
      self.inner.state.sc,
      SW_WAIT_MASK,
    )
  }

  #[inline]
  fn wake_one(&self) -> Option<bool> {
    let fast = self.inner.state.st.load(Ordering::Acquire);
    if (fast & SW_WAIT_MASK) == 0 {
      return None;
    }
    self.wake_one_with(fast)
  }

  #[inline]
  fn try_wake_one(&self) -> Option<bool> {
    self.try_wake_one_pub().0
  }

  #[inline]
  fn try_wake_many(&self, cnt: usize) {
    let _ = self.try_wake_many_pub(cnt);
  }

  #[inline]
  fn try_wake_one_after_rmw(&self) -> Option<bool> {
    self.try_wake_one_after_rmw_pub().0
  }

  #[inline]
  fn try_wake_many_after_rmw(&self, cnt: usize) {
    let _ = self.try_wake_many_after_rmw_pub(cnt);
  }

  #[inline]
  fn mark_rx_closed(&self) {
    let prev = self.lock_state();
    self.unlock_state(prev | SW_RX_CLOSED_BIT);
  }

  #[inline]
  fn is_rx_closed(&self) -> bool {
    (self.inner.state.st.load(Ordering::Acquire) & SW_RX_CLOSED_BIT) != 0
  }

  #[inline]
  fn try_wake_one_pub(&self) -> (Option<bool>, bool) {
    self.probe_wake_pub(false)
  }

  #[inline]
  fn try_wake_one_after_rmw_pub(&self) -> (Option<bool>, bool) {
    self.probe_wake_pub(true)
  }

  #[inline]
  fn try_wake_many_pub(&self, _cnt: usize) -> bool {
    self.try_wake_one_pub().1
  }

  #[inline]
  fn try_wake_many_after_rmw_pub(&self, _cnt: usize) -> bool {
    self.try_wake_one_after_rmw_pub().1
  }

  /// A single-waiter registry needs one wake whatever the batch size.
  #[inline]
  fn wake_many(&self, _cnt: usize) {
    let _ = self.wake_one();
  }

  fn add_sel(&self, sel: SelHandle) -> bool {
    let prev = self.lock_state();
    // SAFETY: `SW_LOCK_BIT` held exclusively.
    let conflicting = unsafe { (*self.inner.wake.sel.get()).is_some() };
    if conflicting {
      // A single-waiter end serves exactly one selector, so even the same
      // selector registering twice is rejected instead of replacing its slot.
      self.unlock_state(prev);
      return false;
    }
    // SAFETY: `SW_LOCK_BIT` held exclusively.
    let old = unsafe { (*self.inner.wake.sel.get()).replace(sel) };
    // The selector stays invisible to senders until it arms itself.
    self.unlock_state(prev & !SW_SEL_BIT);
    drop(old);
    true
  }

  fn remove_sel(&self, state_ptr: *const SelState) {
    let prev = self.lock_state();
    // SAFETY: `SW_LOCK_BIT` held exclusively.
    let old = unsafe {
      let slot = &mut *self.inner.wake.sel.get();
      if slot.as_ref().is_some_and(|s| s.state_ptr() == state_ptr) {
        slot.take()
      } else {
        None
      }
    };
    let next = prev & !SW_SEL_BIT;
    self.unlock_state(next);
    drop(old);
  }

  fn arm_sel(&self) {
    let prev = self.lock_state();
    // SAFETY: `SW_LOCK_BIT` held exclusively.
    let bound = unsafe { (*self.inner.wake.sel.get()).is_some() };
    if bound {
      self.publish_state(prev | SW_SEL_BIT);
    } else {
      self.unlock_state(prev);
    }
  }

  fn disarm_sel(&self) {
    let prev = self.lock_state();
    self.unlock_state(prev & !SW_SEL_BIT);
  }

  fn close(&self) {
    let prev = self.lock_state();
    let kind = prev & SW_KIND_MASK;
    // Only take `waker` while an async registration actually owns the slot so
    // lockless fast-path writes while `kind == SW_EMPTY` stay data-race free.
    let waker = if kind == SW_ASYNC {
      // SAFETY: `SW_LOCK_BIT` held exclusively and `kind == SW_ASYNC`.
      unsafe { (*self.inner.wake.waker.get()).take() }
    } else {
      None
    };
    // SAFETY: `SW_LOCK_BIT` held exclusively.
    let sel = unsafe { (*self.inner.wake.sel.get()).clone() };
    #[cfg(feature = "rt")]
    let ui_wake = if (prev & SW_UI_BIT) != 0 {
      // SAFETY: `SW_LOCK_BIT` held exclusively.
      unsafe {
        (*self.inner.wake.ui_hook.get())
          .as_deref()
          .and_then(UiWakeHook::try_take_wake)
      }
    } else {
      None
    };
    let need_wake =
      kind == SW_FUTEX && self.inner.wake.futex.swap(FUTEX_DONE, Ordering::AcqRel) == FUTEX_PARKED;
    let next = (prev & !SW_KIND_MASK) | SW_CLOSED_BIT;
    self.unlock_state(next);

    if need_wake {
      park::wake_all(&self.inner.wake.futex);
    }
    if let Some(w) = waker {
      w.wake();
    }
    if let Some(s) = sel {
      s.notify_sc(self.sc());
    }
    #[cfg(feature = "rt")]
    if let Some(adapter) = ui_wake {
      adapter.wake_ui();
    }
  }

  #[inline]
  fn is_closed(&self) -> bool {
    (self.inner.state.st.load(Ordering::Acquire) & SW_CLOSED_BIT) != 0
  }

  #[cfg(feature = "rt")]
  fn set_ui_hook(&self, hook: UiWakeHook) {
    // Box outside `SW_LOCK_BIT` so heap allocation never happens under the spinlock.
    let boxed = Box::new(hook);
    let prev = self.lock_state();
    // SAFETY: `SW_LOCK_BIT` held exclusively.
    let old = unsafe { (*self.inner.wake.ui_hook.get()).replace(boxed) };
    self.unlock_state(prev | SW_UI_BIT);
    drop(old);
  }

  #[cfg(feature = "rt")]
  #[inline]
  fn reset_ui(&self) {
    if (self.inner.state.st.load(Ordering::Relaxed) & SW_UI_BIT) == 0 {
      return;
    }
    let prev = self.lock_state();
    // SAFETY: `SW_LOCK_BIT` held exclusively.
    if let Some(hook) = unsafe { (*self.inner.wake.ui_hook.get()).as_deref() } {
      hook.reset_idle();
    }
    self.unlock_state(prev);
  }
}
