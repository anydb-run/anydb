//! Cooperative time-slice preemption state and checks.

#[cfg(feature = "std")]
use core::time::Duration;
use core::{
  cell::Cell,
  future::Future,
  marker::PhantomData,
  pin::Pin,
  task::{Context, Poll, Waker},
};
#[cfg(feature = "std")]
use std::time::Instant;

use crate::{
  task::{FLAG_YIELD_FIFO, current_polled_task, slot_flag_get, slot_flag_set},
  tls,
  waker::local_waker_hdr,
};

/// Default wall-clock cooperative time slice in nanoseconds (500 microseconds).
pub const DEFAULT_PREEMPT_SLICE_NS: u64 = 500_000;

/// Number of cheap counter decrements skipped before sampling the host clock.
const SAMPLE_STRIDE: u8 = 15;

/// Anchor that maps an `Instant` deadline onto the scheduler timeline.
///
/// Only the host has a monotonic `Instant`; a bare target names no such type,
/// so the parameter degenerates to `()` there and the cooperative slice falls
/// back to a poll count.
#[cfg(feature = "std")]
pub(crate) type ClockAnchor = Option<(Instant, u64)>;

/// Bare counterpart of [`ClockAnchor`]: no host instant exists.
#[cfg(not(feature = "std"))]
pub(crate) type ClockAnchor = ();

/// Monotonic reading of one cooperative slice on the current platform.
#[cfg(feature = "std")]
type Mono = Instant;
/// A bare target has no monotonic clock in `core`; the reading is unused.
#[cfg(not(feature = "std"))]
type Mono = u64;

/// Core-local cooperative time-slice preemption state.
pub(crate) struct PreemptState {
  /// Configured slice length in nanoseconds.
  slice_ns: Cell<u64>,
  /// Deadline of the active slice, unused on a bare target.
  deadline: Cell<Option<Mono>>,
  /// Set once the active slice expired.
  overdue: Cell<bool>,
  /// Set when the current task asked to yield.
  yielded: Cell<bool>,
  /// Cheap counter decrements left before the next expiry check.
  sample_rem: Cell<u8>,
}

impl PreemptState {
  /// Creates the state with the default slice.
  pub(crate) const fn new() -> Self {
    Self {
      slice_ns: Cell::new(DEFAULT_PREEMPT_SLICE_NS),
      deadline: Cell::new(None),
      overdue: Cell::new(false),
      yielded: Cell::new(false),
      // A bare target counts polls rather than reading a clock.
      sample_rem: Cell::new(if cfg!(feature = "std") {
        0
      } else {
        SAMPLE_STRIDE
      }),
    }
  }

  /// Configured slice duration in nanoseconds.
  #[inline]
  pub(crate) fn slice_ns(&self) -> u64 {
    self.slice_ns.get()
  }

  /// Arms a fresh time slice from the host monotonic clock when none is active.
  #[inline]
  pub(crate) fn ensure_armed(&self) {
    self.yielded.set(false);
    let slice_ns = self.slice_ns.get();
    if slice_ns == 0 {
      mark_zero_slice(self);
      return;
    }
    if self.deadline.get().is_none() || self.overdue.get() {
      self.overdue.set(false);
      self.deadline.set(mono_deadline(slice_ns));
    }
  }

  /// Checks and resets preemption triggers after a polled task returns,
  /// returning `true` if the round should yield back to I/O / WFQ selection.
  #[inline]
  pub(crate) fn take_trigger(&self) -> bool {
    let triggered = self.yielded.replace(false) || self.overdue.get();
    if triggered {
      let slice_ns = self.slice_ns.get();
      self.overdue.set(slice_ns == 0);
      self.deadline.set(None);
    }
    triggered
  }
}

/// Deadline of a slice armed now, in the platform monotonic reading.
///
/// A host `Instant` overflows below the representable range of
/// `Duration::from_nanos(u64::MAX)` on several platforms, so an overflowing
/// slice reports no deadline instead of panicking.
#[cfg(feature = "std")]
#[inline]
fn mono_deadline(ns: u64) -> Option<Mono> {
  Instant::now().checked_add(Duration::from_nanos(ns))
}

/// Bare targets do not track a monotonic deadline.
#[cfg(not(feature = "std"))]
#[inline]
fn mono_deadline(_ns: u64) -> Option<Mono> {
  Some(0)
}

/// Sets the cooperative time slice duration in nanoseconds for future checks on
/// the current core thread.
///
/// Passing `0` requests preemption on every check. Restoring a non-zero slice
/// always clears the explicit-expiry flag, even when no deadline is armed yet,
/// so the very next check no longer reports an expansion that was already
/// withdrawn.
#[inline]
pub fn set_preempt_slice_ns(ns: u64) {
  let _ = tls::with_state(|state| {
    let st = state.preempt();
    st.slice_ns.set(ns);
    st.sample_rem.set(0);
    st.overdue.set(ns == 0);
    if ns == 0 {
      // A zero slice is driven purely by `overdue`; dropping the stale deadline
      // keeps the state readable and forces a fresh arm after restoring a slice.
      st.deadline.set(None);
    } else if st.deadline.get().is_some() {
      st.deadline.set(mono_deadline(ns));
    }
  });
}

/// Returns the cooperative time slice configured for the current core thread in nanoseconds.
#[inline]
pub fn preempt_slice_ns() -> u64 {
  tls::with_state(|state| state.preempt().slice_ns()).unwrap_or(DEFAULT_PREEMPT_SLICE_NS)
}

/// Forces a zero slice to report preemption on the very next check.
///
/// The deadline is cleared so a later non-zero slice re-arms from a fresh
/// reading instead of inheriting a stale one.
#[inline]
fn mark_zero_slice(st: &PreemptState) {
  st.deadline.set(None);
  st.overdue.set(true);
  st.sample_rem.set(0);
}

/// Arms the core time slice using a cached clock anchor and current tick timestamp
/// when available, avoiding an extra monotonic clock read in `block_on`.
#[inline]
pub(crate) fn preempt_arm_from_anchor(anchor: ClockAnchor, now_ns: u64) {
  let _ = tls::with_state(|state| {
    let st = state.preempt();
    st.yielded.set(false);
    let slice_ns = st.slice_ns.get();
    if slice_ns == 0 {
      mark_zero_slice(st);
      return;
    }
    st.overdue.set(false);
    #[cfg(feature = "std")]
    {
      // Both the anchor offset and the slice length may overflow the host
      // `Instant`; an overflowing arm then means "never due".
      let deadline = match anchor {
        Some((origin, anchor_ns)) => {
          origin.checked_add(Duration::from_nanos(now_ns.saturating_sub(anchor_ns)))
        }
        None => Some(Instant::now()),
      }
      .and_then(|now| now.checked_add(Duration::from_nanos(slice_ns)));
      st.deadline.set(deadline);
    }
    #[cfg(not(feature = "std"))]
    {
      // No host instant exists, so the slice is re-armed by the poll counter.
      let _ = (anchor, now_ns);
      st.deadline.set(None);
      st.sample_rem.set(SAMPLE_STRIDE);
    }
  });
}

/// Samples the host monotonic clock and reports whether the active slice expired.
///
/// Only called once every [`SAMPLE_STRIDE`] checks, after [`preempt_need`]
/// consumed its cheap counter decrements. A bare target has no clock, so its
/// fallback treats one check per stride of polls as the expiry.
#[inline]
fn preempt_check_clock(st: &PreemptState) -> bool {
  let slice_ns = st.slice_ns.get();
  #[cfg(feature = "std")]
  {
    let now = Instant::now();
    match st.deadline.get() {
      Some(deadline) if now >= deadline => {
        st.overdue.set(true);
        true
      }
      Some(_) => {
        st.sample_rem.set(SAMPLE_STRIDE);
        false
      }
      None => {
        // An overflowing slice never expires on its own; `None` keeps the
        // state explicit until a smaller slice re-arms it.
        st.deadline
          .set(now.checked_add(Duration::from_nanos(slice_ns)));
        st.sample_rem.set(SAMPLE_STRIDE);
        false
      }
    }
  }
  #[cfg(not(feature = "std"))]
  {
    let _ = slice_ns;
    st.overdue.set(true);
    st.sample_rem.set(SAMPLE_STRIDE);
    true
  }
}

/// Shared core of every cooperative preemption check.
///
/// An explicit expiry, either a zero slice or a previously detected overrun,
/// returns `true` before the sampling counter is touched, so `need_preempt` and
/// `maybe_yield` observe the same state on their very next call. Otherwise the
/// hot path only decrements a thread-local counter and reads the monotonic clock
/// at most once every [`SAMPLE_STRIDE`] checks.
#[inline]
fn preempt_need(st: &PreemptState) -> bool {
  if st.overdue.get() {
    return true;
  }
  if st.slice_ns.get() == 0 {
    st.overdue.set(true);
    return true;
  }
  let rem = st.sample_rem.get();
  if rem > 0 {
    st.sample_rem.set(rem - 1);
    return false;
  }
  preempt_check_clock(st)
}

/// Reports whether the current core task has exhausted its cooperative time slice.
///
/// The fast path touches only thread-local cells and samples the host monotonic
/// clock every 16 calls, costing ~1 ns per invocation with zero atomic instructions.
#[inline]
pub fn need_preempt() -> bool {
  tls::with_state(|state| preempt_need(state.preempt())).unwrap_or(false)
}

/// Returns `true` if `waker` is a no-op waker.
///
/// `core::task::Waker::noop()` promotes a `const` `RawWakerVTable` per CGU/crate,
/// so `will_wake(Waker::noop())` returns `false` across crate boundaries;
/// checking `waker.data().is_null()` identifies `Waker::noop()` reliably
/// (all real executor and test wakers carry a non-null pointer).
#[inline]
fn is_noop_waker(waker: &Waker) -> bool {
  waker.will_wake(Waker::noop()) || waker.data().is_null()
}

/// Cooperatively yields back to the core scheduler only when the active time
/// slice has expired.
#[inline]
#[must_use = "a maybe_yield future does nothing unless awaited"]
pub fn maybe_yield() -> MaybeYield {
  MaybeYield {
    yielded: false,
    _marker: PhantomData,
  }
}

/// Future returned by [`maybe_yield`].
#[derive(Debug)]
pub struct MaybeYield {
  yielded: bool,
  _marker: PhantomData<*mut ()>,
}

impl Unpin for MaybeYield {}

impl Future for MaybeYield {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let this = self.get_mut();
    if this.yielded {
      return Poll::Ready(());
    }
    // Reuse the sampled `need_preempt` path instead of reading the monotonic
    // clock on every poll: a pure CPU loop that awaits `maybe_yield` once per
    // iteration then pays one clock read per 16 iterations, and a zero slice
    // still short-circuits to a yield on the very first poll.
    let expired = tls::with_state(|state| preempt_need(state.preempt())).unwrap_or(false);
    if !expired {
      return Poll::Ready(());
    }
    // The trigger may only be consumed when the future can be re-scheduled.
    // Polling with `Waker::noop()` outside any task cannot re-schedule and must
    // leave the preemption state intact so the next real task still observes it.
    let hdr = local_waker_hdr(cx.waker()).or_else(current_polled_task);
    if hdr.is_none() && is_noop_waker(cx.waker()) {
      return Poll::Ready(());
    }
    this.yielded = true;
    let _ = tls::with_state(|state| {
      let st = state.preempt();
      st.yielded.set(true);
      st.overdue.set(false);
      st.deadline.set(None);
      st.sample_rem.set(0);
    });
    if let Some(hdr) = hdr {
      slot_flag_set(hdr, slot_flag_get(hdr) | FLAG_YIELD_FIFO);
    }
    // A root future or combinator slot has no task header to requeue, so
    // waking its own waker is the yield: the loop or combinator then polls
    // sibling or queued work before the second poll of this future reports `Ready`.
    cx.waker().wake_by_ref();
    Poll::Pending
  }
}
