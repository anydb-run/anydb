//! Sleep, timeout and interval futures.

use alloc::rc::Weak;
use core::{
  cell::{RefCell, UnsafeCell},
  error::Error,
  fmt::{Display, Formatter, Result as FmtResult},
  future::Future,
  marker::{PhantomData, PhantomPinned},
  mem::MaybeUninit,
  pin::Pin,
  ptr::{self, NonNull},
  task::{Context, Poll, Waker},
  time::Duration,
};
#[cfg(feature = "std")]
use std::{io, time::Instant};

#[cfg(not(feature = "std"))]
use hio_trait::{ErrorKind, IoError};

use super::{
  entry::sleep_until,
  wheel::{TimerNode, TimerWheel, node_refresh_waker, node_take_waker},
};
use crate::queue::{arm_current_sleep, current_ctx_now_ns};

/// Text shown when a wait outlived its deadline.
const TXT_ELAPSED: &str = "deadline has elapsed";

/// Converts a duration into nanoseconds, saturating at `u64::MAX`.
#[inline]
pub(super) fn dur_to_ns(dur: Duration) -> u64 {
  u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX)
}

/// Converts an `Instant` into the nanosecond timeline anchored at `anchor`.
#[cfg(feature = "std")]
fn instant_to_ns(instant: Instant, now_ns: u64, anchor: Option<(Instant, u64)>) -> u64 {
  let (base_instant, base_ns) = anchor.unwrap_or_else(|| (Instant::now(), now_ns));
  if instant >= base_instant {
    let delta = u64::try_from(instant.duration_since(base_instant).as_nanos()).unwrap_or(u64::MAX);
    base_ns.saturating_add(delta)
  } else {
    let delta = u64::try_from(base_instant.duration_since(instant).as_nanos()).unwrap_or(u64::MAX);
    base_ns.saturating_sub(delta)
  }
}

/// Deadline a wait arm should resolve to, before it is pinned to the wheel.
#[derive(Debug, Clone, Copy)]
pub(crate) enum SleepSpec {
  /// Relative delay in nanoseconds.
  RelNs(u64),
  /// Absolute nanosecond deadline on the wheel timeline.
  AbsNs(u64),
  /// Absolute `Instant` deadline, resolved through the context clock anchor.
  #[cfg(feature = "std")]
  AbsInstant(Instant),
}

impl SleepSpec {
  /// Resolves this spec against the current clock reading.
  #[cfg(not(feature = "std"))]
  pub(crate) fn resolve_ns(self, now_ns: u64) -> u64 {
    match self {
      Self::RelNs(delay) => now_ns.saturating_add(delay),
      Self::AbsNs(deadline) => deadline,
    }
  }

  /// Resolves this spec against the current clock reading and anchor.
  #[cfg(feature = "std")]
  pub(crate) fn resolve_ns(self, now_ns: u64, anchor: Option<(Instant, u64)>) -> u64 {
    match self {
      Self::RelNs(delay) => now_ns.saturating_add(delay),
      Self::AbsNs(deadline) => deadline,
      Self::AbsInstant(instant) => instant_to_ns(instant, now_ns, anchor),
    }
  }
}

/// Deadline accepted by the timer entry points.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Deadline {
  /// Absolute `Instant` deadline.
  #[cfg(feature = "std")]
  Instant(Instant),
  /// Absolute nanosecond deadline on the wheel timeline.
  Ns(u64),
}

#[cfg(feature = "std")]
impl From<Instant> for Deadline {
  #[inline]
  fn from(instant: Instant) -> Self {
    Self::Instant(instant)
  }
}

impl From<u64> for Deadline {
  #[inline]
  fn from(ns: u64) -> Self {
    Self::Ns(ns)
  }
}

/// Error returned by a wait that outlived its deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Elapsed(());

impl Display for Elapsed {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str(TXT_ELAPSED)
  }
}

impl Error for Elapsed {}

#[cfg(feature = "std")]
impl From<Elapsed> for io::Error {
  #[inline]
  fn from(_err: Elapsed) -> Self {
    Self::from(io::ErrorKind::TimedOut)
  }
}

#[cfg(not(feature = "std"))]
impl From<Elapsed> for IoError {
  #[inline]
  fn from(_err: Elapsed) -> Self {
    Self::new(ErrorKind::TimedOut)
  }
}

/// Future returned by [`sleep`](crate::sleep) and [`sleep_until`](crate::sleep_until).
///
/// The future embeds its [`TimerNode`], so awaiting it never allocates. The node
/// is materialized on the first poll, so a wait that is built and dropped
/// without ever being polled (the ready side of [`timeout`](crate::timeout)) only stores its
/// deadline description. A dropped future unlinks the node at once, which keeps
/// the wheel free of dangling entries.
#[must_use = "a sleep future does nothing unless awaited"]
pub struct Sleep {
  /// Node linked into the wheel while the wait is armed.
  ///
  /// Uninitialized until the first poll: [`Self::phase`] still holds a
  /// [`SleepPhase::Spec`] exactly while the slot is empty.
  node: UnsafeCell<MaybeUninit<TimerNode>>,
  /// Mutually exclusive deadline description or wheel handle.
  ///
  /// A wait carries an unresolved [`SleepSpec`] until its first poll and then
  /// only the weak wheel handle, so the two never coexist.
  phase: UnsafeCell<SleepPhase>,
  /// Keeps the future `!Send + !Sync`; the embedded node is `!Unpin`, and the
  /// marker states that explicitly.
  _marker: PhantomData<(*mut (), PhantomPinned)>,
}

/// State of one [`Sleep`] before, during and after its armed phase.
pub(crate) enum SleepPhase {
  /// Deadline not resolved yet.
  Spec(SleepSpec),
  /// Node linked into the wheel of this handle.
  Armed(SleepWheel),
  /// The wait fired, was cancelled or was never armed.
  Idle,
}

/// Handle of the context that owns one armed node.
pub(crate) struct SleepWheel {
  /// Wheel that owns the node while armed, held weakly so the sleep never keeps
  /// the context alive and can unlink itself after the context registry is gone.
  pub(crate) wheel: Weak<RefCell<TimerWheel>>,
}

impl Sleep {
  /// Creates a wait for `spec` with no deadline resolved yet.
  #[inline]
  pub(super) fn new(spec: SleepSpec) -> Self {
    Self {
      node: UnsafeCell::new(MaybeUninit::uninit()),
      phase: UnsafeCell::new(SleepPhase::Spec(spec)),
      _marker: PhantomData,
    }
  }

  /// Node this future links into the wheel, or `None` before its first poll.
  #[inline]
  pub fn node(&self) -> Option<&TimerNode> {
    // SAFETY: only a shared read of the phase slot is taken, and the owner
    // thread is the only writer of it.
    if matches!(unsafe { &*self.phase.get() }, SleepPhase::Spec(_)) {
      return None;
    }
    // SAFETY: every non-`Spec` phase was reached by materializing the node.
    Some(unsafe { (*self.node.get()).assume_init_ref() })
  }

  /// Unlinks this node from its owning wheel immediately if still armed.
  ///
  /// Composite race futures that embed `Sleep` and stay alive after returning
  /// `Poll::Ready` call this on their non-timer ready branches so the wheel
  /// releases the timer node at once rather than waiting for drop.
  #[inline]
  pub fn cancel(&self) {
    self.cancel_armed();
  }

  /// Unlinks this node from its owning wheel when still armed.
  ///
  /// A node that was never armed, or that the wheel already fired, holds no
  /// link to remove and no waker to release eagerly: an unlinked node keeps its
  /// waker inside itself and drops it with the future. The ready-timeout path
  /// therefore costs one phase test instead of a phase replace.
  #[inline]
  fn cancel_armed(&self) {
    // SAFETY: only a shared read of the phase slot is taken, and the owner
    // thread is the only writer of it.
    match unsafe { &*self.phase.get() } {
      // The node was never materialized, so it links into no wheel.
      SleepPhase::Spec(_) | SleepPhase::Idle => {}
      SleepPhase::Armed(_) => {
        // SAFETY: an armed phase means the node slot was materialized first.
        if unsafe { (*self.node.get()).assume_init_ref() }.is_armed() {
          self.cancel_armed_slow();
        }
      }
    }
  }

  /// Removes an armed node from its wheel.
  ///
  /// The cached next deadline of the wheel is refreshed before the borrow ends,
  /// so removing the earliest node alone never leaves a stale value behind.
  /// Kept out of line: only the rare armed path pays for the upgrade and the
  /// wheel borrow.
  #[cold]
  #[inline(never)]
  fn cancel_armed_slow(&self) {
    // SAFETY: `self` owns `self.phase` on this thread and replaces it once.
    let phase = unsafe { ptr::replace(self.phase.get(), SleepPhase::Idle) };
    // SAFETY: every caller of the slow path observed a non-`Spec` phase, which
    // means the node slot was materialized before the phase changed.
    let node = unsafe { NonNull::from((*self.node.get()).assume_init_ref()) };
    let old = match &phase {
      SleepPhase::Armed(handle) => {
        let wheel = handle.wheel.upgrade();
        wheel.and_then(|wheel| {
          let old = {
            let mut guard = wheel.borrow_mut();
            // SAFETY: `node` is pinned inside `self` and linked in `wheel`.
            unsafe { guard.disarm(node) }
          };
          // Drop the strong wheel handle before releasing any waker, so a
          // waker destructor dropping the owner context does not extend it.
          drop(wheel);
          old
        })
      }
      SleepPhase::Spec(_) | SleepPhase::Idle => None,
    };
    if let Some(waker) = old {
      drop(waker);
    } else {
      // SAFETY: `node` belongs to `self`; releasing any remaining waker is safe.
      drop(unsafe { node_take_waker(node) });
    }
    drop(phase);
  }
}

impl Future for Sleep {
  type Output = ();

  /// Polls this timer wait to completion.
  ///
  /// # Panics
  ///
  /// Panics on first arming when no [`crate::CoreContext`] is entered.
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    // Only shared access is taken, so no `&mut Sleep` ever aliases a wheel write
    // into the node. The first poll materializes the node inside `arm_slot`.
    let this = &*self;
    // SAFETY: only a shared read of the phase slot is taken; the owner thread
    // replaced it before returning from an earlier poll.
    match unsafe { &*this.phase.get() } {
      // A wait that fired, was cancelled or stayed unarmed is done.
      SleepPhase::Idle => Poll::Ready(()),
      SleepPhase::Armed(_) => {
        // SAFETY: an armed phase implies a materialized node slot.
        let node = unsafe { (*this.node.get()).assume_init_ref() };
        if node.is_fired() {
          return Poll::Ready(());
        }
        if node.is_armed() {
          let node = NonNull::from(node);
          // SAFETY: the node is pinned inside `Sleep` and linked, so a waker
          // refresh only swaps one `Option<Waker>` slot.
          let old = unsafe { node_refresh_waker(node, cx.waker()) };
          drop(old);
          return Poll::Pending;
        }
        arm_slot(&this.node, &this.phase, cx.waker())
      }
      SleepPhase::Spec(_) => arm_slot(&this.node, &this.phase, cx.waker()),
    }
  }
}

impl Drop for Sleep {
  #[inline]
  fn drop(&mut self) {
    // SAFETY: the owner thread exclusively reads the phase slot of its own wait.
    let phase = unsafe { &*self.phase.get() };
    if matches!(phase, SleepPhase::Spec(_)) {
      // The node was never materialized, so there is no link and no waker.
      return;
    }
    // A raw pointer is kept instead of `&mut`, because disarming re-borrows the
    // same node through its `Cell` fields and would invalidate a `&mut` tag.
    let node = self.node.get().cast::<TimerNode>();
    // SAFETY: every non-`Spec` phase was reached by materializing the node.
    if unsafe { (*node).is_armed() } {
      self.cancel_armed_slow();
    }
    // SAFETY: the node is initialized and now unlinked, so dropping it in place
    // releases only its waker slot.
    unsafe { ptr::drop_in_place(node) };
  }
}

/// Resolves the deadline of the wait and links its node into the entered wheel.
///
/// A deadline that already passed leaves the node fired and unlinked, which
/// makes the wait complete immediately.
#[inline]
fn arm_slot(
  slot: &UnsafeCell<MaybeUninit<TimerNode>>,
  phase: &UnsafeCell<SleepPhase>,
  waker: &Waker,
) -> Poll<()> {
  if arm_current_sleep(slot, phase, waker) {
    Poll::Pending
  } else {
    Poll::Ready(())
  }
}

/// Future returned by [`timeout`](crate::timeout) and [`timeout_at`](crate::timeout_at).
///
/// The inner future is polled first, so a ready future completes without ever
/// arming the sleep side or allocating.
#[must_use = "a timeout future does nothing unless awaited"]
pub struct Timeout<F> {
  /// Future that must finish before the deadline.
  pub(super) fut: F,
  /// Deadline side of the race.
  pub(super) sleep: Sleep,
}

impl<F> Timeout<F> {
  /// Borrows the inner future.
  #[inline]
  pub fn get_ref(&self) -> &F {
    &self.fut
  }

  /// Mutably borrows the inner future.
  #[inline]
  pub fn get_mut(&mut self) -> &mut F {
    &mut self.fut
  }

  /// Consumes the timeout and returns the inner future.
  #[inline]
  pub fn into_inner(self) -> F {
    let Self { fut, sleep } = self;
    drop(sleep);
    fut
  }
}

impl<F: Future> Future for Timeout<F> {
  type Output = Result<F::Output, Elapsed>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: neither field is moved out of the pinned `Timeout`, so projecting
    // both as pinned is structural.
    let this = unsafe { self.get_unchecked_mut() };
    // SAFETY: `fut` stays in place for the whole poll, which pins it again.
    let mut fut = unsafe { Pin::new_unchecked(&mut this.fut) };
    if let Poll::Ready(val) = fut.as_mut().poll(cx) {
      // A sleep armed by an earlier `Pending` poll must not outlive the race,
      // otherwise the wheel would keep a deadline for a finished timeout.
      this.sleep.cancel_armed();
      return Poll::Ready(Ok(val));
    }
    // SAFETY: `sleep` stays in place for the whole poll and is never moved.
    let mut sleep = unsafe { Pin::new_unchecked(&mut this.sleep) };
    match sleep.as_mut().poll(cx) {
      Poll::Ready(()) => Poll::Ready(Err(Elapsed(()))),
      Poll::Pending => Poll::Pending,
    }
  }
}

/// Periodic timer returned by [`interval`](crate::interval).
pub struct Interval {
  /// Period between two ticks, in nanoseconds, at least one.
  period_ns: u64,
  /// Next deadline, or `None` before the first tick.
  next_ns: Option<u64>,
  /// Keeps the timer `!Send + !Sync`.
  _marker: PhantomData<*mut ()>,
}

impl Interval {
  /// Creates an interval that ticks every `period`.
  ///
  /// # Panics
  ///
  /// Panics when `period` is zero, which would busy-loop the caller.
  #[track_caller]
  pub fn new(period: Duration) -> Self {
    assert!(!period.is_zero(), "interval period must not be zero");
    Self {
      period_ns: dur_to_ns(period),
      next_ns: None,
      _marker: PhantomData,
    }
  }

  /// Period between two ticks.
  #[inline]
  pub fn period(&self) -> Duration {
    Duration::from_nanos(self.period_ns)
  }

  /// Restarts the cadence from the next tick call.
  #[inline]
  pub fn reset(&mut self) {
    self.next_ns = None;
  }

  /// Waits for the next tick and returns the clock reading after it.
  ///
  /// A stalled caller skips the missed ticks instead of burst-firing them, so
  /// the cadence stays one tick per period from the current reading.
  ///
  /// # Panics
  ///
  /// Panics when no [`crate::CoreContext`] is entered.
  pub async fn tick(&mut self) -> u64 {
    let now = current_ctx_now_ns();
    let target = *self
      .next_ns
      .get_or_insert_with(|| now.saturating_add(self.period_ns));
    sleep_until(Deadline::Ns(target)).await;
    let after = current_ctx_now_ns();
    let next = target.saturating_add(self.period_ns);
    self.next_ns = Some(if next > after {
      next
    } else {
      after.saturating_add(self.period_ns)
    });
    after
  }
}
