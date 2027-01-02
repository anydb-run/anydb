//! Single-core scheduling and time contract.
//!
//! A protocol layer that needs to hand work back to the loop, read the clock or
//! register a periodic clean-up task must not name the concrete executor.
//! [`LocalSpawn`] covers the cold path of queueing one boxed task, [`Clock`]
//! gives a monotonic nanosecond reading on the same core, and [`ReclaimHook`]
//! lets an idle-time memory owner subscribe to the loop's low-frequency reclaim
//! tick, so a buffer pool or a connection table can shrink itself without
//! owning a timer.

use alloc::{boxed::Box, rc::Rc};
use core::{cell::Cell, future::Future, pin::Pin, time::Duration};

/// Handle that queues one boxed task on the owning core.
///
/// The future carries no `Send` bound: every task stays on the thread that
/// created it, so it may capture `Rc`, `RefCell` and other single-thread state.
/// Boxed futures are the cold fallback; a hot path spawns a concrete future
/// through the executor's generic entry instead.
pub trait LocalSpawn {
  /// Queues `fut` on the loop that owns this handle.
  fn spawn_boxed(&self, fut: Pin<Box<dyn Future<Output = ()>>>);
}

/// Monotonic clock read from the owning core.
///
/// Readings are non-decreasing within one clock instance and may only be
/// compared or subtracted against readings from the same clock; they must never
/// be mixed with host `std::time::Instant::now()` or treated as Unix wall time.
pub trait Clock {
  /// Nanoseconds since an arbitrary fixed origin of this clock.
  fn now_ns(&self) -> u64;
}

/// Deterministic manual clock advanced by the caller.
///
/// A reading comes from an interior-mutable cell, so a test can share one clock
/// by reference with deadline and timer helpers without taking `&mut`.
#[derive(Debug, Default)]
pub struct MockClock {
  now_ns: Cell<u64>,
}

impl MockClock {
  /// Creates a clock reading `start_ns`.
  #[inline]
  #[must_use]
  pub const fn new(start_ns: u64) -> Self {
    Self {
      now_ns: Cell::new(start_ns),
    }
  }

  /// Sets the clock reading to `now_ns`.
  #[inline]
  pub fn set(&self, now_ns: u64) {
    self.now_ns.set(now_ns);
  }

  /// Advances the clock by `delta_ns`, saturating at `u64::MAX`.
  #[inline]
  pub fn advance_ns(&self, delta_ns: u64) {
    self.now_ns.set(self.now_ns.get().saturating_add(delta_ns));
  }

  /// Advances the clock by `delta`, saturating at `u64::MAX` nanoseconds.
  #[inline]
  pub fn advance(&self, delta: Duration) {
    self.advance_ns(u64::try_from(delta.as_nanos()).unwrap_or(u64::MAX));
  }

  /// Current reading in nanoseconds.
  #[inline]
  #[must_use]
  pub fn now_ns(&self) -> u64 {
    self.now_ns.get()
  }
}

impl Clock for MockClock {
  #[inline]
  fn now_ns(&self) -> u64 {
    self.now_ns.get()
  }
}

/// Subscription to the loop's periodic idle-memory reclaim tick.
///
/// The method takes `&self` and no generic parameter, so an owner can be kept
/// as `Rc<dyn ReclaimHook>` and dispatched by one registry that outlives the
/// concrete pool type.
pub trait ReclaimHook {
  /// Offers one reclaim opportunity stamped with `now_ns`.
  ///
  /// The hook decides how much state to release; a fast tick releases nothing
  /// and simply refreshes the pressure estimate.
  fn on_reclaim(&self, now_ns: u64);

  /// Whether an idle pass currently has reclaimable memory or work.
  ///
  /// A loop arms its 1 Hz reclaim deadline only while at least one live hook
  /// reports `true` here, so an idle owner that already trimmed everything (or
  /// a weak adapter whose owner dropped) lets the loop park unbounded instead
  /// of waking at 1 Hz. The default reports `true` for hooks that do not track
  /// their own idle state.
  #[inline]
  fn has_reclaim(&self) -> bool {
    true
  }

  /// Whether the hook owner is still alive.
  ///
  /// A weak adapter whose owner already dropped returns `false` here so the
  /// registry automatically prunes the stale slot on the next reclaim sweep
  /// instead of retaining an orphaned entry. Arming 1 Hz idle wakeups is
  /// governed by [`Self::has_reclaim`] rather than liveness alone, so a live
  /// clean hook never keeps an idle loop spinning at 1 Hz. The default reports
  /// `true` for hooks that own their state directly.
  #[inline]
  fn is_alive(&self) -> bool {
    true
  }
}

impl<T: LocalSpawn + ?Sized> LocalSpawn for &T {
  #[inline]
  fn spawn_boxed(&self, fut: Pin<Box<dyn Future<Output = ()>>>) {
    T::spawn_boxed(self, fut);
  }
}

impl<T: LocalSpawn + ?Sized> LocalSpawn for Rc<T> {
  #[inline]
  fn spawn_boxed(&self, fut: Pin<Box<dyn Future<Output = ()>>>) {
    T::spawn_boxed(self, fut);
  }
}

impl<T: Clock + ?Sized> Clock for &T {
  #[inline]
  fn now_ns(&self) -> u64 {
    T::now_ns(self)
  }
}

impl<T: Clock + ?Sized> Clock for Rc<T> {
  #[inline]
  fn now_ns(&self) -> u64 {
    T::now_ns(self)
  }
}

impl<T: ReclaimHook + ?Sized> ReclaimHook for &T {
  #[inline]
  fn on_reclaim(&self, now_ns: u64) {
    T::on_reclaim(self, now_ns);
  }

  #[inline]
  fn has_reclaim(&self) -> bool {
    T::has_reclaim(self)
  }

  #[inline]
  fn is_alive(&self) -> bool {
    T::is_alive(self)
  }
}

impl<T: ReclaimHook + ?Sized> ReclaimHook for Rc<T> {
  #[inline]
  fn on_reclaim(&self, now_ns: u64) {
    T::on_reclaim(self, now_ns);
  }

  #[inline]
  fn has_reclaim(&self) -> bool {
    T::has_reclaim(self)
  }

  #[inline]
  fn is_alive(&self) -> bool {
    T::is_alive(self)
  }
}
