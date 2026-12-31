//! Auxiliary drain hook shared by the readiness loops.
//!
//! A pool owned by a loop registers a weak hook instead of arming a timer: the
//! loop drains every hook before it sleeps and again after it wakes, so an item
//! pushed on the loop thread never waits for a timeout, and an item pushed from
//! another thread rides the wake-up that arrives anyway.
//!
//! The trait lives in the dependency-free contract layer so a backend can name
//! it without pulling a platform crate. [`AuxDrain::release`] defaults to a
//! no-op, so a hook that only counts pending work implements one method.

/// Hook that drains the auxiliary work one loop turn has to handle.
pub trait AuxDrain {
  /// Drains ready auxiliary items and reports how many were handled.
  fn drain(&self) -> usize;

  /// Releases idle capacity owned by the hook.
  ///
  /// The loop calls this on a low-frequency tick. Implementations that keep no
  /// reusable buffers leave the default empty body.
  #[inline]
  fn release(&self) {}
}
