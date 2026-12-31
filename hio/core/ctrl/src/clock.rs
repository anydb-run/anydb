//! Single-core monotonic nanosecond clock implementation.
//!
//! The `Clock` trait and the deterministic `MockClock` live in `hio_trait`, so
//! every control crate and runtime layer shares one clock contract.

#[cfg(feature = "rt")]
use std::time::Instant;

pub use hio_trait::{Clock, MockClock};

/// Current monotonic instant projected from the active `hio_exec` nanosecond clock.
///
/// Delegates to the executor's single monotonic anchor so every crate observes
/// the same timeline and base. Outside an executor this falls back to
/// `Instant::now()`.
#[cfg(feature = "rt")]
#[inline]
pub fn now_instant() -> Instant {
  hio_exec::now_instant()
}

/// Clock backed by the active `hio_exec` single-core monotonic timeline.
#[cfg(feature = "rt")]
#[derive(Debug, Clone, Copy, Default)]
pub struct ExecClock;

#[cfg(feature = "rt")]
impl Clock for ExecClock {
  #[inline]
  fn now_ns(&self) -> u64 {
    hio_exec::now_ns()
  }
}
