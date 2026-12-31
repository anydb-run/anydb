//! Monotonic non-consuming deadline re-exports and clamping helpers.

pub use hio_trait::{DeadlineElapsed, DeadlineNs};

/// Smaller of two values, treating zero as unbounded.
#[inline]
#[must_use]
pub const fn smaller_nonzero(left: u64, right: u64) -> u64 {
  if left == 0 {
    right
  } else if right == 0 || left < right {
    left
  } else {
    right
  }
}

/// Smallest non-zero value among three bounds.
#[inline]
#[must_use]
pub const fn min_nonzero_3(first: u64, second: u64, third: u64) -> u64 {
  smaller_nonzero(smaller_nonzero(first, second), third)
}

/// Smallest non-zero value among four bounds.
#[inline]
#[must_use]
pub const fn min_nonzero_4(first: u64, second: u64, third: u64, fourth: u64) -> u64 {
  smaller_nonzero(min_nonzero_3(first, second, third), fourth)
}
