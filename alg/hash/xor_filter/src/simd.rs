//! Shared `fearless_simd` dispatch helper.

use fearless_simd::Level;

/// Returns the active SIMD dispatch level (`Level::new()` under `std`,
/// compile-time `Level::baseline()` otherwise).
#[inline(always)]
pub(crate) fn simd_level() -> Level {
  #[cfg(feature = "std")]
  {
    Level::new()
  }
  #[cfg(not(feature = "std"))]
  {
    Level::baseline()
  }
}
