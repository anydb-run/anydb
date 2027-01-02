//! Shared `fearless_simd` dispatch helper.

use fearless_simd::Level;

/// Returns the active SIMD dispatch level (`Level::baseline()` under `no_std`).
#[inline(always)]
pub(crate) fn simd_level() -> Level {
  Level::try_detect().unwrap_or_else(Level::baseline)
}
