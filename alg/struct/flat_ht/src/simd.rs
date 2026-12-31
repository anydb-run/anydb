//! Safe portable SIMD control-byte group matching powered by `fearless_simd`.

use fearless_simd::{Level, Simd, SimdBase, SimdMask, dispatch, u8x16};

/// Control byte value marking an empty SwissTable slot.
pub(crate) const EMPTY_CTRL: u8 = 0x80;

/// Extracts the 7-bit fingerprint stored inside a control byte (`0x00..=0x7F`).
#[inline(always)]
pub(crate) const fn h2(hash: u64) -> u8 {
  ((hash >> 57) as u8) & 0x7F
}

/// Returns the active `fearless_simd` dispatch level.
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

/// Scalar reference match for parity checks and benchmarks.
#[doc(hidden)]
#[inline]
pub fn match_byte_scalar(group: &[u8; 16], needle: u8) -> u16 {
  let mut mask = 0u16;
  for (i, &b) in group.iter().enumerate() {
    if b == needle {
      mask |= 1u16 << i;
    }
  }
  mask
}

#[inline(always)]
fn match_byte_impl<S: Simd>(simd: S, group: &[u8; 16], needle: u8) -> u16 {
  let v = u8x16::load_array_ref(simd, group);
  let target = u8x16::splat(simd, needle);
  v.simd_eq(target).to_bitmask() as u16
}

/// Returns a 16-bit mask with bit `i` set wherever `group[i] == needle`.
#[inline(always)]
pub fn match_byte(group: &[u8; 16], needle: u8) -> u16 {
  let level = simd_level();
  dispatch!(level, simd => match_byte_impl(simd, group, needle))
}

/// Returns a 16-bit mask marking empty slots in one SwissTable control group.
#[inline(always)]
pub(crate) fn match_empty(group: &[u8; 16]) -> u16 {
  match_byte(group, EMPTY_CTRL)
}
