//! Shared `#![no_std]` Unicode combining diacritical mark ranges.

#![no_std]

/// Sorted inclusive code point ranges of base combining diacritical marks.
pub const COMBINING_DIACRITICAL_RANGES: &[(u32, u32)] = &[
  (0x0300, 0x036F),
  (0x1AB0, 0x1AFF),
  (0x1DC0, 0x1DFF),
  (0x20D0, 0x20FF),
  (0xFE20, 0xFE2F),
];

/// Returns `true` when `ch` is a base combining diacritical mark.
#[inline]
pub const fn is_combining_diacritical(ch: char) -> bool {
  let cp = ch as u32;
  let mut idx = 0;
  while idx < COMBINING_DIACRITICAL_RANGES.len() {
    let (lo, hi) = COMBINING_DIACRITICAL_RANGES[idx];
    if cp < lo {
      return false;
    }
    if cp <= hi {
      return true;
    }
    idx += 1;
  }
  false
}
