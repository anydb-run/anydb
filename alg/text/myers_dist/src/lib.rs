//! `#![no_std]` Myers 1999 bit-parallel unit-cost edit distance and Ukkonen
//! banded weighted Levenshtein distance with `fearless_simd` prefix/suffix stripping.
//!
//! Matches PostgreSQL `levenshtein` and `levenshtein_less_equal` semantics for
//! arbitrary non-negative `(ins, del, sub)` weights and distance cutoffs.

#![no_std]

#[cfg(feature = "alloc")]
extern crate alloc;

mod banded;
mod error;
mod myers;
mod simd;

#[cfg(feature = "alloc")]
pub use banded::dp_bytes_scalar;
use banded::{try_banded_dp, try_full_dp};
pub use error::Error;
#[cfg(feature = "alloc")]
use myers::myers_bytes_alloc;
use myers::{STACK_MAX_LEN, fill_char_stack, try_myers_bytes, try_myers_chars};
pub use simd::{
  common_prefix_len, common_prefix_len_scalar, common_suffix_len, common_suffix_len_scalar,
};
use simd::{strip_common_bytes, strip_common_slice, strip_common_str};

/// Non-negative operation weights for weighted Levenshtein distance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cost {
  /// Insertion cost.
  pub ins: u64,
  /// Deletion cost.
  pub del: u64,
  /// Substitution cost.
  pub sub: u64,
}

impl Cost {
  /// Standard unit-cost weights `(1, 1, 1)`.
  pub const UNIT: Self = Self {
    ins: 1,
    del: 1,
    sub: 1,
  };

  /// Creates non-negative weights from unsigned values.
  #[inline]
  pub const fn new(ins: u32, del: u32, sub: u32) -> Self {
    Self {
      ins: ins as u64,
      del: del as u64,
      sub: sub as u64,
    }
  }

  /// Validates signed weights, rejecting any negative value with [`Error::NegativeCost`].
  #[inline]
  pub const fn try_new(ins: i32, del: i32, sub: i32) -> Result<Self, Error> {
    if ins < 0 || del < 0 || sub < 0 {
      return Err(Error::NegativeCost);
    }
    Ok(Self {
      ins: ins as u64,
      del: del as u64,
      sub: sub as u64,
    })
  }

  /// Returns `true` when all three weights equal `1`.
  #[inline]
  pub const fn is_unit(self) -> bool {
    self.ins == 1 && self.del == 1 && self.sub == 1
  }
}

/// Computes exact unit-cost `(1, 1, 1)` byte edit distance.
///
/// Uses stack buffers for stripped shorter inputs up to 256 bytes and allocates
/// only for longer inputs.
#[cfg(feature = "alloc")]
#[inline]
pub fn edit_bytes(left: &[u8], right: &[u8]) -> usize {
  let (left, right) = strip_common_bytes(left, right);
  myers_bytes_alloc(left, right)
}

/// Computes exact unit-cost `(1, 1, 1)` byte edit distance.
///
/// Returns [`Error::InputTooLong`] if the stripped shorter slice exceeds 256 bytes
/// and the `alloc` feature is disabled.
#[inline]
pub fn try_edit_bytes(left: &[u8], right: &[u8]) -> Result<usize, Error> {
  let (left, right) = strip_common_bytes(left, right);
  try_myers_bytes(left, right)
}

/// Computes exact unit-cost `(1, 1, 1)` edit distance over Unicode scalar slices.
///
/// Returns [`Error::InputTooLong`] if the stripped shorter slice exceeds 256 chars
/// and the `alloc` feature is disabled.
#[inline]
pub fn try_edit_chars(left: &[char], right: &[char]) -> Result<usize, Error> {
  let (left, right) = strip_common_slice(left, right);
  try_myers_chars(left, right)
}

/// Runs a closure on decoded `char` slices for already-stripped UTF-8 strings,
/// using stack buffers up to 256 chars per side before falling back to `alloc`.
#[inline]
fn with_str_chars<R>(
  left: &str,
  right: &str,
  f: impl FnOnce(&[char], &[char]) -> Result<R, Error>,
) -> Result<R, Error> {
  let mut left_buf = ['\0'; STACK_MAX_LEN];
  let mut right_buf = ['\0'; STACK_MAX_LEN];
  if let (Some(l_len), Some(r_len)) = (
    fill_char_stack(left, &mut left_buf),
    fill_char_stack(right, &mut right_buf),
  ) {
    return f(&left_buf[..l_len], &right_buf[..r_len]);
  }
  #[cfg(feature = "alloc")]
  {
    let l_vec = myers::collect_chars(left);
    let r_vec = myers::collect_chars(right);
    f(&l_vec, &r_vec)
  }
  #[cfg(not(feature = "alloc"))]
  {
    Err(Error::InputTooLong)
  }
}

/// Computes exact unit-cost `(1, 1, 1)` edit distance between UTF-8 strings.
///
/// Strips shared UTF-8 prefix and suffix with SIMD on char boundaries, then uses
/// the byte fast path when the remaining slices are both ASCII.
#[inline]
pub fn try_edit_str(left: &str, right: &str) -> Result<usize, Error> {
  let (left, right) = strip_common_str(left, right);
  if left.is_empty() {
    return Ok(right.chars().count());
  }
  if right.is_empty() {
    return Ok(left.chars().count());
  }
  if left.is_ascii() && right.is_ascii() {
    return try_myers_bytes(left.as_bytes(), right.as_bytes());
  }
  with_str_chars(left, right, try_myers_chars)
}

/// Computes exact weighted Levenshtein distance between byte slices.
#[inline]
pub fn try_distance_bytes(left: &[u8], right: &[u8], cost: Cost) -> Result<u64, Error> {
  let (left, right) = strip_common_bytes(left, right);
  if cost.is_unit() {
    return try_myers_bytes(left, right).map(|d| d as u64);
  }
  try_full_dp(left, right, cost)
}

/// Computes `min(distance, max_d + 1)` between byte slices.
#[inline]
pub fn try_distance_bytes_less_equal(
  left: &[u8],
  right: &[u8],
  cost: Cost,
  max_d: u64,
) -> Result<u64, Error> {
  let (left, right) = strip_common_bytes(left, right);
  if cost.is_unit() {
    let diff = left.len().abs_diff(right.len()) as u64;
    if diff > max_d {
      return max_d.checked_add(1).ok_or(Error::Overflow);
    }
    let d = if max_d <= 8 && left.len().min(right.len()) > 64 {
      try_banded_dp(left, right, cost, max_d)?
    } else {
      try_myers_bytes(left, right)? as u64
    };
    return if d > max_d {
      max_d.checked_add(1).ok_or(Error::Overflow)
    } else {
      Ok(d)
    };
  }
  try_banded_dp(left, right, cost, max_d)
}

/// Computes exact weighted Levenshtein distance between Unicode scalar slices.
#[inline]
pub fn try_distance_chars(left: &[char], right: &[char], cost: Cost) -> Result<u64, Error> {
  let (left, right) = strip_common_slice(left, right);
  if cost.is_unit() {
    return try_myers_chars(left, right).map(|d| d as u64);
  }
  try_full_dp(left, right, cost)
}

/// Computes `min(distance, max_d + 1)` between Unicode scalar slices.
#[inline]
pub fn try_distance_chars_less_equal(
  left: &[char],
  right: &[char],
  cost: Cost,
  max_d: u64,
) -> Result<u64, Error> {
  let (left, right) = strip_common_slice(left, right);
  if cost.is_unit() {
    let diff = left.len().abs_diff(right.len()) as u64;
    if diff > max_d {
      return max_d.checked_add(1).ok_or(Error::Overflow);
    }
    let d = if max_d <= 8 && left.len().min(right.len()) > 64 {
      try_banded_dp(left, right, cost, max_d)?
    } else {
      try_myers_chars(left, right)? as u64
    };
    return if d > max_d {
      max_d.checked_add(1).ok_or(Error::Overflow)
    } else {
      Ok(d)
    };
  }
  try_banded_dp(left, right, cost, max_d)
}

/// Computes exact weighted Levenshtein distance between UTF-8 strings.
///
/// Matches PostgreSQL `levenshtein` semantics for all non-negative weights.
#[inline]
pub fn try_distance_str(left: &str, right: &str, cost: Cost) -> Result<u64, Error> {
  let (left, right) = strip_common_str(left, right);
  if left.is_empty() {
    return (right.chars().count() as u64)
      .checked_mul(cost.ins)
      .ok_or(Error::Overflow);
  }
  if right.is_empty() {
    return (left.chars().count() as u64)
      .checked_mul(cost.del)
      .ok_or(Error::Overflow);
  }
  if left.is_ascii() && right.is_ascii() {
    if cost.is_unit() {
      return try_myers_bytes(left.as_bytes(), right.as_bytes()).map(|d| d as u64);
    }
    return try_full_dp(left.as_bytes(), right.as_bytes(), cost);
  }
  if cost.is_unit() {
    return with_str_chars(left, right, |l, r| try_myers_chars(l, r).map(|d| d as u64));
  }
  with_str_chars(left, right, |l, r| try_full_dp(l, r, cost))
}

/// Computes `min(distance, max_d + 1)` between UTF-8 strings.
///
/// Matches PostgreSQL `levenshtein_less_equal` semantics for all non-negative weights.
#[inline]
pub fn try_distance_str_less_equal(
  left: &str,
  right: &str,
  cost: Cost,
  max_d: u64,
) -> Result<u64, Error> {
  let (left, right) = strip_common_str(left, right);
  if left.is_empty() {
    let val = (right.chars().count() as u64).checked_mul(cost.ins);
    return match val {
      Some(v) if v <= max_d => Ok(v),
      _ => max_d.checked_add(1).ok_or(Error::Overflow),
    };
  }
  if right.is_empty() {
    let val = (left.chars().count() as u64).checked_mul(cost.del);
    return match val {
      Some(v) if v <= max_d => Ok(v),
      _ => max_d.checked_add(1).ok_or(Error::Overflow),
    };
  }
  if left.is_ascii() && right.is_ascii() {
    if cost.is_unit() {
      let diff = left.len().abs_diff(right.len()) as u64;
      if diff > max_d {
        return max_d.checked_add(1).ok_or(Error::Overflow);
      }
      let d = if max_d <= 8 && left.len().min(right.len()) > 64 {
        try_banded_dp(left.as_bytes(), right.as_bytes(), cost, max_d)?
      } else {
        try_myers_bytes(left.as_bytes(), right.as_bytes())? as u64
      };
      return if d > max_d {
        max_d.checked_add(1).ok_or(Error::Overflow)
      } else {
        Ok(d)
      };
    }
    return try_banded_dp(left.as_bytes(), right.as_bytes(), cost, max_d);
  }
  if cost.is_unit() {
    return with_str_chars(left, right, |l, r| {
      let diff = l.len().abs_diff(r.len()) as u64;
      if diff > max_d {
        return max_d.checked_add(1).ok_or(Error::Overflow);
      }
      let d = if max_d <= 8 && l.len().min(r.len()) > 64 {
        try_banded_dp(l, r, cost, max_d)?
      } else {
        try_myers_chars(l, r)? as u64
      };
      if d > max_d {
        max_d.checked_add(1).ok_or(Error::Overflow)
      } else {
        Ok(d)
      }
    });
  }
  with_str_chars(left, right, |l, r| try_banded_dp(l, r, cost, max_d))
}
