//! Hardware-accelerated Castagnoli CRC32C (`0x82F63B78`) with `#![no_std]` slicing-by-8 fallback,
//! plus a compile-time IEEE 802.3 CRC32 (`0xEDB88320`) table and streaming hasher.
//!
//! Automatically dispatches to `aarch64` CRC instructions or `x86_64` SSE4.2
//! with 3-way parallel stream folding, falling back cleanly to compile-time
//! slicing-by-8 lookup tables on unsupported targets.

#![no_std]
#![deny(missing_docs)]
#![deny(unsafe_op_in_unsafe_fn)]
#![deny(unused_unsafe)]

#[cfg(feature = "std")]
extern crate std;

#[cfg(target_arch = "aarch64")]
mod aarch64;
mod ieee;
mod scalar;
#[cfg(target_arch = "x86_64")]
mod x86_64;

pub use ieee::{
  CRC32_IEEE_TABLE, Crc32IeeeHasher, IEEE_POLY, crc32_ieee, crc32_ieee_raw, crc32_ieee_table,
};
pub use scalar::{crc32c_scalar, crc32c_slicing8};

/// Computes the Castagnoli CRC32C checksum of `data`.
#[inline]
pub fn crc32c(data: &[u8]) -> u32 {
  crc32c_append(0, data)
}

/// Extends an existing CRC32C digest `crc` with additional `data` bytes.
#[inline]
pub fn crc32c_append(crc: u32, data: &[u8]) -> u32 {
  let state = !crc;
  let next = update_state(state, data);
  !next
}

const CRC32C_POLY: u32 = 0x82F6_3B78;

#[inline]
fn gf2_matrix_times(mat: &[u32; 32], mut vec: u32) -> u32 {
  let mut sum = 0_u32;
  let mut idx = 0_usize;
  while vec != 0 {
    if (vec & 1) != 0 {
      sum ^= mat[idx];
    }
    vec >>= 1;
    idx += 1;
  }
  sum
}

#[inline]
fn gf2_matrix_square(square: &mut [u32; 32], mat: &[u32; 32]) {
  for (dst, &row) in square.iter_mut().zip(mat.iter()) {
    *dst = gf2_matrix_times(mat, row);
  }
}

/// Combines two independent Castagnoli CRC32C checksums `crc1` (prefix) and `crc2`
/// (suffix of byte length `len2`) in `O(log len2)` time using GF(2) matrix squaring.
#[inline]
pub fn crc32c_combine(crc1: u32, crc2: u32, mut len2: u64) -> u32 {
  if len2 == 0 {
    return crc1;
  }
  let mut odd = [0_u32; 32];
  let mut even = [0_u32; 32];
  odd[0] = CRC32C_POLY;
  let mut row = 1_u32;
  for slot in &mut odd[1..] {
    *slot = row;
    row <<= 1;
  }
  gf2_matrix_square(&mut even, &odd);
  gf2_matrix_square(&mut odd, &even);
  let mut shifted = crc1;
  while len2 != 0 {
    gf2_matrix_square(&mut even, &odd);
    if (len2 & 1) != 0 {
      shifted = gf2_matrix_times(&even, shifted);
    }
    len2 >>= 1;
    if len2 == 0 {
      break;
    }
    gf2_matrix_square(&mut odd, &even);
    if (len2 & 1) != 0 {
      shifted = gf2_matrix_times(&odd, shifted);
    }
    len2 >>= 1;
  }
  shifted ^ crc2
}

/// Width in bytes of the little-endian CRC32C trailer used by [`seal_tagged_frame`].
pub const TAG_TRAILER_LEN: usize = 4;

/// Computes CRC32C over the prefix of `frame` and writes it into the trailing
/// [`TAG_TRAILER_LEN`] bytes in little-endian order.
///
/// Returns `false` when `frame` is shorter than the trailer.
#[inline]
pub fn seal_tagged_frame(frame: &mut [u8]) -> bool {
  let Some(body_len) = frame.len().checked_sub(TAG_TRAILER_LEN) else {
    return false;
  };
  let (body, trailer) = frame.split_at_mut(body_len);
  trailer.copy_from_slice(&crc32c(body).to_le_bytes());
  true
}

/// Verifies the trailing little-endian CRC32C tag and returns the frame body
/// without its trailer.
///
/// Returns `None` when `raw` is shorter than [`TAG_TRAILER_LEN`] or the
/// checksum does not match.
#[inline]
pub fn verify_tagged_frame(raw: &[u8]) -> Option<&[u8]> {
  let body_len = raw.len().checked_sub(TAG_TRAILER_LEN)?;
  let (body, trailer) = raw.split_at(body_len);
  let want = u32::from_le_bytes(trailer.try_into().ok()?);
  (crc32c(body) == want).then_some(body)
}

/// Zero-allocation incremental Castagnoli CRC32C hasher.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Crc32cHasher {
  state: u32,
}

impl Default for Crc32cHasher {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl Crc32cHasher {
  /// Creates a new hasher initialized to the standard CRC32C seed.
  #[inline]
  pub const fn new() -> Self {
    Self { state: u32::MAX }
  }

  /// Creates a hasher resuming from a previously finalized digest.
  #[inline]
  pub const fn from_crc(crc: u32) -> Self {
    Self { state: !crc }
  }

  /// Feeds `data` into the running CRC32C state.
  #[inline]
  pub fn update(&mut self, data: &[u8]) {
    self.state = update_state(self.state, data);
  }

  /// Returns the finalized 32-bit CRC32C digest without consuming the hasher.
  #[inline]
  pub const fn finalize(&self) -> u32 {
    !self.state
  }

  /// Resets the hasher back to its initial state.
  #[inline]
  pub const fn reset(&mut self) {
    self.state = u32::MAX;
  }
}

#[inline]
fn update_state(state: u32, data: &[u8]) -> u32 {
  if data.is_empty() {
    return state;
  }

  #[cfg(target_arch = "aarch64")]
  {
    if aarch64::has_hw_crc() {
      // SAFETY: `has_hw_crc()` confirmed the CPU supports the ARMv8 CRC extension.
      return unsafe { aarch64::crc32c_hw(state, data) };
    }
  }

  #[cfg(target_arch = "x86_64")]
  {
    if x86_64::has_hw_crc() {
      // SAFETY: `has_hw_crc()` confirmed the CPU supports SSE4.2.
      return unsafe { x86_64::crc32c_hw(state, data) };
    }
  }

  scalar::slicing8_update(state, data)
}
