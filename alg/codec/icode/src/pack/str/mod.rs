//! String column with a single-pass adaptive dictionary state machine.
//!
//! Layout (`n > 0`): `[mode][body]`
//! - `RAW`: `[lengths][bytes]`
//! - `DICT`: `[k - 1][entry lengths][entry bytes][indices as byte column when k > 1]`,
//!   `k <= 256` distinct strings in first-occurrence order (deterministic).
//!
//! Starts in `Const` (zero-alloc tracking after the first string), promotes to
//! width-tiered `Dict8` / `Dict16` / `Dict48` / `DictLong` on a second distinct
//! string, and flushes to single-pass adaptive `Raw` once >256 distinct values
//! appear or early cardinality exceeds 62/64.

mod dec;
mod dict;
mod enc;

use std::slice::from_raw_parts;

pub use dec::StrDec;
pub use enc::StrEnc;

use crate::fast::load_u128_le;

pub(super) const RAW: u8 = 0;
pub(super) const DICT: u8 = 1;
pub(super) const DICT_MAX: usize = 256;
pub(super) const SLOT_INIT: usize = 64;
pub(super) const SLOT_MAX: usize = 512;
pub(super) const SLOT48_INIT: usize = 256;
pub(super) const SLOT48_MAX: usize = 2048;
pub(super) const SLOT_LONG_MAX: usize = 1024;
pub(super) const SHIFT_64: u32 = 58;
pub(super) const SHIFT_SHORT: u32 = 55;
pub(super) const SHIFT_LONG: u32 = 54;
pub(super) const MIX: u64 = 0x9E37_79B9_7F4A_7C15;
pub(super) const MUL_STEP: u64 = 0x517C_C1B7_2722_0A94;

/// 16-byte hash slot (`Dict8`, 4 slots per cache line).
/// `meta = ((id as u64) << 32) | ((len as u64) + 1)`, `0` = empty.
#[repr(C, align(16))]
#[derive(Clone, Copy, Default)]
pub(super) struct Slot16B {
  pub key: u64,
  pub meta: u64,
}

impl Slot16B {
  #[inline(always)]
  pub fn new(key: u64, n: usize, id: u8) -> Self {
    Self {
      key,
      meta: (u64::from(id) << 32) | ((n as u64) + 1),
    }
  }
}

/// 32-byte hash slot (`Dict16`: `0..=16` byte keys, 2 slots per cache line).
/// `meta = ((id as u64) << 32) | ((len as u64) + 1)`, `0` = empty.
#[repr(C, align(32))]
#[derive(Clone, Copy, Default)]
pub(super) struct Slot32B {
  pub lo: u64,
  pub hi: u64,
  pub meta: u64,
  pub _pad: u64,
}

impl Slot32B {
  #[inline(always)]
  pub fn new(lo: u64, hi: u64, n: usize, id: u8) -> Self {
    Self {
      lo,
      hi,
      meta: (u64::from(id) << 32) | ((n as u64) + 1),
      _pad: 0,
    }
  }
}

/// 16-byte hash slot (`DictLong`, arena offset + hash).
/// `meta = ((len_tag + 1) << 8) | id`, `0` = empty.
#[repr(C, align(16))]
#[derive(Clone, Copy, Default)]
pub(super) struct SlotLong {
  pub key: u64,
  pub off: u32,
  pub meta: u32,
}

impl SlotLong {
  #[inline(always)]
  pub fn new(key: u64, off: u32, n: usize, id: u8) -> Self {
    Self {
      key,
      off,
      meta: ((u32::from(len_tag(n)) + 1) << 8) | u32::from(id),
    }
  }
}

#[derive(Default, Clone, Copy, PartialEq, Eq)]
pub(super) enum EncState {
  #[default]
  Empty,
  Const,
  Dict8,
  Dict16,
  Dict48,
  DictLong,
  Raw,
}

#[inline(always)]
pub(super) fn len_tag(n: usize) -> u8 {
  if n < 255 { n as u8 } else { 255 }
}

#[inline(always)]
pub(super) fn idx8_64(word: u64, n: usize, mul: u64) -> usize {
  ((word ^ (n as u64)).wrapping_mul(mul) >> SHIFT_64) as usize
}

#[inline(always)]
pub(super) fn idx8(word: u64, n: usize, mul: u64, mask: usize) -> usize {
  if mask == SLOT_INIT - 1 {
    idx8_64(word, n, mul)
  } else {
    (((word ^ (n as u64)).wrapping_mul(mul) >> SHIFT_SHORT) as usize) & mask
  }
}

#[inline(always)]
pub(super) fn idx16_64(lo: u64, hi: u64, mul: u64) -> usize {
  (lo.wrapping_add(hi).wrapping_mul(mul) >> SHIFT_64) as usize
}

#[inline(always)]
pub(super) fn idx16(lo: u64, hi: u64, mul: u64, mask: usize) -> usize {
  if mask == SLOT_INIT - 1 {
    idx16_64(lo, hi, mul)
  } else {
    ((lo.wrapping_add(hi).wrapping_mul(mul) >> SHIFT_SHORT) as usize) & mask
  }
}

#[inline(always)]
pub(super) fn idx48_mask(h: u64, mask: usize) -> usize {
  match mask {
    255 => (h >> 56) as usize,
    511 => (h >> 55) as usize,
    1023 => (h >> 54) as usize,
    _ => ((h >> 53) as usize) & mask,
  }
}

#[inline(always)]
pub(super) fn tag48(h: u64, n: usize) -> u32 {
  ((h as u32) & !0x3F) | ((n as u32) + 1)
}

#[inline(always)]
pub(super) fn pack_slot48(h: u64, off: u32, n: usize, id: u8) -> u64 {
  debug_assert!(off <= u32::from(u16::MAX));
  (u64::from(id) << 48) | (u64::from(off as u16) << 32) | u64::from(tag48(h, n))
}

/// Reads 8 bytes at `p` as a little-endian `u64`.
///
/// # Safety
/// `p..p + 8` must be readable.
#[inline(always)]
pub(super) unsafe fn read_u64_le(p: *const u8) -> u64 {
  // SAFETY: caller upholds 8 readable bytes at `p`.
  u64::from_le(unsafe { p.cast::<u64>().read_unaligned() })
}

#[inline(always)]
pub(super) fn hash48_raw(h0: u64, h1: u64, h2: u64, mul: u64) -> u64 {
  (h0 ^ h1.rotate_left(17) ^ h2.rotate_left(33)).wrapping_mul(mul)
}

/// Computes the `Dict48` hash for any `n <= 48` key.
///
/// # Safety
/// `p..p + n` must be readable and `n <= 48`.
#[inline(always)]
pub(super) unsafe fn hash48_any(p: *const u8, n: usize) -> u64 {
  if n >= 16 {
    // SAFETY: `n >= 16` keeps `[0..16]` and `[n - 8..n]` in bounds.
    unsafe {
      hash48_raw(
        read_u64_le(p),
        read_u64_le(p.add(8)),
        read_u64_le(p.add(n - 8)),
        MIX,
      )
    }
  } else {
    // SAFETY: `n < 16`.
    let (lo, hi) = unsafe { load_u128_le(p, n) };
    hash48_raw(lo, hi, 0, MIX)
  }
}

/// Equality check for `16 <= n <= 48` reusing already-loaded hash head/tail `u64` words.
///
/// # Safety
/// Both `ap..ap + n` and `p..p + n` must be readable and `16 <= n <= 48`.
#[inline(always)]
pub(super) unsafe fn eq_16_48_hashed(
  ap: *const u8,
  p: *const u8,
  n: usize,
  h0: u64,
  h1: u64,
  h2: u64,
) -> bool {
  // SAFETY: `16 <= n <= 48` keeps `[0..16]` and `[n - 8..n]` inside `[0..n]`.
  unsafe {
    let d =
      (read_u64_le(ap) ^ h0) | (read_u64_le(ap.add(8)) ^ h1) | (read_u64_le(ap.add(n - 8)) ^ h2);
    if n <= 24 {
      d == 0
    } else if n <= 32 {
      (d | (read_u64_le(ap.add(16)) ^ read_u64_le(p.add(16)))) == 0
    } else {
      let a1 = ap.add(16).cast::<u128>().read_unaligned();
      let b1 = p.add(16).cast::<u128>().read_unaligned();
      let a2 = ap.add(n - 24).cast::<u128>().read_unaligned();
      let b2 = p.add(n - 24).cast::<u128>().read_unaligned();
      d == 0 && ((a1 ^ b1) | (a2 ^ b2)) == 0
    }
  }
}

#[inline(always)]
pub(super) fn any_hash(b: &[u8]) -> u64 {
  let n = b.len();
  if n < 16 {
    // SAFETY: `b` has `n < 16` readable bytes.
    let (lo, hi) = unsafe { load_u128_le(b.as_ptr(), n) };
    (lo ^ hi.rotate_left(17) ^ (n as u64)).wrapping_mul(MIX)
  } else if n <= 48 {
    // SAFETY: `16 <= n <= 48`.
    unsafe { hash48_any(b.as_ptr(), n) }
  } else {
    // SAFETY: `n > 48`, so `[0..8]`, `mid..mid + 8`, and `[n - 8..n]` stay in `0..n`.
    unsafe {
      let p = b.as_ptr();
      let a = read_u64_le(p);
      let m = read_u64_le(p.add((n - 8) >> 1));
      let z = read_u64_le(p.add(n - 8));
      (a ^ m.rotate_left(21) ^ z.rotate_left(42) ^ (n as u64)).wrapping_mul(MIX)
    }
  }
}

/// Equality check for two byte slices of identical length `n`.
///
/// # Safety
/// Both `ap..ap + n` and `bp..bp + n` must be readable.
#[inline(always)]
pub(super) unsafe fn eq_any(ap: *const u8, bp: *const u8, n: usize) -> bool {
  // SAFETY: caller upholds readable bounds of `n` bytes.
  unsafe {
    if n == 0 {
      true
    } else if n <= 16 {
      load_u128_le(ap, n) == load_u128_le(bp, n)
    } else if n <= 32 {
      let a0 = ap.cast::<u128>().read_unaligned();
      let b0 = bp.cast::<u128>().read_unaligned();
      let a1 = ap.add(n - 16).cast::<u128>().read_unaligned();
      let b1 = bp.add(n - 16).cast::<u128>().read_unaligned();
      ((a0 ^ b0) | (a1 ^ b1)) == 0
    } else if n <= 48 {
      let b0 = bp.cast::<u128>().read_unaligned();
      let b1 = bp.add(16).cast::<u128>().read_unaligned();
      let b2 = bp.add(n - 16).cast::<u128>().read_unaligned();
      let a0 = ap.cast::<u128>().read_unaligned();
      let a1 = ap.add(16).cast::<u128>().read_unaligned();
      let a2 = ap.add(n - 16).cast::<u128>().read_unaligned();
      ((a0 ^ b0) | (a1 ^ b1) | (a2 ^ b2)) == 0
    } else if n <= 64 {
      let a0 = ap.cast::<u128>().read_unaligned();
      let b0 = bp.cast::<u128>().read_unaligned();
      let a1 = ap.add(16).cast::<u128>().read_unaligned();
      let b1 = bp.add(16).cast::<u128>().read_unaligned();
      let a2 = ap.add(n - 32).cast::<u128>().read_unaligned();
      let b2 = bp.add(n - 32).cast::<u128>().read_unaligned();
      let a3 = ap.add(n - 16).cast::<u128>().read_unaligned();
      let b3 = bp.add(n - 16).cast::<u128>().read_unaligned();
      ((a0 ^ b0) | (a1 ^ b1) | (a2 ^ b2) | (a3 ^ b3)) == 0
    } else {
      from_raw_parts(ap, n) == from_raw_parts(bp, n)
    }
  }
}
