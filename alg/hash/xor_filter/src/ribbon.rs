//! Ribbon filter: a compact static XOR filter with a contiguous band.
//!
//! Each key is one row of a banded linear system over GF(2). The row has a
//! `start` column and a 64-bit coefficient window; the right-hand side is a
//! `bits`-bit result derived from the key hash. Gaussian elimination is
//! incremental and banded: every row is reduced against at most one anchored
//! pivot per step, so both build and query are O(1) amortized per band word and
//! the solution touches a contiguous 64-column window.
//!
//! Storage is `ceil(slot_n * bits / 8)` bytes: about 7.1 bits per key at the
//! default 7-bit result, with a 1/128 false-positive rate. Construction solves
//! the system exactly, so there are no false negatives.

use alloc::{boxed::Box, vec};
use core::mem;

use fearless_simd::{Bytes, Select, Simd, SimdBase, dispatch, u8x16, u8x32, u64x4};

use crate::{
  Error, Result, Scratch,
  hash::{fast_range, mix64, splitmix64},
  simd::simd_level,
};

/// Columns per coefficient window.
pub const BAND_BITS: u32 = 64;
/// Default result width: 7 bits, 0.78% false positives at ~7.1 bits/key.
pub const DEFAULT_RESULT_BITS: u8 = 7;
/// Construction retries before reporting failure.
const RETRY_MAX: usize = 64;
/// Slack columns beyond the key count, so the banded system stays solvable.
const SLACK_MIN: u32 = 64;
const BIT_MASK_32: [u8; 32] = [
  1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4,
  8, 16, 32, 64, 128,
];
const SHUF_LO: [u8; 32] = [
  0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3, 3, 3, 3,
];
const SHUF_HI: [u8; 32] = [
  4, 4, 4, 4, 4, 4, 4, 4, 5, 5, 5, 5, 5, 5, 5, 5, 6, 6, 6, 6, 6, 6, 6, 6, 7, 7, 7, 7, 7, 7, 7, 7,
];
const MASK7_NIB: [u64; 16] = [
  0x0000_0000_0000,
  0x0000_0000_007F,
  0x0000_0000_3F80,
  0x0000_0000_3FFF,
  0x0000_001F_C000,
  0x0000_001F_C07F,
  0x0000_001F_FF80,
  0x0000_001F_FFFF,
  0x0000_0FE0_0000,
  0x0000_0FE0_007F,
  0x0000_0FE0_3F80,
  0x0000_0FE0_3FFF,
  0x0000_0FFF_C000,
  0x0000_0FFF_C07F,
  0x0000_0FFF_FF80,
  0x0000_0FFF_FFFF,
];

/// Returns `(start, coeff, result)` for `hash`.
///
/// Build and query call this with the same arguments, so a stored solution is
/// always evaluated at the row that produced it.
#[inline(always)]
pub(crate) fn derive(hash: u64, seed: u64, slot_n: u32, bits: u8) -> (u32, u64, u8) {
  let a = mix64(hash ^ seed);
  let b = mix64(hash.wrapping_add(seed ^ 0xD6E8_FEB8_6659_FD93));
  let c = mix64(hash.wrapping_add(seed.rotate_left(17) ^ 0xA5A5_5A5A_1234_5678));
  let window = slot_n.saturating_sub(BAND_BITS - 1).max(1);
  let start = fast_range(a, window);
  let mut coeff = b;
  if slot_n < BAND_BITS {
    let avail = slot_n - start;
    coeff &= (1u64 << avail) - 1;
  }
  let mask = if bits >= 8 { 0xFFu8 } else { (1u8 << bits) - 1 };
  let result = ((c >> (64 - bits as u32)) as u8) & mask;
  (start, coeff, result)
}

/// One key's band row: start column, coefficient window and result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RibbonProbe {
  pub start: u32,
  pub coeff: u64,
  pub result: u8,
}

/// Descriptor of a Ribbon layout, enough to derive probes from raw bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RibbonDesc {
  pub seed: u64,
  pub slot_n: u32,
  pub bits: u8,
}

impl RibbonDesc {
  /// Validates the layout parameters.
  pub fn new(seed: u64, slot_n: u32, bits: u8) -> Result<Self> {
    if slot_n == 0 || bits == 0 || bits > 8 {
      return Err(Error::InvalidLayout);
    }
    Ok(Self { seed, slot_n, bits })
  }

  /// Band row of `hash`.
  #[inline(always)]
  pub fn probe(&self, hash: u64) -> RibbonProbe {
    let (start, coeff, result) = derive(hash, self.seed, self.slot_n, self.bits);
    RibbonProbe {
      start,
      coeff,
      result,
    }
  }
}

/// An owned Ribbon filter.
#[derive(Debug, Clone)]
pub struct Ribbon {
  n: u32,
  seed: u64,
  slot_n: u32,
  bits: u8,
  data: Box<[u8]>,
}

/// A borrowed Ribbon filter over caller-owned bytes.
#[derive(Debug, Clone, Copy)]
pub struct RibbonRef<'a> {
  seed: u64,
  slot_n: u32,
  bits: u8,
  data: &'a [u8],
}

impl<'a> RibbonRef<'a> {
  /// Borrows a filter from its descriptor and raw solution bytes.
  ///
  /// An empty filter (`slot_n == 0`) requires an empty `data` slice and answers
  /// `false` to every query, matching [`Bf8Ref`](crate::Bf8Ref).
  pub fn from_parts(seed: u64, slot_n: u32, bits: u8, data: &'a [u8]) -> Result<Self> {
    if bits == 0 || bits > 8 {
      return Err(Error::InvalidLayout);
    }
    if slot_n == 0 {
      if !data.is_empty() {
        return Err(Error::LengthMismatch);
      }
      return Ok(Self {
        seed,
        slot_n: 0,
        bits,
        data,
      });
    }
    let need = (slot_n as usize)
      .checked_mul(bits as usize)
      .ok_or(Error::TooLarge)?
      .div_ceil(8);
    if data.len() != need {
      return Err(Error::LengthMismatch);
    }
    Ok(Self {
      seed,
      slot_n,
      bits,
      data,
    })
  }

  /// Returns whether `hash` is probably present.
  #[inline(always)]
  pub fn contains(&self, hash: u64) -> bool {
    if self.slot_n == 0 {
      return false;
    }
    let level = simd_level();
    if level.is_fallback() {
      return self.contains_scalar(hash);
    }
    dispatch!(level, simd => self.contains_simd(simd, hash))
  }

  #[inline(always)]
  fn contains_simd<S: Simd>(&self, simd: S, hash: u64) -> bool {
    let (start, coeff, result) = derive(hash, self.seed, self.slot_n, self.bits);
    let data = self.data;
    match self.bits {
      8 => {
        let at = start as usize;
        if let Some(win) = data
          .get(at..at + 64)
          .and_then(|s| <&[u8; 64]>::try_from(s).ok())
        {
          return dot8_simd(simd, win, coeff) == result;
        }
        dot8_scalar(data, start, coeff) == result
      }
      7 => {
        let bit_at = start as usize * 7;
        let base = bit_at >> 3;
        let shift = (bit_at & 7) as u32;
        if let Some(win) = data
          .get(base..base + 57)
          .and_then(|s| <&[u8; 57]>::try_from(s).ok())
        {
          return dot7_simd(simd, win, shift, coeff) == result;
        }
        dot_packed_scalar(data, start, 7, coeff) == result
      }
      bits => dot_packed_scalar(data, start, bits, coeff) == result,
    }
  }

  #[inline(always)]
  fn contains_scalar(&self, hash: u64) -> bool {
    let (start, coeff, result) = derive(hash, self.seed, self.slot_n, self.bits);
    if self.bits == 8 {
      return dot8_scalar(self.data, start, coeff) == result;
    }
    dot_packed_scalar(self.data, start, self.bits, coeff) == result
  }

  /// Returns whether `key` is probably present.
  #[inline(always)]
  pub fn contains_key(&self, key: &[u8]) -> bool {
    self.contains(ihash::hash64(key))
  }

  /// Batch query over pre-hashed values; writes results to the common prefix of `hash_li` and `out`.
  #[inline]
  pub fn contains_batch(&self, hash_li: &[u64], out: &mut [bool]) {
    let n = hash_li.len().min(out.len());
    if self.slot_n == 0 {
      out[..n].fill(false);
      return;
    }
    let level = simd_level();
    if level.is_fallback() {
      for (&hash, dst) in hash_li[..n].iter().zip(out[..n].iter_mut()) {
        *dst = self.contains_scalar(hash);
      }
      return;
    }
    dispatch!(level, simd => {
      for (&hash, dst) in hash_li[..n].iter().zip(out[..n].iter_mut()) {
        *dst = self.contains_simd(simd, hash);
      }
    });
  }

  /// Number of solution columns.
  #[inline(always)]
  pub fn slot_n(&self) -> u32 {
    self.slot_n
  }

  /// Result width in bits.
  #[inline(always)]
  pub fn bits(&self) -> u8 {
    self.bits
  }

  /// Layout descriptor.
  #[inline(always)]
  pub fn desc(&self) -> RibbonDesc {
    RibbonDesc {
      seed: self.seed,
      slot_n: self.slot_n,
      bits: self.bits,
    }
  }

  /// Raw solution bytes.
  #[inline(always)]
  pub fn as_bytes(&self) -> &'a [u8] {
    self.data
  }
}

impl Ribbon {
  /// Reconstructs an owned filter from its descriptor and raw solution bytes, validating layout once.
  ///
  /// For a reconstructed filter, [`Ribbon::len`] reports `slot_n` because the
  /// original key count is not stored in the descriptor.
  pub fn from_parts(seed: u64, slot_n: u32, bits: u8, data: Box<[u8]>) -> Result<Self> {
    let _ = RibbonRef::from_parts(seed, slot_n, bits, &data)?;
    Ok(Self {
      n: slot_n,
      seed,
      slot_n,
      bits,
      data,
    })
  }

  /// Builds from distinct, strictly increasing hashes at the default precision.
  pub fn from_sorted_hashes(hash_li: &[u64]) -> Result<Self> {
    Self::from_sorted_hashes_with_bits(hash_li, DEFAULT_RESULT_BITS)
  }

  /// Builds from distinct, strictly increasing hashes.
  pub fn from_sorted_hashes_with_bits(hash_li: &[u64], bits: u8) -> Result<Self> {
    if hash_li.windows(2).any(|w| w[0] >= w[1]) {
      return Err(Error::NotSorted);
    }
    Self::from_hashes_with_bits(hash_li, bits)
  }

  /// Builds from arbitrary hashes, sorting and deduplicating a copy.
  pub fn try_from_hashes(hash_li: impl AsRef<[u64]>) -> Result<Self> {
    Self::try_from_hashes_with_bits(hash_li, DEFAULT_RESULT_BITS)
  }

  /// Builds from arbitrary hashes at a chosen result width.
  pub fn try_from_hashes_with_bits(hash_li: impl AsRef<[u64]>, bits: u8) -> Result<Self> {
    let mut scratch = Scratch::new();
    Self::try_from_hashes_with(&mut scratch, hash_li, bits)
  }

  /// Builds from arbitrary hashes at a chosen result width, reusing `scratch`.
  pub fn try_from_hashes_with(
    scratch: &mut Scratch,
    hash_li: impl AsRef<[u64]>,
    bits: u8,
  ) -> Result<Self> {
    let mut buf = mem::take(&mut scratch.hash_li);
    buf.clear();
    buf.extend_from_slice(hash_li.as_ref());
    buf.sort_unstable();
    buf.dedup();
    let res = Self::build_with_scratch(scratch, &buf, bits);
    scratch.hash_li = buf;
    res
  }

  /// Builds from byte keys, hashing each with `ihash::hash64`.
  pub fn from_keys<K: AsRef<[u8]>>(key_li: &[K]) -> Result<Self> {
    let mut scratch = Scratch::new();
    Self::from_keys_with(&mut scratch, key_li, DEFAULT_RESULT_BITS)
  }

  /// Builds from byte keys at a chosen result width, reusing `scratch`.
  pub fn from_keys_with<K: AsRef<[u8]>>(
    scratch: &mut Scratch,
    key_li: &[K],
    bits: u8,
  ) -> Result<Self> {
    let mut buf = mem::take(&mut scratch.hash_li);
    buf.clear();
    buf.extend(key_li.iter().map(|key| ihash::hash64(key.as_ref())));
    buf.sort_unstable();
    buf.dedup();
    let res = Self::build_with_scratch(scratch, &buf, bits);
    scratch.hash_li = buf;
    res
  }

  /// Single-pass build from unordered hashes; duplicate rows reduce to a
  /// consistent zero row, so no sort is needed.
  pub fn from_hashes(hash_li: &[u64]) -> Result<Self> {
    Self::from_hashes_with_bits(hash_li, DEFAULT_RESULT_BITS)
  }

  /// Single-pass build from unordered hashes at a chosen result width.
  pub fn from_hashes_with_bits(hash_li: &[u64], bits: u8) -> Result<Self> {
    let mut scratch = Scratch::new();
    Self::build_with_scratch(&mut scratch, hash_li, bits)
  }

  fn build_with_scratch(scratch: &mut Scratch, hash_li: &[u64], bits: u8) -> Result<Self> {
    if bits == 0 || bits > 8 {
      return Err(Error::InvalidLayout);
    }
    let n = u32::try_from(hash_li.len()).map_err(|_| Error::TooLarge)?;
    if n == 0 {
      return Ok(Self {
        n: 0,
        seed: 0,
        slot_n: 0,
        bits,
        data: Box::new([]),
      });
    }
    let slot_n = n
      .checked_add((n >> 3).max(SLACK_MIN))
      .ok_or(Error::TooLarge)?;
    let mut rng = 1u64;
    for _ in 0..RETRY_MAX {
      let seed = splitmix64(&mut rng);
      if let Some(data) = solve_with(scratch, hash_li, seed, slot_n, bits) {
        return Ok(Self {
          n,
          seed,
          slot_n,
          bits,
          data,
        });
      }
    }
    Err(Error::BuildFailed)
  }

  /// Descriptor seed.
  #[inline(always)]
  pub fn seed(&self) -> u64 {
    self.seed
  }

  /// Number of inserted hashes.
  #[inline(always)]
  pub fn len(&self) -> usize {
    self.n as usize
  }

  /// True when no hash was inserted.
  #[inline(always)]
  pub fn is_empty(&self) -> bool {
    self.n == 0
  }

  /// Number of solution columns.
  #[inline(always)]
  pub fn slot_n(&self) -> u32 {
    self.slot_n
  }

  /// Result width in bits.
  #[inline(always)]
  pub fn bits(&self) -> u8 {
    self.bits
  }

  /// Layout descriptor.
  #[inline(always)]
  pub fn desc(&self) -> RibbonDesc {
    RibbonDesc {
      seed: self.seed,
      slot_n: self.slot_n,
      bits: self.bits,
    }
  }

  /// Raw solution bytes.
  #[inline(always)]
  pub fn as_bytes(&self) -> &[u8] {
    &self.data
  }

  /// Returns whether `hash` is probably present.
  #[inline(always)]
  pub fn contains(&self, hash: u64) -> bool {
    if self.n == 0 {
      return false;
    }
    self.as_ref().contains(hash)
  }

  /// Returns whether `key` is probably present.
  #[inline(always)]
  pub fn contains_key(&self, key: &[u8]) -> bool {
    self.contains(ihash::hash64(key))
  }

  /// Batch query over pre-hashed values; writes results to the common prefix of `hash_li` and `out`.
  #[inline]
  pub fn contains_batch(&self, hash_li: &[u64], out: &mut [bool]) {
    self.as_ref().contains_batch(hash_li, out);
  }

  /// Solution bits per inserted hash.
  #[inline]
  pub fn bits_per_key(&self) -> f64 {
    if self.n == 0 {
      return 0.0;
    }
    (self.data.len() * 8) as f64 / self.n as f64
  }

  /// Borrows the filter.
  #[inline(always)]
  pub fn as_ref(&self) -> RibbonRef<'_> {
    RibbonRef {
      seed: self.seed,
      slot_n: self.slot_n,
      bits: self.bits,
      data: &self.data,
    }
  }
}

/// Evaluates a 64-byte `bits == 8` band window with zero branches and zero `unsafe`.
#[doc(hidden)]
#[inline(always)]
pub fn dot8_simd<S: Simd>(simd: S, win: &[u8; 64], coeff: u64) -> u8 {
  let cb = coeff.to_le_bytes();
  let c16 = u8x16::load_array(
    simd,
    [
      cb[0], cb[1], cb[2], cb[3], cb[4], cb[5], cb[6], cb[7], 0, 0, 0, 0, 0, 0, 0, 0,
    ],
  );
  let c_dup = u8x32::block_splat(c16);
  let bit_mask = u8x32::load_array_ref(simd, &BIT_MASK_32);
  let zero = u8x32::splat(simd, 0);
  let m_lo = (c_dup.swizzle_dyn_within_blocks(u8x32::load_array_ref(simd, &SHUF_LO)) & bit_mask)
    .simd_eq(bit_mask);
  let m_hi = (c_dup.swizzle_dyn_within_blocks(u8x32::load_array_ref(simd, &SHUF_HI)) & bit_mask)
    .simd_eq(bit_mask);
  let (chunk_li, _) = win.as_chunks::<32>();
  let v_lo = u8x32::load_array_ref(simd, &chunk_li[0]);
  let v_hi = u8x32::load_array_ref(simd, &chunk_li[1]);
  let acc = m_lo.select(v_lo, zero) ^ m_hi.select(v_hi, zero);
  let [a, b, c, d] = u64x4::from_bytes(acc).to_array();
  let mut x = a ^ b ^ c ^ d;
  x ^= x >> 32;
  x ^= x >> 16;
  x ^= x >> 8;
  x as u8
}

/// Evaluates a 64-column `bits == 7` band window by XORing eight 56-bit groups
/// in parallel across `u64x4` lanes with zero branches and zero `unsafe`.
#[inline(always)]
fn dot7_simd<S: Simd>(simd: S, win: &[u8; 57], shift: u32, coeff: u64) -> u8 {
  let w_lo = u64x4::load_array(
    simd,
    [
      load_u64_at(win, 0),
      load_u64_at(win, 7),
      load_u64_at(win, 14),
      load_u64_at(win, 21),
    ],
  );
  let w_hi = u64x4::load_array(
    simd,
    [
      load_u64_at(win, 28),
      load_u64_at(win, 35),
      load_u64_at(win, 42),
      load_u64_at(win, 49),
    ],
  );
  let m_lo = u64x4::load_array(
    simd,
    [
      expand_mask7(coeff as u8),
      expand_mask7((coeff >> 8) as u8),
      expand_mask7((coeff >> 16) as u8),
      expand_mask7((coeff >> 24) as u8),
    ],
  ) << shift;
  let m_hi = u64x4::load_array(
    simd,
    [
      expand_mask7((coeff >> 32) as u8),
      expand_mask7((coeff >> 40) as u8),
      expand_mask7((coeff >> 48) as u8),
      expand_mask7((coeff >> 56) as u8),
    ],
  ) << shift;
  let arr = ((w_lo & m_lo) ^ (w_hi & m_hi)).to_array();
  let mut x = (arr[0] ^ arr[1] ^ arr[2] ^ arr[3]) >> shift;
  x ^= x >> 28;
  x ^= x >> 14;
  x ^= x >> 7;
  (x as u8) & 0x7F
}

#[inline(always)]
fn expand_mask7(c: u8) -> u64 {
  MASK7_NIB[(c & 0x0F) as usize] | (MASK7_NIB[(c >> 4) as usize] << 28)
}

#[inline(always)]
fn load_u64_at(win: &[u8; 57], off: usize) -> u64 {
  u64::from_le_bytes([
    win[off],
    win[off + 1],
    win[off + 2],
    win[off + 3],
    win[off + 4],
    win[off + 5],
    win[off + 6],
    win[off + 7],
  ])
}

/// Evaluates a 64-byte `bits == 8` band scalar window.
#[doc(hidden)]
#[inline(always)]
pub fn dot8_scalar(data: &[u8], start: u32, coeff: u64) -> u8 {
  let mut acc = 0u8;
  let mut rest = coeff;
  while rest != 0 {
    let col = start as usize + rest.trailing_zeros() as usize;
    if let Some(&b) = data.get(col) {
      acc ^= b;
    }
    rest &= rest - 1;
  }
  acc
}

#[inline(always)]
fn dot_packed_scalar(data: &[u8], start: u32, bits: u8, coeff: u64) -> u8 {
  let bits_n = bits as usize;
  let mut acc = 0u8;
  let mut rest = coeff;
  while rest != 0 {
    let col = start as usize + rest.trailing_zeros() as usize;
    let at = col * bits_n;
    let byte = at >> 3;
    let shift = at & 7;
    if let Some(&lo) = data.get(byte) {
      let hi = data.get(byte + 1).copied().unwrap_or(0);
      acc ^= ((u16::from(lo) | (u16::from(hi) << 8)) >> shift) as u8;
    }
    rest &= rest - 1;
  }
  acc & ((1u8 << bits) - 1)
}

/// Solves the banded system for one seed using reusable scratch vectors.
fn solve_with(
  scratch: &mut Scratch,
  hash_li: &[u64],
  seed: u64,
  slot_n: u32,
  bits: u8,
) -> Option<Box<[u8]>> {
  let col_n = slot_n as usize;
  scratch.prepare_ribbon(col_n);
  let pivot_li = &mut scratch.ribbon_pivot_li[..col_n];
  let rhs_li = &mut scratch.ribbon_rhs_li[..col_n];
  for &hash in hash_li {
    let (start, coeff, result) = derive(hash, seed, slot_n, bits);
    let mut at = start as usize;
    let mut row = coeff;
    let mut rhs = result;
    loop {
      if row == 0 {
        if rhs != 0 {
          return None;
        }
        break;
      }
      let k = row.trailing_zeros() as usize;
      let p = at + k;
      if p >= col_n {
        return None;
      }
      // SAFETY: `p < col_n == pivot_li.len() == rhs_li.len()` was just checked.
      let pivot = unsafe { *pivot_li.get_unchecked(p) };
      if pivot == 0 {
        // SAFETY: `p < col_n` was just checked.
        unsafe {
          *pivot_li.get_unchecked_mut(p) = row >> k;
          *rhs_li.get_unchecked_mut(p) = rhs;
        }
        break;
      }
      // SAFETY: `p < col_n` was just checked.
      rhs ^= unsafe { *rhs_li.get_unchecked(p) };
      row = (row >> k) ^ pivot;
      at = p;
    }
  }
  // Free columns keep solution 0. Pivot rows are anchored at their lowest set
  // bit, so a descending sweep with 64-bit bit-planes computes each column's
  // `bits`-wide solution in O(bits) register ops and packs directly into `data`.
  let byte_n = (col_n * usize::from(bits)).div_ceil(8);
  let mut data = vec![0u8; byte_n];
  match bits {
    7 => solve_back_sub::<7>(pivot_li, rhs_li, &mut data),
    8 => solve_back_sub::<8>(pivot_li, rhs_li, &mut data),
    _ => solve_back_sub_dyn(pivot_li, rhs_li, bits, &mut data),
  }
  Some(data.into_boxed_slice())
}

/// Const-width back-substitution so LLVM holds all `BITS` bit-plane registers
/// across the descending sweep and eliminates the inner loop branch.
#[inline]
fn solve_back_sub<const BITS: usize>(pivot_li: &[u64], rhs_li: &[u8], data: &mut [u8]) {
  let byte_n = data.len();
  let mut state = [0u64; BITS];
  for (p, (&row, &rhs)) in pivot_li.iter().zip(rhs_li).enumerate().rev() {
    for s in &mut state {
      *s <<= 1;
    }
    if row == 0 {
      continue;
    }
    let mut acc = rhs;
    for (b, s) in state.iter_mut().enumerate() {
      let parity = (row & *s).count_ones() & 1;
      acc ^= (parity as u8) << b;
      *s |= u64::from((acc >> b) & 1);
    }
    if BITS == 8 {
      // SAFETY: `BITS == 8` makes `byte_n == col_n` and `p < col_n`.
      unsafe {
        *data.get_unchecked_mut(p) = acc;
      }
    } else {
      let bit_at = p * BITS;
      let byte = bit_at >> 3;
      let shift = bit_at & 7;
      let wide = u16::from(acc) << shift;
      // SAFETY: `p < col_n` and `BITS < 8`, so `byte = (p * BITS) >> 3 < byte_n`.
      unsafe {
        *data.get_unchecked_mut(byte) |= wide as u8;
      }
      if byte + 1 < byte_n {
        // SAFETY: guarded by `byte + 1 < byte_n`.
        unsafe {
          *data.get_unchecked_mut(byte + 1) |= (wide >> 8) as u8;
        }
      }
    }
  }
}

fn solve_back_sub_dyn(pivot_li: &[u64], rhs_li: &[u8], bits: u8, data: &mut [u8]) {
  let bits_n = usize::from(bits);
  let byte_n = data.len();
  let mut state = [0u64; 8];
  for (p, (&row, &rhs)) in pivot_li.iter().zip(rhs_li).enumerate().rev() {
    for s in &mut state[..bits_n] {
      *s <<= 1;
    }
    if row == 0 {
      continue;
    }
    let mut acc = rhs;
    for (b, s) in state[..bits_n].iter_mut().enumerate() {
      let parity = (row & *s).count_ones() & 1;
      acc ^= (parity as u8) << b;
      *s |= u64::from((acc >> b) & 1);
    }
    let bit_at = p * bits_n;
    let byte = bit_at >> 3;
    let shift = bit_at & 7;
    let wide = u16::from(acc) << shift;
    // SAFETY: `p < col_n` and `bits_n <= 8`, so `byte = (p * bits_n) >> 3 < byte_n`.
    unsafe {
      *data.get_unchecked_mut(byte) |= wide as u8;
    }
    if byte + 1 < byte_n {
      // SAFETY: guarded by `byte + 1 < byte_n`.
      unsafe {
        *data.get_unchecked_mut(byte + 1) |= (wide >> 8) as u8;
      }
    }
  }
}
