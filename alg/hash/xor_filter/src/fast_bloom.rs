//! Cache-line-local Bloom filter.
//!
//! The fingerprint array is a sequence of independent 64 B (512-bit) blocks.
//! One key hashes to exactly one block and eight bit positions inside it, so a
//! point query touches at most one CPU cache line and at most one 4 KiB page.
//! Construction is a single O(N) pass: no sorting, no hypergraph peeling and no
//! retries.
//!
//! The filter exposes its descriptor and raw bytes so the storage layer owns
//! framing and checksums, exactly like the Binary Fuse filters.

use alloc::{
  alloc::{Layout, alloc_zeroed, dealloc, handle_alloc_error},
  boxed::Box,
};
use core::{
  fmt,
  ops::{Deref, DerefMut},
  ptr::NonNull,
  slice,
};

use fearless_simd::{Simd, SimdBase, SimdMask, SimdNarrow, dispatch, u8x16, u16x8};

use crate::{
  Error, Result,
  hash::{fast_range, mix64},
  simd::simd_level,
};

/// Bytes of one cache-line block.
pub const BLOCK_BYTES: usize = 64;
/// Bits addressable inside one block.
pub const BLOCK_BITS: u32 = (BLOCK_BYTES * 8) as u32;
/// Number of bit probes per key.
pub const PROBE_N: usize = 8;
/// Default space budget.
pub const DEFAULT_BITS_PER_KEY: u8 = 10;
/// Largest block count whose byte offset (`block_n * BLOCK_BYTES`) fits in `u32`.
pub const MAX_BLOCK_N: u32 = u32::MAX / BLOCK_BYTES as u32;
const BLOCK_MASK: u32 = BLOCK_BITS - 1;
const BIT_LUT: [u8; 16] = [1, 2, 4, 8, 16, 32, 64, 128, 0, 0, 0, 0, 0, 0, 0, 0];
const PROBE_LANE_LI: [u16; 8] = [0, 1, 2, 3, 4, 5, 6, 7];

/// 64 B-aligned byte buffer, so every block starts on a cache line.
struct AlignedBlock {
  ptr: NonNull<u8>,
  len: usize,
  layout: Layout,
}

impl AlignedBlock {
  fn try_zeroed(len: usize) -> Result<Self> {
    let len = len.max(BLOCK_BYTES);
    let layout = Layout::from_size_align(len, BLOCK_BYTES).map_err(|_| Error::TooLarge)?;
    // SAFETY: `layout` has a non-zero size.
    let ptr = unsafe { alloc_zeroed(layout) };
    let Some(ptr) = NonNull::new(ptr) else {
      handle_alloc_error(layout);
    };
    Ok(Self { ptr, len, layout })
  }
}

impl Deref for AlignedBlock {
  type Target = [u8];

  #[inline(always)]
  fn deref(&self) -> &Self::Target {
    // SAFETY: the allocation holds `len` initialized bytes for the life of
    // `self`, and the shared borrow keeps it live.
    unsafe { slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
  }
}

impl DerefMut for AlignedBlock {
  #[inline(always)]
  fn deref_mut(&mut self) -> &mut Self::Target {
    // SAFETY: the mutable borrow is exclusive for the returned lifetime.
    unsafe { slice::from_raw_parts_mut(self.ptr.as_ptr(), self.len) }
  }
}

impl Clone for AlignedBlock {
  fn clone(&self) -> Self {
    let mut out = match Self::try_zeroed(self.len) {
      Ok(block) => block,
      Err(_) => handle_alloc_error(self.layout),
    };
    out.copy_from_slice(self);
    out
  }
}

impl fmt::Debug for AlignedBlock {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("AlignedBlock")
      .field("len", &self.len)
      .finish()
  }
}

impl Drop for AlignedBlock {
  fn drop(&mut self) {
    // SAFETY: the pointer came from `alloc_zeroed` with the exact stored `layout`.
    unsafe { dealloc(self.ptr.as_ptr(), self.layout) };
  }
}

/// Layout of a [`FastLocalBloom`]: seed plus block count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalDesc {
  pub seed: u64,
  pub block_n: u32,
}

/// One key's block and the eight bit positions inside it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalProbe {
  /// Byte offset of the 64 B block inside the fingerprint array.
  pub byte_off: u32,
  /// Bit offsets inside the block, each below [`BLOCK_BITS`].
  pub bit_li: [u32; PROBE_N],
}

impl LocalDesc {
  /// Validates a descriptor against the raw fingerprint length.
  pub fn new(seed: u64, block_n: u32, byte_len: usize) -> Result<Self> {
    if block_n == 0 || block_n > MAX_BLOCK_N || byte_len != block_n as usize * BLOCK_BYTES {
      return Err(Error::InvalidLayout);
    }
    Ok(Self { seed, block_n })
  }

  /// Block and bit positions of `hash`.
  #[inline(always)]
  pub fn probe(&self, hash: u64) -> LocalProbe {
    let block = fast_range(mix64(hash ^ self.seed), self.block_n);
    let salt = mix64(hash.wrapping_add(self.seed.rotate_left(23)));
    let h1 = salt as u32;
    let h2 = (salt >> 32) as u32 | 1;
    let mut bit_li = [0u32; PROBE_N];
    for (i, dst) in bit_li.iter_mut().enumerate() {
      *dst = h1.wrapping_add((i as u32).wrapping_mul(h2)) & BLOCK_MASK;
    }
    LocalProbe {
      byte_off: block * BLOCK_BYTES as u32,
      bit_li,
    }
  }
}

/// An owned cache-line-local Bloom filter.
#[derive(Debug, Clone)]
pub struct FastLocalBloom {
  desc: LocalDesc,
  data: AlignedBlock,
}

/// A borrowed view over a filter stored in caller-owned blocks.
#[derive(Debug, Clone, Copy)]
pub struct FastLocalBloomRef<'a> {
  desc: LocalDesc,
  data: &'a [u8],
}

impl<'a> FastLocalBloomRef<'a> {
  /// Borrows a filter from a descriptor and raw bytes.
  pub fn from_parts(seed: u64, block_n: u32, data: &'a [u8]) -> Result<Self> {
    Ok(Self {
      desc: LocalDesc::new(seed, block_n, data.len())?,
      data,
    })
  }

  /// Descriptor of the borrowed filter.
  #[inline(always)]
  pub fn desc(&self) -> LocalDesc {
    self.desc
  }

  /// Raw filter bytes, `block_n * 64` long.
  #[inline(always)]
  pub fn as_bytes(&self) -> &'a [u8] {
    self.data
  }

  /// Returns whether `hash` is probably present.
  #[inline(always)]
  pub fn contains(&self, hash: u64) -> bool {
    let level = simd_level();
    if level.is_fallback() {
      let probe = self.desc.probe(hash);
      let at = probe.byte_off as usize;
      let Some(slice) = self.data.get(at..at + BLOCK_BYTES) else {
        return false;
      };
      return test_block_portable(slice, &probe.bit_li);
    }
    dispatch!(level, simd => self.contains_simd(simd, hash))
  }

  /// Returns whether `key` is probably present, hashing with `ihash::hash64`.
  #[inline(always)]
  pub fn contains_key(&self, key: &[u8]) -> bool {
    self.contains(ihash::hash64(key))
  }

  /// Batch query over pre-hashed values; writes results to the common prefix of `hash_li` and `out`.
  #[inline]
  pub fn contains_batch(&self, hash_li: &[u64], out: &mut [bool]) {
    let n = hash_li.len().min(out.len());
    let level = simd_level();
    if level.is_fallback() {
      for (&hash, dst) in hash_li[..n].iter().zip(out[..n].iter_mut()) {
        let probe = self.desc.probe(hash);
        let at = probe.byte_off as usize;
        *dst = self
          .data
          .get(at..at + BLOCK_BYTES)
          .is_some_and(|slice| test_block_portable(slice, &probe.bit_li));
      }
      return;
    }
    dispatch!(level, simd => self.contains_batch_simd(simd, &hash_li[..n], &mut out[..n]));
  }

  #[inline(always)]
  fn contains_simd<S: Simd>(&self, simd: S, hash: u64) -> bool {
    let block_i = fast_range(mix64(hash ^ self.desc.seed), self.desc.block_n);
    let at = block_i as usize * BLOCK_BYTES;
    let Some(slice) = self.data.get(at..at + BLOCK_BYTES) else {
      return false;
    };
    let Ok(block) = <&[u8; BLOCK_BYTES]>::try_from(slice) else {
      return false;
    };
    let salt = mix64(hash.wrapping_add(self.desc.seed.rotate_left(23)));
    test_salt_simd(simd, block, salt as u16, (salt >> 32) as u16 | 1)
  }

  #[inline(always)]
  fn contains_batch_simd<S: Simd>(&self, simd: S, hash_li: &[u64], out: &mut [bool]) {
    let seed = self.desc.seed;
    let salt_seed = seed.rotate_left(23);
    let block_n = self.desc.block_n;
    let lane_v = u16x8::load_array_ref(simd, &PROBE_LANE_LI);
    let bit_lut = u8x16::load_array_ref(simd, &BIT_LUT);
    let (head, tail) = hash_li.as_chunks::<4>();
    let (out_head, out_tail) = out.as_chunks_mut::<4>();
    for (chunk, dst) in head.iter().zip(out_head.iter_mut()) {
      let off_li = chunk.map(|h| fast_range(mix64(h ^ seed), block_n) as usize * BLOCK_BYTES);
      let salt_li = chunk.map(|h| mix64(h.wrapping_add(salt_seed)));
      for i in 0..4 {
        let at = off_li[i];
        let hit = self
          .data
          .get(at..at + BLOCK_BYTES)
          .and_then(|s| <&[u8; BLOCK_BYTES]>::try_from(s).ok())
          .is_some_and(|block| {
            let salt = salt_li[i];
            test_salt_simd_with(
              simd,
              block,
              salt as u16,
              (salt >> 32) as u16 | 1,
              lane_v,
              bit_lut,
            )
          });
        dst[i] = hit;
      }
    }
    for (&hash, dst) in tail.iter().zip(out_tail.iter_mut()) {
      *dst = self.contains_simd(simd, hash);
    }
  }
}

impl FastLocalBloom {
  /// Reconstructs an owned filter from a descriptor and raw bytes, validating layout once.
  pub fn from_parts(seed: u64, block_n: u32, data: Box<[u8]>) -> Result<Self> {
    let desc = LocalDesc::new(seed, block_n, data.len())?;
    let mut aligned = AlignedBlock::try_zeroed(data.len())?;
    aligned.copy_from_slice(&data);
    Ok(Self {
      desc,
      data: aligned,
    })
  }

  /// Builds a filter from distinct, strictly increasing hashes at the default
  /// space budget.
  pub fn from_sorted_hashes(hash_li: &[u64]) -> Result<Self> {
    Self::from_sorted_hashes_with_bits(hash_li, DEFAULT_BITS_PER_KEY)
  }

  /// Builds a filter from distinct, strictly increasing hashes.
  pub fn from_sorted_hashes_with_bits(hash_li: &[u64], bits_per_key: u8) -> Result<Self> {
    if hash_li.windows(2).any(|w| w[0] >= w[1]) {
      return Err(Error::NotSorted);
    }
    Self::build(hash_li, bits_per_key)
  }

  /// Single-pass build from arbitrary hashes at the default space budget.
  pub fn try_from_hashes(hash_li: impl AsRef<[u64]>) -> Result<Self> {
    Self::try_from_hashes_with_bits(hash_li, DEFAULT_BITS_PER_KEY)
  }

  /// Single-pass build from arbitrary hashes at a chosen space budget.
  pub fn try_from_hashes_with_bits(hash_li: impl AsRef<[u64]>, bits_per_key: u8) -> Result<Self> {
    Self::build(hash_li.as_ref(), bits_per_key)
  }

  /// Streaming single-pass build from byte keys, hashing each with `ihash::hash64`.
  pub fn from_keys<K: AsRef<[u8]>>(key_li: &[K]) -> Result<Self> {
    let block_n = Self::block_cnt_for(key_li.len(), DEFAULT_BITS_PER_KEY)?;
    let mut data = AlignedBlock::try_zeroed(block_n as usize * BLOCK_BYTES)?;
    let desc = LocalDesc {
      seed: MIX_SEED,
      block_n,
    };
    for key in key_li {
      set_probe_bits(&mut data, desc.probe(ihash::hash64(key.as_ref())));
    }
    Ok(Self { desc, data })
  }

  /// Single-pass build from unordered hashes. Duplicates are harmless: they
  /// set the same bits, so no sort or dedup is needed.
  pub fn from_hashes(hash_li: &[u64]) -> Result<Self> {
    Self::from_hashes_with_bits(hash_li, DEFAULT_BITS_PER_KEY)
  }

  /// Single-pass build from unordered hashes at a chosen space budget.
  pub fn from_hashes_with_bits(hash_li: &[u64], bits_per_key: u8) -> Result<Self> {
    Self::build(hash_li, bits_per_key)
  }

  fn block_cnt_for(key_cnt: usize, bits_per_key: u8) -> Result<u32> {
    if key_cnt == 0 {
      return Ok(1);
    }
    let bit_per_key = u64::from(bits_per_key.max(1));
    let total = (key_cnt as u64)
      .checked_mul(bit_per_key)
      .ok_or(Error::TooLarge)?;
    let block_cnt = total.div_ceil(u64::from(BLOCK_BITS));
    let block_n = u32::try_from(block_cnt.max(1)).map_err(|_| Error::TooLarge)?;
    if block_n > MAX_BLOCK_N {
      return Err(Error::TooLarge);
    }
    Ok(block_n)
  }

  fn build(hash_li: &[u64], bits_per_key: u8) -> Result<Self> {
    let block_n = Self::block_cnt_for(hash_li.len(), bits_per_key)?;
    let mut data = AlignedBlock::try_zeroed(block_n as usize * BLOCK_BYTES)?;
    let desc = LocalDesc {
      seed: MIX_SEED,
      block_n,
    };
    for &hash in hash_li {
      set_probe_bits(&mut data, desc.probe(hash));
    }
    Ok(Self { desc, data })
  }

  /// Descriptor of the filter.
  #[inline(always)]
  pub fn desc(&self) -> LocalDesc {
    self.desc
  }

  /// Raw filter bytes, `block_n * 64` long.
  #[inline(always)]
  pub fn as_bytes(&self) -> &[u8] {
    &self.data
  }

  /// Returns whether `hash` is probably present.
  #[inline(always)]
  pub fn contains(&self, hash: u64) -> bool {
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

  /// Borrows the filter.
  #[inline(always)]
  pub fn as_ref(&self) -> FastLocalBloomRef<'_> {
    FastLocalBloomRef {
      desc: self.desc,
      data: &self.data,
    }
  }

  /// Fingerprint bits per inserted hash.
  #[inline]
  pub fn bits_per_key(&self, key_n: usize) -> f64 {
    if key_n == 0 {
      return 0.0;
    }
    (self.data.len() * 8) as f64 / key_n as f64
  }
}

/// Streaming single-pass builder producing a 64 B-aligned [`FastLocalBloom`]
/// without buffering the input hash array.
#[derive(Debug)]
pub struct FastLocalBloomBuilder {
  desc: LocalDesc,
  data: AlignedBlock,
  key_cnt: usize,
}

impl FastLocalBloomBuilder {
  /// Allocates a builder sized for at most `key_cnt` keys at the default budget.
  pub fn with_key_count(key_cnt: usize) -> Result<Self> {
    Self::with_key_count_and_bits(key_cnt, DEFAULT_BITS_PER_KEY)
  }

  /// Allocates a builder sized for at most `key_cnt` keys at `bits_per_key`.
  pub fn with_key_count_and_bits(key_cnt: usize, bits_per_key: u8) -> Result<Self> {
    let block_n = FastLocalBloom::block_cnt_for(key_cnt, bits_per_key)?;
    let data = AlignedBlock::try_zeroed(block_n as usize * BLOCK_BYTES)?;
    Ok(Self {
      desc: LocalDesc {
        seed: MIX_SEED,
        block_n,
      },
      data,
      key_cnt: 0,
    })
  }

  /// Byte length allocated for a filter sized to `key_cnt` keys at `bits_per_key`.
  pub fn byte_len_for_keys(key_cnt: usize, bits_per_key: u8) -> Option<usize> {
    let block_n = FastLocalBloom::block_cnt_for(key_cnt, bits_per_key).ok()?;
    (block_n as usize).checked_mul(BLOCK_BYTES)
  }

  /// Sets the probe bits for one precomputed hash without buffering it.
  #[inline]
  pub fn push_hash(&mut self, hash: u64) {
    self.key_cnt = self.key_cnt.saturating_add(1);
    set_probe_bits(&mut self.data, self.desc.probe(hash));
  }

  /// Number of hashes pushed so far.
  #[inline(always)]
  pub fn key_cnt(&self) -> usize {
    self.key_cnt
  }

  /// Returns the finished filter, or `None` when no hash was pushed.
  pub fn finish(self) -> Option<FastLocalBloom> {
    (self.key_cnt > 0).then_some(FastLocalBloom {
      desc: self.desc,
      data: self.data,
    })
  }
}

#[inline(always)]
fn set_probe_bits(data: &mut [u8], probe: LocalProbe) {
  let at = probe.byte_off as usize;
  let Some(block) = data.get_mut(at..at + BLOCK_BYTES) else {
    return;
  };
  for bit in probe.bit_li {
    if let Some(slot) = block.get_mut((bit >> 3) as usize) {
      *slot |= 1u8 << (bit & 7);
    }
  }
}

/// Seed of the built-in layout. A fixed seed keeps the on-disk descriptor
/// compact; mixing already separates blocks and probes.
const MIX_SEED: u64 = 0x51_7c_c1_b7_27_22_0a_95;

/// Tests all eight probe bits inside one 64 B block.
///
/// Any out-of-range bit ordinal (`>= BLOCK_BITS`) is rejected cleanly.
#[inline(always)]
pub fn test_block(block: &[u8; BLOCK_BYTES], bit_li: &[u32; PROBE_N]) -> bool {
  if bit_li.iter().any(|&bit| bit >= BLOCK_BITS) {
    return false;
  }
  test_block_checked(block, bit_li)
}

#[inline(always)]
fn test_block_portable(block: &[u8], bit_li: &[u32; PROBE_N]) -> bool {
  let (word_li, _) = block.as_chunks::<8>();
  bit_li.iter().all(|&bit| {
    let word = u64::from_le_bytes(word_li[(bit >> 6) as usize]);
    (word >> (bit & 63)) & 1 == 1
  })
}

/// Safe cross-platform SIMD block test: four 128-bit swizzles gather the 8
/// probe bytes from the 64 B block with zero branches and zero `unsafe`.
#[inline(always)]
fn test_block_simd<S: Simd>(simd: S, block: &[u8; BLOCK_BYTES], bit_li: &[u32; PROBE_N]) -> bool {
  let byte_idx = u8x16::load_array(
    simd,
    [
      (bit_li[0] >> 3) as u8,
      (bit_li[1] >> 3) as u8,
      (bit_li[2] >> 3) as u8,
      (bit_li[3] >> 3) as u8,
      (bit_li[4] >> 3) as u8,
      (bit_li[5] >> 3) as u8,
      (bit_li[6] >> 3) as u8,
      (bit_li[7] >> 3) as u8,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
    ],
  );
  let bit_in_byte = u8x16::load_array(
    simd,
    [
      (bit_li[0] & 7) as u8,
      (bit_li[1] & 7) as u8,
      (bit_li[2] & 7) as u8,
      (bit_li[3] & 7) as u8,
      (bit_li[4] & 7) as u8,
      (bit_li[5] & 7) as u8,
      (bit_li[6] & 7) as u8,
      (bit_li[7] & 7) as u8,
      8,
      8,
      8,
      8,
      8,
      8,
      8,
      8,
    ],
  );
  let bit_lut = u8x16::load_array_ref(simd, &BIT_LUT);
  test_gathered_simd(simd, block, byte_idx, bit_in_byte, bit_lut)
}

#[inline(always)]
fn test_salt_simd<S: Simd>(simd: S, block: &[u8; BLOCK_BYTES], h1: u16, h2: u16) -> bool {
  let lane_v = u16x8::load_array_ref(simd, &PROBE_LANE_LI);
  let bit_lut = u8x16::load_array_ref(simd, &BIT_LUT);
  test_salt_simd_with(simd, block, h1, h2, lane_v, bit_lut)
}

#[inline(always)]
fn test_salt_simd_with<S: Simd>(
  simd: S,
  block: &[u8; BLOCK_BYTES],
  h1: u16,
  h2: u16,
  lane_v: u16x8<S>,
  bit_lut: u8x16<S>,
) -> bool {
  let bit_v = (u16x8::splat(simd, h1) + lane_v * u16x8::splat(simd, h2)) & (BLOCK_BITS as u16 - 1);
  let byte_idx = (bit_v >> 3).narrow(u16x8::splat(simd, 0));
  let bit_in_byte = (bit_v & 7).narrow(u16x8::splat(simd, 8));
  test_gathered_simd(simd, block, byte_idx, bit_in_byte, bit_lut)
}

#[inline(always)]
fn test_gathered_simd<S: Simd>(
  simd: S,
  block: &[u8; BLOCK_BYTES],
  byte_idx: u8x16<S>,
  bit_in_byte: u8x16<S>,
  bit_lut: u8x16<S>,
) -> bool {
  let (chunk_li, _) = block.as_chunks::<16>();
  let sixteen = u8x16::splat(simd, 16);
  let i1 = byte_idx - sixteen;
  let i2 = i1 - sixteen;
  let i3 = i2 - sixteen;
  let gathered = u8x16::load_array_ref(simd, &chunk_li[0]).swizzle_dyn_precise(byte_idx)
    | u8x16::load_array_ref(simd, &chunk_li[1]).swizzle_dyn_precise(i1)
    | u8x16::load_array_ref(simd, &chunk_li[2]).swizzle_dyn_precise(i2)
    | u8x16::load_array_ref(simd, &chunk_li[3]).swizzle_dyn_precise(i3);
  let mask = bit_lut.swizzle_dyn_precise(bit_in_byte);
  (gathered & mask).simd_eq(mask).all_true()
}

/// Fast internal path when `block` is already 64 bytes and every bit in `bit_li` is `< BLOCK_BITS`.
#[inline(always)]
fn test_block_checked(block: &[u8; BLOCK_BYTES], bit_li: &[u32; PROBE_N]) -> bool {
  let level = simd_level();
  if level.is_fallback() {
    return test_block_portable(block, bit_li);
  }
  dispatch!(level, simd => test_block_simd(simd, block, bit_li))
}
