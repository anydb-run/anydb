//! 4-row 4-bit saturating Count-Min Sketch packed 16 counters per 8-byte block.

use alloc::{boxed::Box, vec};

use crate::simd::{halve_nibbles_scalar, halve_nibbles_simd, zero_slice_simd};

pub(crate) const MAX_COUNT: u8 = 15;
pub(crate) const MIN_SKETCH_WIDTH: usize = 16;
const MAX_SKETCH_WIDTH: usize = 1 << (usize::BITS - 2);
const SLOT_MULT: u64 = 0x9e37_79b9_7f4a_7c15;

#[derive(Clone, Copy)]
pub(crate) struct SketchProbe {
  block_idx: usize,
  shift0: u32,
  shift1: u32,
  shift2: u32,
  shift3: u32,
}

/// Constant-memory 4-row 4-bit Count-Min Sketch.
///
/// Each 8-byte block packs 4 rows x 4 slots (16 saturating 4-bit counters),
/// keeping all 4 row accesses inside a single cache line while exposing a
/// contiguous byte buffer to `u8x32` SIMD halving during reset.
#[derive(Clone, Debug)]
pub(crate) struct Sketch {
  buf: Box<[u8]>,
  block_mask: usize,
}

impl Sketch {
  pub(crate) fn new(requested_width: usize) -> Self {
    let width = requested_width
      .max(MIN_SKETCH_WIDTH)
      .checked_next_power_of_two()
      .unwrap_or(MAX_SKETCH_WIDTH);
    // Four counters per row live in each 8-byte block.
    let block_n = width / 4;
    let byte_len = block_n.saturating_mul(8);
    Self {
      buf: vec![0u8; byte_len].into_boxed_slice(),
      block_mask: block_n - 1,
    }
  }

  #[inline(always)]
  pub(crate) fn prepare_probe(&self, mixed_hash: u64) -> SketchProbe {
    let block_idx = (mixed_hash as usize) & self.block_mask;
    // Use high bits of an independent multiply so slots are uncorrelated with block_idx.
    let slot_bits = mixed_hash.wrapping_mul(SLOT_MULT) >> 56;
    SketchProbe {
      block_idx,
      shift0: ((slot_bits & 3) * 4) as u32,
      shift1: 16 + (((slot_bits >> 2) & 3) * 4) as u32,
      shift2: 32 + (((slot_bits >> 4) & 3) * 4) as u32,
      shift3: 48 + (((slot_bits >> 6) & 3) * 4) as u32,
    }
  }

  #[inline(always)]
  pub(crate) fn estimate_probe(&self, probe: SketchProbe) -> u8 {
    let (block_li, _) = self.buf.as_chunks::<8>();
    let w = u64::from_le_bytes(block_li[probe.block_idx]);
    let c0 = ((w >> probe.shift0) & 0x0f) as u8;
    let c1 = ((w >> probe.shift1) & 0x0f) as u8;
    let c2 = ((w >> probe.shift2) & 0x0f) as u8;
    let c3 = ((w >> probe.shift3) & 0x0f) as u8;
    c0.min(c1).min(c2).min(c3)
  }

  #[inline(always)]
  pub(crate) fn increment_probe(&mut self, probe: SketchProbe) -> u8 {
    let (block_li, _) = self.buf.as_chunks_mut::<8>();
    let slot = &mut block_li[probe.block_idx];
    let w = u64::from_le_bytes(*slot);
    let c0 = ((w >> probe.shift0) & 0x0f) as u8;
    let c1 = ((w >> probe.shift1) & 0x0f) as u8;
    let c2 = ((w >> probe.shift2) & 0x0f) as u8;
    let c3 = ((w >> probe.shift3) & 0x0f) as u8;
    let min_val = c0.min(c1).min(c2).min(c3);

    // Adding 1 to a nibble strictly below 0x0f never carries into adjacent nibbles.
    let mut inc = 0u64;
    if c0 < MAX_COUNT {
      inc += 1u64 << probe.shift0;
    }
    if c1 < MAX_COUNT {
      inc += 1u64 << probe.shift1;
    }
    if c2 < MAX_COUNT {
      inc += 1u64 << probe.shift2;
    }
    if c3 < MAX_COUNT {
      inc += 1u64 << probe.shift3;
    }
    if inc != 0 {
      *slot = (w + inc).to_le_bytes();
    }
    if min_val < MAX_COUNT {
      min_val + 1
    } else {
      MAX_COUNT
    }
  }

  #[inline]
  pub(crate) fn halve(&mut self) {
    halve_nibbles_simd(&mut self.buf);
  }

  #[inline]
  pub(crate) fn halve_scalar(&mut self) {
    halve_nibbles_scalar(&mut self.buf);
  }

  #[inline]
  pub(crate) fn clear(&mut self) {
    zero_slice_simd(&mut self.buf);
  }

  #[inline]
  pub(crate) fn memory_bytes(&self) -> usize {
    self.buf.len()
  }
}
