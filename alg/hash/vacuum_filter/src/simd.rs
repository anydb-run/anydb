//! Safe portable SIMD bucket matching powered by `fearless_simd`.

use fearless_simd::{Level, Simd, SimdBase, SimdMask, dispatch, u8x16, u16x8};

/// Unified runtime dispatch level (`Level::baseline()` under `no_std`).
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

/// Pair of 4-slot `u8` buckets and target fingerprint for SIMD probing.
#[derive(Clone, Copy)]
pub(crate) struct ProbeU8 {
  pub(crate) b1: [u8; 4],
  pub(crate) b2: [u8; 4],
  pub(crate) fp: u8,
}

#[inline(always)]
fn pack_pair_u8<S: Simd>(simd: S, b1: [u8; 4], b2: [u8; 4]) -> u8x16<S> {
  u8x16::load_array(
    simd,
    [
      b1[0], b1[1], b1[2], b1[3], b2[0], b2[1], b2[2], b2[3], 0, 0, 0, 0, 0, 0, 0, 0,
    ],
  )
}

#[inline(always)]
fn pack_two_pair_u8<S: Simd>(simd: S, a: ProbeU8, b: ProbeU8) -> u8x16<S> {
  u8x16::load_array(
    simd,
    [
      a.b1[0], a.b1[1], a.b1[2], a.b1[3], a.b2[0], a.b2[1], a.b2[2], a.b2[3], b.b1[0], b.b1[1],
      b.b1[2], b.b1[3], b.b2[0], b.b2[1], b.b2[2], b.b2[3],
    ],
  )
}

#[inline(always)]
fn pack_pair_u16<S: Simd>(simd: S, b1: [u16; 4], b2: [u16; 4]) -> u16x8<S> {
  u16x8::load_array(
    simd,
    [b1[0], b1[1], b1[2], b1[3], b2[0], b2[1], b2[2], b2[3]],
  )
}

/// Returns an 8-bit mask for `needle` across `b1` (bits `0..4`) and `b2` (bits `4..8`).
#[inline(always)]
pub(crate) fn match_pair_u8(b1: [u8; 4], b2: [u8; 4], needle: u8) -> u8 {
  let level = simd_level();
  dispatch!(level, simd => {
    let v = pack_pair_u8(simd, b1, b2);
    let t = u8x16::splat(simd, needle);
    (v.simd_eq(t).to_bitmask() & 0xFF) as u8
  })
}

/// Checks whether non-zero `needle` appears in `b1` or `b2`.
#[inline(always)]
pub(crate) fn contains_pair_u8_with<S: Simd>(
  simd: S,
  b1: [u8; 4],
  b2: [u8; 4],
  needle: u8,
) -> bool {
  debug_assert!(needle != 0);
  let v = pack_pair_u8(simd, b1, b2);
  let t = u8x16::splat(simd, needle);
  v.simd_eq(t).any_true()
}

/// Checks two independent `(b1, b2, fp)` probes simultaneously in a single `u8x16` compare.
#[inline(always)]
pub(crate) fn contains_two_pair_u8_with<S: Simd>(simd: S, a: ProbeU8, b: ProbeU8) -> (bool, bool) {
  let v = pack_two_pair_u8(simd, a, b);
  let t = u8x16::load_array(
    simd,
    [
      a.fp, a.fp, a.fp, a.fp, a.fp, a.fp, a.fp, a.fp, b.fp, b.fp, b.fp, b.fp, b.fp, b.fp, b.fp,
      b.fp,
    ],
  );
  let mask = v.simd_eq(t).to_bitmask();
  ((mask & 0x00FF) != 0, (mask & 0xFF00) != 0)
}

/// Checks whether non-zero `needle` appears in `b1` or `b2`.
#[inline(always)]
pub(crate) fn contains_pair_u8(b1: [u8; 4], b2: [u8; 4], needle: u8) -> bool {
  let level = simd_level();
  dispatch!(level, simd => contains_pair_u8_with(simd, b1, b2, needle))
}

/// Finds the first lane equal to `0` in a single 4-slot `u8` bucket.
#[inline(always)]
pub(crate) fn find_empty_u8(bucket: [u8; 4]) -> Option<usize> {
  let level = simd_level();
  dispatch!(level, simd => {
    let v = u8x16::load_array(
      simd,
      [
        bucket[0], bucket[1], bucket[2], bucket[3], 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
      ],
    );
    let mask = v.simd_eq(u8x16::splat(simd, 0)).to_bitmask() & 0x0F;
    if mask == 0 {
      None
    } else {
      Some(mask.trailing_zeros() as usize)
    }
  })
}

/// Returns an 8-bit mask for `needle` across `b1` (bits `0..4`) and `b2` (bits `4..8`).
#[inline(always)]
pub(crate) fn match_pair_u16(b1: [u16; 4], b2: [u16; 4], needle: u16) -> u8 {
  let level = simd_level();
  dispatch!(level, simd => {
    let v = pack_pair_u16(simd, b1, b2);
    let t = u16x8::splat(simd, needle);
    (v.simd_eq(t).to_bitmask() & 0xFF) as u8
  })
}

/// Checks whether `needle` appears in `b1` or `b2`.
#[inline(always)]
pub(crate) fn contains_pair_u16_with<S: Simd>(
  simd: S,
  b1: [u16; 4],
  b2: [u16; 4],
  needle: u16,
) -> bool {
  let v = pack_pair_u16(simd, b1, b2);
  let t = u16x8::splat(simd, needle);
  v.simd_eq(t).any_true()
}

/// Checks whether `needle` appears in `b1` or `b2`.
#[inline(always)]
pub(crate) fn contains_pair_u16(b1: [u16; 4], b2: [u16; 4], needle: u16) -> bool {
  let level = simd_level();
  dispatch!(level, simd => contains_pair_u16_with(simd, b1, b2, needle))
}

/// Finds the first lane equal to `0` in a single 4-slot `u16` bucket.
#[inline(always)]
pub(crate) fn find_empty_u16(bucket: [u16; 4]) -> Option<usize> {
  let level = simd_level();
  dispatch!(level, simd => {
    let v = u16x8::load_array(
      simd,
      [
        bucket[0], bucket[1], bucket[2], bucket[3], 1, 1, 1, 1,
      ],
    );
    let mask = v.simd_eq(u16x8::splat(simd, 0)).to_bitmask() & 0x0F;
    if mask == 0 {
      None
    } else {
      Some(mask.trailing_zeros() as usize)
    }
  })
}
