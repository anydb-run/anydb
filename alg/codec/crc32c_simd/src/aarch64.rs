//! Hardware-accelerated ARMv8 CRC32C (`__crc32cd` + 3-way parallel stream folding).

use core::arch::aarch64::{__crc32cb, __crc32cd, __crc32ch, __crc32cw};

use crate::scalar::{LANE_BYTES, fold_3way_1024};

#[inline(always)]
pub(crate) fn has_hw_crc() -> bool {
  #[cfg(target_feature = "crc")]
  {
    true
  }
  #[cfg(all(not(target_feature = "crc"), feature = "std"))]
  {
    std::arch::is_aarch64_feature_detected!("crc")
  }
  #[cfg(all(not(target_feature = "crc"), not(feature = "std")))]
  {
    false
  }
}

/// Computes raw CRC32C state update using ARMv8 CRC instructions.
///
/// # Safety
/// Caller must ensure the CPU supports the `crc` target feature.
#[target_feature(enable = "crc")]
pub(crate) unsafe fn crc32c_hw(mut state: u32, mut data: &[u8]) -> u32 {
  while !data.is_empty() && !(data.as_ptr().addr().is_multiple_of(8)) {
    state = __crc32cb(state, data[0]);
    data = &data[1..];
  }

  const WORDS: usize = LANE_BYTES / 8;
  const STRIDE: usize = LANE_BYTES * 3;
  while data.len() >= STRIDE {
    let (block, rest) = data.split_at(STRIDE);
    let (l0, r) = block.split_at(LANE_BYTES);
    let (l1, l2) = r.split_at(LANE_BYTES);
    if let (Some(c0), Some(c1), Some(c2)) = (
      l0.as_chunks::<8>().0.first_chunk::<WORDS>(),
      l1.as_chunks::<8>().0.first_chunk::<WORDS>(),
      l2.as_chunks::<8>().0.first_chunk::<WORDS>(),
    ) {
      let (mut s0, mut s1, mut s2) = (state, 0u32, 0u32);
      for i in 0..WORDS {
        s0 = __crc32cd(s0, u64::from_le_bytes(c0[i]));
        s1 = __crc32cd(s1, u64::from_le_bytes(c1[i]));
        s2 = __crc32cd(s2, u64::from_le_bytes(c2[i]));
      }
      state = fold_3way_1024(s0, s1, s2);
    }
    data = rest;
  }

  let (chunks8, mut rem) = data.as_chunks::<8>();
  for chunk in chunks8 {
    state = __crc32cd(state, u64::from_le_bytes(*chunk));
  }

  if rem.len() >= 4 {
    let (head, tail) = rem.split_at(4);
    state = __crc32cw(
      state,
      u32::from_le_bytes([head[0], head[1], head[2], head[3]]),
    );
    rem = tail;
  }
  if rem.len() >= 2 {
    let (head, tail) = rem.split_at(2);
    state = __crc32ch(state, u16::from_le_bytes([head[0], head[1]]));
    rem = tail;
  }
  if let Some(&last) = rem.first() {
    state = __crc32cb(state, last);
  }
  state
}
