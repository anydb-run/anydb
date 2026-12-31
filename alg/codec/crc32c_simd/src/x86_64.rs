//! Hardware-accelerated x86_64 SSE4.2 CRC32C with 3-way parallel stream folding.

use core::arch::x86_64::{_mm_crc32_u8, _mm_crc32_u16, _mm_crc32_u32, _mm_crc32_u64};

use crate::scalar::{LANE_BYTES, fold_3way_1024};

#[inline(always)]
pub(crate) fn has_hw_crc() -> bool {
  #[cfg(target_feature = "sse4.2")]
  {
    true
  }
  #[cfg(all(not(target_feature = "sse4.2"), feature = "std"))]
  {
    std::arch::is_x86_feature_detected!("sse4.2")
  }
  #[cfg(all(not(target_feature = "sse4.2"), not(feature = "std")))]
  {
    false
  }
}

/// Computes raw CRC32C state update using x86_64 SSE4.2 instructions.
///
/// # Safety
/// Caller must ensure the CPU supports `sse4.2`.
#[target_feature(enable = "sse4.2")]
pub(crate) unsafe fn crc32c_hw(mut state: u32, mut data: &[u8]) -> u32 {
  while !data.is_empty() && !(data.as_ptr().addr().is_multiple_of(8)) {
    state = _mm_crc32_u8(state, data[0]);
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
      let (mut s0, mut s1, mut s2) = (state as u64, 0u64, 0u64);
      for i in 0..WORDS {
        s0 = _mm_crc32_u64(s0, u64::from_le_bytes(c0[i]));
        s1 = _mm_crc32_u64(s1, u64::from_le_bytes(c1[i]));
        s2 = _mm_crc32_u64(s2, u64::from_le_bytes(c2[i]));
      }
      state = fold_3way_1024(s0 as u32, s1 as u32, s2 as u32);
    }
    data = rest;
  }

  let (chunks8, mut rem) = data.as_chunks::<8>();
  let mut s64 = state as u64;
  for chunk in chunks8 {
    s64 = _mm_crc32_u64(s64, u64::from_le_bytes(*chunk));
  }
  state = s64 as u32;

  if rem.len() >= 4 {
    let (head, tail) = rem.split_at(4);
    state = _mm_crc32_u32(
      state,
      u32::from_le_bytes([head[0], head[1], head[2], head[3]]),
    );
    rem = tail;
  }
  if rem.len() >= 2 {
    let (head, tail) = rem.split_at(2);
    state = _mm_crc32_u16(state, u16::from_le_bytes([head[0], head[1]]));
    rem = tail;
  }
  if let Some(&last) = rem.first() {
    state = _mm_crc32_u8(state, last);
  }
  state
}
