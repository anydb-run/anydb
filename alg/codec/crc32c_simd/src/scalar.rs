//! Safe compile-time slicing-by-8 and scalar Castagnoli CRC32C implementation.

/// Reflected Castagnoli polynomial (`0x82F63B78`).
pub(crate) const CRC32C_POLY: u32 = 0x82F6_3B78;

/// Lane stride (3 KiB total across 3 parallel hardware CRC32C streams).
#[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
pub(crate) const LANE_BYTES: usize = 1024;

const fn build_tables() -> [[u32; 256]; 8] {
  let mut table = [[0u32; 256]; 8];
  let mut i = 0usize;
  while i < 256 {
    let mut crc = i as u32;
    let mut bit = 0;
    while bit < 8 {
      if (crc & 1) != 0 {
        crc = (crc >> 1) ^ CRC32C_POLY;
      } else {
        crc >>= 1;
      }
      bit += 1;
    }
    table[0][i] = crc;
    i += 1;
  }

  let mut t = 1usize;
  while t < 8 {
    let mut j = 0usize;
    while j < 256 {
      let prev = table[t - 1][j];
      table[t][j] = (prev >> 8) ^ table[0][(prev & 0xFF) as usize];
      j += 1;
    }
    t += 1;
  }
  table
}

const TABLES: [[u32; 256]; 8] = build_tables();

#[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
const fn advance_zeros(mut state: u32, zero_bytes: usize) -> u32 {
  let mut i = 0usize;
  while i < zero_bytes {
    state = (state >> 8) ^ TABLES[0][(state & 0xFF) as usize];
    i += 1;
  }
  state
}

#[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
const fn build_shift_table(zero_bytes: usize) -> [[u32; 256]; 4] {
  let mut out = [[0u32; 256]; 4];
  let mut byte_idx = 0usize;
  while byte_idx < 4 {
    let mut bit_vals = [0u32; 8];
    // Advancing `v << (byte_idx * 8)` by `zero_bytes` is linear over GF(2),
    // so compute each bit `b` of the 8-bit byte independently.
    let mut b_idx = 0usize;
    while b_idx < 8 {
      bit_vals[b_idx] = advance_zeros(1u32 << (byte_idx * 8 + b_idx), zero_bytes);
      b_idx += 1;
    }
    let mut v = 0usize;
    while v < 256 {
      let mut acc = 0u32;
      let mut k = 0usize;
      while k < 8 {
        if ((v >> k) & 1) != 0 {
          acc ^= bit_vals[k];
        }
        k += 1;
      }
      out[byte_idx][v] = acc;
      v += 1;
    }
    byte_idx += 1;
  }
  out
}

#[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
const SHIFT_1024: [[u32; 256]; 4] = build_shift_table(LANE_BYTES);

#[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
const SHIFT_2048: [[u32; 256]; 4] = build_shift_table(LANE_BYTES * 2);

#[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
#[inline(always)]
fn apply_shift(tbl: &[[u32; 256]; 4], state: u32) -> u32 {
  tbl[0][(state & 0xFF) as usize]
    ^ tbl[1][((state >> 8) & 0xFF) as usize]
    ^ tbl[2][((state >> 16) & 0xFF) as usize]
    ^ tbl[3][((state >> 24) & 0xFF) as usize]
}

/// Folds 3 parallel CRC32C lanes of `LANE_BYTES` (1024 B) each into a single CRC state.
#[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
#[inline(always)]
pub(crate) fn fold_3way_1024(s0: u32, s1: u32, s2: u32) -> u32 {
  apply_shift(&SHIFT_2048, s0) ^ apply_shift(&SHIFT_1024, s1) ^ s2
}

#[inline]
pub(crate) fn slicing8_update(mut crc: u32, data: &[u8]) -> u32 {
  let (chunk_li, rem) = data.as_chunks::<8>();
  for chunk in chunk_li {
    let lo = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]) ^ crc;
    let hi = u32::from_le_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]);
    crc = TABLES[7][(lo & 0xFF) as usize]
      ^ TABLES[6][((lo >> 8) & 0xFF) as usize]
      ^ TABLES[5][((lo >> 16) & 0xFF) as usize]
      ^ TABLES[4][((lo >> 24) & 0xFF) as usize]
      ^ TABLES[3][(hi & 0xFF) as usize]
      ^ TABLES[2][((hi >> 8) & 0xFF) as usize]
      ^ TABLES[1][((hi >> 16) & 0xFF) as usize]
      ^ TABLES[0][((hi >> 24) & 0xFF) as usize];
  }
  for &b in rem {
    let idx = ((crc ^ (b as u32)) & 0xFF) as usize;
    crc = (crc >> 8) ^ TABLES[0][idx];
  }
  crc
}

/// Safe slicing-by-8 Castagnoli CRC32C implementation (baseline for parity and benchmarks).
#[inline]
pub fn crc32c_slicing8(crc: u32, data: &[u8]) -> u32 {
  !slicing8_update(!crc, data)
}

/// Byte-at-a-time scalar Castagnoli CRC32C reference implementation.
#[inline]
pub fn crc32c_scalar(data: &[u8]) -> u32 {
  let mut crc = u32::MAX;
  for &b in data {
    let idx = ((crc ^ (b as u32)) & 0xFF) as usize;
    crc = (crc >> 8) ^ TABLES[0][idx];
  }
  !crc
}
