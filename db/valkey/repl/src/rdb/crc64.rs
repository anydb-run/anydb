//! CRC-64 variant used by the Valkey RDB trailer.
//!
//! Valkey uses the reflected Jones polynomial `0xad93d23594c935a9`, initial
//! value zero and no final xor. The reflected form below produces the canonical
//! check value `0xe9c6d914c4b8d9ca` for the ASCII string `123456789`.

/// Reflected Jones polynomial.
const POLY: u64 = 0x95AC_9329_AC4B_C9B5;

/// Lookup tables generated at compile time for slice-by-8 folding.
const TABLE: [[u64; 256]; 8] = build_tables();

/// Builds the eight reflected CRC-64 slice-by-8 lookup tables.
const fn build_tables() -> [[u64; 256]; 8] {
  let mut table = [[0_u64; 256]; 8];
  let mut index = 0_usize;
  while index < 256 {
    let mut crc = index as u64;
    let mut bit = 0_u32;
    while bit < 8 {
      crc = if crc & 1 == 0 {
        crc >> 1
      } else {
        (crc >> 1) ^ POLY
      };
      bit += 1;
    }
    table[0][index] = crc;
    index += 1;
  }
  let mut lane = 1_usize;
  while lane < 8 {
    let mut idx = 0_usize;
    while idx < 256 {
      let prev = table[lane - 1][idx];
      table[lane][idx] = (prev >> 8) ^ table[0][(prev & 0xFF) as usize];
      idx += 1;
    }
    lane += 1;
  }
  table
}

/// Incremental CRC-64 state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Crc64(u64);

impl Crc64 {
  /// Fresh checksum state.
  #[inline]
  #[must_use]
  pub const fn new() -> Self {
    Self(0)
  }

  /// Feeds one byte slice into the running checksum using slice-by-8.
  pub fn update(&mut self, data: &[u8]) {
    let mut crc = self.0;
    let (chunks, rem) = data.as_chunks::<8>();
    for &chunk in chunks {
      let x = crc ^ u64::from_le_bytes(chunk);
      crc = TABLE[7][(x & 0xFF) as usize]
        ^ TABLE[6][((x >> 8) & 0xFF) as usize]
        ^ TABLE[5][((x >> 16) & 0xFF) as usize]
        ^ TABLE[4][((x >> 24) & 0xFF) as usize]
        ^ TABLE[3][((x >> 32) & 0xFF) as usize]
        ^ TABLE[2][((x >> 40) & 0xFF) as usize]
        ^ TABLE[1][((x >> 48) & 0xFF) as usize]
        ^ TABLE[0][((x >> 56) & 0xFF) as usize];
    }
    for &byte in rem {
      let index = usize::from((crc as u8) ^ byte);
      crc = TABLE[0][index] ^ (crc >> 8);
    }
    self.0 = crc;
  }

  /// Current checksum value.
  #[inline]
  #[must_use]
  pub const fn digest(self) -> u64 {
    self.0
  }
}

/// Checksums one byte slice in a single call.
#[must_use]
pub fn crc64(data: &[u8]) -> u64 {
  let mut state = Crc64::new();
  state.update(data);
  state.digest()
}
