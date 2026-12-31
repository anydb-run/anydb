//! Compile-time IEEE 802.3 CRC32 (`0xEDB8_8320`) table and streaming primitives.
//!
//! The incremental path uses slicing-by-8 so secondary IEEE checksums stay close
//! to the hardware Castagnoli path on large payloads, while the single 256-entry
//! table is exposed for callers that must publish the raw lookup table.

/// Reflected IEEE 802.3 polynomial.
pub const IEEE_POLY: u32 = 0xEDB8_8320;

/// Bytes folded into one slicing-by-8 step.
const STEP_BYTES: usize = 8;

/// Builds the 256-entry reflected IEEE 802.3 CRC32 lookup table.
#[must_use]
pub const fn crc32_ieee_table() -> [u32; 256] {
  let mut table = [0_u32; 256];
  let mut idx = 0_usize;
  while idx < 256 {
    let mut crc = idx as u32;
    let mut bit = 0;
    while bit < 8 {
      crc = if crc & 1 == 0 {
        crc >> 1
      } else {
        (crc >> 1) ^ IEEE_POLY
      };
      bit += 1;
    }
    table[idx] = crc;
    idx += 1;
  }
  table
}

/// Compile-time IEEE 802.3 CRC32 lookup table for raw-table exports such as `pg_crc32_table`.
pub const CRC32_IEEE_TABLE: [u32; 256] = crc32_ieee_table();

/// Slicing-by-8 tables of the reflected IEEE polynomial.
const fn build_tables() -> [[u32; 256]; STEP_BYTES] {
  let mut tables = [[0_u32; 256]; STEP_BYTES];
  tables[0] = crc32_ieee_table();
  let mut level = 1_usize;
  while level < STEP_BYTES {
    let mut idx = 0_usize;
    while idx < 256 {
      let prev = tables[level - 1][idx];
      tables[level][idx] = (prev >> 8) ^ tables[0][(prev & 0xff) as usize];
      idx += 1;
    }
    level += 1;
  }
  tables
}

/// Tables computed once at compile time.
static TABLES: [[u32; 256]; STEP_BYTES] = build_tables();

/// Zero-allocation incremental IEEE 802.3 CRC32 hasher.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Crc32IeeeHasher {
  /// Running register, all ones before the first byte and inverted on finalize.
  state: u32,
}

impl Default for Crc32IeeeHasher {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl Crc32IeeeHasher {
  /// Creates a hasher with the all-ones initial register.
  #[inline]
  pub const fn new() -> Self {
    Self { state: u32::MAX }
  }

  /// Feeds `data` into the running digest.
  pub fn update(&mut self, mut data: &[u8]) {
    let mut crc = self.state;
    while let Some(chunk) = data.first_chunk::<STEP_BYTES>() {
      let low = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]) ^ crc;
      let high = u32::from_le_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]);
      crc = TABLES[7][(low & 0xff) as usize]
        ^ TABLES[6][((low >> 8) & 0xff) as usize]
        ^ TABLES[5][((low >> 16) & 0xff) as usize]
        ^ TABLES[4][(low >> 24) as usize]
        ^ TABLES[3][(high & 0xff) as usize]
        ^ TABLES[2][((high >> 8) & 0xff) as usize]
        ^ TABLES[1][((high >> 16) & 0xff) as usize]
        ^ TABLES[0][(high >> 24) as usize];
      data = &data[STEP_BYTES..];
    }
    for &byte in data {
      crc = (crc >> 8) ^ TABLES[0][((crc ^ u32::from(byte)) & 0xff) as usize];
    }
    self.state = crc;
  }

  /// Returns the finalized digest with the standard IEEE final XOR applied.
  #[inline]
  pub const fn finalize(&self) -> u32 {
    !self.state
  }

  /// Returns the raw register without the final XOR, matching PostgreSQL's `legacy_crc32`.
  #[inline]
  pub const fn finalize_raw(&self) -> u32 {
    self.state
  }

  /// Resets the hasher back to its initial state.
  #[inline]
  pub const fn reset(&mut self) {
    self.state = u32::MAX;
  }
}

/// Computes the IEEE 802.3 CRC32 of `data` in one pass.
#[inline]
pub fn crc32_ieee(data: &[u8]) -> u32 {
  let mut hasher = Crc32IeeeHasher::new();
  hasher.update(data);
  hasher.finalize()
}

/// Computes the unfinalized IEEE 802.3 CRC32 register of `data` in one pass.
#[inline]
pub fn crc32_ieee_raw(data: &[u8]) -> u32 {
  let mut hasher = Crc32IeeeHasher::new();
  hasher.update(data);
  hasher.finalize_raw()
}
