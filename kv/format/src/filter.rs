//! Compact CRC32-protected Bloom filter for SST negative lookup pruning.

use crc32fast::hash as crc32;

use crate::error::{FormatErr, FormatResult};

/// Default Bloom filter bits per key (~1% false-positive rate).
pub const DEFAULT_BITS_PER_KEY: usize = 10;

/// Double-hashing Bloom filter serialized with a trailing CRC32 checksum.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BloomFilter {
  k_hash: u8,
  bit_li: Vec<u8>,
}

impl BloomFilter {
  /// Builds a Bloom filter over `key_li` using `bits_per_key` bits per entry.
  pub fn build(key_li: &[&[u8]], bits_per_key: usize) -> Self {
    if key_li.is_empty() {
      return Self {
        k_hash: 1,
        bit_li: Vec::new(),
      };
    }
    let bpk = bits_per_key.max(4);
    let k = ((bpk as f64) * 0.69).round().clamp(1.0, 30.0) as u8;
    let total_bit = (key_li.len().saturating_mul(bpk)).max(64);
    let byte_len = total_bit.div_ceil(8);
    let bit_cap = byte_len * 8;
    let mut bit_li = vec![0_u8; byte_len];

    for key in key_li {
      let mut h = hash64(key, 0xA5A5_5A5A_1234_5678);
      let delta = h.rotate_right(17);
      for _ in 0..k {
        let bit_pos = (h % (bit_cap as u64)) as usize;
        bit_li[bit_pos / 8] |= 1_u8 << (bit_pos % 8);
        h = h.wrapping_add(delta);
      }
    }
    Self { k_hash: k, bit_li }
  }

  /// Returns `false` when `key` is definitely absent, or `true` when it may be present.
  pub fn may_contain(&self, key: &[u8]) -> bool {
    if self.bit_li.is_empty() {
      return false;
    }
    let bit_cap = self.bit_li.len() * 8;
    let mut h = hash64(key, 0xA5A5_5A5A_1234_5678);
    let delta = h.rotate_right(17);
    for _ in 0..self.k_hash {
      let bit_pos = (h % (bit_cap as u64)) as usize;
      if (self.bit_li[bit_pos / 8] & (1_u8 << (bit_pos % 8))) == 0 {
        return false;
      }
      h = h.wrapping_add(delta);
    }
    true
  }

  /// Encodes the filter as `[k_hash: 1][byte_len: 4][bits...][crc32: 4]`.
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(9 + self.bit_li.len());
    out.push(self.k_hash);
    out.extend_from_slice(&(self.bit_li.len() as u32).to_le_bytes());
    out.extend_from_slice(&self.bit_li);
    let sum = crc32(&out);
    out.extend_from_slice(&sum.to_le_bytes());
    out
  }

  /// Decodes and CRC-verifies an encoded Bloom filter.
  pub fn decode(raw: &[u8]) -> FormatResult<Self> {
    if raw.len() < 9 {
      return Err(FormatErr::Truncated);
    }
    let crc_off = raw.len() - 4;
    let expected = u32::from_le_bytes([
      raw[crc_off],
      raw[crc_off + 1],
      raw[crc_off + 2],
      raw[crc_off + 3],
    ]);
    let actual = crc32(&raw[..crc_off]);
    if expected != actual {
      return Err(FormatErr::CorruptCrc { expected, actual });
    }
    let k_hash = raw[0];
    if k_hash == 0 || k_hash > 30 {
      return Err(FormatErr::InvalidBlock(Box::from("invalid bloom k_hash")));
    }
    let byte_len = u32::from_le_bytes([raw[1], raw[2], raw[3], raw[4]]) as usize;
    if 5 + byte_len != crc_off {
      return Err(FormatErr::InvalidBlock(Box::from(
        "bloom byte length mismatch",
      )));
    }
    Ok(Self {
      k_hash,
      bit_li: raw[5..crc_off].to_vec(),
    })
  }
}

fn fmix64(mut x: u64) -> u64 {
  x ^= x >> 30;
  x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
  x ^= x >> 27;
  x = x.wrapping_mul(0x94D0_49BB_1331_11EB);
  x ^ (x >> 31)
}

fn hash64(data: &[u8], seed: u64) -> u64 {
  let mut h = seed.wrapping_add((data.len() as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15));
  let (chunks, tail) = data.as_chunks::<8>();
  for chunk in chunks {
    h = fmix64(h ^ u64::from_le_bytes(*chunk).wrapping_mul(0x9E37_79B9_7F4A_7C15));
  }
  if !tail.is_empty() {
    let mut last = [0_u8; 8];
    last[..tail.len()].copy_from_slice(tail);
    h = fmix64(h ^ u64::from_le_bytes(last).wrapping_mul(0x94D0_49BB_1331_11EB));
  }
  fmix64(h)
}
