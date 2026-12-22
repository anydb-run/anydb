//! Tagged CRC32-protected SST filter backed by `xor_filter` (`fearless_simd`).

use crc32fast::hash as crc32;
use ihash::hash64;
use xor_filter::{Bf8, FastLocalBloom, Ribbon};

use crate::error::{FormatErr, FormatResult};

/// Key count below which `FastLocalBloom` avoids Binary Fuse fixed header overhead.
pub const SMALL_FILTER_KEY_LIMIT: usize = 128;

/// Explicit on-disk algorithm tag inside an SST filter frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FilterKind {
  /// Empty filter matching no keys.
  Empty = 0,
  /// Single-pass 64 B cache-line Bloom filter (`fearless_simd`).
  FastLocalBloom = 1,
  /// 8-bit Binary Fuse static filter (~9.04 bits/key, ~0.40% FPR).
  Bf8 = 2,
  /// Compact Ribbon filter (~7.1 bits/key at default 7-bit result).
  Ribbon = 3,
}

#[derive(Debug, Clone)]
enum FilterInner {
  Empty,
  Bloom(FastLocalBloom),
  Bf8(Bf8),
  Ribbon(Ribbon),
}

/// Tagged static SST filter with outer CRC32 integrity protection.
#[derive(Debug, Clone)]
pub struct SstFilter {
  kind: FilterKind,
  inner: FilterInner,
}

impl SstFilter {
  /// Returns the explicit algorithm tag stored on disk.
  #[inline]
  pub const fn kind(&self) -> FilterKind {
    self.kind
  }

  /// Builds the default tiered SST filter (`FastLocalBloom` for tiny sets, `Bf8` otherwise).
  ///
  /// Rejects `bits_per_key` outside `1..=64` instead of clamping silently.
  pub fn build(key_li: &[&[u8]], bits_per_key: usize) -> FormatResult<Self> {
    if key_li.is_empty() {
      return Ok(Self {
        kind: FilterKind::Empty,
        inner: FilterInner::Empty,
      });
    }
    let mut hash_li: Vec<u64> = key_li.iter().map(|k| hash64(k)).collect();
    hash_li.sort_unstable();
    hash_li.dedup();
    Self::build_from_sorted_hashes(&hash_li, bits_per_key)
  }

  /// Builds a filter from strictly increasing, deduplicated `ihash::hash64` values.
  pub fn build_from_sorted_hashes(hash_li: &[u64], bits_per_key: usize) -> FormatResult<Self> {
    if !(1..=64).contains(&bits_per_key) {
      return Err(FormatErr::InvalidBlock(
        format!("bits_per_key {bits_per_key} out of range 1..=64").into(),
      ));
    }
    if hash_li.is_empty() {
      return Ok(Self {
        kind: FilterKind::Empty,
        inner: FilterInner::Empty,
      });
    }
    if hash_li.len() >= SMALL_FILTER_KEY_LIMIT
      && let Ok(bf8) = Bf8::from_sorted_hashes(hash_li)
    {
      return Ok(Self {
        kind: FilterKind::Bf8,
        inner: FilterInner::Bf8(bf8),
      });
    }
    let bloom = FastLocalBloom::from_sorted_hashes_with_bits(hash_li, bits_per_key as u8)
      .map_err(|e| FormatErr::InvalidBlock(format!("bloom build failed: {e}").into()))?;
    Ok(Self {
      kind: FilterKind::FastLocalBloom,
      inner: FilterInner::Bloom(bloom),
    })
  }

  /// Builds a compact cold-layer Ribbon filter, rejecting `result_bits` outside `1..=8`.
  pub fn build_ribbon(key_li: &[&[u8]], result_bits: u8) -> FormatResult<Self> {
    if !(1..=8).contains(&result_bits) {
      return Err(FormatErr::InvalidBlock(
        format!("ribbon result_bits {result_bits} out of range 1..=8").into(),
      ));
    }
    if key_li.is_empty() {
      return Ok(Self {
        kind: FilterKind::Empty,
        inner: FilterInner::Empty,
      });
    }
    let mut hash_li: Vec<u64> = key_li.iter().map(|k| hash64(k)).collect();
    hash_li.sort_unstable();
    hash_li.dedup();
    let ribbon = Ribbon::try_from_hashes_with_bits(&hash_li, result_bits)
      .map_err(|e| FormatErr::InvalidBlock(format!("ribbon build failed: {e}").into()))?;
    Ok(Self {
      kind: FilterKind::Ribbon,
      inner: FilterInner::Ribbon(ribbon),
    })
  }

  /// Probes a precomputed `ihash::hash64` value with zero false negatives.
  #[inline]
  pub fn may_contain_hash(&self, hash: u64) -> bool {
    match &self.inner {
      FilterInner::Empty => false,
      FilterInner::Bloom(f) => f.contains(hash),
      FilterInner::Bf8(f) => f.contains(hash),
      FilterInner::Ribbon(f) => f.contains(hash),
    }
  }

  /// Probes a raw key by hashing once with `ihash::hash64`.
  #[inline]
  pub fn may_contain(&self, key: &[u8]) -> bool {
    self.may_contain_hash(hash64(key))
  }

  /// Serializes as `[kind: 1][payload...][crc32: 4]`.
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::new();
    match &self.inner {
      FilterInner::Empty => out.push(FilterKind::Empty as u8),
      FilterInner::Bloom(f) => {
        let desc = f.desc();
        let data = f.as_bytes();
        out.reserve(1 + 16 + data.len() + 4);
        out.push(FilterKind::FastLocalBloom as u8);
        out.extend_from_slice(&desc.seed.to_le_bytes());
        out.extend_from_slice(&desc.block_n.to_le_bytes());
        out.extend_from_slice(&(data.len() as u32).to_le_bytes());
        out.extend_from_slice(data);
      }
      FilterInner::Bf8(f) => {
        let desc = f.desc();
        let fp = f.fingerprint_li();
        out.reserve(1 + 24 + fp.len() + 4);
        out.push(FilterKind::Bf8 as u8);
        out.extend_from_slice(&(f.len() as u32).to_le_bytes());
        out.extend_from_slice(&desc.seed.to_le_bytes());
        out.extend_from_slice(&desc.seg_len.to_le_bytes());
        out.extend_from_slice(&desc.seg_count_len.to_le_bytes());
        out.extend_from_slice(&(fp.len() as u32).to_le_bytes());
        out.extend_from_slice(fp);
      }
      FilterInner::Ribbon(f) => {
        let desc = f.desc();
        let data = f.as_bytes();
        out.reserve(1 + 17 + data.len() + 4);
        out.push(FilterKind::Ribbon as u8);
        out.extend_from_slice(&desc.slot_n.to_le_bytes());
        out.extend_from_slice(&desc.seed.to_le_bytes());
        out.push(desc.bits);
        out.extend_from_slice(&(data.len() as u32).to_le_bytes());
        out.extend_from_slice(data);
      }
    }
    let sum = crc32(&out);
    out.extend_from_slice(&sum.to_le_bytes());
    out
  }

  /// Verifies CRC32, rejects unknown tags or malformed layouts, and decodes the filter once.
  pub fn decode(raw: &[u8]) -> FormatResult<Self> {
    if raw.len() < 5 {
      return Err(FormatErr::Truncated);
    }
    let crc_off = raw.len() - 4;
    let expected = read_u32_le(raw, crc_off)?;
    let actual = crc32(&raw[..crc_off]);
    if expected != actual {
      return Err(FormatErr::CorruptCrc { expected, actual });
    }
    let body = &raw[..crc_off];
    let (&tag, rest) = body.split_first().ok_or(FormatErr::Truncated)?;
    match tag {
      0 => {
        if !rest.is_empty() {
          return Err(FormatErr::InvalidBlock(Box::from(
            "empty filter has trailing bytes",
          )));
        }
        Ok(Self {
          kind: FilterKind::Empty,
          inner: FilterInner::Empty,
        })
      }
      1 => {
        if rest.len() < 16 {
          return Err(FormatErr::Truncated);
        }
        let seed = read_u64_le(rest, 0)?;
        let block_n = read_u32_le(rest, 8)?;
        let byte_len = read_u32_le(rest, 12)? as usize;
        let payload = &rest[16..];
        if payload.len() != byte_len {
          return Err(FormatErr::InvalidBlock(Box::from(
            "bloom filter byte length mismatch",
          )));
        }
        let owned = FastLocalBloom::from_parts(seed, block_n, payload.into())
          .map_err(|_| FormatErr::InvalidBlock(Box::from("invalid FastLocalBloom layout")))?;
        Ok(Self {
          kind: FilterKind::FastLocalBloom,
          inner: FilterInner::Bloom(owned),
        })
      }
      2 => {
        if rest.len() < 24 {
          return Err(FormatErr::Truncated);
        }
        let n = read_u32_le(rest, 0)?;
        let seed = read_u64_le(rest, 4)?;
        let seg_len = read_u32_le(rest, 12)?;
        let seg_count_len = read_u32_le(rest, 16)?;
        let fp_len = read_u32_le(rest, 20)? as usize;
        let payload = &rest[24..];
        if payload.len() != fp_len {
          return Err(FormatErr::InvalidBlock(Box::from(
            "bf8 fingerprint length mismatch",
          )));
        }
        let owned = Bf8::from_parts(n, seed, seg_len, seg_count_len, payload.into())
          .map_err(|_| FormatErr::InvalidBlock(Box::from("invalid Bf8 layout")))?;
        Ok(Self {
          kind: FilterKind::Bf8,
          inner: FilterInner::Bf8(owned),
        })
      }
      3 => {
        if rest.len() < 17 {
          return Err(FormatErr::Truncated);
        }
        let slot_n = read_u32_le(rest, 0)?;
        let seed = read_u64_le(rest, 4)?;
        let bits = rest[12];
        let byte_len = read_u32_le(rest, 13)? as usize;
        let payload = &rest[17..];
        if payload.len() != byte_len {
          return Err(FormatErr::InvalidBlock(Box::from(
            "ribbon byte length mismatch",
          )));
        }
        let owned = Ribbon::from_parts(seed, slot_n, bits, payload.into())
          .map_err(|_| FormatErr::InvalidBlock(Box::from("invalid Ribbon layout")))?;
        Ok(Self {
          kind: FilterKind::Ribbon,
          inner: FilterInner::Ribbon(owned),
        })
      }
      other => Err(FormatErr::InvalidBlock(
        format!("unknown filter kind {other}").into(),
      )),
    }
  }
}

fn read_u32_le(buf: &[u8], off: usize) -> FormatResult<u32> {
  let slice = buf.get(off..off + 4).ok_or(FormatErr::Truncated)?;
  let mut arr = [0_u8; 4];
  arr.copy_from_slice(slice);
  Ok(u32::from_le_bytes(arr))
}

fn read_u64_le(buf: &[u8], off: usize) -> FormatResult<u64> {
  let slice = buf.get(off..off + 8).ok_or(FormatErr::Truncated)?;
  let mut arr = [0_u8; 8];
  arr.copy_from_slice(slice);
  Ok(u64::from_le_bytes(arr))
}
