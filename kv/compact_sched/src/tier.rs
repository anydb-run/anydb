//! Tiered block-size, compression codec, and static filter selection policies.

use anydb_kv_compact_spi::{JobCompressionKind, JobFilterKind, JobKeyDomain, JobTierSpec};

const MIN_BLOCK_BYTE: u32 = 4 * 1024;
const MAX_BLOCK_BYTE: u32 = 64 * 1024;
const DEFAULT_HOT_BLOCK_BYTE: u32 = 16 * 1024;
const DEFAULT_COLD_BLOCK_BYTE: u32 = 32 * 1024;

/// Declarative per-tier SST encoding and static filter policy fixed onto compaction metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TierPolicy {
  /// Maximum LSM level treated as hot/warm before switching to cold compression and larger blocks.
  pub hot_max_level: u8,
  /// Target data block size in bytes for levels `<= hot_max_level`.
  pub hot_block_byte: u32,
  /// Target data block size in bytes for levels `> hot_max_level` (e.g. 32 KiB or 64 KiB).
  pub cold_block_byte: u32,
  /// Enables block compression; when `false`, all tiers emit `JobCompressionKind::Raw`.
  pub compression_enabled: bool,
  /// Compression codec applied on hot/warm levels when `compression_enabled == true`.
  pub hot_compression: JobCompressionKind,
  /// Compression codec applied on cold bottom levels when `compression_enabled == true`.
  pub cold_compression: JobCompressionKind,
  /// Enables static `xor_filter` construction; when `false`, emits `JobFilterKind::Omit`.
  pub filter_enabled: bool,
  /// Target bits per key used for `FastLocalBloom` and `Bf8` fallback filters.
  pub bits_per_key: u8,
  /// Result bit width used for cold `Ribbon` filters (`1..=8`).
  pub ribbon_result_bits: u8,
  /// Maximum prefix length indexed by `RangeDigest` (`0` disables range digests).
  pub range_digest_max_len: u8,
  /// Omits static filter blocks for tiny SSTs below 128 keys.
  pub small_sst_omit_filter: bool,
  /// Point-filter hash key domain stored in compacted output SSTs.
  pub key_domain: JobKeyDomain,
}

impl Default for TierPolicy {
  fn default() -> Self {
    Self {
      hot_max_level: 1,
      hot_block_byte: DEFAULT_HOT_BLOCK_BYTE,
      cold_block_byte: DEFAULT_COLD_BLOCK_BYTE,
      compression_enabled: true,
      hot_compression: JobCompressionKind::Lz4Frame,
      cold_compression: JobCompressionKind::Mzstd,
      filter_enabled: true,
      bits_per_key: 10,
      ribbon_result_bits: 8,
      range_digest_max_len: 16,
      small_sst_omit_filter: false,
      key_domain: JobKeyDomain::FullKey,
    }
  }
}

impl TierPolicy {
  /// Returns a policy with compression and static filters explicitly disabled (`Raw` + `Omit`).
  #[must_use]
  pub const fn disabled(block_size_byte: u32) -> Self {
    let clamped = clamp_block_byte(block_size_byte);
    Self {
      hot_max_level: 1,
      hot_block_byte: clamped,
      cold_block_byte: clamped,
      compression_enabled: false,
      hot_compression: JobCompressionKind::Raw,
      cold_compression: JobCompressionKind::Raw,
      filter_enabled: false,
      bits_per_key: 0,
      ribbon_result_bits: 0,
      range_digest_max_len: 0,
      small_sst_omit_filter: true,
      key_domain: JobKeyDomain::FullKey,
    }
  }

  /// Overrides cold-tier block size in bytes, clamped to `[4 KiB, 64 KiB]`.
  #[must_use]
  pub const fn with_cold_block_byte(mut self, block_size_byte: u32) -> Self {
    self.cold_block_byte = clamp_block_byte(block_size_byte);
    self
  }

  /// Overrides hot-tier block size in bytes, clamped to `[4 KiB, 64 KiB]`.
  #[must_use]
  pub const fn with_hot_block_byte(mut self, block_size_byte: u32) -> Self {
    self.hot_block_byte = clamp_block_byte(block_size_byte);
    self
  }

  /// Resolves the exact [`JobTierSpec`] persisted for a compaction job targeting `target_level`.
  #[must_use]
  pub const fn resolve(&self, target_level: u8) -> JobTierSpec {
    let is_hot = target_level <= self.hot_max_level;
    let raw_block = if is_hot {
      self.hot_block_byte
    } else {
      self.cold_block_byte
    };
    let compression = if !self.compression_enabled {
      JobCompressionKind::Raw
    } else if is_hot {
      self.hot_compression
    } else {
      self.cold_compression
    };
    let (filter, filter_param) = if !self.filter_enabled {
      (JobFilterKind::Omit, 0)
    } else {
      match target_level {
        0 => (JobFilterKind::FastLocalBloom, clamp_bpk(self.bits_per_key)),
        1 => (JobFilterKind::Bf8, clamp_bpk(self.bits_per_key)),
        _ => (JobFilterKind::Ribbon, clamp_ribbon(self.ribbon_result_bits)),
      }
    };
    JobTierSpec {
      block_size_byte: clamp_block_byte(raw_block),
      compression,
      filter,
      filter_param,
      range_digest_max_len: if self.filter_enabled {
        self.range_digest_max_len
      } else {
        0
      },
      small_sst_omit_filter: self.small_sst_omit_filter,
      key_domain: self.key_domain,
    }
  }
}

#[inline]
const fn clamp_block_byte(v: u32) -> u32 {
  if v < MIN_BLOCK_BYTE {
    MIN_BLOCK_BYTE
  } else if v > MAX_BLOCK_BYTE {
    MAX_BLOCK_BYTE
  } else {
    v
  }
}

#[inline]
const fn clamp_bpk(v: u8) -> u8 {
  if v == 0 {
    10
  } else if v > 64 {
    64
  } else {
    v
  }
}

#[inline]
const fn clamp_ribbon(v: u8) -> u8 {
  if v == 0 || v > 8 { 8 } else { v }
}
