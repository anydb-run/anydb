//! Tiered block-size, compression codec, and static filter selection policies.

use anydb_kv_compact_spi::JobTierSpec;
use anydb_kv_format::{CompressionKind, FilterKeyDomain, FilterPolicy};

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
  /// Enables block compression; when `false`, all tiers emit `CompressionKind::Raw`.
  pub compression_enabled: bool,
  /// Compression codec applied on hot/warm levels when `compression_enabled == true`.
  pub hot_compression: CompressionKind,
  /// Compression codec applied on cold bottom levels when `compression_enabled == true`.
  pub cold_compression: CompressionKind,
  /// Enables static filter construction; when `false`, emits `FilterPolicy::Omit`.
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
  pub key_domain: FilterKeyDomain,
}

impl Default for TierPolicy {
  fn default() -> Self {
    Self {
      hot_max_level: 1,
      hot_block_byte: DEFAULT_HOT_BLOCK_BYTE,
      cold_block_byte: DEFAULT_COLD_BLOCK_BYTE,
      compression_enabled: true,
      hot_compression: CompressionKind::Lz4Frame,
      cold_compression: CompressionKind::Mzstd,
      filter_enabled: true,
      bits_per_key: 10,
      ribbon_result_bits: 8,
      range_digest_max_len: 16,
      small_sst_omit_filter: false,
      key_domain: FilterKeyDomain::FullKey,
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
      hot_compression: CompressionKind::Raw,
      cold_compression: CompressionKind::Raw,
      filter_enabled: false,
      bits_per_key: 0,
      ribbon_result_bits: 0,
      range_digest_max_len: 0,
      small_sst_omit_filter: true,
      key_domain: FilterKeyDomain::FullKey,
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
      CompressionKind::Raw
    } else if is_hot {
      self.hot_compression
    } else {
      self.cold_compression
    };
    let filter = if !self.filter_enabled {
      FilterPolicy::Omit
    } else {
      match target_level {
        0 => FilterPolicy::FastLocalBloom {
          bits_per_key: clamp_bpk(self.bits_per_key),
        },
        1 => FilterPolicy::Bf8 {
          fallback_bits_per_key: clamp_bpk(self.bits_per_key),
        },
        _ => FilterPolicy::Ribbon {
          result_bits: clamp_ribbon(self.ribbon_result_bits),
        },
      }
    };
    JobTierSpec {
      block_size_byte: clamp_block_byte(raw_block),
      compression,
      filter,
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
