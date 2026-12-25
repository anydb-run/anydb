//! Tiered SST builder policy wiring and output encoding/filter metrics.

use anydb_kv_compact_spi::{JobCompressionKind, JobFilterKind, JobKeyDomain, JobTierSpec};
use anydb_kv_format::{
  CompressionKind, DEFAULT_BLOCK_SIZE, FilterKeyDomain, FilterPolicy, FormatErr, SstBuilder,
};
use anydb_spi_compact::{CompactErr, CompactResult};

/// Worker-side fallback policy controlling tiered block sizing and explicit disable flags.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TierCompactCfg {
  /// Minimum target level treated as cold storage (default `2`).
  pub cold_level_min: u8,
  /// Block size in bytes for hot levels (`< cold_level_min`).
  pub hot_block_byte: usize,
  /// Block size in bytes for cold levels (`>= cold_level_min`, e.g. 32 KiB or 64 KiB).
  pub cold_block_byte: usize,
  /// Explicitly disable block compression (`CompressionKind::Raw`).
  pub disable_compression: bool,
  /// Explicitly disable static `xor_filter` construction (`FilterPolicy::Omit`).
  pub disable_filter: bool,
  /// Optional override for `RangeDigest` prefix length (`Some(0)` disables range digests).
  pub range_digest_max_len: Option<u8>,
  /// Optional override for the output SST point-filter hash domain (`None` inherits from inputs/job).
  pub key_domain: Option<FilterKeyDomain>,
}

impl Default for TierCompactCfg {
  fn default() -> Self {
    Self {
      cold_level_min: 2,
      hot_block_byte: DEFAULT_BLOCK_SIZE,
      cold_block_byte: 32 * 1024,
      disable_compression: false,
      disable_filter: false,
      range_digest_max_len: None,
      key_domain: None,
    }
  }
}

/// Resolved encoding parameters plus output metrics collected during SST compaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TierSstReport {
  /// Target LSM level of the output SST.
  pub target_level: u8,
  /// Configured target uncompressed block size in bytes.
  pub block_size_byte: usize,
  /// Applied compression codec.
  pub compression: CompressionKind,
  /// Applied static filter policy.
  pub filter_policy: FilterPolicy,
  /// Total uncompressed key+value payload bytes fed into the builder.
  pub raw_kv_bytes: u64,
  /// Final encoded SST object byte length.
  pub encoded_bytes: u64,
  /// Number of data blocks emitted.
  pub block_cnt: usize,
  /// Number of live entries written.
  pub entry_cnt: usize,
  /// Retained `Scratch` capacity inside the filter builder (bytes).
  pub scratch_bytes: usize,
}

fn map_fmt_err(err: FormatErr) -> CompactErr {
  CompactErr::Internal(err.to_string().into())
}

/// Resolves deterministic `(block_size_byte, CompressionKind, FilterPolicy, range_max_len, small_omit)`
/// from persisted job metadata (`ext_spec`), worker fallback (`cfg`), or level defaults.
pub fn resolve_builder_params(
  target_level: u8,
  ext_spec: Option<&JobTierSpec>,
  cfg: Option<&TierCompactCfg>,
) -> (usize, CompressionKind, FilterPolicy, Option<u8>, bool) {
  if let Some(spec) = ext_spec {
    let compression = if cfg.is_some_and(|c| c.disable_compression) {
      CompressionKind::Raw
    } else {
      match spec.compression {
        JobCompressionKind::Raw => CompressionKind::Raw,
        JobCompressionKind::Lz4Frame => CompressionKind::Lz4Frame,
        JobCompressionKind::Mzstd => CompressionKind::Mzstd,
      }
    };
    let filter = if cfg.is_some_and(|c| c.disable_filter) {
      FilterPolicy::Omit
    } else {
      match spec.filter {
        JobFilterKind::Omit => FilterPolicy::Omit,
        JobFilterKind::FastLocalBloom => FilterPolicy::FastLocalBloom {
          bits_per_key: spec.filter_param.clamp(1, 64),
        },
        JobFilterKind::Bf8 => FilterPolicy::Bf8 {
          fallback_bits_per_key: spec.filter_param.clamp(1, 64),
        },
        JobFilterKind::Ribbon => FilterPolicy::Ribbon {
          result_bits: spec.filter_param.clamp(1, 8),
        },
      }
    };
    let range_max = cfg
      .and_then(|c| c.range_digest_max_len)
      .or(Some(spec.range_digest_max_len));
    return (
      spec.block_size_byte as usize,
      compression,
      filter,
      range_max,
      spec.small_sst_omit_filter,
    );
  }

  let (block_size, compression, mut filter, range_max) = match cfg {
    Some(c) => {
      let is_cold = target_level >= c.cold_level_min;
      let block_size = if is_cold {
        c.cold_block_byte
      } else {
        c.hot_block_byte
      };
      let compression = if c.disable_compression {
        CompressionKind::Raw
      } else if is_cold {
        CompressionKind::Mzstd
      } else {
        CompressionKind::Lz4Frame
      };
      let filter = if c.disable_filter {
        FilterPolicy::Omit
      } else {
        FilterPolicy::for_level(target_level)
      };
      (block_size, compression, filter, c.range_digest_max_len)
    }
    None => {
      let compression = if target_level >= 2 {
        CompressionKind::Mzstd
      } else {
        CompressionKind::Lz4Frame
      };
      (
        DEFAULT_BLOCK_SIZE,
        compression,
        FilterPolicy::for_level(target_level),
        None,
      )
    }
  };
  if cfg.is_some_and(|c| c.disable_filter) {
    filter = FilterPolicy::Omit;
  }
  (block_size, compression, filter, range_max, false)
}

/// Constructs an [`SstBuilder`] honoring [`JobTierSpec`] / [`TierCompactCfg`], returning the
/// resolved `(SstBuilder, CompressionKind, FilterPolicy, block_size_byte)`.
pub fn build_sst_builder(
  target_level: u8,
  ext_spec: Option<&JobTierSpec>,
  cfg: Option<&TierCompactCfg>,
) -> CompactResult<(SstBuilder, CompressionKind, FilterPolicy, usize)> {
  build_sst_builder_with_domain(target_level, ext_spec, cfg, FilterKeyDomain::FullKey)
}

pub(crate) fn build_sst_builder_with_domain(
  target_level: u8,
  ext_spec: Option<&JobTierSpec>,
  cfg: Option<&TierCompactCfg>,
  inherited_domain: FilterKeyDomain,
) -> CompactResult<(SstBuilder, CompressionKind, FilterPolicy, usize)> {
  let (block_size, compression, filter, range_max, small_omit) =
    resolve_builder_params(target_level, ext_spec, cfg);
  let key_domain = if let Some(spec) = ext_spec
    && spec.key_domain == JobKeyDomain::MvccUserKey
  {
    FilterKeyDomain::UserKeyPrefix
  } else if let Some(domain) = cfg.and_then(|c| c.key_domain) {
    domain
  } else {
    inherited_domain
  };
  let mut builder = SstBuilder::new(block_size)
    .with_compression(compression)
    .with_filter_policy(filter)
    .map_err(map_fmt_err)?
    .with_key_domain(key_domain)
    .with_small_sst_omit_filter(small_omit);
  if let Some(max_len) = range_max {
    builder = builder.with_range_digest_max_len(max_len);
  }
  Ok((builder, compression, filter, block_size))
}
