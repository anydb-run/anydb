//! Tiered SST builder policy wiring and output encoding/filter metrics.

use anydb_kv_compact_spi::JobTierSpec;
use anydb_kv_format::{
  CodecKind, DEFAULT_BLOCK_SIZE, EntryKind, FilterKeyDomain, FilterPolicy, FormatErr,
  SstStreamBuilder,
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
  /// Explicitly disable block compression (`CodecKind::Raw`).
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
  pub compression: CodecKind,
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
  /// Total tombstones written (physical `EntryKind::Delete` plus MVCC `0x00`/`0x02`).
  pub tombstone_cnt: u64,
  /// Logical MVCC `0x00`/`0x02` tombstones written (`UserKeyPrefix` domain only).
  pub mvcc_tombstone_cnt: u64,
  /// Retained `Scratch` capacity inside the filter builder (bytes).
  pub scratch_bytes: usize,
}

const MVCC_TRAILER_LEN: usize = 13;
const MVCC_KIND_DATA: u8 = 0x01;
const MVCC_VAL_DELETE: u8 = 0x00;
const MVCC_VAL_DELETE_SOURCED: u8 = 0x02;

pub(crate) type MvccKeyParts<'a> = (&'a [u8], u64, u32);

pub(crate) fn parse_mvcc_key_parts(key: &[u8]) -> Option<MvccKeyParts<'_>> {
  let user_len = key.len().checked_sub(MVCC_TRAILER_LEN)?;
  let (user_prefix, trailer) = key.split_at(user_len);
  if trailer[12] != MVCC_KIND_DATA {
    return None;
  }
  let ms_arr = <[u8; 8]>::try_from(trailer.get(..8)?).ok()?;
  let log_arr = <[u8; 4]>::try_from(trailer.get(8..12)?).ok()?;
  Some((
    user_prefix,
    !u64::from_be_bytes(ms_arr),
    !u32::from_be_bytes(log_arr),
  ))
}

pub(crate) fn is_mvcc_delete_val(val: &[u8]) -> Option<bool> {
  match val.split_last()? {
    (&MVCC_VAL_DELETE, []) => Some(true),
    (&MVCC_VAL_DELETE_SOURCED, [_]) => Some(true),
    (&1, _) => Some(false),
    (&3, [_, ..]) => Some(false),
    _ => None,
  }
}

#[inline]
pub(crate) fn parse_mvcc_live_val(val: &[u8]) -> Option<&[u8]> {
  match val.split_last()? {
    (&1, rest) => Some(rest),
    (&3, [rest @ .., _]) => Some(rest),
    _ => None,
  }
}

#[inline]
pub(crate) fn is_mvcc_logical_tombstone(
  domain: FilterKeyDomain,
  key: &[u8],
  kind: EntryKind,
  val: &[u8],
) -> bool {
  if domain != FilterKeyDomain::UserKeyPrefix || kind != EntryKind::Put {
    return false;
  }
  parse_mvcc_key_parts(key).is_some() && is_mvcc_delete_val(val) == Some(true)
}

#[inline]
pub(crate) fn record_output_entry(
  report: &mut TierSstReport,
  domain: FilterKeyDomain,
  key: &[u8],
  kind: EntryKind,
  val: &[u8],
) {
  report.entry_cnt += 1;
  report.raw_kv_bytes = report
    .raw_kv_bytes
    .saturating_add((key.len() + val.len()) as u64);
  if kind == EntryKind::Delete {
    report.tombstone_cnt = report.tombstone_cnt.saturating_add(1);
  } else if is_mvcc_logical_tombstone(domain, key, kind, val) {
    report.tombstone_cnt = report.tombstone_cnt.saturating_add(1);
    report.mvcc_tombstone_cnt = report.mvcc_tombstone_cnt.saturating_add(1);
  }
}

fn map_fmt_err(err: FormatErr) -> CompactErr {
  CompactErr::Internal(err.to_string().into())
}

fn resolve_builder_params(
  target_level: u8,
  ext_spec: Option<&JobTierSpec>,
  cfg: Option<&TierCompactCfg>,
) -> (usize, CodecKind, FilterPolicy, Option<u8>, bool) {
  if let Some(spec) = ext_spec {
    let compression = if cfg.is_some_and(|c| c.disable_compression) {
      CodecKind::Raw
    } else {
      spec.compression
    };
    let filter = if cfg.is_some_and(|c| c.disable_filter) {
      FilterPolicy::Omit
    } else {
      spec.filter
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
        CodecKind::Raw
      } else if is_cold {
        CodecKind::MzstdFrame
      } else {
        CodecKind::Lz4Fast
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
        CodecKind::MzstdFrame
      } else {
        CodecKind::Lz4Fast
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

/// Constructs an [`SstStreamBuilder`] honoring [`JobTierSpec`] / [`TierCompactCfg`] and the
/// verified `inherited_domain` from input SSTs, returning
/// `(SstStreamBuilder, CodecKind, FilterPolicy, block_size_byte)`.
pub fn build_sst_builder(
  target_level: u8,
  ext_spec: Option<&JobTierSpec>,
  cfg: Option<&TierCompactCfg>,
  inherited_domain: FilterKeyDomain,
) -> CompactResult<(SstStreamBuilder, CodecKind, FilterPolicy, usize)> {
  let (block_size, compression, filter, range_max, small_omit) =
    resolve_builder_params(target_level, ext_spec, cfg);
  // A codec choice cannot change the order in which the merge emits keys.
  if cfg
    .and_then(|c| c.key_domain)
    .is_some_and(|d| d != inherited_domain)
    || ext_spec.is_some_and(|spec| spec.key_domain != inherited_domain)
  {
    return Err(CompactErr::InvalidInput(
      "requested output key domain differs from input SSTs".into(),
    ));
  }
  let mut builder = SstStreamBuilder::new(block_size)
    .with_compression(compression)
    .with_filter_policy(filter)
    .map_err(map_fmt_err)?
    .with_key_domain(inherited_domain)
    .with_small_sst_omit_filter(small_omit);
  if let Some(max_len) = range_max {
    builder = builder.with_range_digest_max_len(max_len);
  }
  Ok((builder, compression, filter, block_size))
}
