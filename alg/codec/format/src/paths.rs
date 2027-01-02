//! Shared object-storage key formatting and parsing for shard manifests, edits, SSTs, and WALs.

use crate::error::{FormatErr, FormatResult};

const SEQ_WIDTH: usize = 20;

#[inline]
fn parse_fixed_u64(suffix: &str, label: &str) -> FormatResult<u64> {
  if suffix.len() != SEQ_WIDTH || !suffix.bytes().all(|b| b.is_ascii_digit()) {
    return Err(FormatErr::InvalidBlock(
      format!("invalid 20-digit {label} suffix: {suffix}").into(),
    ));
  }
  suffix
    .parse::<u64>()
    .map_err(|_| FormatErr::InvalidBlock(format!("invalid u64 {label}: {suffix}").into()))
}

/// Normalizes a scope string (`shard/<id>`, `shard:<id>`, or `<id>`) to its bare shard segment.
#[inline]
pub fn shard_segment(scope: &str) -> &str {
  scope
    .strip_prefix("shard/")
    .or_else(|| scope.strip_prefix("shard:"))
    .map_or(scope, |seg| seg)
}

/// Validates and extracts a single path-safe shard segment from `scope`,
/// rejecting empty segments, path separators, NUL bytes, `.` and `..`.
#[inline]
pub fn try_shard_segment(scope: &str) -> FormatResult<&str> {
  let seg = shard_segment(scope);
  if seg.is_empty() || seg == "." || seg.contains("..") || seg.contains(['/', '\\', '\0']) {
    return Err(FormatErr::InvalidBlock(
      format!("unsafe shard scope segment: {scope}").into(),
    ));
  }
  Ok(seg)
}

/// Parses the canonical numeric shard identifier encoded in `scope`.
pub fn scope_shard_id(scope: &str) -> FormatResult<u64> {
  let seg = shard_segment(scope);
  if seg.is_empty() || !seg.bytes().all(|b| b.is_ascii_digit()) {
    return Err(FormatErr::InvalidBlock(
      format!("non-numeric shard scope: {scope}").into(),
    ));
  }
  if seg != "0" && seg.starts_with('0') {
    return Err(FormatErr::InvalidBlock(
      format!("leading-zero shard scope: {scope}").into(),
    ));
  }
  seg
    .parse::<u64>()
    .map_err(|_| FormatErr::InvalidBlock(format!("overflow shard scope: {scope}").into()))
}

/// Formats the shard manifest checkpoint object key (`shard/<shard_id>/manifest`).
#[inline]
pub fn shard_manifest_key(shard_id: u64) -> String {
  format!("shard/{shard_id}/manifest")
}

/// Formats the prefix listing all incremental manifest edits (`shard/<shard_id>/manifest.edit/`).
#[inline]
pub fn manifest_edit_prefix(shard_id: u64) -> String {
  format!("shard/{shard_id}/manifest.edit/")
}

/// Formats one incremental manifest edit key (`shard/<shard_id>/manifest.edit/<seq:020>`).
#[inline]
pub fn manifest_edit_key(shard_id: u64, seq: u64) -> String {
  format!("shard/{shard_id}/manifest.edit/{seq:020}")
}

/// Parses an incremental manifest edit sequence number under `prefix`.
#[inline]
pub fn parse_manifest_edit_seq(prefix: &str, key: &str) -> FormatResult<u64> {
  let suffix = key.strip_prefix(prefix).ok_or_else(|| {
    FormatErr::InvalidBlock(format!("manifest edit key {key} missing prefix {prefix}").into())
  })?;
  parse_fixed_u64(suffix, "manifest edit seq")
}

/// Formats the SST prefix for an arbitrary scope (`shard/<seg>/sst/`).
#[inline]
pub fn sst_prefix_for_scope(scope: &str) -> String {
  format!("shard/{}/sst/", shard_segment(scope))
}

/// Validates `scope` against path-traversal escapes before formatting `shard/<seg>/sst/`.
#[inline]
pub fn try_sst_prefix_for_scope(scope: &str) -> FormatResult<String> {
  Ok(format!("shard/{}/sst/", try_shard_segment(scope)?))
}

/// Formats the SST prefix for a numeric shard (`shard/<shard_id>/sst/`).
#[inline]
pub fn sst_prefix(shard_id: u64) -> String {
  format!("shard/{shard_id}/sst/")
}

/// Formats the immutable SST object key for a numeric shard (`shard/<shard_id>/sst/<sst_id:020>`).
#[inline]
pub fn shard_sst_key(shard_id: u64, sst_id: u64) -> String {
  format!("shard/{shard_id}/sst/{sst_id:020}")
}

/// Formats the immutable SST object key for `scope` (`shard/<seg>/sst/<sst_id:020>`).
#[inline]
pub fn sst_obj_key(scope: &str, sst_id: u64) -> String {
  format!("shard/{}/sst/{sst_id:020}", shard_segment(scope))
}

/// Validates `scope` against path-traversal escapes before formatting `shard/<seg>/sst/<sst_id:020>`.
#[inline]
pub fn try_sst_obj_key(scope: &str, sst_id: u64) -> FormatResult<String> {
  Ok(format!(
    "shard/{}/sst/{sst_id:020}",
    try_shard_segment(scope)?
  ))
}

/// Parses a 20-digit SST identifier under `prefix`.
#[inline]
pub fn parse_sst_key_id(prefix: &str, key: &str) -> FormatResult<u64> {
  let suffix = key.strip_prefix(prefix).ok_or_else(|| {
    FormatErr::InvalidBlock(format!("sst key {key} missing prefix {prefix}").into())
  })?;
  parse_fixed_u64(suffix, "sst id")
}

/// Formats the WAL prefix for a numeric shard (`shard/<shard_id>/wal/`).
#[inline]
pub fn wal_prefix(shard_id: u64) -> String {
  format!("shard/{shard_id}/wal/")
}

/// Formats a sealed WAL segment key (`shard/<shard_id>/wal/<seq:020>`).
#[inline]
pub fn wal_key(shard_id: u64, seq: u64) -> String {
  format!("shard/{shard_id}/wal/{seq:020}")
}

/// Parses a 20-digit WAL sequence number under `prefix`.
#[inline]
pub fn parse_wal_seq(prefix: &str, key: &str) -> FormatResult<u64> {
  let suffix = key.strip_prefix(prefix).ok_or_else(|| {
    FormatErr::InvalidBlock(format!("wal key {key} missing prefix {prefix}").into())
  })?;
  parse_fixed_u64(suffix, "wal seq")
}
