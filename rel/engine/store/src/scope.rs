//! Physical-table row prefixes and fine-grained SSI range-epoch keys.
//!
//! Every row key is `b't' || u64_be(phys_table_id) || b'r'` followed by the row
//! handle, and every index key is `b't' || u64_be(phys_table_id) || b'i' || u64_be(index_id)`
//! followed by the encoded key columns. There is no shared-table scope layer.
//!
//! Serializable predicate epochs live under the table's own `b's'` domain
//! (`b't' || u64_be(phys_table_id) || b's'`), ordered by domain and key so
//! single-shard table writes keep 1PC while range scans validate only the
//! exact `[begin, end)` interval they covered.

use anydb_base::KeyRange;
use anydb_catalog::FIRST_USER_PHYS_TABLE_ID;
use anydb_spi_rel::{rel_table_range, table_prefix};
use anydb_spi_type::TableId as SpiTableId;
use anydb_tuple::{
  ID_LEN, INDEX_TAG, PREFIX_LEN, ROW_TAG, SSI_TAG, TABLE_PREFIX, push_index_prefix,
  push_record_prefix, table_end,
};

use crate::error::{Error, Result};

/// Domain tag prefix for predicate epochs of one table.
const SSI_KEY_TAG: u8 = 0x00;

/// Domain tag for base-table row write epochs.
const SSI_DOMAIN_ROW: u8 = b'r';

/// Domain tag for secondary-index write epochs.
const SSI_DOMAIN_INDEX: u8 = b'i';

/// Domain tag for raw key write epochs outside `b'i'`/`b'r'`.
const SSI_DOMAIN_RAW: u8 = b'x';

/// Inclusive start and exclusive end of one SSI epoch interval.
pub type SsiInterval = (Vec<u8>, Vec<u8>);

/// Builds the leading `b't' || u64_be(phys_table_id)` table prefix through
/// `anydb_spi_rel`, returning `None` for negative physical table identifiers.
#[inline]
fn table_prefix_for(phys_table_id: i64) -> Option<Vec<u8>> {
  let table_id = u64::try_from(phys_table_id).ok()?;
  table_prefix(false, &[], SpiTableId::new(table_id)).ok()
}

/// Builds the R03 `<table_prefix>` (`b's' || u8(shard_len) || shard || u64_be(table_id)`
/// when colocated, or `b't' || u64_be(table_id)` otherwise).
fn rel_table_prefix(colocated: bool, shard: &[u8], table_id: SpiTableId) -> Result<Vec<u8>> {
  table_prefix(colocated, shard, table_id)
    .map_err(|_| Error::Unsupported("shard key length exceeds 255 bytes"))
}

/// Builds `<table_prefix> || b's' || 0x00`.
fn ssi_prefix_for(tbl_pfx: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(tbl_pfx.len() + 2);
  out.extend_from_slice(tbl_pfx);
  out.push(SSI_TAG);
  out.push(SSI_KEY_TAG);
  out
}

/// Builds `<table_prefix> || tag`.
fn domain_prefix_for(tbl_pfx: &[u8], tag: u8) -> Vec<u8> {
  let mut out = Vec::with_capacity(tbl_pfx.len() + 1);
  out.extend_from_slice(tbl_pfx);
  out.push(tag);
  out
}

/// Classifies a logical key belonging to `tbl_pfx` into its SSI domain tag and tail.
fn table_key_domain_for<'a>(tbl_pfx: &[u8], key: &'a [u8]) -> Option<(u8, &'a [u8])> {
  if key.len() <= tbl_pfx.len() || !key.starts_with(tbl_pfx) {
    return None;
  }
  let tail = &key[tbl_pfx.len() + 1..];
  match key[tbl_pfx.len()] {
    ROW_TAG => Some((SSI_DOMAIN_ROW, tail)),
    INDEX_TAG => Some((SSI_DOMAIN_INDEX, tail)),
    _ => None,
  }
}

/// Order-preserving SSI write-epoch key under `tbl_pfx || b's' || 0x00`.
fn ssi_write_key_for(tbl_pfx: &[u8], key: &[u8]) -> Vec<u8> {
  let mut out = ssi_prefix_for(tbl_pfx);
  match table_key_domain_for(tbl_pfx, key) {
    Some((domain, tail)) => {
      out.reserve(1 + tail.len());
      out.push(domain);
      out.extend_from_slice(tail);
    }
    None => {
      out.reserve(1 + key.len());
      out.push(SSI_DOMAIN_RAW);
      out.extend_from_slice(key);
    }
  }
  out
}

/// Exact disjoint decomposition of `[begin, end)` under `tbl_pfx || b's' || 0x00`.
fn ssi_range_interval_for(tbl_pfx: &[u8], begin: &[u8], end: &[u8]) -> Vec<SsiInterval> {
  if !end.is_empty() && begin >= end {
    return Vec::new();
  }
  let prefix = ssi_prefix_for(tbl_pfx);
  if begin.is_empty() && end.is_empty() {
    return vec![KeyRange::prefix_range(&prefix).to_kv_bounds()];
  }
  let dom_len = tbl_pfx.len() + 1;
  let idx_begin = domain_prefix_for(tbl_pfx, INDEX_TAG);
  let idx_end = domain_prefix_for(tbl_pfx, INDEX_TAG.saturating_add(1));
  let row_begin = domain_prefix_for(tbl_pfx, ROW_TAG);
  let row_end = domain_prefix_for(tbl_pfx, ROW_TAG.saturating_add(1));
  let mut out = Vec::new();

  if let Some((lo, hi)) = intersect_half_open(begin, end, &idx_begin, &idx_end) {
    push_domain_interval(
      &mut out,
      &prefix,
      SSI_DOMAIN_INDEX,
      &lo[dom_len..],
      (hi != idx_end.as_slice()).then(|| &hi[dom_len..]),
    );
  }
  if let Some((lo, hi)) = intersect_half_open(begin, end, &row_begin, &row_end) {
    push_domain_interval(
      &mut out,
      &prefix,
      SSI_DOMAIN_ROW,
      &lo[dom_len..],
      (hi != row_end.as_slice()).then(|| &hi[dom_len..]),
    );
  }
  // Raw gap before `b'i'`.
  if begin < idx_begin.as_slice() {
    let raw_hi = if end.is_empty() || end > idx_begin.as_slice() {
      idx_begin.as_slice()
    } else {
      end
    };
    push_raw_interval(&mut out, &prefix, begin, Some(raw_hi));
  }
  // Raw gap between `b'j'` and `b'r'`.
  if let Some((lo, hi)) = intersect_half_open(begin, end, &idx_end, &row_begin) {
    push_raw_interval(&mut out, &prefix, lo, Some(hi));
  }
  // Raw gap at or after `b's'`.
  if end.is_empty() || end > row_end.as_slice() {
    let raw_lo = if begin > row_end.as_slice() {
      begin
    } else {
      row_end.as_slice()
    };
    let raw_hi = (!end.is_empty()).then_some(end);
    push_raw_interval(&mut out, &prefix, raw_lo, raw_hi);
  }
  out
}

/// Row prefix of one physical table.
pub fn row_prefix(phys_table_id: i64) -> Vec<u8> {
  let mut out = Vec::with_capacity(PREFIX_LEN);
  push_record_prefix(&mut out, phys_table_id);
  out
}

/// Half-open range covering every row of one physical table.
pub fn row_range(phys_table_id: i64) -> KeyRange {
  KeyRange::prefix_range(&row_prefix(phys_table_id))
}

/// Half-open range covering every entry of one secondary index.
pub fn index_range(phys_table_id: i64, index_id: i64) -> KeyRange {
  let mut prefix = Vec::with_capacity(PREFIX_LEN + ID_LEN);
  push_index_prefix(&mut prefix, phys_table_id, index_id);
  KeyRange::prefix_range(&prefix)
}

/// Half-open range covering every SSI epoch key of one physical table.
///
/// A negative physical table identifier maps to the empty range `[[0], [0])`.
pub fn ssi_table_range(phys_table_id: i64) -> KeyRange {
  match table_prefix_for(phys_table_id) {
    Some(tbl_pfx) => KeyRange::prefix_range(&ssi_prefix_for(&tbl_pfx)),
    None => KeyRange::new([0], [0]),
  }
}

/// Order-preserving SSI write-epoch key for one mutated table, index, or raw key.
///
/// A negative physical table identifier yields an empty key.
pub fn ssi_write_key(phys_table_id: i64, key: &[u8]) -> Vec<u8> {
  match table_prefix_for(phys_table_id) {
    Some(tbl_pfx) => ssi_write_key_for(&tbl_pfx, key),
    None => Vec::new(),
  }
}

/// Exact decomposition of a logical `[begin, end)` interval into disjoint
/// SSI epoch intervals for one physical table.
///
/// Every writable key inside `[begin, end)` maps its `ssi_write_key` into
/// one of the returned intervals, including cross-index/row ranges and raw
/// gaps between `b'i'` and `b'r'`. An empty `(begin, end)` pair denotes the entire
/// table.
///
/// A negative physical table identifier yields no intervals.
pub fn ssi_range_interval_li(phys_table_id: i64, begin: &[u8], end: &[u8]) -> Vec<SsiInterval> {
  match table_prefix_for(phys_table_id) {
    Some(tbl_pfx) => ssi_range_interval_for(&tbl_pfx, begin, end),
    None => Vec::new(),
  }
}

/// Order-preserving SSI write-epoch key for one R03 `(colocated, shard, table_id)` key
/// placed under `<table_prefix> || b's' || 0x00` to preserve shard colocation.
pub(crate) fn ssi_rel_write_key(
  colocated: bool,
  shard: &[u8],
  table_id: SpiTableId,
  key: &[u8],
) -> Result<Vec<u8>> {
  let tbl_pfx = rel_table_prefix(colocated, shard, table_id)?;
  Ok(ssi_write_key_for(&tbl_pfx, key))
}

/// Exact disjoint decomposition of `[begin, end)` into SSI epoch intervals for one
/// R03 `(colocated, shard, table_id)` table.
pub(crate) fn ssi_rel_range_interval_li(
  colocated: bool,
  shard: &[u8],
  table_id: SpiTableId,
  begin: &[u8],
  end: &[u8],
) -> Result<Vec<SsiInterval>> {
  let tbl_pfx = rel_table_prefix(colocated, shard, table_id)?;
  Ok(ssi_range_interval_for(&tbl_pfx, begin, end))
}

/// Whether `[begin, end)` is a finite interval contained in R03 `(colocated, shard, table_id)`.
pub(crate) fn is_within_rel_table_bounds(
  colocated: bool,
  shard: &[u8],
  table_id: SpiTableId,
  begin: &[u8],
  end: &[u8],
) -> Result<bool> {
  if begin.is_empty() || end.is_empty() {
    return Ok(false);
  }
  let (tbl_start, tbl_end) = rel_table_range(colocated, shard, table_id)
    .map_err(|_| Error::Unsupported("shard key length exceeds 255 bytes"))?;
  Ok(begin >= tbl_start.as_slice() && end <= tbl_end.as_slice())
}

/// Maps a logical `[begin, end)` scan interval onto a single sound half-open
/// interval in the table's SSI epoch space.
///
/// Single-domain intervals map exactly. Ranges crossing `b'i'`, `b'r'` or raw
/// key space widen to the containing table epoch range; callers tracking
/// predicates should prefer [`ssi_range_interval_li`] for exact disjoint
/// decomposition.
pub fn ssi_range_bounds(phys_table_id: i64, begin: &[u8], end: &[u8]) -> SsiInterval {
  let mut interval_li = ssi_range_interval_li(phys_table_id, begin, end);
  match interval_li.len() {
    0 => (Vec::new(), Vec::new()),
    1 => interval_li.pop().unwrap_or_default(),
    _ => ssi_table_range(phys_table_id).to_kv_bounds(),
  }
}

/// Whether `[begin, end)` overlaps the user-table key namespace
/// `[b't' || u64_be(FIRST_USER_PHYS_TABLE_ID), [b'u'])`.
pub(crate) fn overlaps_user_table_space(begin: &[u8], end: &[u8]) -> bool {
  if !end.is_empty() && begin >= end {
    return false;
  }
  let mut user_start = [0_u8; 1 + ID_LEN];
  user_start[0] = TABLE_PREFIX;
  user_start[1..].copy_from_slice(&(FIRST_USER_PHYS_TABLE_ID as u64).to_be_bytes());
  let user_end = [TABLE_PREFIX + 1];
  (end.is_empty() || end > user_start.as_slice())
    && (begin.is_empty() || begin < user_end.as_slice())
}

/// Whether `[begin, end)` is a finite interval contained in `phys_table_id`.
pub(crate) fn is_within_table_bounds(phys_table_id: i64, begin: &[u8], end: &[u8]) -> bool {
  if phys_table_id < 0 || begin.is_empty() || end.is_empty() {
    return false;
  }
  let Some(tbl_start) = table_prefix_for(phys_table_id) else {
    return false;
  };
  let tbl_end = table_end(phys_table_id);
  begin >= tbl_start.as_slice() && end <= tbl_end.as_slice()
}

/// Borrowed half-open byte interval `[lo, hi)`.
type ByteSpan<'a> = (&'a [u8], &'a [u8]);

/// Intersects `[begin, end)` (empty `end` means unbounded) with finite
/// `[dom_begin, dom_end)`.
fn intersect_half_open<'a>(
  begin: &'a [u8],
  end: &'a [u8],
  dom_begin: &'a [u8],
  dom_end: &'a [u8],
) -> Option<ByteSpan<'a>> {
  let lo = if begin > dom_begin { begin } else { dom_begin };
  let hi = if end.is_empty() || end > dom_end {
    dom_end
  } else {
    end
  };
  (lo < hi).then_some((lo, hi))
}

/// Pushes one row or index SSI interval under `prefix`.
fn push_domain_interval(
  out: &mut Vec<SsiInterval>,
  prefix: &[u8],
  domain: u8,
  lo_tail: &[u8],
  hi_tail: Option<&[u8]>,
) {
  let mut ssi_begin = Vec::with_capacity(prefix.len() + 1 + lo_tail.len());
  ssi_begin.extend_from_slice(prefix);
  ssi_begin.push(domain);
  ssi_begin.extend_from_slice(lo_tail);
  let ssi_end = match hi_tail {
    Some(tail) => {
      let mut buf = Vec::with_capacity(prefix.len() + 1 + tail.len());
      buf.extend_from_slice(prefix);
      buf.push(domain);
      buf.extend_from_slice(tail);
      buf
    }
    None => {
      let mut buf = Vec::with_capacity(prefix.len() + 1);
      buf.extend_from_slice(prefix);
      buf.push(domain.saturating_add(1));
      buf
    }
  };
  if ssi_begin < ssi_end {
    out.push((ssi_begin, ssi_end));
  }
}

/// Pushes one raw-domain SSI interval under `prefix`.
fn push_raw_interval(out: &mut Vec<SsiInterval>, prefix: &[u8], lo: &[u8], hi: Option<&[u8]>) {
  let mut ssi_begin = Vec::with_capacity(prefix.len() + 1 + lo.len());
  ssi_begin.extend_from_slice(prefix);
  ssi_begin.push(SSI_DOMAIN_RAW);
  ssi_begin.extend_from_slice(lo);
  let ssi_end = match hi {
    Some(bound) => {
      let mut buf = Vec::with_capacity(prefix.len() + 1 + bound.len());
      buf.extend_from_slice(prefix);
      buf.push(SSI_DOMAIN_RAW);
      buf.extend_from_slice(bound);
      buf
    }
    None => {
      let mut buf = Vec::with_capacity(prefix.len() + 1);
      buf.extend_from_slice(prefix);
      buf.push(SSI_DOMAIN_RAW.saturating_add(1));
      buf
    }
  };
  if ssi_begin < ssi_end {
    out.push((ssi_begin, ssi_end));
  }
}

/// Encodes one unique serializable epoch token.
///
/// A writer stamps every epoch key it touches with its own transaction
/// `start_ts`, so a key recreated after garbage collection can never collide
/// with the token an in-flight transaction recorded earlier.
#[inline]
pub fn encode_epoch(epoch: u64) -> [u8; 8] {
  epoch.to_be_bytes()
}

/// Decodes an epoch row value, treating a missing row as generation zero.
///
/// A non-empty payload of any width other than eight is corruption, not
/// generation zero: silently folding it to zero would hide an epoch advance
/// during serializable validation.
pub fn decode_epoch(raw: Option<&[u8]>) -> Result<u64> {
  match raw {
    None => Ok(0),
    Some(raw) => {
      let chunk: [u8; 8] = raw
        .try_into()
        .map_err(|_| Error::CorruptRow("SSI epoch width"))?;
      Ok(u64::from_be_bytes(chunk))
    }
  }
}
