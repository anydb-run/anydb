//! Physical-table row prefixes and fine-grained SSI range-epoch keys.
//!
//! Every row key is `t{encode_i64(phys_table_id)}_r` followed by the row handle,
//! and every index key is `t{encode_i64(phys_table_id)}_i{encode_i64(index_id)}`
//! followed by the encoded key columns. There is no shared-table scope layer.
//!
//! Serializable predicate epochs live under the table's own `_s` domain
//! (`b't' || encode_i64(phys_table_id) || b"_s"`), ordered by domain and key so
//! single-region table writes keep 1PC while range scans validate only the
//! exact `[begin, end)` interval they covered.

use anydb_base::KeyRange;
use anydb_catalog::FIRST_USER_PHYS_TABLE_ID;
use anydb_tuple::{
  ID_LEN, INDEX_PREFIX_SEP, PREFIX_LEN, RECORD_PREFIX_SEP, TABLE_PREFIX, decode_i64,
  push_index_prefix, push_record_prefix, table_end,
};
use ordkey::encode_i64_arr;

use crate::error::{Error, Result};

/// SSI predicate-epoch separator between table id and key domain.
pub const SSI_PREFIX_SEP: [u8; 2] = *b"_s";

/// Domain tag prefix for predicate epochs of one table.
const SSI_KEY_TAG: u8 = 0x00;

/// Domain tag prefix for in-transaction DDL version fences of one table.
const DDL_FENCE_TAG: u8 = 0x01;

/// Domain tag for base-table row write epochs.
const SSI_DOMAIN_ROW: u8 = b'r';

/// Domain tag for secondary-index write epochs.
const SSI_DOMAIN_INDEX: u8 = b'i';

/// Domain tag for raw key write epochs outside `_r`/`_i`.
const SSI_DOMAIN_RAW: u8 = b'x';

/// Inclusive start and exclusive end of one SSI epoch interval.
pub type SsiInterval = (Vec<u8>, Vec<u8>);

/// Row prefix of one physical table.
pub fn row_prefix(phys_table_id: i64) -> Vec<u8> {
  let mut out = Vec::with_capacity(11);
  push_record_prefix(&mut out, phys_table_id);
  out
}

/// Half-open range covering every row of one physical table.
pub fn row_range(phys_table_id: i64) -> KeyRange {
  KeyRange::prefix_range(&row_prefix(phys_table_id))
}

/// Half-open range covering every entry of one secondary index.
pub fn index_range(phys_table_id: i64, index_id: i64) -> KeyRange {
  let mut prefix = Vec::with_capacity(19);
  push_index_prefix(&mut prefix, phys_table_id, index_id);
  KeyRange::prefix_range(&prefix)
}

/// Appends `b't' || encode_i64(phys_table_id) || b"_s"` to `out`.
#[inline]
pub fn push_ssi_prefix(out: &mut Vec<u8>, phys_table_id: i64) {
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64_arr(phys_table_id));
  out.extend_from_slice(&SSI_PREFIX_SEP);
}

/// Prefix covering every SSI range-epoch key of one physical table.
fn ssi_base_prefix(phys_table_id: i64) -> Vec<u8> {
  let mut out = Vec::with_capacity(PREFIX_LEN + 1);
  push_ssi_prefix(&mut out, phys_table_id);
  out.push(SSI_KEY_TAG);
  out
}

/// Half-open range covering every SSI epoch key of one physical table.
pub fn ssi_table_range(phys_table_id: i64) -> KeyRange {
  KeyRange::prefix_range(&ssi_base_prefix(phys_table_id))
}

/// Key storing the committed table-version fence written by in-transaction DDL.
///
/// Lives under `_s\x01` inside `phys_table_id` so it shares the table's shard
/// while remaining disjoint from `_s\x00` SSI write-epoch keys.
pub fn table_ddl_fence_key(phys_table_id: i64) -> Vec<u8> {
  let mut out = Vec::with_capacity(PREFIX_LEN + 1);
  push_ssi_prefix(&mut out, phys_table_id);
  out.push(DDL_FENCE_TAG);
  out
}

/// Classifies a logical key belonging to `phys_table_id` into its SSI domain
/// tag and key tail after `PREFIX_LEN`.
fn table_key_domain(phys_table_id: i64, key: &[u8]) -> Option<(u8, &[u8])> {
  if key.len() < PREFIX_LEN || key[0] != TABLE_PREFIX {
    return None;
  }
  if decode_i64(&key[1..]).ok()? != phys_table_id {
    return None;
  }
  let sep = &key[1 + ID_LEN..PREFIX_LEN];
  if sep == RECORD_PREFIX_SEP.as_slice() {
    Some((SSI_DOMAIN_ROW, &key[PREFIX_LEN..]))
  } else if sep == INDEX_PREFIX_SEP.as_slice() {
    Some((SSI_DOMAIN_INDEX, &key[PREFIX_LEN..]))
  } else {
    None
  }
}

/// Order-preserving SSI write-epoch key for one mutated table, index, or raw key.
pub fn ssi_write_key(phys_table_id: i64, key: &[u8]) -> Vec<u8> {
  let mut out = ssi_base_prefix(phys_table_id);
  match table_key_domain(phys_table_id, key) {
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

/// Exact decomposition of a logical `[begin, end)` interval into disjoint
/// SSI epoch intervals for one physical table.
///
/// Every writable key inside `[begin, end)` maps its `ssi_write_key` into
/// one of the returned intervals, including cross-index/row ranges and raw
/// gaps between `_i` and `_r`. An empty `(begin, end)` pair denotes the entire
/// table.
pub fn ssi_range_interval_li(phys_table_id: i64, begin: &[u8], end: &[u8]) -> Vec<SsiInterval> {
  if !end.is_empty() && begin >= end {
    return Vec::new();
  }
  if begin.is_empty() && end.is_empty() {
    return vec![ssi_table_range(phys_table_id).to_kv_bounds()];
  }
  let prefix = ssi_base_prefix(phys_table_id);
  let idx_begin = table_domain_prefix(phys_table_id, INDEX_PREFIX_SEP);
  let idx_end = table_domain_end(phys_table_id, INDEX_PREFIX_SEP);
  let row_begin = table_domain_prefix(phys_table_id, RECORD_PREFIX_SEP);
  let row_end = table_domain_end(phys_table_id, RECORD_PREFIX_SEP);
  let mut out = Vec::new();

  if let Some((lo, hi)) = intersect_half_open(begin, end, &idx_begin, &idx_end) {
    push_domain_interval(
      &mut out,
      &prefix,
      SSI_DOMAIN_INDEX,
      &lo[PREFIX_LEN..],
      (hi != idx_end.as_slice()).then(|| &hi[PREFIX_LEN..]),
    );
  }
  if let Some((lo, hi)) = intersect_half_open(begin, end, &row_begin, &row_end) {
    push_domain_interval(
      &mut out,
      &prefix,
      SSI_DOMAIN_ROW,
      &lo[PREFIX_LEN..],
      (hi != row_end.as_slice()).then(|| &hi[PREFIX_LEN..]),
    );
  }
  // Raw gap before `_i`.
  if begin < idx_begin.as_slice() {
    let raw_hi = if end.is_empty() || end > idx_begin.as_slice() {
      idx_begin.as_slice()
    } else {
      end
    };
    push_raw_interval(&mut out, &prefix, begin, Some(raw_hi));
  }
  // Raw gap between `_j` and `_r`.
  if let Some((lo, hi)) = intersect_half_open(begin, end, &idx_end, &row_begin) {
    push_raw_interval(&mut out, &prefix, lo, Some(hi));
  }
  // Raw gap at or after `_s`.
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

/// Maps a logical `[begin, end)` scan interval onto a single sound half-open
/// interval in the table's SSI epoch space.
///
/// Single-domain intervals map exactly. Ranges crossing `_i`, `_r` or raw key
/// space widen to the containing table epoch range; callers tracking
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
/// `[t || encode_i64(FIRST_USER_PHYS_TABLE_ID), [b'u'])`.
pub(crate) fn overlaps_user_table_space(begin: &[u8], end: &[u8]) -> bool {
  if !end.is_empty() && begin >= end {
    return false;
  }
  let mut user_start = [0_u8; 1 + ID_LEN];
  user_start[0] = TABLE_PREFIX;
  user_start[1..].copy_from_slice(&encode_i64_arr(FIRST_USER_PHYS_TABLE_ID));
  let user_end = [TABLE_PREFIX + 1];
  (end.is_empty() || end > user_start.as_slice())
    && (begin.is_empty() || begin < user_end.as_slice())
}

/// Whether `[begin, end)` is a finite interval contained in `phys_table_id`.
pub(crate) fn is_within_table_bounds(phys_table_id: i64, begin: &[u8], end: &[u8]) -> bool {
  if begin.is_empty() || end.is_empty() {
    return false;
  }
  let mut tbl_start = [0_u8; 1 + ID_LEN];
  tbl_start[0] = TABLE_PREFIX;
  tbl_start[1..].copy_from_slice(&encode_i64_arr(phys_table_id));
  let tbl_end = table_end(phys_table_id);
  begin >= tbl_start.as_slice() && end <= tbl_end.as_slice()
}

/// Builds `b't' || encode_i64(phys_table_id) || sep`.
#[inline]
fn table_domain_prefix(phys_table_id: i64, sep: [u8; 2]) -> [u8; PREFIX_LEN] {
  let mut out = [0_u8; PREFIX_LEN];
  out[0] = TABLE_PREFIX;
  out[1..1 + ID_LEN].copy_from_slice(&encode_i64_arr(phys_table_id));
  out[1 + ID_LEN] = sep[0];
  out[1 + ID_LEN + 1] = sep[1];
  out
}

/// Exclusive upper bound immediately after `table_domain_prefix` (`_j` or `_s`).
#[inline]
fn table_domain_end(phys_table_id: i64, sep: [u8; 2]) -> [u8; PREFIX_LEN] {
  table_domain_prefix(phys_table_id, [sep[0], sep[1].saturating_add(1)])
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
