//! Mode A scope prefixes and fine-grained SSI range-epoch keys.
//!
//! A Mode A table is one shared physical template; the first bytes after the
//! record marker are the comparable `_scope_id` datum `[0x04, u64_be]`. Every
//! row read and write goes through [`row_prefix`], so a query can never touch
//! another org's scope.
//!
//! Serializable predicate epochs live under the table's own `_s` domain
//! (`b't' || encode_i64(phys_table_id) || b"_s"`), ordered by scope and key so
//! single-region table writes keep 1PC while range scans validate only the
//! exact `[begin, end)` interval they covered.

use anydb_base::{KeyRange, ScopeId, strinc};
use anydb_catalog::FIRST_USER_PHYS_TABLE_ID;
use anydb_tuple::{
  ID_LEN, INDEX_PREFIX_SEP, PREFIX_LEN, RECORD_PREFIX_SEP, TABLE_PREFIX, UINT_TAG, decode_i64,
  encode_i64, encode_scope_datum, push_index_prefix, push_record_prefix, scope_index_range,
  scope_range, table_end,
};
use smallvec::SmallVec;

use crate::error::{Error, Result};

/// SSI predicate-epoch separator between table id and scoped key domain.
pub const SSI_PREFIX_SEP: [u8; 2] = *b"_s";

/// Scope marker for unscoped (Mode B) predicate epochs.
const SSI_UNSCOPED_TAG: u8 = 0x00;

/// Scope marker for scoped (Mode A) predicate epochs.
const SSI_SCOPED_TAG: u8 = 0x01;

/// Exclusive upper marker immediately above every Mode A scope prefix.
const SSI_SCOPED_END_TAG: u8 = 0x02;

/// Domain tag for base-table row write epochs.
const SSI_DOMAIN_ROW: u8 = b'r';

/// Domain tag for secondary-index write epochs.
const SSI_DOMAIN_INDEX: u8 = b'i';

/// Domain tag for raw key write epochs outside `_r`/`_i`.
const SSI_DOMAIN_RAW: u8 = b'x';

/// Inclusive start and exclusive end of one SSI epoch interval.
pub type SsiInterval = (Vec<u8>, Vec<u8>);

/// Row prefix of one table or one Mode A scope.
pub fn row_prefix(phys_table_id: i64, scope_id: Option<ScopeId>) -> Vec<u8> {
  let mut out = Vec::with_capacity(11 + 9);
  push_record_prefix(&mut out, phys_table_id);
  if let Some(scope) = scope_id {
    out.extend_from_slice(&encode_scope_datum(scope.get()));
  }
  out
}

/// Half-open range covering every row of one table or scope.
pub fn row_scope_range(phys_table_id: i64, scope_id: Option<ScopeId>) -> KeyRange {
  match scope_id {
    Some(scope) => scope_range(phys_table_id, scope.get()),
    None => KeyRange::prefix_range(&row_prefix(phys_table_id, None)),
  }
}

/// Half-open range covering every entry of one secondary index in a scope.
pub fn index_scope_range(phys_table_id: i64, index_id: i64, scope_id: Option<ScopeId>) -> KeyRange {
  match scope_id {
    Some(scope) => scope_index_range(phys_table_id, index_id, scope.get()),
    None => {
      let mut prefix = Vec::with_capacity(19);
      push_index_prefix(&mut prefix, phys_table_id, index_id);
      KeyRange::prefix_range(&prefix)
    }
  }
}

/// Appends `b't' || encode_i64(phys_table_id) || b"_s"` to `out`.
#[inline]
pub fn push_ssi_prefix(out: &mut Vec<u8>, phys_table_id: i64) {
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(phys_table_id));
  out.extend_from_slice(&SSI_PREFIX_SEP);
}

/// Prefix covering every SSI range-epoch key of one table and scope.
pub fn ssi_scope_prefix(phys_table_id: i64, scope_id: Option<ScopeId>) -> Vec<u8> {
  let tail = match scope_id {
    Some(_) => 1 + ID_LEN,
    None => 1,
  };
  let mut out = Vec::with_capacity(PREFIX_LEN + tail);
  push_ssi_prefix(&mut out, phys_table_id);
  match scope_id {
    Some(scope) => {
      out.push(SSI_SCOPED_TAG);
      out.extend_from_slice(&scope.get().to_be_bytes());
    }
    None => out.push(SSI_UNSCOPED_TAG),
  }
  out
}

/// Half-open range covering every SSI epoch key of one table and scope.
pub fn ssi_scope_range(phys_table_id: i64, scope_id: Option<ScopeId>) -> KeyRange {
  KeyRange::prefix_range(&ssi_scope_prefix(phys_table_id, scope_id))
}

/// Half-open range covering every SSI epoch key of one physical table.
pub fn ssi_table_range(phys_table_id: i64) -> KeyRange {
  let mut prefix = Vec::with_capacity(PREFIX_LEN);
  push_ssi_prefix(&mut prefix, phys_table_id);
  KeyRange::prefix_range(&prefix)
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
pub fn ssi_write_key(phys_table_id: i64, scope_id: Option<ScopeId>, key: &[u8]) -> Vec<u8> {
  let mut out = ssi_scope_prefix(phys_table_id, scope_id);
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
/// SSI epoch intervals for one `(phys_table_id, scope_id)`.
///
/// Every writable key inside `[begin, end)` maps its `ssi_write_key` into
/// one of the returned intervals, including cross-index/row ranges and raw
/// gaps between `_i` and `_r`. An empty `(begin, end)` pair denotes the entire
/// table or Mode A scope.
pub fn ssi_range_interval_li(
  phys_table_id: i64,
  scope_id: Option<ScopeId>,
  begin: &[u8],
  end: &[u8],
) -> Vec<SsiInterval> {
  if !end.is_empty() && begin >= end {
    return Vec::new();
  }
  if begin.is_empty() && end.is_empty() {
    return vec![ssi_scope_range(phys_table_id, scope_id).to_kv_bounds()];
  }
  let prefix = ssi_scope_prefix(phys_table_id, scope_id);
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

/// Exact sound decomposition of a logical `[begin, end)` interval across an
/// entire physical table (both unscoped Mode B and all intersecting Mode A
/// scopes).
pub fn ssi_full_table_interval_li(
  phys_table_id: i64,
  begin: &[u8],
  end: &[u8],
) -> Vec<SsiInterval> {
  if !end.is_empty() && begin >= end {
    return Vec::new();
  }
  if begin.is_empty() && end.is_empty() {
    return vec![ssi_table_range(phys_table_id).to_kv_bounds()];
  }
  let mut out = ssi_range_interval_li(phys_table_id, None, begin, end);
  let idx_begin = table_domain_prefix(phys_table_id, INDEX_PREFIX_SEP);
  let idx_end = table_domain_end(phys_table_id, INDEX_PREFIX_SEP);
  let row_begin = table_domain_prefix(phys_table_id, RECORD_PREFIX_SEP);
  let row_end = table_domain_end(phys_table_id, RECORD_PREFIX_SEP);

  let mut need_all_scoped = false;
  if let Some((lo, hi)) = intersect_half_open(begin, end, &idx_begin, &idx_end) {
    if let Some(span) = split_single_index_span(lo, hi, &idx_end) {
      push_scoped_domain_interval_li(
        &mut out,
        ScopedDomain {
          phys_table_id,
          domain: SSI_DOMAIN_INDEX,
          idx_id: Some(span.idx_id),
        },
        TailSpan {
          lo: span.lo_tail,
          hi: span.hi_tail,
          at_end: span.at_index_end,
        },
      );
    } else {
      need_all_scoped = true;
    }
  }
  if let Some((lo, hi)) = intersect_half_open(begin, end, &row_begin, &row_end) {
    let at_end = hi == row_end.as_slice();
    let hi_tail = if at_end { &[] } else { &hi[PREFIX_LEN..] };
    push_scoped_domain_interval_li(
      &mut out,
      ScopedDomain {
        phys_table_id,
        domain: SSI_DOMAIN_ROW,
        idx_id: None,
      },
      TailSpan {
        lo: &lo[PREFIX_LEN..],
        hi: hi_tail,
        at_end,
      },
    );
  }
  let touches_raw = begin < idx_begin.as_slice()
    || intersect_half_open(begin, end, &idx_end, &row_begin).is_some()
    || end.is_empty()
    || end > row_end.as_slice();
  if touches_raw || need_all_scoped {
    out.push(all_scoped_range(phys_table_id));
  }
  out
}

/// Maps a logical `[begin, end)` scan interval onto a single sound half-open
/// interval in the table's SSI epoch space.
///
/// Single-domain intervals map exactly. Ranges crossing `_i`, `_r` or raw key
/// space widen to the containing table/scope epoch range; callers tracking
/// predicates should prefer [`ssi_range_interval_li`] for exact disjoint
/// decomposition.
pub fn ssi_range_bounds(
  phys_table_id: i64,
  scope_id: Option<ScopeId>,
  begin: &[u8],
  end: &[u8],
) -> SsiInterval {
  let mut interval_li = ssi_range_interval_li(phys_table_id, scope_id, begin, end);
  match interval_li.len() {
    0 => (Vec::new(), Vec::new()),
    1 => interval_li.pop().unwrap_or_default(),
    _ => ssi_scope_range(phys_table_id, scope_id).to_kv_bounds(),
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
  user_start[1..].copy_from_slice(&encode_i64(FIRST_USER_PHYS_TABLE_ID));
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
  tbl_start[1..].copy_from_slice(&encode_i64(phys_table_id));
  let tbl_end = table_end(phys_table_id);
  begin >= tbl_start.as_slice() && end <= tbl_end.as_slice()
}

/// Whether `[begin, end)` is a finite single-domain interval contained in one
/// Mode A tenant scope of `phys_table_id`.
pub(crate) fn is_within_scope_bounds(
  phys_table_id: i64,
  scope_id: ScopeId,
  begin: &[u8],
  end: &[u8],
) -> bool {
  if !is_within_table_bounds(phys_table_id, begin, end) {
    return false;
  }
  if begin >= end {
    return true;
  }
  let row_begin = table_domain_prefix(phys_table_id, RECORD_PREFIX_SEP);
  let row_end = table_domain_end(phys_table_id, RECORD_PREFIX_SEP);
  if begin >= row_begin.as_slice() && end <= row_end.as_slice() {
    let range = scope_range(phys_table_id, scope_id.get()).to_kv_bounds();
    return begin >= range.0.as_slice() && end <= range.1.as_slice();
  }
  let idx_begin = table_domain_prefix(phys_table_id, INDEX_PREFIX_SEP);
  let idx_end = table_domain_end(phys_table_id, INDEX_PREFIX_SEP);
  if begin >= idx_begin.as_slice() && end <= idx_end.as_slice() {
    let Some(span) = split_single_index_span(begin, end, &idx_end) else {
      return false;
    };
    if span.at_index_end {
      return false;
    }
    let scope_lo = encode_scope_datum(scope_id.get());
    let scope_hi = scope_datum_end(scope_id.get());
    return span.lo_tail >= scope_lo.as_slice() && span.hi_tail <= scope_hi.as_slice();
  }
  false
}

/// Builds `b't' || encode_i64(phys_table_id) || sep`.
#[inline]
fn table_domain_prefix(phys_table_id: i64, sep: [u8; 2]) -> [u8; PREFIX_LEN] {
  let mut out = [0_u8; PREFIX_LEN];
  out[0] = TABLE_PREFIX;
  out[1..1 + ID_LEN].copy_from_slice(&encode_i64(phys_table_id));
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

/// Parsed index-domain slice confined to one `index_id`.
struct SingleIndexSpan<'a> {
  idx_id: &'a [u8],
  lo_tail: &'a [u8],
  hi_tail: &'a [u8],
  at_index_end: bool,
}

/// Target table, key domain, and optional index prefix for scoped intervals.
#[derive(Clone, Copy)]
struct ScopedDomain<'a> {
  phys_table_id: i64,
  domain: u8,
  idx_id: Option<&'a [u8]>,
}

/// Tail bounds within one scoped domain (`at_end` marks an unbounded upper tail).
struct TailSpan<'a> {
  lo: &'a [u8],
  hi: &'a [u8],
  at_end: bool,
}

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
fn push_raw_interval(
  out: &mut Vec<SsiInterval>,
  prefix: &[u8],
  lo: &[u8],
  hi: Option<&[u8]>,
) {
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

/// Exclusive upper datum immediately after `scope_id`, or `[0x05]` at `u64::MAX`.
fn scope_datum_end(scope_id: u64) -> SmallVec<[u8; 1 + ID_LEN]> {
  if scope_id == u64::MAX {
    let mut out = SmallVec::new();
    out.push(UINT_TAG.saturating_add(1));
    out
  } else {
    SmallVec::from_buf(encode_scope_datum(scope_id + 1))
  }
}

/// Range covering every Mode A scope of `phys_table_id`.
fn all_scoped_range(phys_table_id: i64) -> SsiInterval {
  let mut begin = Vec::with_capacity(PREFIX_LEN + 1);
  push_ssi_prefix(&mut begin, phys_table_id);
  begin.push(SSI_SCOPED_TAG);
  let mut end = Vec::with_capacity(PREFIX_LEN + 1);
  push_ssi_prefix(&mut end, phys_table_id);
  end.push(SSI_SCOPED_END_TAG);
  (begin, end)
}

/// Splits an index-domain span `[lo, hi)` if it stays inside a single `index_id`.
fn split_single_index_span<'a>(
  lo: &'a [u8],
  hi: &'a [u8],
  idx_end: &[u8],
) -> Option<SingleIndexSpan<'a>> {
  let id_end = PREFIX_LEN + ID_LEN;
  let idx_id = lo.get(PREFIX_LEN..id_end)?;
  let lo_tail = lo.get(id_end..)?;
  if hi == idx_end {
    return strinc(idx_id).is_none().then_some(SingleIndexSpan {
      idx_id,
      lo_tail,
      hi_tail: &[][..],
      at_index_end: true,
    });
  }
  let hi_id = hi.get(PREFIX_LEN..id_end)?;
  if hi_id == idx_id {
    let hi_tail = hi.get(id_end..)?;
    return Some(SingleIndexSpan {
      idx_id,
      lo_tail,
      hi_tail,
      at_index_end: false,
    });
  }
  if hi.len() == id_end && strinc(idx_id).as_deref() == Some(hi_id) {
    return Some(SingleIndexSpan {
      idx_id,
      lo_tail,
      hi_tail: &[][..],
      at_index_end: true,
    });
  }
  None
}

/// Reads up to 8 big-endian bytes, right-padding missing bytes with zeros.
fn padded_u64_be(bytes: &[u8]) -> u64 {
  let mut buf = [0_u8; ID_LEN];
  let n = bytes.len().min(ID_LEN);
  if let (Some(dst), Some(src)) = (buf.get_mut(..n), bytes.get(..n)) {
    dst.copy_from_slice(src);
  }
  u64::from_be_bytes(buf)
}

/// Computes `(lo_scope, hi_scope_incl, lo_partial, hi_partial)` for Mode A keys
/// whose `[0x04, scope_be]` datum sits at offset 0 of `lo_tail`/`hi_tail`.
fn scope_span_from_tails(lo_tail: &[u8], hi_tail: &[u8], at_end: bool) -> Option<(u64, u64, bool, bool)> {
  let (lo_scope, lo_partial) = match lo_tail.first().copied() {
    None => (0_u64, false),
    Some(tag) if tag < UINT_TAG => (0_u64, false),
    Some(tag) if tag > UINT_TAG => return None,
    Some(_) => {
      let rest = &lo_tail[1..];
      (padded_u64_be(rest), rest.len() > ID_LEN)
    }
  };
  let (hi_scope_incl, hi_partial) = if at_end {
    (u64::MAX, false)
  } else {
    match hi_tail.first().copied() {
      None => return None,
      Some(tag) if tag < UINT_TAG => return None,
      Some(tag) if tag > UINT_TAG => (u64::MAX, false),
      Some(_) => {
        let rest = &hi_tail[1..];
        if rest.len() > ID_LEN {
          (padded_u64_be(rest), true)
        } else {
          (padded_u64_be(rest).checked_sub(1)?, false)
        }
      }
    }
  };
  (lo_scope <= hi_scope_incl).then_some((lo_scope, hi_scope_incl, lo_partial, hi_partial))
}

/// Pushes one scoped domain interval for `scope_id`, honoring `target.idx_id`.
fn push_scoped_single_interval(
  out: &mut Vec<SsiInterval>,
  target: ScopedDomain<'_>,
  scope_id: u64,
  lo_tail: Option<&[u8]>,
  hi_tail: Option<&[u8]>,
) {
  let prefix = ssi_scope_prefix(target.phys_table_id, Some(ScopeId::new(scope_id)));
  let idx_len = target.idx_id.map_or(0, <[u8]>::len);
  let lo_len = lo_tail.map_or(0, <[u8]>::len);
  let mut ssi_begin = Vec::with_capacity(prefix.len() + 1 + idx_len + lo_len);
  ssi_begin.extend_from_slice(&prefix);
  ssi_begin.push(target.domain);
  if let Some(id) = target.idx_id {
    ssi_begin.extend_from_slice(id);
  }
  if let Some(lo) = lo_tail {
    ssi_begin.extend_from_slice(lo);
  }
  let ssi_end = match hi_tail {
    Some(hi) => {
      let mut buf = Vec::with_capacity(prefix.len() + 1 + idx_len + hi.len());
      buf.extend_from_slice(&prefix);
      buf.push(target.domain);
      if let Some(id) = target.idx_id {
        buf.extend_from_slice(id);
      }
      buf.extend_from_slice(hi);
      buf
    }
    None => match target.idx_id.and_then(strinc) {
      Some(next_id) => {
        let mut buf = Vec::with_capacity(prefix.len() + 1 + next_id.len());
        buf.extend_from_slice(&prefix);
        buf.push(target.domain);
        buf.extend_from_slice(&next_id);
        buf
      }
      None => {
        let mut buf = Vec::with_capacity(prefix.len() + 1);
        buf.extend_from_slice(&prefix);
        buf.push(target.domain.saturating_add(1));
        buf
      }
    },
  };
  if ssi_begin < ssi_end {
    out.push((ssi_begin, ssi_end));
  }
}

/// Emits Mode A SSI intervals covering every scope whose encoded datum falls
/// inside `[tail.lo, tail.hi)` (or unbounded when `tail.at_end` is true).
fn push_scoped_domain_interval_li(
  out: &mut Vec<SsiInterval>,
  target: ScopedDomain<'_>,
  tail: TailSpan<'_>,
) {
  let Some((lo_scope, hi_scope_incl, lo_partial, hi_partial)) =
    scope_span_from_tails(tail.lo, tail.hi, tail.at_end)
  else {
    return;
  };
  if lo_scope == hi_scope_incl {
    push_scoped_single_interval(
      out,
      target,
      lo_scope,
      Some(tail.lo),
      (!tail.at_end).then_some(tail.hi),
    );
    return;
  }
  let mut mid_lo = lo_scope;
  let mut mid_hi_incl = hi_scope_incl;
  if lo_partial {
    push_scoped_single_interval(out, target, lo_scope, Some(tail.lo), None);
    mid_lo = lo_scope.saturating_add(1);
  }
  if hi_partial {
    push_scoped_single_interval(out, target, hi_scope_incl, None, Some(tail.hi));
    mid_hi_incl = hi_scope_incl.saturating_sub(1);
  }
  if mid_lo <= mid_hi_incl {
    if mid_lo == mid_hi_incl {
      push_scoped_single_interval(out, target, mid_lo, None, None);
    } else {
      let begin = ssi_scope_prefix(target.phys_table_id, Some(ScopeId::new(mid_lo)));
      let end = match mid_hi_incl.checked_add(1) {
        Some(next) => ssi_scope_prefix(target.phys_table_id, Some(ScopeId::new(next))),
        None => {
          let mut buf = Vec::with_capacity(PREFIX_LEN + 1);
          push_ssi_prefix(&mut buf, target.phys_table_id);
          buf.push(SSI_SCOPED_END_TAG);
          buf
        }
      };
      out.push((begin, end));
    }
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
