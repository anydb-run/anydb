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

use anydb_base::{KeyBound, KeyRange, ScopeId, strinc};
use anydb_tuple::{
  ID_LEN, INDEX_PREFIX_SEP, PREFIX_LEN, RECORD_PREFIX_SEP, TABLE_PREFIX, UINT_TAG, decode_i64,
  encode_i64, encode_scope_datum, push_index_prefix, push_record_prefix, scope_index_range,
  scope_range,
};

use crate::error::{Error, Result};

/// SSI predicate-epoch separator between table id and scoped key domain.
pub const SSI_PREFIX_SEP: [u8; 2] = *b"_s";

/// Scope marker for unscoped (Mode B) predicate epochs.
const SSI_UNSCOPED_TAG: u8 = 0x00;

/// Scope marker for scoped (Mode A) predicate epochs.
const SSI_SCOPED_TAG: u8 = 0x01;

/// Domain tag for base-table row write epochs.
const SSI_DOMAIN_ROW: u8 = b'r';

/// Domain tag for secondary-index write epochs.
const SSI_DOMAIN_INDEX: u8 = b'i';

/// Domain tag for raw key write epochs outside `_r`/`_i`.
const SSI_DOMAIN_RAW: u8 = b'x';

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
  let begin = ssi_scope_prefix(phys_table_id, scope_id);
  let end = strinc(&begin).unwrap_or_else(|| {
    let mut fallback = Vec::with_capacity(PREFIX_LEN);
    push_ssi_prefix(&mut fallback, phys_table_id);
    if let Some(last) = fallback.last_mut() {
      *last = last.saturating_add(1);
    }
    fallback
  });
  KeyRange::with_bound(KeyBound::Included(begin), KeyBound::Excluded(end))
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

/// Maps a logical `[begin, end)` scan interval onto the exact half-open interval
/// in the table's SSI epoch space.
///
/// An empty `(begin, end)` pair denotes the entire table or Mode A scope.
pub fn ssi_range_bounds(
  phys_table_id: i64,
  scope_id: Option<ScopeId>,
  begin: &[u8],
  end: &[u8],
) -> (Vec<u8>, Vec<u8>) {
  if begin.is_empty() && end.is_empty() {
    return ssi_scope_range(phys_table_id, scope_id).to_kv_bounds();
  }
  if let Some((domain, begin_tail)) = table_key_domain(phys_table_id, begin) {
    let prefix = ssi_scope_prefix(phys_table_id, scope_id);
    let mut ssi_begin = Vec::with_capacity(prefix.len() + 1 + begin_tail.len());
    ssi_begin.extend_from_slice(&prefix);
    ssi_begin.push(domain);
    ssi_begin.extend_from_slice(begin_tail);

    let ssi_end = match table_key_domain(phys_table_id, end) {
      Some((end_domain, end_tail)) if end_domain == domain => {
        let mut out = Vec::with_capacity(prefix.len() + 1 + end_tail.len());
        out.extend_from_slice(&prefix);
        out.push(domain);
        out.extend_from_slice(end_tail);
        out
      }
      _ if end.is_empty() || end > begin => {
        let mut out = Vec::with_capacity(prefix.len() + 1);
        out.extend_from_slice(&prefix);
        out.push(domain.saturating_add(1));
        out
      }
      _ => ssi_begin.clone(),
    };
    return (ssi_begin, ssi_end);
  }
  if begin.is_empty()
    && let Some((domain, end_tail)) = table_key_domain(phys_table_id, end)
  {
    let prefix = ssi_scope_prefix(phys_table_id, scope_id);
    let mut ssi_begin = Vec::with_capacity(prefix.len() + 1);
    ssi_begin.extend_from_slice(&prefix);
    ssi_begin.push(domain);

    let mut ssi_end = Vec::with_capacity(prefix.len() + 1 + end_tail.len());
    ssi_end.extend_from_slice(&prefix);
    ssi_end.push(domain);
    ssi_end.extend_from_slice(end_tail);
    return (ssi_begin, ssi_end);
  }
  ssi_scope_range(phys_table_id, scope_id).to_kv_bounds()
}

/// Physical table a logical key belongs to.
///
/// The router uses this to fence a directly invoked range scan under
/// `SERIALIZABLE`: the key prefix already carries the table, so the predicate
/// epoch can be tracked without a `TableStore` handle. A key outside the table
/// key space yields `None`.
pub(crate) fn table_of(key: &[u8]) -> Option<i64> {
  if key.len() < PREFIX_LEN || key.first() != Some(&TABLE_PREFIX) {
    return None;
  }
  let table_id = decode_i64(key.get(1..)?).ok()?;
  let sep = key.get(PREFIX_LEN - 2..PREFIX_LEN)?;
  if sep == RECORD_PREFIX_SEP.as_slice() || sep == INDEX_PREFIX_SEP.as_slice() {
    Some(table_id)
  } else {
    None
  }
}

/// Scope-shaped datum a logical key starts with, if any.
///
/// This is a candidate, not a proof: a Mode B table with an unsigned or
/// common-handle primary key encodes its handle as `[0x04, u64_be]`, which is
/// byte-identical to a Mode A scope datum. The router therefore registers the
/// unscoped table epoch as well, so a Mode B range scan can never hide a
/// phantom write behind a misread handle.
pub(crate) fn scope_of(key: &[u8]) -> Option<ScopeId> {
  if key.len() < PREFIX_LEN || key.first() != Some(&TABLE_PREFIX) {
    return None;
  }
  let sep = key.get(PREFIX_LEN - 2..PREFIX_LEN)?;
  let scope_offset = if sep == RECORD_PREFIX_SEP.as_slice() {
    PREFIX_LEN
  } else if sep == INDEX_PREFIX_SEP.as_slice() {
    PREFIX_LEN + ID_LEN
  } else {
    return None;
  };
  scope_at(key, scope_offset)
}

/// Decodes the optional scope datum at `offset`.
fn scope_at(key: &[u8], offset: usize) -> Option<ScopeId> {
  if key.get(offset).copied() != Some(UINT_TAG) {
    return None;
  }
  let raw = key.get(offset.saturating_add(1)..offset.saturating_add(1 + ID_LEN))?;
  let mut buf = [0_u8; ID_LEN];
  buf.copy_from_slice(raw);
  Some(ScopeId::new(u64::from_be_bytes(buf)))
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
