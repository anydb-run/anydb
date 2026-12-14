//! Mode A scope prefixes and the distributed SSI predicate-epoch buckets.
//!
//! A Mode A table is one shared physical template; the first bytes after the
//! record marker are the comparable `_scope_id` datum `[0x04, u64_be]`. Every
//! row read and write goes through [`row_prefix`], so a query can never touch
//! another tenant's scope.
//!
//! The serializable predicate epoch is bucketed by the hash of the written
//! primary key: a writer bumps one bucket, while a predicate scan validates
//! every bucket of the resolved table scope. See [`ssi_epoch_bucket_key_li`].

use anydb_base::{KeyRange, ScopeId};
use anydb_catalog::SYS_SSI_EPOCH;
use anydb_tuple::{
  ID_LEN, INDEX_PREFIX_SEP, PREFIX_LEN, RECORD_PREFIX_SEP, TABLE_PREFIX, UINT_TAG, decode_i64,
  encode_i64, encode_scope_datum, push_index_prefix, push_record_prefix, scope_index_range,
  scope_range,
};

use crate::error::{Error, Result};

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

/// Log2 of the number of predicate-epoch buckets per table or scope.
///
/// This bit width is the single source of the bucket layout: the writer bucket
/// ([`ssi_epoch_bucket`]), the scan set ([`ssi_epoch_bucket_key_li`]) and the
/// bucket key encoding all derive from it, so changing the width moves them
/// together.
///
/// The width trades two costs against each other. A larger value lowers the
/// chance that concurrent writers of disjoint rows collide on one epoch key,
/// but a predicate scan has to read and lock one key per bucket, so its read
/// amplification grows linearly with [`SSI_EPOCH_BUCKET_CNT`]. Sixteen buckets
/// keeps the scan set small on the common single-table read path while still
/// spreading writes instead of serializing them on one table-wide key.
pub const SSI_EPOCH_BUCKET_BIT: u32 = 4;

/// Number of predicate-epoch buckets per table or scope.
pub const SSI_EPOCH_BUCKET_CNT: u16 = 1 << SSI_EPOCH_BUCKET_BIT;

/// Low bits of a key hash that select one bucket.
const SSI_EPOCH_BUCKET_MASK: u32 = (SSI_EPOCH_BUCKET_CNT as u32) - 1;

const _: () = assert!(SSI_EPOCH_BUCKET_CNT.is_power_of_two());

/// Key of the SSI epoch row of one table or scope.
///
/// This is bucket zero of the predicate epoch: the table-level row the catalog
/// keeps for compatibility. A table drop removes this row together with every
/// further bucket, because the bucket set lives in one contiguous key range
/// that no statement of the dropped table can reach again.
pub fn ssi_epoch_key(phys_table_id: i64, scope_id: Option<ScopeId>) -> Vec<u8> {
  let mut out = Vec::with_capacity(11 + 8 + 9);
  push_record_prefix(&mut out, SYS_SSI_EPOCH);
  out.extend_from_slice(&encode_i64(phys_table_id));
  if let Some(scope) = scope_id {
    out.extend_from_slice(&encode_scope_datum(scope.get()));
  }
  out
}

/// Key of one predicate-epoch bucket of a table or scope.
///
/// Bucket zero is [`ssi_epoch_key`] itself; every further bucket appends its
/// big-endian index, which keeps the whole bucket set inside one contiguous key
/// range per table. A drop therefore has to remove either the whole set or the
/// prefix range, never bucket zero alone. The caller only passes a bucket below
/// [`SSI_EPOCH_BUCKET_CNT`], which the scan set, the drop set and the write-side
/// hash all derive from one constant.
pub(crate) fn ssi_epoch_bucket_key(
  phys_table_id: i64,
  scope_id: Option<ScopeId>,
  bucket: u16,
) -> Vec<u8> {
  let mut out = ssi_epoch_key(phys_table_id, scope_id);
  if bucket != 0 {
    out.extend_from_slice(&bucket.to_be_bytes());
  }
  out
}

/// Keys of every predicate-epoch bucket of a table or scope, in bucket order.
///
/// This is the scan-side derivation point of the bucket layout: a predicate
/// scan validates exactly these keys, the writer side derives its single bucket
/// from the same width, and a table drop deletes exactly this set so no bucket
/// is left behind for a physical id no statement can name again. A future
/// key-range partition of the bucket space only has to change this function
/// together with [`ssi_epoch_bucket`].
pub fn ssi_epoch_bucket_key_li(
  phys_table_id: i64,
  scope_id: Option<ScopeId>,
) -> impl Iterator<Item = Vec<u8>> {
  (0..SSI_EPOCH_BUCKET_CNT).map(move |bucket| ssi_epoch_bucket_key(phys_table_id, scope_id, bucket))
}

/// Predicate-epoch bucket a written logical key belongs to.
///
/// The bucket is a hash of the primary row key, so two writers of disjoint
/// rows only collide when their keys hash to the same bucket.
#[inline]
pub fn ssi_epoch_bucket(key: &[u8]) -> u16 {
  (ihash::hash32(key) & SSI_EPOCH_BUCKET_MASK) as u16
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
