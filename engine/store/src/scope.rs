//! Mode A scope prefixes and the distributed SSI epoch row.
//!
//! A Mode A table is one shared physical template; the first bytes after the
//! record marker are the comparable `_scope_id` datum `[0x04, u64_be]`. Every
//! row read and write goes through [`row_prefix`], so a query can never touch
//! another tenant's scope.

use anydb_base::{KeyRange, ScopeId};
use anydb_catalog::SYS_META_OBJ;
use anydb_tuple::{TABLE_PREFIX, encode_i64, encode_scope_datum, scope_index_range, scope_range};

/// Reserved system table holding the per-`(table, scope)` SSI epoch rows.
///
/// The epoch is a version counter: every `SERIALIZABLE` predicate writer bumps
/// it in the same transaction as its data, so a reader can assert at commit
/// that no unseen predicate write advanced it.
pub const SYS_SSI_EPOCH: i64 = SYS_META_OBJ + 4;

/// Record marker shared with the catalog and index layers.
const RECORD_MARKER: [u8; 2] = *b"_r";

/// Appends `b't' || encode_i64(table_id) || b"_r"` to `out`.
pub fn push_record_prefix(out: &mut Vec<u8>, phys_table_id: i64) {
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(phys_table_id));
  out.extend_from_slice(&RECORD_MARKER);
}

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
      prefix.push(TABLE_PREFIX);
      prefix.extend_from_slice(&encode_i64(phys_table_id));
      prefix.extend_from_slice(b"_i");
      prefix.extend_from_slice(&encode_i64(index_id));
      KeyRange::prefix_range(&prefix)
    }
  }
}

/// Key of the SSI epoch row of one table or scope.
pub fn ssi_epoch_key(phys_table_id: i64, scope_id: Option<ScopeId>) -> Vec<u8> {
  let mut out = Vec::with_capacity(11 + 8 + 9);
  push_record_prefix(&mut out, SYS_SSI_EPOCH);
  out.extend_from_slice(&encode_i64(phys_table_id));
  if let Some(scope) = scope_id {
    out.extend_from_slice(&encode_scope_datum(scope.get()));
  }
  out
}

/// Decodes an epoch row value, treating a missing row as generation zero.
pub fn decode_epoch(raw: Option<&[u8]>) -> u64 {
  raw
    .and_then(|raw| raw.get(..8))
    .and_then(|chunk| chunk.try_into().ok())
    .map(u64::from_be_bytes)
    .unwrap_or(0)
}
