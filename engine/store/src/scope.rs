//! Mode A scope prefixes and the distributed SSI epoch row.
//!
//! A Mode A table is one shared physical template; the first bytes after the
//! record marker are the comparable `_scope_id` datum `[0x04, u64_be]`. Every
//! row read and write goes through [`row_prefix`], so a query can never touch
//! another tenant's scope.

use anydb_base::{KeyRange, ScopeId};
use anydb_catalog::SYS_SSI_EPOCH;
use anydb_tuple::{
  INDEX_PREFIX_SEP, RECORD_PREFIX_SEP, TABLE_PREFIX, encode_i64, encode_scope_datum,
  scope_index_range, scope_range,
};

use crate::error::{Error, Result};

/// Appends `b't' || encode_i64(table_id) || b"_r"` to `out`.
pub fn push_record_prefix(out: &mut Vec<u8>, phys_table_id: i64) {
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(phys_table_id));
  out.extend_from_slice(&RECORD_PREFIX_SEP);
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
      prefix.extend_from_slice(&INDEX_PREFIX_SEP);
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
