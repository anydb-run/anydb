//! One table's row store: Row v2 encoding, Mode A scoping and DML.
//!
//! Every key this type emits starts with the row prefix returned by
//! [`TableStore::row_prefix`], which already carries the `_scope_id` datum for
//! a Mode A table. A caller cannot address a row outside the table it opened.
//!
//! Maintenance metadata is resolved once in [`TableStore::new`]: the index
//! positions that take part in DML and the exact column projections each write
//! path decodes are precomputed, so a row loop never re-walks the catalog.

mod read;
mod write;

use std::borrow::Cow;

use anydb_base::{ColId, KeyBound, KeyRange, OwnedDatum, ScopeId, SqlType, strinc};
use anydb_catalog::{FIRST_USER_PHYS_TABLE_ID, IndexMeta, IndexState, TableMeta};
use anydb_index::{EXPR_MAGIC, Handle, IndexSpec, compile_expr, index_range};
use smallvec::SmallVec;
pub use write::{MoveDestImage, MoveIndexEntry, SourceIndexKeyLi};

use crate::{
  datum::{
    DecodedRowXmin, DecodedValueXmin, PreparedRow, decode_row_projected,
    decode_row_projected_with_xmin, decode_row_sparse_opt, decode_row_with_lookup_opt,
    decode_row_with_xmin, parse_prepared_row,
  },
  error::{Error, Result},
  scope::{row_prefix, row_scope_range},
};

/// Inclusive start and exclusive end key bounds for table scans.
pub type ScanBound<'a> = (Option<&'a [u8]>, Option<&'a [u8]>);

/// Upper bound for O(1) dense column type lookup table on [`TableStore`].
const DENSE_COL_TYPE_CAP: usize = 4096;
/// Inline capacity of the index mutations one row produces.
pub(super) const MUTATION_INLINE: usize = 8;

/// Read and write access to one logical table.
pub struct TableStore {
  meta: TableMeta,
  handle_col: ColId,
  index_spec_li: Vec<Option<IndexSpec>>,
  cached_row_prefix: SmallVec<[u8; 24]>,
  cached_row_upper: SmallVec<[u8; 24]>,
  col_type_by_id: Vec<SqlType>,
  /// Positions in `meta.index_li` whose index takes part in DML.
  maintain_pos_li: Vec<usize>,
  /// Union of the columns maintained indexes read for a full entry.
  maintain_projection: Vec<ColId>,
  /// Union of the columns a deletion needs: key, predicate and expression.
  delete_projection: Vec<ColId>,
  verify_checksum: bool,
}

impl TableStore {
  /// Binds a store to a descriptor and its primary-key column.
  pub fn new(meta: TableMeta, handle_col: ColId) -> Result<Self> {
    if meta.phys_table_id < FIRST_USER_PHYS_TABLE_ID {
      return Err(Error::Unsupported(
        "physical table id must be at least 1024",
      ));
    }
    if meta.scope_id == Some(ScopeId(0)) {
      return Err(Error::Unsupported("Mode A scope id must be non-zero"));
    }
    if meta.column(handle_col).is_none() {
      return Err(Error::MissingColumn(handle_col));
    }
    let slot_col_li: Vec<ColId> = meta
      .column_li
      .iter()
      .filter(|column| !column.dropped)
      .map(|column| column.col_id)
      .collect();
    let mut index_spec_li = Vec::with_capacity(meta.index_li.len());
    for index in &meta.index_li {
      index_spec_li.push(compile_index_spec(&meta, index, &slot_col_li)?);
    }
    let mut maintain_pos_li = Vec::new();
    let mut maintain_projection = Vec::new();
    let mut delete_projection = Vec::new();
    for (pos, (index, spec_opt)) in meta.index_li.iter().zip(&index_spec_li).enumerate() {
      let Some(spec) = spec_opt else {
        continue;
      };
      if !(index.state.maintains_write() || index.state.maintains_delete()) {
        continue;
      }
      maintain_pos_li.push(pos);
      for col_id in spec.referenced_col_li() {
        push_unique(&mut maintain_projection, col_id);
      }
      for col_id in key_projection(spec) {
        push_unique(&mut delete_projection, col_id);
      }
    }
    let cached_row_prefix = SmallVec::from_vec(row_prefix(meta.phys_table_id, meta.scope_id));
    let cached_row_upper = SmallVec::from_vec(row_upper(&meta, &cached_row_prefix));
    let max_col_id = meta
      .column_li
      .iter()
      .map(|col| col.col_id.get() as usize)
      .max()
      .unwrap_or(0);
    let mut col_type_by_id = if max_col_id <= DENSE_COL_TYPE_CAP {
      vec![SqlType::Unknown; max_col_id.saturating_add(1)]
    } else {
      Vec::new()
    };
    if !col_type_by_id.is_empty() {
      for col in &meta.column_li {
        let idx = col.col_id.get() as usize;
        if let Some(slot) = col_type_by_id.get_mut(idx) {
          *slot = col.pg_type;
        }
      }
    }
    Ok(Self {
      meta,
      handle_col,
      index_spec_li,
      cached_row_prefix,
      cached_row_upper,
      col_type_by_id,
      maintain_pos_li,
      maintain_projection,
      delete_projection,
      verify_checksum: false,
    })
  }

  /// Enables or disables per-row CRC32 verification when decoding stored rows.
  #[must_use]
  pub const fn with_verify_checksum(mut self, enabled: bool) -> Self {
    self.verify_checksum = enabled;
    self
  }

  /// Whether per-row CRC32 verification is enabled for decodes through this store.
  #[inline]
  pub const fn verify_checksum(&self) -> bool {
    self.verify_checksum
  }

  /// Table descriptor this store serves.
  #[inline]
  pub const fn meta(&self) -> &TableMeta {
    &self.meta
  }

  /// Rejects a write the tier policy does not admit.
  #[inline]
  pub(super) fn check_writable(&self) -> Result<()> {
    if self.meta.tier_policy.allows_write() {
      Ok(())
    } else {
      Err(Error::ReadOnlyTier)
    }
  }

  /// Primary-key column.
  #[inline]
  pub const fn handle_col(&self) -> ColId {
    self.handle_col
  }

  /// Row prefix, including the Mode A scope datum.
  #[inline]
  pub fn row_prefix(&self) -> Vec<u8> {
    self.cached_row_prefix.to_vec()
  }

  /// Exact row key of one handle.
  pub fn row_key(&self, handle: &Handle) -> Vec<u8> {
    let encoded = handle.encode_handle();
    let mut key = Vec::with_capacity(self.cached_row_prefix.len() + encoded.len());
    key.extend_from_slice(&self.cached_row_prefix);
    key.extend_from_slice(&encoded);
    key
  }

  /// Decodes a scanned base-table key back into its stored handle.
  pub fn decode_row_handle(&self, key: &[u8]) -> Result<Handle> {
    let suffix = key
      .strip_prefix(self.cached_row_prefix.as_slice())
      .ok_or(Error::CorruptRow("row key prefix mismatch"))?;
    Ok(Handle::from_pk_tuple(suffix))
  }

  /// Every non-dropped column in declaration order.
  pub fn full_projection(&self) -> Vec<ColId> {
    self
      .meta
      .column_li
      .iter()
      .filter(|column| !column.dropped)
      .map(|column| column.col_id)
      .collect()
  }

  /// Half-open row range clamped to one table or Mode A scope.
  pub fn row_range(&self) -> KeyRange {
    row_scope_range(self.meta.phys_table_id, self.meta.scope_id)
  }

  /// Half-open range of one secondary index clamped to the same scope.
  pub fn index_range(&self, index: &IndexMeta) -> Result<KeyRange> {
    Ok(index_range(
      self.meta.phys_table_id,
      index.index_id,
      self.meta.scope_id,
    )?)
  }

  /// Parses a stored row into a two-phase decoder honoring [`Self::verify_checksum`].
  pub fn prepare_row<'a>(&'a self, raw: &'a [u8]) -> Result<PreparedRow<'a>> {
    parse_prepared_row(raw, &self.meta, &self.col_type_by_id, self.verify_checksum)
  }

  /// Decodes a stored row with the requested projection.
  pub fn decode(&self, raw: &[u8], projection: &[ColId]) -> Result<Vec<(ColId, OwnedDatum)>> {
    decode_row_with_lookup_opt(
      raw,
      projection,
      &self.meta,
      &self.col_type_by_id,
      self.verify_checksum,
    )
  }

  /// Decodes a stored row together with its writing transaction id.
  ///
  /// The row trailer is parsed once, so callers that expose `xmin` never scan
  /// the encoded row a second time.
  pub fn decode_with_xmin(&self, raw: &[u8], projection: &[ColId]) -> Result<DecodedRowXmin> {
    decode_row_with_xmin(
      raw,
      projection,
      &self.meta,
      &self.col_type_by_id,
      self.verify_checksum,
    )
  }

  /// Decodes `projection` directly into dense values in projection order.
  pub fn decode_projected(&self, raw: &[u8], projection: &[ColId]) -> Result<Vec<OwnedDatum>> {
    decode_row_projected(
      raw,
      projection,
      &self.meta,
      &self.col_type_by_id,
      self.verify_checksum,
    )
  }

  /// Decodes `projection` into dense values together with its writing transaction id.
  pub fn decode_projected_with_xmin(
    &self,
    raw: &[u8],
    projection: &[ColId],
  ) -> Result<DecodedValueXmin> {
    decode_row_projected_with_xmin(
      raw,
      projection,
      &self.meta,
      &self.col_type_by_id,
      self.verify_checksum,
    )
  }

  /// Decodes only `decode_slot_li` from `raw`, leaving other slots as `NULL`.
  pub fn decode_sparse(
    &self,
    raw: &[u8],
    projection: &[ColId],
    decode_slot_li: &[usize],
  ) -> Result<Vec<OwnedDatum>> {
    decode_row_sparse_opt(
      raw,
      projection,
      decode_slot_li,
      &self.meta,
      &self.col_type_by_id,
      self.verify_checksum,
    )
  }

  /// Maintained index specification and lifecycle state at one position.
  #[inline]
  pub(super) fn maintain_spec(&self, pos: usize) -> Option<(&IndexSpec, IndexState)> {
    let spec = self.index_spec_li.get(pos)?.as_ref()?;
    let state = self.meta.index_li.get(pos)?.state;
    Some((spec, state))
  }

  /// Borrowed or freshly compiled specification of one index.
  pub(super) fn index_spec<'a>(&'a self, index: &IndexMeta) -> Result<Cow<'a, IndexSpec>> {
    if let Some((_, Some(spec))) = self
      .meta
      .index_li
      .iter()
      .zip(&self.index_spec_li)
      .find(|(meta, _)| meta.index_id == index.index_id)
    {
      return Ok(Cow::Borrowed(spec));
    }
    let slot_col_li = self.full_projection();
    if let Some(spec) = compile_index_spec(&self.meta, index, &slot_col_li)? {
      return Ok(Cow::Owned(spec));
    }
    Ok(Cow::Owned(IndexSpec::from_meta(
      self.meta.tenant_id,
      self.meta.phys_table_id,
      self.meta.scope_id,
      index,
      None,
      None,
    )?))
  }

  /// Builds the exact scan span for a handle range inside this table's scope.
  pub fn row_span(&self, begin: Option<&[u8]>, end: Option<&[u8]>) -> (Vec<u8>, Vec<u8>) {
    let prefix = self.cached_row_prefix.as_slice();
    let upper = self.cached_row_upper.as_slice();
    let start = match begin {
      Some(handle) => {
        let mut key = Vec::with_capacity(prefix.len() + handle.len());
        key.extend_from_slice(prefix);
        key.extend_from_slice(handle);
        key
      }
      None => prefix.to_vec(),
    };
    let stop = match end {
      Some(handle) => {
        let mut key = Vec::with_capacity(prefix.len() + handle.len());
        key.extend_from_slice(prefix);
        key.extend_from_slice(handle);
        if !upper.is_empty() && key.as_slice() > upper {
          upper.to_vec()
        } else {
          key
        }
      }
      None => upper.to_vec(),
    };
    (start, stop)
  }
}

/// Upper exclusive bound of one table or Mode A scope.
fn row_upper(meta: &TableMeta, prefix: &[u8]) -> Vec<u8> {
  match meta.scope_id {
    Some(_) => {
      let range = row_scope_range(meta.phys_table_id, meta.scope_id);
      range.end.as_key().map(<[u8]>::to_vec).unwrap_or_default()
    }
    None => strinc(prefix).unwrap_or_default(),
  }
}

/// Key, predicate and expression columns of one index.
fn key_projection(spec: &IndexSpec) -> impl Iterator<Item = ColId> + '_ {
  spec
    .key_col_li
    .iter()
    .copied()
    .chain(
      spec
        .pred
        .iter()
        .flat_map(|pred| pred.referenced_col_li().iter().copied()),
    )
    .chain(
      spec
        .expr
        .iter()
        .flat_map(|expr| expr.referenced_col_li().iter().copied()),
    )
}

/// Appends one column when it is not already present.
fn push_unique(out: &mut Vec<ColId>, col_id: ColId) {
  if !out.contains(&col_id) {
    out.push(col_id);
  }
}

/// Converts a byte count into the signed usage domain.
#[inline]
pub(super) fn byte_len(len: usize) -> i64 {
  i64::try_from(len).unwrap_or(i64::MAX)
}

/// Converts a key range into the inclusive start and exclusive end a scan
/// accepts.
///
/// `ScanReq` and [`SqlTxn::scan`](crate::SqlTxn::scan) are half-open, so an
/// excluded lower bound advances to its immediate successor and an included
/// upper bound does the same for the end. The successor of a key is the key
/// with a trailing zero byte, which is the smallest byte string strictly above
/// it.
pub(super) fn range_pair(range: &KeyRange) -> (Vec<u8>, Vec<u8>) {
  let begin = match &range.begin {
    KeyBound::Included(key) => key.clone(),
    KeyBound::Excluded(key) => successor(key),
    KeyBound::Unbounded => Vec::new(),
  };
  let end = match &range.end {
    KeyBound::Included(key) => successor(key),
    KeyBound::Excluded(key) => key.clone(),
    KeyBound::Unbounded => Vec::new(),
  };
  (begin, end)
}

/// Smallest byte string strictly above `key`.
fn successor(key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(key.len().saturating_add(1));
  out.extend_from_slice(key);
  out.push(0);
  out
}

/// Compiles binary `ExprPlan` payloads for `index`, skipping SQL-text payloads.
fn compile_index_spec(
  meta: &TableMeta,
  index: &IndexMeta,
  slot_col_li: &[ColId],
) -> Result<Option<IndexSpec>> {
  let magic = EXPR_MAGIC.to_le_bytes();
  let is_binary = |raw: Option<&[u8]>| raw.is_none_or(|byte_li| byte_li.starts_with(&magic));
  if !is_binary(index.pred_raw.as_deref()) || !is_binary(index.expr_raw.as_deref()) {
    return Ok(None);
  }
  let pred = index
    .pred_raw
    .as_deref()
    .map(|raw| compile_expr(raw, slot_col_li.to_vec()))
    .transpose()?;
  let expr = index
    .expr_raw
    .as_deref()
    .map(|raw| compile_expr(raw, slot_col_li.to_vec()))
    .transpose()?;
  if index.key_col_li.is_empty() && expr.is_none() {
    return Ok(None);
  }
  Ok(Some(IndexSpec::from_meta(
    meta.tenant_id,
    meta.phys_table_id,
    meta.scope_id,
    index,
    pred,
    expr,
  )?))
}
