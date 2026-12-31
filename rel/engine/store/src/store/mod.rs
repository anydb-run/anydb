//! One table's row store: Row v2 encoding and DML.
//!
//! Every key this type emits starts with the row prefix returned by
//! [`TableStore::row_prefix`]. A caller cannot address a row outside the table
//! it opened.
//!
//! Maintenance metadata is resolved once in [`TableStore::new`]: the index
//! positions that take part in DML and the exact column projections each write
//! path decodes are precomputed, so a row loop never re-walks the catalog.

mod read;
mod write;

use std::borrow::Cow;

use anydb_base::{ColId, HandleKind, KeyRange, OwnedDatum, PrefixRange};
use anydb_catalog::{FIRST_USER_PHYS_TABLE_ID, HandleLayout, IndexMeta, TableMeta};
#[cfg(feature = "expr-index")]
use anydb_index::compile_expr;
use anydb_index::{Handle, IndexSpec, index_range};
use anydb_spi_rel::IndexState;
use anydb_tuple::{RowKeyAad, RowSchema};
use smallvec::SmallVec;

use crate::{
  datum::{
    DecodedRowXmin, DecodedValueXmin, PreparedRow, RowDecodeCtx, build_row_schema,
    decode_row_projected, decode_row_projected_with_xmin, decode_row_sparse,
    decode_row_with_lookup, decode_row_with_xmin, parse_prepared_row,
  },
  error::{Error, Result},
  scope::{row_prefix, row_range},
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
  handle_layout: HandleLayout,
  index_spec_li: Vec<Option<IndexSpec>>,
  cached_row_prefix: SmallVec<[u8; 24]>,
  cached_row_upper: Option<SmallVec<[u8; 24]>>,
  col_slot_by_id: Vec<Option<usize>>,
  row_schema: RowSchema,
  /// Positions in `meta.index_li` whose index takes part in DML.
  maintain_pos_li: Vec<usize>,
  /// Union of the columns maintained indexes read for a full entry.
  maintain_projection: Vec<ColId>,
}

impl TableStore {
  /// Binds a store to a descriptor and its primary-key column.
  pub fn new(meta: TableMeta, handle_col: ColId) -> Result<Self> {
    if meta.phys_table_id < FIRST_USER_PHYS_TABLE_ID {
      return Err(Error::Unsupported(
        "physical table id must be at least 4096",
      ));
    }
    if meta.column(handle_col).is_none() {
      return Err(Error::MissingColumn(handle_col));
    }
    let handle_layout = meta.handle_layout()?;
    let handle_kind = handle_layout.handle_kind();
    let live_col_id_li: Vec<ColId> = meta
      .column_li
      .iter()
      .filter(|column| !column.dropped)
      .map(|column| column.col_id)
      .collect();
    let mut index_spec_li = Vec::with_capacity(meta.index_li.len());
    for index in &meta.index_li {
      index_spec_li.push(compile_index_spec(
        &meta,
        index,
        &live_col_id_li,
        handle_kind,
      )?);
    }
    let mut maintain_pos_li = Vec::new();
    let mut maintain_projection = Vec::new();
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
    }
    let cached_row_prefix = SmallVec::from_vec(row_prefix(meta.phys_table_id));
    let cached_row_upper = row_upper(&cached_row_prefix).map(SmallVec::from_vec);
    let max_col_id = meta
      .column_li
      .iter()
      .map(|col| col.col_id.get() as usize)
      .max()
      .unwrap_or(0);
    let mut col_slot_by_id = if max_col_id <= DENSE_COL_TYPE_CAP {
      vec![None; max_col_id.saturating_add(1)]
    } else {
      Vec::new()
    };
    if !col_slot_by_id.is_empty() {
      for (pos, col) in meta.column_li.iter().enumerate() {
        let idx = col.col_id.get() as usize;
        if let Some(slot) = col_slot_by_id.get_mut(idx) {
          *slot = Some(pos);
        }
      }
    }
    let row_schema = build_row_schema(&meta)?;
    Ok(Self {
      meta,
      handle_col,
      handle_layout,
      index_spec_li,
      cached_row_prefix,
      cached_row_upper,
      col_slot_by_id,
      row_schema,
      maintain_pos_li,
      maintain_projection,
    })
  }

  /// Table descriptor this store serves.
  #[inline]
  pub const fn meta(&self) -> &TableMeta {
    &self.meta
  }

  /// Precompiled schema layout enabling O(1) dense row encoding and reading.
  #[inline]
  pub const fn row_schema(&self) -> &RowSchema {
    &self.row_schema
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

  /// Validated physical row-handle layout derived at store construction.
  #[inline]
  pub const fn handle_layout(&self) -> &HandleLayout {
    &self.handle_layout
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
    Ok(Handle::from_pk_suffix(
      suffix,
      self.handle_layout.handle_kind(),
    )?)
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

  /// Half-open row range of one physical table.
  pub fn row_range(&self) -> KeyRange {
    row_range(self.meta.phys_table_id)
  }

  /// Half-open range of one secondary index of the same table.
  pub fn index_range(&self, index: &IndexMeta) -> Result<KeyRange> {
    Ok(index_range(self.meta.phys_table_id, index.index_id)?)
  }

  /// Parses a stored row into a two-phase decoder, verifying its CRC32 against `aad`.
  pub fn prepare_row<'a>(&'a self, raw: &'a [u8], aad: RowKeyAad<'_>) -> Result<PreparedRow<'a>> {
    parse_prepared_row(raw, self.decode_ctx(), aad)
  }

  /// Catalog lookup tables shared by the row decoders.
  fn decode_ctx(&self) -> RowDecodeCtx<'_> {
    RowDecodeCtx {
      meta: &self.meta,
      col_slot_by_id: &self.col_slot_by_id,
      row_schema: Some(&self.row_schema),
    }
  }

  /// Decodes a stored row with the requested projection.
  pub fn decode(
    &self,
    raw: &[u8],
    projection: &[ColId],
    aad: RowKeyAad<'_>,
  ) -> Result<Vec<(ColId, OwnedDatum)>> {
    decode_row_with_lookup(raw, projection, self.decode_ctx(), aad)
  }

  /// Decodes a stored row together with its writing transaction id.
  ///
  /// The row trailer is parsed once, so callers that expose `xmin` never scan
  /// the encoded row a second time.
  pub fn decode_with_xmin(
    &self,
    raw: &[u8],
    projection: &[ColId],
    aad: RowKeyAad<'_>,
  ) -> Result<DecodedRowXmin> {
    decode_row_with_xmin(raw, projection, self.decode_ctx(), aad)
  }

  /// Decodes `projection` directly into dense values in projection order.
  pub fn decode_projected(
    &self,
    raw: &[u8],
    projection: &[ColId],
    aad: RowKeyAad<'_>,
  ) -> Result<Vec<OwnedDatum>> {
    decode_row_projected(raw, projection, self.decode_ctx(), aad)
  }

  /// Decodes `projection` into dense values together with its writing transaction id.
  pub fn decode_projected_with_xmin(
    &self,
    raw: &[u8],
    projection: &[ColId],
    aad: RowKeyAad<'_>,
  ) -> Result<DecodedValueXmin> {
    decode_row_projected_with_xmin(raw, projection, self.decode_ctx(), aad)
  }

  /// Decodes only `decode_slot_li` from `raw`, leaving other slots as `NULL`.
  pub fn decode_sparse(
    &self,
    raw: &[u8],
    projection: &[ColId],
    decode_slot_li: &[usize],
    aad: RowKeyAad<'_>,
  ) -> Result<Vec<OwnedDatum>> {
    decode_row_sparse(raw, projection, decode_slot_li, self.decode_ctx(), aad)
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
    let live_col_id_li = self.full_projection();
    let spec = compile_index_spec(
      &self.meta,
      index,
      &live_col_id_li,
      self.handle_layout.handle_kind(),
    )?
    .ok_or(Error::Unsupported("index has no maintainable key"))?;
    Ok(Cow::Owned(spec))
  }

  /// Builds the exact scan span for a handle range inside this table's scope.
  pub fn row_span(&self, begin: Option<&[u8]>, end: Option<&[u8]>) -> (Vec<u8>, Vec<u8>) {
    let prefix = self.cached_row_prefix.as_slice();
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
        match &self.cached_row_upper {
          Some(upper) if key.as_slice() > upper.as_slice() => upper.to_vec(),
          _ => key,
        }
      }
      None => self
        .cached_row_upper
        .as_ref()
        .map(|upper| upper.to_vec())
        .unwrap_or_default(),
    };
    (start, stop)
  }
}

/// Upper exclusive bound of one physical table row prefix.
///
/// `None` means the prefix has no finite successor, so the caller must scan to
/// the keyspace edge instead of substituting an empty upper bound.
fn row_upper(prefix: &[u8]) -> Option<Vec<u8>> {
  PrefixRange::new(prefix).end().map(<[u8]>::to_vec)
}

/// Appends one column when it is not already present.
fn push_unique(out: &mut Vec<ColId>, col_id: ColId) {
  if !out.contains(&col_id) {
    out.push(col_id);
  }
}

/// Compiles the binary `ExprPlan` payloads of one index.
///
/// Any malformed or non-binary payload is rejected by `compile_expr` instead
/// of silently dropping the index from DML maintenance.
fn compile_index_spec(
  meta: &TableMeta,
  index: &IndexMeta,
  live_col_id_li: &[ColId],
  handle_kind: HandleKind,
) -> Result<Option<IndexSpec>> {
  if !index.is_btree() {
    return Ok(None);
  }
  #[cfg(feature = "expr-index")]
  {
    let pred = index
      .pred_raw
      .as_deref()
      .map(|raw| compile_expr(raw, live_col_id_li.to_vec()))
      .transpose()?;
    let expr = index
      .expr_raw
      .as_deref()
      .map(|raw| compile_expr(raw, live_col_id_li.to_vec()))
      .transpose()?;
    if index.key_col_li.is_empty() && expr.is_none() {
      return Ok(None);
    }
    Ok(Some(
      IndexSpec::from_meta(meta.org_id, meta.phys_table_id, index, pred, expr)?
        .with_handle_kind(handle_kind),
    ))
  }
  #[cfg(not(feature = "expr-index"))]
  {
    let _ = live_col_id_li;
    if index.pred_raw.is_some() || index.expr_raw.is_some() {
      return Err(Error::Unsupported(
        "expression index requires the expr-index feature",
      ));
    }
    if index.key_col_li.is_empty() {
      return Ok(None);
    }
    Ok(Some(
      IndexSpec::from_meta(meta.org_id, meta.phys_table_id, index, None, None)?
        .with_handle_kind(handle_kind),
    ))
  }
}
