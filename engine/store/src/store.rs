//! One table's row store: Row v2 encoding, Mode A scoping and DML.
//!
//! Every key this type emits starts with the row prefix returned by
//! [`TableStore::row_prefix`], which already carries the `_scope_id` datum for
//! a Mode A table. A caller cannot address a row outside the table it opened.
//!
//! A single-row DML statement computes every fallible piece (the encoded row
//! and all maintained index mutations) before touching the transaction, so a
//! failure never leaves a half-written row or index entry in the overlay.

use std::borrow::Cow;

use anydb_base::{ColId, KeyBound, KeyRange, OwnedDatum, ScopeId, SqlType, strinc};
use anydb_catalog::{FIRST_USER_PHYS_TABLE_ID, IndexMeta, IndexState, TableMeta};
use anydb_index::{
  EXPR_MAGIC, Handle, IndexEntry, IndexSpec, KvMutation, Maintainer, Row, compile_expr,
  diff_entry_mutation_li, index_range,
};
use ihash::{HashMap, HashMapExt};
use smallvec::SmallVec;

use crate::{
  datum::{
    PreparedRow, decode_row_projected, decode_row_sparse_opt, decode_row_with_lookup_opt,
    encode_row, parse_prepared_row,
  },
  error::{Error, Result},
  scope::{row_prefix, row_scope_range},
  txn::{SqlTxn, UsageDelta},
};

/// Inclusive start and exclusive end key bounds for table scans.
pub type ScanBound<'a> = (Option<&'a [u8]>, Option<&'a [u8]>);

/// Upper bound for O(1) dense column type lookup table on [`TableStore`].
const DENSE_COL_TYPE_CAP: usize = 4096;
/// Inline capacity of the index mutations one row produces.
const MUTATION_INLINE: usize = 8;

/// One encoded secondary-index write produced by a snapshot backfill.
///
/// The store owns this type so callers such as the DDL executor can stream
/// index writes without depending on the index key codec directly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexWrite {
  /// Logical index key.
  pub key: Vec<u8>,
  /// New value, or `None` for a delete.
  pub value: Option<Vec<u8>>,
}

/// Read and write access to one logical table.
pub struct TableStore {
  meta: TableMeta,
  handle_col: ColId,
  index_spec_li: Vec<Option<IndexSpec>>,
  cached_row_prefix: SmallVec<[u8; 24]>,
  cached_row_upper: SmallVec<[u8; 24]>,
  col_type_by_id: Vec<SqlType>,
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
  fn check_writable(&self) -> Result<()> {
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

  /// Reads one row, filling absent columns from their catalog default.
  pub async fn get(
    &self,
    txn: &mut SqlTxn,
    handle: &Handle,
    projection: &[ColId],
  ) -> Result<Option<Vec<(ColId, OwnedDatum)>>> {
    let key = self.row_key(handle);
    let Some(raw) = txn.get(&key).await? else {
      return Ok(None);
    };
    Ok(Some(self.decode(&raw, projection)?))
  }

  /// Reads one row directly into dense projection-order values.
  pub async fn get_projected_row(
    &self,
    txn: &mut SqlTxn,
    handle: &Handle,
    projection: &[ColId],
  ) -> Result<Option<Vec<OwnedDatum>>> {
    let key = self.row_key(handle);
    let Some(raw) = txn.get(&key).await? else {
      return Ok(None);
    };
    Ok(Some(self.decode_projected(&raw, projection)?))
  }

  /// Reads several rows by handle, filling absent columns from their default.
  ///
  /// The transaction overlay wins over the snapshot for every key, and the
  /// remaining keys are fetched in one batched snapshot round. A missing row
  /// yields `None`; an existing row always returns one value per projected
  /// column, including catalog defaults for columns the payload omits.
  pub async fn batch_get(
    &self,
    txn: &mut SqlTxn,
    handle_li: &[Handle],
    projection: &[ColId],
  ) -> Result<Vec<Option<Vec<(ColId, OwnedDatum)>>>> {
    // A single-handle probe is the common ORM shape; it skips the key list and
    // the decode loop of the multi-row path.
    if let [handle] = handle_li {
      let key = self.row_key(handle);
      let Some(raw) = txn.get(&key).await? else {
        return Ok(vec![None]);
      };
      return Ok(vec![Some(self.decode(&raw, projection)?)]);
    }
    let key_li: Vec<Vec<u8>> = handle_li
      .iter()
      .map(|handle| self.row_key(handle))
      .collect();
    let raw_li = txn.batch_get(&key_li).await?;
    let mut out = Vec::with_capacity(raw_li.len());
    for raw in raw_li {
      out.push(
        raw
          .as_deref()
          .map(|raw| self.decode(raw, projection))
          .transpose()?,
      );
    }
    Ok(out)
  }

  /// Reads several rows by handle directly into dense projection-order values.
  pub async fn batch_get_projected_rows(
    &self,
    txn: &mut SqlTxn,
    handle_li: &[Handle],
    projection: &[ColId],
  ) -> Result<Vec<Option<Vec<OwnedDatum>>>> {
    if let [handle] = handle_li {
      let key = self.row_key(handle);
      let Some(raw) = txn.get(&key).await? else {
        return Ok(vec![None]);
      };
      return Ok(vec![Some(self.decode_projected(&raw, projection)?)]);
    }
    let key_li: Vec<Vec<u8>> = handle_li
      .iter()
      .map(|handle| self.row_key(handle))
      .collect();
    let raw_li = txn.batch_get(&key_li).await?;
    let mut out = Vec::with_capacity(raw_li.len());
    for raw in raw_li {
      out.push(
        raw
          .as_deref()
          .map(|raw| self.decode_projected(raw, projection))
          .transpose()?,
      );
    }
    Ok(out)
  }

  /// Scans raw key-value pairs inside a handle range, tracking SSI epochs when required.
  pub async fn scan_raw_dir(
    &self,
    txn: &mut SqlTxn,
    range: ScanBound<'_>,
    limit: u32,
    reverse: bool,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    if txn.isolation().is_serializable() {
      txn
        .track_epoch(self.meta.phys_table_id, self.meta.scope_id)
        .await?;
    }
    let (start, stop) = self.row_span(range.0, range.1);
    if !stop.is_empty() && start >= stop {
      return Ok(Vec::new());
    }
    if reverse {
      txn.scan_reverse(&start, &stop, limit).await
    } else {
      txn.scan(&start, &stop, limit).await
    }
  }

  /// Scans a handle range inside the table scope, decoding dense projection-order rows.
  pub async fn scan_projected_rows(
    &self,
    txn: &mut SqlTxn,
    range: ScanBound<'_>,
    limit: u32,
    projection: &[ColId],
  ) -> Result<Vec<Vec<OwnedDatum>>> {
    self
      .scan_projected_rows_dir(txn, range, limit, projection, false)
      .await
  }

  /// Scans a handle range in reverse order, decoding dense projection-order rows.
  pub async fn scan_projected_rows_reverse(
    &self,
    txn: &mut SqlTxn,
    range: ScanBound<'_>,
    limit: u32,
    projection: &[ColId],
  ) -> Result<Vec<Vec<OwnedDatum>>> {
    self
      .scan_projected_rows_dir(txn, range, limit, projection, true)
      .await
  }

  async fn scan_projected_rows_dir(
    &self,
    txn: &mut SqlTxn,
    range: ScanBound<'_>,
    limit: u32,
    projection: &[ColId],
    reverse: bool,
  ) -> Result<Vec<Vec<OwnedDatum>>> {
    let pair_li = self.scan_raw_dir(txn, range, limit, reverse).await?;
    let mut out = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      out.push(self.decode_projected(&raw, projection)?);
    }
    Ok(out)
  }

  /// Scans a handle range inside the table scope.
  ///
  /// Under `SERIALIZABLE` the call also registers the table predicate epoch,
  /// which commit revalidates before accepting the transaction.
  pub async fn scan(
    &self,
    txn: &mut SqlTxn,
    begin: Option<&[u8]>,
    end: Option<&[u8]>,
    limit: u32,
    projection: &[ColId],
  ) -> Result<Vec<(Vec<u8>, Vec<(ColId, OwnedDatum)>)>> {
    self
      .scan_dir(txn, (begin, end), limit, projection, false)
      .await
  }

  /// Scans rows inside `[begin, end)` in descending primary-key order.
  pub async fn scan_reverse(
    &self,
    txn: &mut SqlTxn,
    begin: Option<&[u8]>,
    end: Option<&[u8]>,
    limit: u32,
    projection: &[ColId],
  ) -> Result<Vec<(Vec<u8>, Vec<(ColId, OwnedDatum)>)>> {
    self
      .scan_dir(txn, (begin, end), limit, projection, true)
      .await
  }

  async fn scan_dir(
    &self,
    txn: &mut SqlTxn,
    range: ScanBound<'_>,
    limit: u32,
    projection: &[ColId],
    reverse: bool,
  ) -> Result<Vec<(Vec<u8>, Vec<(ColId, OwnedDatum)>)>> {
    let pair_li = self.scan_raw_dir(txn, range, limit, reverse).await?;
    let mut out = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      out.push((key, self.decode(&raw, projection)?));
    }
    Ok(out)
  }

  /// Inclusive start and exclusive end key bounds for sparse scans.
  pub async fn scan_sparse(
    &self,
    txn: &mut SqlTxn,
    range: ScanBound<'_>,
    limit: u32,
    projection: &[ColId],
    decode_slot_li: &[usize],
  ) -> Result<Vec<(Vec<u8>, Vec<OwnedDatum>)>> {
    self
      .scan_sparse_dir(txn, range, limit, (projection, decode_slot_li), false)
      .await
  }

  /// Scans sparse columns in descending primary-key order.
  pub async fn scan_sparse_reverse(
    &self,
    txn: &mut SqlTxn,
    range: ScanBound<'_>,
    limit: u32,
    projection: &[ColId],
    decode_slot_li: &[usize],
  ) -> Result<Vec<(Vec<u8>, Vec<OwnedDatum>)>> {
    self
      .scan_sparse_dir(txn, range, limit, (projection, decode_slot_li), true)
      .await
  }

  async fn scan_sparse_dir(
    &self,
    txn: &mut SqlTxn,
    range: ScanBound<'_>,
    limit: u32,
    col_span: (&[ColId], &[usize]),
    reverse: bool,
  ) -> Result<Vec<(Vec<u8>, Vec<OwnedDatum>)>> {
    let (projection, decode_slot_li) = col_span;
    let pair_li = self.scan_raw_dir(txn, range, limit, reverse).await?;
    let mut out = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      out.push((key, self.decode_sparse(&raw, projection, decode_slot_li)?));
    }
    Ok(out)
  }

  /// Scans one index inside the table scope.
  pub async fn scan_index(
    &self,
    txn: &mut SqlTxn,
    index: &IndexMeta,
    limit: u32,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    if txn.isolation().is_serializable() {
      txn
        .track_epoch(self.meta.phys_table_id, self.meta.scope_id)
        .await?;
    }
    let range = self.index_range(index)?;
    let (start, stop) = range_pair(&range);
    if !stop.is_empty() && start >= stop {
      return Ok(Vec::new());
    }
    txn.scan(&start, &stop, limit).await
  }

  /// Writes one already-encoded row without touching secondary indexes.
  pub fn put_row(
    &self,
    txn: &mut SqlTxn,
    handle: &Handle,
    value_li: &[(ColId, OwnedDatum)],
  ) -> Result<()> {
    self.check_writable()?;
    let raw = encode_row(value_li)?;
    txn.note_table_write(self.meta.phys_table_id, self.meta.scope_id);
    txn.put(&self.row_key(handle), &raw)?;
    txn.record_usage(UsageDelta {
      logical_byte_delta: byte_len(raw.len()),
      index_byte_delta: 0,
      row_write_cnt: 1,
    });
    Ok(())
  }

  /// Inserts one row and maintains every writable secondary index.
  pub fn insert(
    &self,
    txn: &mut SqlTxn,
    handle: &Handle,
    value_li: &[(ColId, OwnedDatum)],
  ) -> Result<()> {
    self.check_writable()?;
    let row = self.build_row(value_li);
    let raw = encode_row(row.field_li())?;
    let mut mutation_li: SmallVec<[KvMutation; MUTATION_INLINE]> = SmallVec::new();
    let mut index_byte_delta = 0_i64;
    for (index, cached) in self.meta.index_li.iter().zip(&self.index_spec_li) {
      let Some(spec) = cached else {
        continue;
      };
      let Some(mutation) = Maintainer::with_state(spec, index.state).on_insert(&row, handle)?
      else {
        continue;
      };
      index_byte_delta = index_byte_delta.saturating_add(mutation_byte_delta(&mutation));
      mutation_li.push(mutation);
    }
    txn.note_table_write(self.meta.phys_table_id, self.meta.scope_id);
    txn.put(&self.row_key(handle), &raw)?;
    for mutation in &mutation_li {
      apply_mutation(txn, mutation)?;
    }
    txn.record_usage(UsageDelta {
      logical_byte_delta: byte_len(raw.len()),
      index_byte_delta,
      row_write_cnt: 1,
    });
    Ok(())
  }

  /// Deletes one row and its index entries, reporting whether it existed.
  pub async fn delete(&self, txn: &mut SqlTxn, handle: &Handle) -> Result<bool> {
    self.delete_with_old(txn, handle, None).await
  }

  /// Deletes one row using an optional pre-locked raw payload, avoiding a stale snapshot read.
  pub async fn delete_with_old(
    &self,
    txn: &mut SqlTxn,
    handle: &Handle,
    old_raw_opt: Option<&[u8]>,
  ) -> Result<bool> {
    self.check_writable()?;
    let key = self.row_key(handle);
    let fetched;
    let raw = match old_raw_opt {
      Some(raw) => raw,
      None => {
        let Some(loaded) = txn.get(&key).await? else {
          return Ok(false);
        };
        fetched = loaded;
        &fetched
      }
    };
    // The stored payload already carries the exact old row width, so a delete
    // never re-encodes the row just to measure it.
    let old_raw_len = byte_len(raw.len());
    let maintain_li = self.maintain_li();
    let mut mutation_li: SmallVec<[KvMutation; MUTATION_INLINE]> = SmallVec::new();
    let mut index_byte_delta = 0_i64;
    if !maintain_li.is_empty() {
      let projection = index_projection(&maintain_li);
      let row = Row::from_field_li(self.decode(raw, &projection)?);
      for (spec, state) in &maintain_li {
        if !state.maintains_delete() {
          continue;
        }
        if let Some(entry) = spec.entry(&row, handle)? {
          index_byte_delta = index_byte_delta.saturating_sub(entry_len(Some(&entry)));
          mutation_li.push(KvMutation::delete(entry.key));
        }
      }
    }
    txn.note_table_write(self.meta.phys_table_id, self.meta.scope_id);
    for mutation in &mutation_li {
      apply_mutation(txn, mutation)?;
    }
    txn.delete(&key)?;
    txn.record_usage(UsageDelta {
      logical_byte_delta: old_raw_len.saturating_neg(),
      index_byte_delta,
      row_write_cnt: 1,
    });
    Ok(true)
  }

  /// Replaces one row and applies the index diff, reporting whether it existed.
  pub async fn update(
    &self,
    txn: &mut SqlTxn,
    handle: &Handle,
    value_li: &[(ColId, OwnedDatum)],
  ) -> Result<bool> {
    self.update_with_old(txn, handle, value_li, None).await
  }

  /// Replaces one row using an optional pre-locked old payload, avoiding a stale snapshot read.
  pub async fn update_with_old(
    &self,
    txn: &mut SqlTxn,
    handle: &Handle,
    value_li: &[(ColId, OwnedDatum)],
    old_raw_opt: Option<&[u8]>,
  ) -> Result<bool> {
    self.check_writable()?;
    let key = self.row_key(handle);
    let fetched;
    let old_raw = match old_raw_opt {
      Some(raw) => raw,
      None => {
        let Some(loaded) = txn.get(&key).await? else {
          return Ok(false);
        };
        fetched = loaded;
        &fetched
      }
    };
    let old_raw_len = byte_len(old_raw.len());
    let maintain_li = self.maintain_li();
    let mut mutation_li: SmallVec<[KvMutation; MUTATION_INLINE]> = SmallVec::new();
    let mut index_byte_delta = 0_i64;
    if !maintain_li.is_empty() {
      let projection = index_projection(&maintain_li);
      let old_row = Row::from_field_li(self.decode(old_raw, &projection)?);
      let new_row = self.build_row(value_li);
      for (spec, state) in &maintain_li {
        let old_entry = if state.maintains_delete() {
          spec.entry(&old_row, handle)?
        } else {
          None
        };
        let new_entry = if state.maintains_write() {
          spec.entry(&new_row, handle)?
        } else {
          None
        };
        index_byte_delta = index_byte_delta.saturating_add(
          entry_len(new_entry.as_ref()).saturating_sub(entry_len(old_entry.as_ref())),
        );
        mutation_li.extend(diff_entry_mutation_li(old_entry, new_entry));
      }
      let new_raw = encode_row(new_row.field_li())?;
      txn.note_table_write(self.meta.phys_table_id, self.meta.scope_id);
      for mutation in &mutation_li {
        apply_mutation(txn, mutation)?;
      }
      txn.put(&key, &new_raw)?;
      txn.record_usage(UsageDelta {
        logical_byte_delta: byte_len(new_raw.len()).saturating_sub(old_raw_len),
        index_byte_delta,
        row_write_cnt: 1,
      });
      return Ok(true);
    }
    let new_row = self.build_row(value_li);
    let new_raw = encode_row(new_row.field_li())?;
    txn.note_table_write(self.meta.phys_table_id, self.meta.scope_id);
    txn.put(&key, &new_raw)?;
    txn.record_usage(UsageDelta {
      logical_byte_delta: byte_len(new_raw.len()).saturating_sub(old_raw_len),
      index_byte_delta: 0,
      row_write_cnt: 1,
    });
    Ok(true)
  }

  /// Builds the index write one backfill row contributes to `index`.
  ///
  /// `pk_tuple` is the primary-key suffix of the base-table key, and
  /// `value_li` are the row values already decoded from storage. The index
  /// state must admit backfill (`WriteOnly` or `WriteReorg`). A row rejected
  /// by a partial predicate yields `None`.
  pub fn index_backfill_write(
    &self,
    index: &IndexMeta,
    pk_tuple: &[u8],
    value_li: Vec<(ColId, OwnedDatum)>,
  ) -> Result<Option<IndexWrite>> {
    let spec = self.index_spec(index)?;
    let handle = Handle::from_pk_tuple(pk_tuple);
    let row = Row::from_field_li(value_li);
    Ok(
      Maintainer::with_state(spec.as_ref(), index.state)
        .backfill(&row, &handle)?
        .map(|mutation| IndexWrite {
          key: mutation.key,
          value: mutation.value,
        }),
    )
  }

  /// Builds the reusable backfill specification of one index.
  ///
  /// The DDL executor calls this once outside its row loop and uses
  /// [`Maintainer`] directly, avoiding a per-row clone or `ExprPlan` rebuild.
  pub fn prepare_backfill(&self, index: &IndexMeta) -> Result<IndexSpec> {
    let mut spec = self.index_spec(index)?.into_owned();
    spec.state = index.state;
    spec.validate()?;
    Ok(spec)
  }

  /// Borrowed or freshly compiled specification of one index.
  fn index_spec<'a>(&'a self, index: &IndexMeta) -> Result<Cow<'a, IndexSpec>> {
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

  /// Maintained index specifications paired with their lifecycle state.
  fn maintain_li(&self) -> Vec<(&IndexSpec, IndexState)> {
    self
      .meta
      .index_li
      .iter()
      .zip(&self.index_spec_li)
      .filter_map(|(index, spec)| {
        let spec = spec.as_ref()?;
        (index.state.maintains_write() || index.state.maintains_delete())
          .then_some((spec, index.state))
      })
      .collect()
  }

  /// Materializes a full row, filling omitted columns from their default.
  fn build_row(&self, value_li: &[(ColId, OwnedDatum)]) -> Row {
    let mut by_id: HashMap<u32, &OwnedDatum> = HashMap::with_capacity(value_li.len());
    for (col_id, value) in value_li {
      by_id.insert(col_id.get(), value);
    }
    let mut field_li = Vec::with_capacity(self.meta.column_li.len());
    for column in &self.meta.column_li {
      if column.dropped {
        continue;
      }
      let value = by_id
        .get(&column.col_id.get())
        .map(|value| (*value).clone())
        .or_else(|| column.default_val.clone())
        .unwrap_or(OwnedDatum::Null);
      field_li.push((column.col_id, value));
    }
    Row::from_field_li(field_li)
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

/// Union of the columns the maintained indexes read from an old row.
fn index_projection(maintain_li: &[(&IndexSpec, IndexState)]) -> Vec<ColId> {
  let mut out: Vec<ColId> = Vec::new();
  for (spec, _) in maintain_li {
    for col_id in spec.referenced_col_li() {
      if !out.contains(&col_id) {
        out.push(col_id);
      }
    }
  }
  out
}

/// Applies one index mutation to the transaction overlay.
fn apply_mutation(txn: &mut SqlTxn, mutation: &KvMutation) -> Result<()> {
  match &mutation.value {
    Some(value) => txn.put(&mutation.key, value),
    None => txn.delete(&mutation.key),
  }
}

/// Signed encoded-byte change of one index mutation.
fn mutation_byte_delta(mutation: &KvMutation) -> i64 {
  let key_len = byte_len(mutation.key.len());
  match &mutation.value {
    Some(value) => key_len.saturating_add(byte_len(value.len())),
    None => key_len.saturating_neg(),
  }
}

/// Encoded key and value bytes of one optional index entry.
fn entry_len(entry: Option<&IndexEntry>) -> i64 {
  entry.map_or(0, |entry| {
    byte_len(entry.key.len()).saturating_add(byte_len(entry.value.len()))
  })
}

/// Converts a byte count into the signed usage domain.
#[inline]
fn byte_len(len: usize) -> i64 {
  i64::try_from(len).unwrap_or(i64::MAX)
}

/// Converts a key range into the inclusive start and exclusive end a scan
/// accepts.
///
/// `ScanReq` and [`SqlTxn::scan`] are half-open, so an excluded lower bound
/// advances to its immediate successor and an included upper bound does the
/// same for the end. The successor of a key is the key with a trailing zero
/// byte, which is the smallest byte string strictly above it.
fn range_pair(range: &KeyRange) -> (Vec<u8>, Vec<u8>) {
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
