//! Table writes: inserts, updates, deletes and index maintenance.
//!
//! A single-row DML statement computes every fallible piece (the encoded row
//! and all maintained index mutations) before touching the transaction, so a
//! failure never leaves a half-written row or index entry in the overlay.

use anydb_base::{ColId, OwnedDatum};
use anydb_catalog::IndexMeta;
use anydb_index::{
  Error as IndexError, Handle, IndexEntry, IndexSpec, KvMutation, Maintainer, Row,
  diff_entry_mutation_li,
};
use anydb_kv::{KvClient, KvError};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_tuple::RowKeyAad;
use ihash::HashSet;
use smallvec::SmallVec;

use super::{MUTATION_INLINE, TableStore};
use crate::{
  datum::encode_row_xmin,
  error::{Error, Result},
  txn::{
    SqlTxn,
    types::{LocalKeyState, UsageDelta, UsageHolder, UsageObject},
  },
};

/// Inline capacity of the value pairs one row rebuilds from.
const ROW_VALUE_INLINE: usize = 16;

impl TableStore {
  /// Inserts one row and maintains every writable secondary index.
  ///
  /// Both the primary row key and every strict unique index key carry
  /// `Assertion::NotExist`, so a duplicate insert is rejected by the prewrite
  /// instead of silently overwriting the row that already owns the key. A
  /// `NULL`-bearing unique key is demoted to a non-unique entry by SQL
  /// semantics and therefore gets no assertion, and a key this transaction
  /// already deleted locally or through a pipelined flush is no longer
  /// committed state, so it skips the assertion as well.
  pub fn insert<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    handle: &Handle,
    value_li: &[(ColId, OwnedDatum)],
  ) -> Result<()> {
    self.check_writable()?;
    let xmin = txn.write_xid()?;
    let row = self.build_row(value_li);
    let row_key = self.row_key(handle);
    let aad = RowKeyAad::new(txn.keyspace_id(), &row_key);
    let raw = encode_row_xmin(row.field_li(), xmin, aad)?;
    let row_assertion = strict_insert_assertion(txn, &row_key)?;
    let mut mutation_li: SmallVec<[KvMutation; MUTATION_INLINE]> = SmallVec::new();
    let mut assertion_li: SmallVec<[Option<Assertion>; MUTATION_INLINE]> = SmallVec::new();
    let mut index_byte_total = 0_u64;
    for &pos in &self.maintain_pos_li {
      let Some((spec, state)) = self.maintain_spec(pos) else {
        continue;
      };
      let Some(mutation) = Maintainer::with_state(spec, state).on_insert(&row, handle)? else {
        continue;
      };
      index_byte_total = checked_byte_add(index_byte_total, mutation_byte_size(&mutation)?)?;
      let assertion = match strict_unique_assertion(spec, mutation.value.as_deref())? {
        Some(_) => strict_insert_assertion(txn, &mutation.key)?,
        None => None,
      };
      assertion_li.push(assertion);
      mutation_li.push(mutation);
    }
    let byte = checked_byte_add(len_u64(raw.len())?, index_byte_total)?;
    txn.note_table_write(self.meta.phys_table_id, self.meta.scope_id, &row_key);
    for mutation in &mutation_li {
      txn.note_table_write(self.meta.phys_table_id, self.meta.scope_id, &mutation.key);
    }
    match row_assertion {
      Some(assertion) => txn.put_with_assertion(&row_key, &raw, assertion)?,
      None => txn.put(&row_key, &raw)?,
    }
    for (mutation, assertion) in mutation_li.iter().zip(&assertion_li) {
      apply_mutation_checked(txn, mutation, *assertion)?;
    }
    txn.record_usage(UsageDelta {
      object_li: vec![UsageObject {
        key: row_key,
        before: None,
        after: Some(UsageHolder { owner: None, byte }),
      }],
    });
    Ok(())
  }

  /// Deletes one row and its index entries, reporting whether it existed.
  pub async fn delete<B: KvClient>(&self, txn: &mut SqlTxn<B>, handle: &Handle) -> Result<bool> {
    self.delete_with_old(txn, handle, None).await
  }

  /// Deletes one row using an optional pre-locked raw payload, avoiding a stale snapshot read.
  ///
  /// The persistent old frame is validated once at the boundary against its
  /// canonical row identity before any mutation or usage accounting runs.
  /// Unindexed deletes validate the frame without materializing columns.
  pub async fn delete_with_old<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    handle: &Handle,
    old_raw_opt: Option<&[u8]>,
  ) -> Result<bool> {
    self.check_writable()?;
    let key = self.row_key(handle);
    let keyspace_id = txn.keyspace_id();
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
    let aad = RowKeyAad::new(keyspace_id, &key);
    let prepared_old = self.prepare_row(raw, aad)?;
    let old_raw_len = len_u64(prepared_old.byte_len())?;
    let mut index_byte_total = 0_u64;
    let mut mutation_li: SmallVec<[KvMutation; MUTATION_INLINE]> = SmallVec::new();
    if !self.maintain_pos_li.is_empty() {
      let row = Row::from_field_li(prepared_old.decode_row_li(&self.maintain_projection)?);
      for &pos in &self.maintain_pos_li {
        let Some((spec, state)) = self.maintain_spec(pos) else {
          continue;
        };
        if !state.maintains_delete() {
          continue;
        }
        if let Some(entry) = spec.entry(&row, handle)? {
          let entry_byte = checked_byte_add(len_u64(entry.key.len())?, len_u64(entry.value.len())?)?;
          index_byte_total = checked_byte_add(index_byte_total, entry_byte)?;
          mutation_li.push(KvMutation::delete(entry.key));
        }
      }
    }
    let before_byte = checked_byte_add(old_raw_len, index_byte_total)?;
    txn.note_table_write(self.meta.phys_table_id, self.meta.scope_id, &key);
    for mutation in &mutation_li {
      txn.note_table_write(self.meta.phys_table_id, self.meta.scope_id, &mutation.key);
    }
    for mutation in &mutation_li {
      apply_mutation(txn, mutation)?;
    }
    txn.delete(&key)?;
    txn.record_usage(UsageDelta {
      object_li: vec![UsageObject {
        key,
        before: Some(UsageHolder {
          owner: None,
          byte: before_byte,
        }),
        after: None,
      }],
    });
    Ok(true)
  }

  /// Replaces one row and applies the index diff, reporting whether it existed.
  pub async fn update<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    handle: &Handle,
    value_li: &[(ColId, OwnedDatum)],
  ) -> Result<bool> {
    self.update_with_old(txn, handle, value_li, None).await
  }

  /// Whether this table maintains any secondary index during DML writes.
  #[inline]
  pub fn has_maintained_indexes(&self) -> bool {
    !self.maintain_pos_li.is_empty()
  }

  /// Replaces one unindexed row using a previously validated raw frame length.
  ///
  /// Skips the duplicate `prepare_row` parse and AAD CRC32 verification when
  /// the caller already decoded and authenticated the existing row against the
  /// canonical [`RowKeyAad`] of `(txn.keyspace_id(), row_key(handle))`.
  pub async fn update_with_verified_old<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    handle: &Handle,
    value_li: &[(ColId, OwnedDatum)],
    old_raw_len: usize,
  ) -> Result<bool> {
    self.check_writable()?;
    if !self.maintain_pos_li.is_empty() {
      return Err(Error::Unsupported(
        "update_with_verified_old requires no maintained indexes",
      ));
    }
    let key = self.row_key(handle);
    let old_raw_len = len_u64(old_raw_len)?;
    let xmin = txn.ensure_write_xid().await?;
    self.write_unindexed_update(txn, key, xmin, value_li, old_raw_len)?;
    Ok(true)
  }

  /// Writes one unindexed row update and records any byte-size delta.
  fn write_unindexed_update<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    key: Vec<u8>,
    xmin: u32,
    value_li: &[(ColId, OwnedDatum)],
    old_raw_len: u64,
  ) -> Result<()> {
    let aad = RowKeyAad::new(txn.keyspace_id(), &key);
    let new_row = self.build_row(value_li);
    let new_raw = encode_row_xmin(new_row.field_li(), xmin, aad)?;
    let new_raw_len = len_u64(new_raw.len())?;
    txn.note_table_write(self.meta.phys_table_id, self.meta.scope_id, &key);
    txn.put(&key, &new_raw)?;
    if old_raw_len != new_raw_len {
      txn.record_usage(UsageDelta {
        object_li: vec![UsageObject {
          key,
          before: Some(UsageHolder {
            owner: None,
            byte: old_raw_len,
          }),
          after: Some(UsageHolder {
            owner: None,
            byte: new_raw_len,
          }),
        }],
      });
    }
    Ok(())
  }

  /// Replaces one row using an optional pre-locked old payload, avoiding a stale snapshot read.
  ///
  /// The persistent old frame is validated once at the boundary against its
  /// canonical row identity before allocating a write xid, computing usage
  /// deltas, or writing to the transaction. Unindexed updates validate the
  /// frame without materializing columns.
  pub async fn update_with_old<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    handle: &Handle,
    value_li: &[(ColId, OwnedDatum)],
    old_raw_opt: Option<&[u8]>,
  ) -> Result<bool> {
    self.check_writable()?;
    let key = self.row_key(handle);
    let keyspace_id = txn.keyspace_id();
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
    let aad = RowKeyAad::new(keyspace_id, &key);
    let prepared_old = self.prepare_row(old_raw, aad)?;
    let old_raw_len = len_u64(prepared_old.byte_len())?;
    let xmin = txn.ensure_write_xid().await?;
    if self.maintain_pos_li.is_empty() {
      self.write_unindexed_update(txn, key, xmin, value_li, old_raw_len)?;
      return Ok(true);
    }
    let old_row = Row::from_field_li(prepared_old.decode_row_li(&self.maintain_projection)?);
    let new_row = self.build_row(value_li);
    let mut mutation_li: SmallVec<[KvMutation; MUTATION_INLINE]> = SmallVec::new();
    let mut assertion_li: SmallVec<[Option<Assertion>; MUTATION_INLINE]> = SmallVec::new();
    let mut old_index_byte = 0_u64;
    let mut new_index_byte = 0_u64;
    for &pos in &self.maintain_pos_li {
      let Some((spec, state)) = self.maintain_spec(pos) else {
        continue;
      };
      // An update that leaves every key, predicate and expression column
      // untouched cannot change this index entry, so it skips both entry
      // encodings and the mutation diff entirely.
      if spec.is_untouched(&old_row, &new_row) {
        continue;
      }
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
      old_index_byte = checked_byte_add(old_index_byte, entry_byte_u64(old_entry.as_ref())?)?;
      new_index_byte = checked_byte_add(new_index_byte, entry_byte_u64(new_entry.as_ref())?)?;
      // A unique key that this row did not own before may already belong to
      // another committed row, so the update must assert its absence exactly
      // like an insert instead of silently overwriting that row's entry.
      let old_key = old_entry.as_ref().map(|entry| entry.key.clone());
      for mutation in diff_entry_mutation_li(old_entry, new_entry) {
        let new_key =
          mutation.value.is_some() && old_key.as_deref() != Some(mutation.key.as_slice());
        let assertion = if new_key
          && strict_unique_assertion(spec, mutation.value.as_deref())?.is_some()
        {
          strict_insert_assertion(txn, &mutation.key)?
        } else {
          None
        };
        mutation_li.push(mutation);
        assertion_li.push(assertion);
      }
    }
    let new_raw = encode_row_xmin(new_row.field_li(), xmin, aad)?;
    let before_byte = checked_byte_add(old_raw_len, old_index_byte)?;
    let after_byte = checked_byte_add(len_u64(new_raw.len())?, new_index_byte)?;
    txn.note_table_write(self.meta.phys_table_id, self.meta.scope_id, &key);
    for mutation in &mutation_li {
      txn.note_table_write(self.meta.phys_table_id, self.meta.scope_id, &mutation.key);
    }
    for (mutation, assertion) in mutation_li.iter().zip(&assertion_li) {
      apply_mutation_checked(txn, mutation, *assertion)?;
    }
    txn.put(&key, &new_raw)?;
    if before_byte != after_byte {
      txn.record_usage(UsageDelta {
        object_li: vec![UsageObject {
          key,
          before: Some(UsageHolder {
            owner: None,
            byte: before_byte,
          }),
          after: Some(UsageHolder {
            owner: None,
            byte: after_byte,
          }),
        }],
      });
    }
    Ok(true)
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

  /// Encoded key and value bytes one existing row contributes to an index.
  pub fn index_entry_byte_size(
    &self,
    index: &IndexMeta,
    handle: &Handle,
    value_li: &[(ColId, OwnedDatum)],
  ) -> Result<Option<u64>> {
    let spec = self.prepare_backfill(index)?;
    let row = self.build_row(value_li);
    let Some(entry) = spec.entry(&row, handle)? else {
      return Ok(None);
    };
    Ok(Some(checked_byte_add(
      len_u64(entry.key.len())?,
      len_u64(entry.value.len())?,
    )?))
  }

  /// Backfills one bounded page of rows into an index.
  ///
  /// Each row is encoded once from its projected values, strict unique
  /// entries are checked against the transaction write set so duplicates
  /// spanning earlier pages are rejected, and database-level byte deltas are
  /// emitted directly in memory without reading or writing owner keys.
  pub async fn backfill_index_page<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    spec: &IndexSpec,
    projection: &[ColId],
    row_li: Vec<(Handle, Vec<OwnedDatum>)>,
  ) -> Result<()> {
    if row_li.is_empty() {
      return Ok(());
    }
    let mut item_li = Vec::with_capacity(row_li.len());
    for (handle, value_li) in row_li {
      let field_li: Vec<(ColId, OwnedDatum)> = projection.iter().copied().zip(value_li).collect();
      let row = Row::from_field_li(field_li);
      let Some(entry) = spec.entry(&row, &handle)? else {
        continue;
      };
      item_li.push((self.row_key(&handle), entry));
    }
    if item_li.is_empty() {
      return Ok(());
    }
    if spec.unique {
      let mut page_key_set: HashSet<&[u8]> = HashSet::default();
      for (_, entry) in &item_li {
        if !spec.value_is_strict_unique(&entry.value)? {
          continue;
        }
        let duplicate = page_key_set.contains(entry.key.as_slice())
          || txn.local_key_state(entry.key.as_slice()) == LocalKeyState::Occupied;
        if duplicate {
          return Err(Error::Index(IndexError::UniqueViolation(spec.index_id())));
        }
        page_key_set.insert(entry.key.as_slice());
      }
    }
    let mut object_li = Vec::with_capacity(item_li.len());
    for (row_key, entry) in item_li {
      let byte = checked_byte_add(len_u64(entry.key.len())?, len_u64(entry.value.len())?)?;
      txn.put(&entry.key, &entry.value)?;
      object_li.push(UsageObject {
        key: row_key,
        before: None,
        after: Some(UsageHolder { owner: None, byte }),
      });
    }
    txn.record_usage(UsageDelta { object_li });
    Ok(())
  }

  /// Materializes a full row, filling omitted columns from their default.
  ///
  /// The value pairs are sorted only when the caller did not already present
  /// them in column order, so the common full-row insert allocates nothing.
  fn build_row(&self, value_li: &[(ColId, OwnedDatum)]) -> Row {
    let mut value_buf: SmallVec<[(u32, &OwnedDatum); ROW_VALUE_INLINE]> = value_li
      .iter()
      .map(|(col_id, value)| (col_id.get(), value))
      .collect();
    if !value_buf.is_sorted_by_key(|(col_id, _)| *col_id) {
      value_buf.sort_unstable_by_key(|(col_id, _)| *col_id);
    }
    let mut field_li = Vec::with_capacity(self.meta.column_li.len());
    for column in &self.meta.column_li {
      if column.dropped {
        continue;
      }
      let id = column.col_id.get();
      let value = value_buf
        .binary_search_by_key(&id, |(other_id, _)| *other_id)
        .ok()
        .map(|index| value_buf[index].1.clone())
        .or_else(|| column.missing_val.clone())
        .unwrap_or(OwnedDatum::Null);
      field_li.push((column.col_id, value));
    }
    Row::from_field_li(field_li)
  }
}

/// Checks local occupancy and derives the prewrite assertion for one strict
/// unique key (primary row key or strict unique index key).
///
/// A key that is still live in the local overlay or a pipelined flush is
/// rejected immediately before any side effect reaches the transaction. A key
/// deleted by this transaction skips `NotExist` because the pending delete is
/// not committed state yet.
fn strict_insert_assertion<B: KvClient>(txn: &SqlTxn<B>, key: &[u8]) -> Result<Option<Assertion>> {
  match txn.local_key_state(key) {
    LocalKeyState::Occupied => Err(Error::Kv(KvError::AlreadyExist)),
    LocalKeyState::Deleted => Ok(None),
    LocalKeyState::Unwritten => Ok(Some(Assertion::NotExist)),
  }
}

/// Assertion for one freshly built unique index entry.
///
/// The specification owns the declared value layout: a demoted `NULLS DISTINCT`
/// entry does not enforce uniqueness, so it must not reject a second `NULL`
/// row. Framing and layout validation are delegated to the same decision that
/// online backfill and DDL use, so no decode failure or first-byte guess can
/// turn a strict entry into a demoted one.
fn strict_unique_assertion(spec: &IndexSpec, value: Option<&[u8]>) -> Result<Option<Assertion>> {
  let Some(value) = value else {
    return Ok(None);
  };
  Ok(
    spec
      .value_is_strict_unique(value)?
      .then_some(Assertion::NotExist),
  )
}

/// Applies one index mutation with an optional prewrite assertion.
fn apply_mutation_checked<B: KvClient>(
  txn: &mut SqlTxn<B>,
  mutation: &KvMutation,
  assertion: Option<Assertion>,
) -> Result<()> {
  match (&mutation.value, assertion) {
    (Some(value), Some(assertion)) => txn.put_with_assertion(&mutation.key, value, assertion),
    (Some(value), None) => txn.put(&mutation.key, value),
    (None, _) => txn.delete(&mutation.key),
  }
}

/// Applies one index mutation to the transaction overlay.
fn apply_mutation<B: KvClient>(txn: &mut SqlTxn<B>, mutation: &KvMutation) -> Result<()> {
  match &mutation.value {
    Some(value) => txn.put(&mutation.key, value),
    None => txn.delete(&mutation.key),
  }
}

/// Encoded key and value bytes of one index mutation.
fn mutation_byte_size(mutation: &KvMutation) -> Result<u64> {
  let key_len = len_u64(mutation.key.len())?;
  match &mutation.value {
    Some(value) => checked_byte_add(key_len, len_u64(value.len())?),
    None => Ok(key_len),
  }
}

/// Width of one encoded value as an unsigned byte count.
fn len_u64(len: usize) -> Result<u64> {
  u64::try_from(len).map_err(|_| Error::CorruptRow("row byte length overflow"))
}

/// Checked addition of two usage byte counts.
fn checked_byte_add(left: u64, right: u64) -> Result<u64> {
  left
    .checked_add(right)
    .ok_or(Error::CorruptRow("row byte total overflow"))
}

/// Encoded key and value bytes of one optional index entry.
fn entry_byte_u64(entry: Option<&IndexEntry>) -> Result<u64> {
  match entry {
    Some(entry) => checked_byte_add(len_u64(entry.key.len())?, len_u64(entry.value.len())?),
    None => Ok(0),
  }
}
