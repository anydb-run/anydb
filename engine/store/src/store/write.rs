//! Table writes: inserts, updates, deletes and index maintenance.
//!
//! A single-row DML statement computes every fallible piece (the encoded row
//! and all maintained index mutations) before touching the transaction, so a
//! failure never leaves a half-written row or index entry in the overlay.

use anydb_base::{ColId, LockStrength, LockWait, OwnedDatum};
use anydb_catalog::IndexMeta;
use anydb_index::{
  Handle, IndexEntry, IndexSpec, KvMutation, LOCAL_INCLUDE_TAG, Maintainer, Row,
  decode_global_index_value, diff_entry_mutation_li,
};
use anydb_kv::KvClient;
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_tuple::NON_UNIQUE_INDEX_VALUE;
use smallvec::SmallVec;

use super::{MUTATION_INLINE, TableStore, byte_len};
use crate::{
  datum::encode_row_xmin,
  error::{Error, Result},
  txn::{
    SqlTxn,
    types::{UsageDelta, UsageHolder, UsageObject},
  },
  usage::{decode_usage_owner, encode_usage_owner, usage_owner_key},
};

/// Inline capacity of the value pairs one row rebuilds from.
const ROW_VALUE_INLINE: usize = 16;

/// One encoded index entry prepared for cross-partition row movement.
pub struct MoveIndexEntry {
  /// Catalog index identifier.
  pub index_id: i64,
  /// Fully encoded physical index key.
  pub key: Vec<u8>,
  /// Encoded index value.
  pub value: Vec<u8>,
  /// Whether any key column is SQL `NULL`.
  pub has_null: bool,
  /// Whether the index enforces uniqueness.
  pub unique: bool,
  /// Key columns in declaration order.
  pub key_col_li: Vec<ColId>,
  /// Whether SQL `NULL`s compare equal in this index.
  pub nulls_not_distinct: bool,
}

/// Old `(index_id, key)` pairs deleted during cross-partition row movement.
pub type SourceIndexKeyLi = Vec<(i64, Vec<u8>)>;

/// Prepared destination row payload and secondary-index entries for a move.
pub struct MoveDestImage {
  /// Encoded destination physical row key.
  pub row_key: Vec<u8>,
  /// Encoded destination Row v2 payload.
  pub raw: Vec<u8>,
  /// Maintained index entries to write into the destination partition.
  pub index_li: Vec<MoveIndexEntry>,
}

impl TableStore {
  /// Writes one already-encoded row without touching secondary indexes.
  pub fn put_row<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    handle: &Handle,
    value_li: &[(ColId, OwnedDatum)],
  ) -> Result<()> {
    self.check_writable()?;
    let raw = encode_row_xmin(value_li, write_xmin(txn))?;
    let key = self.row_key(handle);
    let owner = txn.owner();
    let byte = len_u64(raw.len());
    txn.note_table_write(self.meta.phys_table_id, self.meta.scope_id, &key);
    txn.put(&key, &raw)?;
    txn.put(&usage_owner_key(&key), &encode_usage_owner(owner, byte))?;
    txn.record_usage(UsageDelta {
      object_li: vec![UsageObject {
        key,
        before: None,
        after: Some(UsageHolder { owner, byte }),
      }],
    });
    Ok(())
  }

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
    let row = self.build_row(value_li);
    let raw = encode_row_xmin(row.field_li(), write_xmin(txn))?;
    let row_key = self.row_key(handle);
    let row_assertion = insert_assertion(txn, &row_key);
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
      index_byte_total = index_byte_total.saturating_add(mutation_byte_size(&mutation));
      let assertion = strict_unique_assertion(spec, mutation.value.as_deref())
        .filter(|_| !prior_delete(txn, &mutation.key));
      assertion_li.push(assertion);
      mutation_li.push(mutation);
    }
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
    let owner = txn.owner();
    let byte = len_u64(raw.len()).saturating_add(index_byte_total);
    txn.put(&usage_owner_key(&row_key), &encode_usage_owner(owner, byte))?;
    txn.record_usage(UsageDelta {
      object_li: vec![UsageObject {
        key: row_key,
        before: None,
        after: Some(UsageHolder { owner, byte }),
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
  /// Only the key, predicate and expression columns are decoded: a deletion
  /// never needs the `INCLUDE` payload, so a covering index does not widen the
  /// decode.
  pub async fn delete_with_old<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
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
    let Some(before) = load_usage_holder(txn, &key).await? else {
      return Err(Error::CorruptRow("missing usage owner record"));
    };
    let mut mutation_li: SmallVec<[KvMutation; MUTATION_INLINE]> = SmallVec::new();
    if !self.maintain_pos_li.is_empty() {
      let row = Row::from_field_li(self.decode(raw, &self.delete_projection)?);
      for &pos in &self.maintain_pos_li {
        let Some((spec, state)) = self.maintain_spec(pos) else {
          continue;
        };
        if !state.maintains_delete() {
          continue;
        }
        // The mutation only needs the key. Exact byte accounting comes from
        // the durable owner record.
        if let Some(key) = spec.key_of(&row, handle)? {
          mutation_li.push(KvMutation::delete(key));
        }
      }
    }
    txn.note_table_write(self.meta.phys_table_id, self.meta.scope_id, &key);
    for mutation in &mutation_li {
      txn.note_table_write(self.meta.phys_table_id, self.meta.scope_id, &mutation.key);
    }
    for mutation in &mutation_li {
      apply_mutation(txn, mutation)?;
    }
    txn.delete(&key)?;
    txn.delete(&usage_owner_key(&key))?;
    txn.record_usage(UsageDelta {
      object_li: vec![UsageObject {
        key,
        before: Some(before),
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

  /// Replaces one row using an optional pre-locked old payload, avoiding a stale snapshot read.
  pub async fn update_with_old<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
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
    let Some(before) = load_usage_holder(txn, &key).await? else {
      return Err(Error::CorruptRow("missing usage owner record"));
    };
    if self.maintain_pos_li.is_empty() {
      let new_row = self.build_row(value_li);
      let new_raw = encode_row_xmin(new_row.field_li(), write_xmin(txn))?;
      let owner = before.owner;
      let after = UsageHolder {
        owner,
        byte: apply_byte_delta(
          before.byte,
          byte_len(new_raw.len()).saturating_sub(old_raw_len),
          0,
        ),
      };
      txn.note_table_write(self.meta.phys_table_id, self.meta.scope_id, &key);
      txn.put(&key, &new_raw)?;
      txn.put(
        &usage_owner_key(&key),
        &encode_usage_owner(owner, after.byte),
      )?;
      txn.record_usage(UsageDelta {
        object_li: vec![UsageObject {
          key,
          before: Some(before),
          after: Some(after),
        }],
      });
      return Ok(true);
    }
    let old_row = Row::from_field_li(self.decode(old_raw, &self.maintain_projection)?);
    let new_row = self.build_row(value_li);
    let owner = before.owner;
    let mut mutation_li: SmallVec<[KvMutation; MUTATION_INLINE]> = SmallVec::new();
    let mut assertion_li: SmallVec<[Option<Assertion>; MUTATION_INLINE]> = SmallVec::new();
    let mut index_byte_delta = 0_i64;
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
      index_byte_delta = index_byte_delta.saturating_add(
        entry_len(new_entry.as_ref()).saturating_sub(entry_len(old_entry.as_ref())),
      );
      // A unique key that this row did not own before may already belong to
      // another committed row, so the update must assert its absence exactly
      // like an insert instead of silently overwriting that row's entry.
      let old_key = old_entry.as_ref().map(|entry| entry.key.clone());
      for mutation in diff_entry_mutation_li(old_entry, new_entry) {
        let new_key =
          mutation.value.is_some() && old_key.as_deref() != Some(mutation.key.as_slice());
        let assertion = new_key
          .then(|| strict_unique_assertion(spec, mutation.value.as_deref()))
          .flatten()
          .filter(|_| !prior_delete(txn, &mutation.key));
        mutation_li.push(mutation);
        assertion_li.push(assertion);
      }
    }
    let new_raw = encode_row_xmin(new_row.field_li(), write_xmin(txn))?;
    txn.note_table_write(self.meta.phys_table_id, self.meta.scope_id, &key);
    for mutation in &mutation_li {
      txn.note_table_write(self.meta.phys_table_id, self.meta.scope_id, &mutation.key);
    }
    for (mutation, assertion) in mutation_li.iter().zip(&assertion_li) {
      apply_mutation_checked(txn, mutation, *assertion)?;
    }
    txn.put(&key, &new_raw)?;
    let after = UsageHolder {
      owner,
      byte: apply_byte_delta(
        before.byte,
        byte_len(new_raw.len()).saturating_sub(old_raw_len),
        index_byte_delta,
      ),
    };
    txn.put(
      &usage_owner_key(&key),
      &encode_usage_owner(owner, after.byte),
    )?;
    txn.record_usage(UsageDelta {
      object_li: vec![UsageObject {
        key,
        before: Some(before),
        after: Some(after),
      }],
    });
    Ok(true)
  }

  /// Decodes old secondary-index keys that a cross-partition move must delete.
  pub fn move_source_index_li(&self, old_raw: &[u8], handle: &Handle) -> Result<SourceIndexKeyLi> {
    self.check_writable()?;
    if self.maintain_pos_li.is_empty() {
      return Ok(Vec::new());
    }
    let row = Row::from_field_li(self.decode(old_raw, &self.delete_projection)?);
    let mut out = Vec::with_capacity(self.maintain_pos_li.len());
    for &pos in &self.maintain_pos_li {
      let Some((spec, state)) = self.maintain_spec(pos) else {
        continue;
      };
      if !state.maintains_delete() {
        continue;
      }
      if let Some(key) = spec.key_of(&row, handle)? {
        let index_id = index_id_of(spec.index_id.get())?;
        out.push((index_id, key));
      }
    }
    Ok(out)
  }

  /// Materializes the destination Row v2 payload and index entries for a move.
  pub fn move_dest_image<B: KvClient>(
    &self,
    txn: &SqlTxn<B>,
    handle: &Handle,
    value_li: &[(ColId, OwnedDatum)],
  ) -> Result<MoveDestImage> {
    self.check_writable()?;
    let row = self.build_row(value_li);
    let raw = encode_row_xmin(row.field_li(), write_xmin(txn))?;
    let row_key = self.row_key(handle);
    let mut index_li = Vec::with_capacity(self.maintain_pos_li.len());
    for &pos in &self.maintain_pos_li {
      let Some((spec, state)) = self.maintain_spec(pos) else {
        continue;
      };
      if !state.maintains_write() {
        continue;
      }
      let Some(mutation) = Maintainer::with_state(spec, state).on_insert(&row, handle)? else {
        continue;
      };
      let Some(value) = mutation.value else {
        continue;
      };
      let strict = strict_unique_assertion(spec, Some(&value)).is_some();
      let has_null = spec.unique && !spec.nulls_not_distinct && !strict;
      let index_id = index_id_of(spec.index_id.get())?;
      index_li.push(MoveIndexEntry {
        index_id,
        key: mutation.key,
        value,
        has_null,
        unique: spec.unique,
        key_col_li: spec.key_col_li.clone(),
        nulls_not_distinct: spec.nulls_not_distinct,
      });
    }
    Ok(MoveDestImage {
      row_key,
      raw,
      index_li,
    })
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
    Ok(Some(
      len_u64(entry.key.len()).saturating_add(len_u64(entry.value.len())),
    ))
  }

  /// Backfills one index entry and adds its bytes to the row owner record.
  pub async fn backfill_index_entry<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    spec: &IndexSpec,
    handle: &Handle,
    value_li: &[(ColId, OwnedDatum)],
  ) -> Result<()> {
    let row = self.build_row(value_li);
    let Some(entry) = spec.entry(&row, handle)? else {
      return Ok(());
    };
    let row_key = self.row_key(handle);
    let Some(before) = load_usage_holder(txn, &row_key).await? else {
      return Err(Error::CorruptRow("missing usage owner record"));
    };
    let entry_bytes = len_u64(entry.key.len()).saturating_add(len_u64(entry.value.len()));
    let after = UsageHolder {
      owner: before.owner,
      byte: before.byte.saturating_add(entry_bytes),
    };
    txn.put(&entry.key, &entry.value)?;
    txn.put(
      &usage_owner_key(&row_key),
      &encode_usage_owner(after.owner, after.byte),
    )?;
    txn.record_usage(UsageDelta {
      object_li: vec![UsageObject {
        key: row_key,
        before: Some(before),
        after: Some(after),
      }],
    });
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
        .or_else(|| column.default_val.clone())
        .unwrap_or(OwnedDatum::Null);
      field_li.push((column.col_id, value));
    }
    Row::from_field_li(field_li)
  }
}

/// Assertion for one freshly inserted primary row key.
///
/// A key the same transaction already deleted is no longer committed state
/// from the statement's point of view, so it must not carry `NotExist`.
fn insert_assertion<B: KvClient>(txn: &SqlTxn<B>, key: &[u8]) -> Option<Assertion> {
  (!prior_delete(txn, key)).then_some(Assertion::NotExist)
}

/// Whether the transaction's latest local or flushed mutation of `key` deletes
/// it.
///
/// A pipelined flush moves the delete to TiKV without committing it, so the
/// overlay alone cannot answer; the router also tracks the keys whose last
/// flushed mutation was a delete.
fn prior_delete<B: KvClient>(txn: &SqlTxn<B>, key: &[u8]) -> bool {
  txn.is_deleted(key)
}

/// Assertion for one freshly built unique index entry.
///
/// A demoted entry (non-unique value or `INCLUDE`-tagged non-unique payload)
/// does not enforce uniqueness, so it must not reject a second `NULL` row. A
/// global partition index prefixes the local payload with the fixed-width
/// `[version | PARTITION_ID_FLAG | partition id]` frame, so the frame is
/// stripped before the demotion bytes are compared; the frame layout itself is
/// owned by `anydb_index::global` and only decoded here.
fn strict_unique_assertion(spec: &IndexSpec, value: Option<&[u8]>) -> Option<Assertion> {
  if !spec.unique {
    return None;
  }
  let value = value?;
  let payload = decode_global_index_value(value).map_or(value, |frame| frame.payload);
  let demoted = if spec.include_col_li.is_empty() {
    payload == NON_UNIQUE_INDEX_VALUE
  } else {
    payload.first() == Some(&LOCAL_INCLUDE_TAG)
  };
  (!demoted).then_some(Assertion::NotExist)
}

/// Whether one encoded unique index value still enforces uniqueness.
///
/// A partition write path that builds global index values itself must reach the
/// same decision as store DML: a value prefixed with the global partition frame
/// is demoted exactly when its local payload says so, so the frame is stripped
/// before the marker bytes are compared.
pub fn unique_value_is_strict(spec: &IndexSpec, value: &[u8]) -> bool {
  strict_unique_assertion(spec, Some(value)).is_some()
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
fn index_id_of(index_id: u64) -> Result<i64> {
  i64::try_from(index_id).map_err(|_| Error::IndexIdOverflow(index_id))
}

fn apply_mutation<B: KvClient>(txn: &mut SqlTxn<B>, mutation: &KvMutation) -> Result<()> {
  match &mutation.value {
    Some(value) => txn.put(&mutation.key, value),
    None => txn.delete(&mutation.key),
  }
}

/// Encoded key and value bytes of one index mutation.
fn mutation_byte_size(mutation: &KvMutation) -> u64 {
  let key_len = len_u64(mutation.key.len());
  match &mutation.value {
    Some(value) => key_len.saturating_add(len_u64(value.len())),
    None => key_len,
  }
}

/// Width of one encoded value as an unsigned byte count.
fn len_u64(len: usize) -> u64 {
  u64::try_from(len).unwrap_or(u64::MAX)
}

/// Applies signed row and index deltas to a durable byte total.
fn apply_byte_delta(before: u64, row_delta: i64, index_delta: i64) -> u64 {
  let total = i128::from(before) + i128::from(row_delta) + i128::from(index_delta);
  u64::try_from(total.max(0)).unwrap_or(u64::MAX)
}

/// Loads the durable holder record of one row key.
///
/// A batched row lock already fetched and cached the owner record under the
/// same request, so the common path reads it without a second lock round trip.
/// A lock-free optimistic transaction keeps its snapshot read, preserving
/// pipelined flushes; any other caller falls back to the owner lock.
async fn load_usage_holder<B: KvClient>(
  txn: &mut SqlTxn<B>,
  row_key: &[u8],
) -> Result<Option<UsageHolder>> {
  let owner_key = usage_owner_key(row_key);
  let raw_opt = if let Some(raw) = txn.local_value(&owner_key) {
    raw
  } else if txn.is_optimistic() {
    txn.get(&owner_key).await?
  } else {
    let raw = txn
      .get_for_update(&owner_key, LockStrength::Update, LockWait::Block)
      .await?;
    txn.cache_usage_owner(&owner_key, raw.clone());
    raw
  };
  let Some(raw) = raw_opt else {
    return Ok(None);
  };
  decode_usage_owner(&raw)
    .map(Some)
    .ok_or(Error::CorruptRow("usage owner record"))
}

/// Encoded key and value bytes of one optional index entry.
fn entry_len(entry: Option<&IndexEntry>) -> i64 {
  entry.map_or(0, |entry| {
    byte_len(entry.key.len()).saturating_add(byte_len(entry.value.len()))
  })
}

/// Writing transaction id recorded as `xmin` in the row trailer.
///
/// Only the low 32 bits are kept and zero is reserved for "never written", so
/// the masking makes the narrowing cast lossless.
fn write_xmin<B: KvClient>(txn: &SqlTxn<B>) -> u32 {
  (txn.start_ts() & u64::from(u32::MAX)).max(1) as u32
}
