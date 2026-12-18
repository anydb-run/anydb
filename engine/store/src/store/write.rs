//! Table writes: inserts, updates, deletes and index maintenance.
//!
//! A single-row DML statement computes every fallible piece (the encoded row
//! and all maintained index mutations) before touching the transaction, so a
//! failure never leaves a half-written row or index entry in the overlay.

use anydb_base::{ColId, LockStrength, LockWait, OwnedDatum};
use anydb_catalog::IndexMeta;
use anydb_index::{
  Error as IndexError, Handle, IndexEntry, IndexSpec, KvMutation, Maintainer, Row,
  diff_entry_mutation_li,
};
use anydb_kv::KvClient;
use anydb_kv_proto::kvrpcpb::Assertion;
use ihash::HashSet;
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
      let assertion = strict_unique_assertion(spec, mutation.value.as_deref())?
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
        let assertion = if new_key {
          strict_unique_assertion(spec, mutation.value.as_deref())?
        } else {
          None
        };
        let assertion = assertion.filter(|_| !prior_delete(txn, &mutation.key));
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

  /// Backfills one bounded page of rows into an index.
  ///
  /// Each row is encoded once from its projected values, strict unique
  /// entries are checked against the transaction write set so duplicates
  /// spanning earlier pages are rejected, and every row usage owner record is
  /// fetched in one batch before the page is written.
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
      let field_li: Vec<(ColId, OwnedDatum)> = projection
        .iter()
        .copied()
        .zip(value_li)
        .collect();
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
          || txn.overlay().is_some_and(|overlay| {
            overlay
              .get(entry.key.as_slice())
              .and_then(|stack| stack.last())
              .is_some_and(|last| last.value.is_some())
          });
        if duplicate {
          return Err(Error::Index(IndexError::UniqueViolation(spec.index_id)));
        }
        page_key_set.insert(entry.key.as_slice());
      }
    }
    let owner_key_li: Vec<Vec<u8>> = item_li
      .iter()
      .map(|(row_key, _)| usage_owner_key(row_key))
      .collect();
    let raw_li = if txn.is_optimistic() {
      txn.batch_get(&owner_key_li).await?
    } else {
      txn
        .batch_get_for_update(&owner_key_li, LockStrength::Update, LockWait::Block)
        .await?
    };
    let mut holder_li = Vec::with_capacity(raw_li.len());
    for raw_opt in raw_li {
      let Some(raw) = raw_opt else {
        return Err(Error::CorruptRow("missing usage owner record"));
      };
      let Some(holder) = decode_usage_owner(&raw) else {
        return Err(Error::CorruptRow("usage owner record"));
      };
      holder_li.push(holder);
    }
    let mut object_li = Vec::with_capacity(item_li.len());
    for ((row_key, entry), before) in item_li.into_iter().zip(holder_li) {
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
      object_li.push(UsageObject {
        key: row_key,
        before: Some(before),
        after: Some(after),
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

/// Whether one encoded unique index value still enforces uniqueness.
///
/// The specification validates the declared layout before deciding; a corrupt
/// value never becomes an unchecked write.
pub fn unique_value_is_strict(spec: &IndexSpec, value: &[u8]) -> bool {
  spec.value_is_strict_unique(value).unwrap_or(false)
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
