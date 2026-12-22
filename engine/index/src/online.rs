//! Online index maintenance and backfill.
//!
//! DML maintenance follows the lifecycle exactly: `DeleteOnly` removes entries
//! without creating them, `WriteOnly` and `WriteReorg` maintain new writes, and
//! only `Public` is visible to the optimizer. A snapshot backfill writer adds
//! historical entries in bounded KV transactions.

use anydb_base::TimeoutBudget;
use anydb_catalog::{CatalogMutation, IndexState, commit_txn_mutations};
use anydb_kv_spi::{KvStore, KvTxn, WriteCond};
use ihash::{HashMap, HashMapExt};
use smallvec::SmallVec;

use crate::{
  error::{Error, Result, budget_deadline, map_catalog_err},
  key::Handle,
  row::RowView,
  spec::IndexSpec,
};

/// Inline capacity of the index mutations one row produces.
const MUTATION_INLINE: usize = 2;

/// One index mutation produced by DML maintenance or backfill.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KvMutation {
  /// Logical index key.
  pub key: Vec<u8>,
  /// New value, or `None` for a delete.
  pub value: Option<Vec<u8>>,
}

impl KvMutation {
  /// Builds a put mutation.
  #[inline]
  pub fn put(key: Vec<u8>, value: Vec<u8>) -> Self {
    Self {
      key,
      value: Some(value),
    }
  }

  /// Builds a delete mutation.
  #[inline]
  pub fn delete(key: Vec<u8>) -> Self {
    Self { key, value: None }
  }
}

/// DML-side index maintainer for one specification.
pub struct Maintainer<'a> {
  spec: &'a IndexSpec,
  state: IndexState,
}

impl<'a> Maintainer<'a> {
  /// Binds a maintainer to one index specification.
  #[inline]
  pub fn new(spec: &'a IndexSpec) -> Self {
    Self {
      spec,
      state: spec.state,
    }
  }

  /// Binds a maintainer to a specification and an explicit lifecycle state.
  ///
  /// Online backfill passes the state from the DDL job, which may be newer than
  /// the cached catalog descriptor.
  #[inline]
  pub fn with_state(spec: &'a IndexSpec, state: IndexState) -> Self {
    Self { spec, state }
  }

  /// Current lifecycle state.
  #[inline]
  pub const fn state(&self) -> IndexState {
    self.state
  }

  /// Whether the optimizer may use the index.
  #[inline]
  pub const fn is_visible(&self) -> bool {
    self.state.is_public()
  }

  /// Mutation for one inserted row.
  pub fn on_insert(&self, row: &impl RowView, handle: &Handle) -> Result<Option<KvMutation>> {
    if !self.state.maintains_write() {
      return Ok(None);
    }
    Ok(
      self
        .spec
        .entry(row, handle)?
        .map(|entry| KvMutation::put(entry.key, entry.value)),
    )
  }

  /// Mutation for one deleted row.
  ///
  /// Only the key is encoded, so a covering index never requires its
  /// `INCLUDE` columns during a delete.
  pub fn on_delete(&self, row: &impl RowView, handle: &Handle) -> Result<Option<KvMutation>> {
    if !self.state.maintains_delete() {
      return Ok(None);
    }
    Ok(self.spec.key_of(row, handle)?.map(KvMutation::delete))
  }

  /// Mutations for one updated row.
  ///
  /// A predicate transition in either direction inserts or removes exactly the
  /// entry that changed, so `false/NULL <-> true` never leaves an orphan.
  pub fn on_update(
    &self,
    old: &impl RowView,
    old_handle: &Handle,
    new: &impl RowView,
    new_handle: &Handle,
  ) -> Result<SmallVec<[KvMutation; MUTATION_INLINE]>> {
    let old_entry = if self.state.maintains_delete() {
      self.spec.entry(old, old_handle)?
    } else {
      None
    };
    let new_entry = if self.state.maintains_write() {
      self.spec.entry(new, new_handle)?
    } else {
      None
    };
    Ok(diff_entry_mutation_li(old_entry, new_entry))
  }

  /// Mutation for one row visited by the snapshot backfill.
  ///
  /// Rows rejected by the partial predicate produce no mutation, which is not
  /// an error.
  pub fn backfill(&self, row: &impl RowView, handle: &Handle) -> Result<Option<KvMutation>> {
    if !self.state.permits_backfill() {
      return Err(Error::InvalidState { state: self.state });
    }
    Ok(
      self
        .spec
        .entry(row, handle)?
        .map(|entry| KvMutation::put(entry.key, entry.value)),
    )
  }
}

/// Computes the minimal secondary-index KV mutations between optional old and
/// new entries.
pub fn diff_entry_mutation_li(
  old_entry: Option<crate::IndexEntry>,
  new_entry: Option<crate::IndexEntry>,
) -> SmallVec<[KvMutation; MUTATION_INLINE]> {
  let mut out = SmallVec::new();
  match (old_entry, new_entry) {
    (Some(old_entry), Some(new_entry)) if old_entry.key == new_entry.key => {
      if old_entry.value != new_entry.value {
        out.push(KvMutation::put(new_entry.key, new_entry.value));
      }
    }
    (Some(old_entry), Some(new_entry)) => {
      out.push(KvMutation::delete(old_entry.key));
      out.push(KvMutation::put(new_entry.key, new_entry.value));
    }
    (Some(old_entry), None) => out.push(KvMutation::delete(old_entry.key)),
    (None, Some(new_entry)) => out.push(KvMutation::put(new_entry.key, new_entry.value)),
    (None, None) => {}
  }
  out
}

/// Writes one bounded backfill batch in a fresh KV transaction.
///
/// Each batch obtains a fresh transaction via [`KvStore::begin`]. A unique index
/// attaches `WriteCond::IfAbsent` to every strict-unique put. Two conflicting
/// values for one key inside a single batch are a unique violation for a unique
/// index and a caller bug otherwise.
pub async fn write_reorg_batch<B: KvStore>(
  backend: &B,
  mutation_li: &[KvMutation],
  spec: &IndexSpec,
  budget: TimeoutBudget,
) -> Result<usize> {
  if mutation_li.is_empty() {
    return Ok(0);
  }
  let deadline = budget_deadline(budget)?;
  let txn = backend.begin(deadline).await?;
  write_reorg_batch_txn(backend, txn, mutation_li, spec, budget).await
}

/// Writes one bounded backfill batch inside caller-supplied transaction `txn`.
///
/// The caller validates the main rows at `txn.start_ts()` before calling this
/// helper, so a concurrent DML committed after that snapshot is detected as a
/// write-write conflict rather than silently overwritten. A failed transaction
/// must be retried with a fresh [`KvStore::begin`].
pub async fn write_reorg_batch_txn<B: KvStore>(
  backend: &B,
  txn: B::Txn,
  mutation_li: &[KvMutation],
  spec: &IndexSpec,
  budget: TimeoutBudget,
) -> Result<usize> {
  if mutation_li.is_empty() {
    let _ = txn.rollback().await;
    return Ok(0);
  }
  let dedup_li = match dedup_mutation(mutation_li, spec) {
    Ok(li) => li,
    Err(err) => {
      let _ = txn.rollback().await;
      return Err(err);
    }
  };
  let mut write_li = Vec::with_capacity(dedup_li.len());
  for mutation in &dedup_li {
    let item = match &mutation.value {
      Some(value) => {
        let entry = CatalogMutation::put(&mutation.key, value);
        match spec.value_is_strict_unique(value) {
          Ok(true) => entry.with_cond(WriteCond::IfAbsent),
          Ok(false) => entry,
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err);
          }
        }
      }
      None => CatalogMutation::delete(&mutation.key),
    };
    write_li.push(item);
  }
  let written = write_li.len();
  commit_txn_mutations(backend, txn, write_li, budget)
    .await
    .map_err(map_catalog_err)?;
  Ok(written)
}

/// Previous value of one key inside a backfill batch.
type BatchValue<'a> = HashMap<&'a [u8], Option<&'a [u8]>>;

/// Removes duplicate keys from one backfill batch.
fn dedup_mutation(mutation_li: &[KvMutation], spec: &IndexSpec) -> Result<Vec<KvMutation>> {
  let mut seen: BatchValue<'_> = HashMap::with_capacity(mutation_li.len());
  let mut out = Vec::with_capacity(mutation_li.len());
  for mutation in mutation_li {
    match seen.get(mutation.key.as_slice()) {
      Some(previous) if *previous == mutation.value.as_deref() => continue,
      Some(_) => {
        if spec.unique {
          return Err(Error::UniqueViolation(spec.index_id()));
        }
        return Err(Error::InvalidSpec(
          "backfill batch contains conflicting duplicate keys",
        ));
      }
      None => {
        seen.insert(mutation.key.as_slice(), mutation.value.as_deref());
        out.push(mutation.clone());
      }
    }
  }
  Ok(out)
}
