//! Online index maintenance and backfill.
//!
//! DML maintenance follows the lifecycle exactly: `DeleteOnly` removes entries
//! without creating them, `WriteOnly` and `WriteReorg` maintain new writes, and
//! only `Public` is visible to the optimizer. A snapshot backfill writer adds
//! historical entries in bounded TiKV transactions, and
//! [`admin_check_index`] verifies that every admitted row has exactly one
//! entry with the expected value.

use anydb_base::TimeoutBudget;
use anydb_catalog::{IndexState, commit_mutation_li_at};
use anydb_kv::{KvClient, MutationEntry};
use anydb_kv_proto::kvrpcpb::Assertion;
use ihash::{HashMap, HashMapExt};
use smallvec::SmallVec;

use crate::{
  error::{Error, Result},
  key::Handle,
  row::RowView,
  spec::IndexSpec,
};

/// One logical key and value pair scanned from the index.
pub type EntryPair = (Vec<u8>, Vec<u8>);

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

/// Writes one bounded backfill batch in a single TiKV transaction.
///
/// `start_ts` must be the snapshot timestamp the base rows were scanned at, so
/// a concurrent DML committed between the scan and the write is detected as a
/// write-write conflict rather than silently overwritten. A unique index adds
/// `Assertion::NotExist` to every put. Two conflicting values for one key
/// inside a single batch are a unique violation for a unique index and a
/// caller bug otherwise.
pub async fn write_reorg_batch<B: KvClient>(
  backend: &B,
  start_ts: u64,
  mutation_li: &[KvMutation],
  spec: &IndexSpec,
  budget: TimeoutBudget,
) -> Result<usize> {
  if mutation_li.is_empty() {
    return Ok(0);
  }
  let dedup_li = dedup_mutation(mutation_li, spec)?;
  let primary = dedup_li
    .first()
    .map(|mutation| mutation.key.clone())
    .ok_or(Error::InvalidSpec("backfill batch has no key"))?;
  let write_li: Vec<MutationEntry> = dedup_li
    .iter()
    .map(|mutation| match &mutation.value {
      Some(value) => {
        let entry = MutationEntry::put(&mutation.key, value);
        if spec.unique {
          entry.with_assertion(Assertion::NotExist)
        } else {
          entry
        }
      }
      None => MutationEntry::delete(&mutation.key),
    })
    .collect();
  let written = write_li.len();
  commit_mutation_li_at(
    backend,
    start_ts,
    write_li,
    &primary,
    budget,
    crate::INDEX_SOURCE,
  )
  .await?;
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
          return Err(Error::UniqueViolation(spec.index_id));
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

/// Result of one `ADMIN CHECK INDEX` run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AdminCheckReport {
  /// Rows that should have an entry.
  pub checked_n: usize,
  /// Expected keys that are absent.
  pub missing_n: usize,
  /// Stored keys with no admitting row.
  pub orphan_n: usize,
  /// Stored keys whose value differs from the expected one.
  pub mismatch_n: usize,
  /// Missing keys, capped by the caller through the input size.
  pub missing_key_li: Vec<Vec<u8>>,
  /// Orphan keys, capped by the caller through the input size.
  pub orphan_key_li: Vec<Vec<u8>>,
}

impl AdminCheckReport {
  /// Whether the index is consistent.
  #[inline]
  pub fn is_clean(&self) -> bool {
    self.missing_n == 0 && self.orphan_n == 0 && self.mismatch_n == 0
  }
}

/// Verifies one index against the rows of its table.
///
/// `row_li` are the base rows and their handles; `entry_li` are the index
/// entries scanned from the same snapshot. Both sides are borrowed slices, so
/// the check performs no per-entry value copy. A repeated expected key and a
/// repeated stored key are each counted once as a mismatch and never counted
/// again by the value comparison.
pub fn admin_check_index<R: RowView>(
  spec: &IndexSpec,
  row_li: &[(R, Handle)],
  entry_li: &[EntryPair],
) -> Result<AdminCheckReport> {
  let mut expected_entry_li = Vec::with_capacity(row_li.len());
  for (row, handle) in row_li {
    if let Some(entry) = spec.entry(row, handle)? {
      expected_entry_li.push(entry);
    }
  }
  let mut expected: HashMap<&[u8], &[u8]> = HashMap::with_capacity(expected_entry_li.len());
  let mut duplicate_n = 0;
  for entry in &expected_entry_li {
    if expected
      .insert(entry.key.as_slice(), entry.value.as_slice())
      .is_some()
    {
      duplicate_n += 1;
    }
  }
  let mut actual: HashMap<&[u8], &[u8]> = HashMap::with_capacity(entry_li.len());
  let mut stored_duplicate_n = 0;
  for (key, value) in entry_li {
    if actual.insert(key.as_slice(), value.as_slice()).is_some() {
      stored_duplicate_n += 1;
    }
  }
  let mut report = AdminCheckReport {
    checked_n: expected.len(),
    mismatch_n: duplicate_n + stored_duplicate_n,
    ..AdminCheckReport::default()
  };
  for (key, value) in &expected {
    match actual.get(key) {
      None => {
        report.missing_n += 1;
        report.missing_key_li.push(key.to_vec());
      }
      Some(stored) if stored != value => report.mismatch_n += 1,
      Some(_) => {}
    }
  }
  for key in actual.keys() {
    if !expected.contains_key(key) {
      report.orphan_n += 1;
      report.orphan_key_li.push(key.to_vec());
    }
  }
  Ok(report)
}
