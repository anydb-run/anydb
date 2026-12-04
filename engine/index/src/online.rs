//! Online index maintenance and backfill.
//!
//! DML maintenance follows the lifecycle exactly: `DeleteOnly` removes entries
//! without creating them, `WriteOnly` and `WriteReorg` maintain new writes, and
//! only `Public` is visible to the optimizer. A snapshot backfill writer adds
//! historical entries in bounded TiKV transactions, and
//! [`admin_check_index`] verifies that every admitted row has exactly one
//! entry with the expected value.

use std::{collections::BTreeMap, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_catalog::IndexState;
use anydb_kv::{CommitReq, DEFAULT_LOCK_TTL_MS, KvClient, MutationEntry, PrewriteReq, RollbackReq};

use crate::{
  IndexEntry,
  error::{Error, Result},
  key::Handle,
  row::Row,
  spec::IndexSpec,
};

/// One logical key and value pair scanned from the index.
pub type EntryPair = (Vec<u8>, Vec<u8>);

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
}

impl<'a> Maintainer<'a> {
  /// Binds a maintainer to one index specification.
  #[inline]
  pub fn new(spec: &'a IndexSpec) -> Self {
    Self { spec }
  }

  /// Current lifecycle state.
  #[inline]
  pub const fn state(&self) -> IndexState {
    self.spec.state
  }

  /// Whether the optimizer may use the index.
  #[inline]
  pub const fn is_visible(&self) -> bool {
    self.spec.state.is_public()
  }

  /// Mutations for one inserted row.
  pub fn on_insert(&self, row: &Row, handle: &Handle) -> Result<Vec<KvMutation>> {
    if !self.spec.state.maintains_write() {
      return Ok(Vec::new());
    }
    Ok(match self.spec.entry(row, handle)? {
      Some(entry) => vec![KvMutation::put(entry.key, entry.value)],
      None => Vec::new(),
    })
  }

  /// Mutations for one deleted row.
  pub fn on_delete(&self, row: &Row, handle: &Handle) -> Result<Vec<KvMutation>> {
    if !self.spec.state.maintains_delete() {
      return Ok(Vec::new());
    }
    Ok(match self.spec.entry(row, handle)? {
      Some(entry) => vec![KvMutation::delete(entry.key)],
      None => Vec::new(),
    })
  }

  /// Mutations for one updated row.
  ///
  /// A predicate transition in either direction inserts or removes exactly the
  /// entry that changed, so `false/NULL <-> true` never leaves an orphan.
  pub fn on_update(
    &self,
    old: &Row,
    old_handle: &Handle,
    new: &Row,
    new_handle: &Handle,
  ) -> Result<Vec<KvMutation>> {
    let old_entry = if self.spec.state.maintains_delete() {
      self.spec.entry(old, old_handle)?
    } else {
      None
    };
    let new_entry = if self.spec.state.maintains_write() {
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
  pub fn backfill(&self, row: &Row, handle: &Handle) -> Result<Option<KvMutation>> {
    if !self.spec.state.permits_backfill() {
      return Err(Error::InvalidState {
        state: self.spec.state,
      });
    }
    Ok(
      self
        .spec
        .entry(row, handle)?
        .map(|entry| KvMutation::put(entry.key, entry.value)),
    )
  }
}

/// Computes the minimal secondary-index KV mutations between optional old and new entries.
pub fn diff_entry_mutation_li(
  old_entry: Option<IndexEntry>,
  new_entry: Option<IndexEntry>,
) -> Vec<KvMutation> {
  let mut out = Vec::new();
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
pub async fn write_reorg_batch<B: KvClient>(
  backend: &B,
  mutation_li: &[KvMutation],
  budget: TimeoutBudget,
) -> Result<usize> {
  let Some(primary) = mutation_li.first().map(|mutation| mutation.key.clone()) else {
    return Ok(0);
  };
  let now = Instant::now();
  let start_ts = backend.tso().await?;
  let write_li: Vec<MutationEntry> = mutation_li
    .iter()
    .map(|mutation| match &mutation.value {
      Some(value) => MutationEntry::put(&mutation.key, value),
      None => MutationEntry::delete(&mutation.key),
    })
    .collect();
  let key_li: Vec<Vec<u8>> = mutation_li
    .iter()
    .map(|mutation| mutation.key.clone())
    .collect();
  let prewrite = match backend
    .prewrite(PrewriteReq {
      mutation_li: write_li,
      primary: primary.clone(),
      secondary_li: Vec::new(),
      start_ts,
      lock_ttl: DEFAULT_LOCK_TTL_MS,
      txn_size: mutation_li.len() as u64,
      min_commit_ts: 0,
      try_one_pc: true,
      use_async_commit: false,
      max_commit_ts: 0,
      for_update_ts: 0,
      txn_source: 0,
      budget,
      now,
      request_source: Some("internal_ddl".into()),
    })
    .await
  {
    Ok(prewrite) => prewrite,
    Err(err) => {
      rollback_key_li(backend, &key_li, start_ts, budget, now).await;
      return Err(err.into());
    }
  };
  // A one-phase commit already persisted the batch; a later `Commit` would
  // address keys that no longer hold locks.
  if prewrite.one_pc_commit_ts != 0 {
    return Ok(mutation_li.len());
  }
  let commit_ts = match backend.tso().await {
    Ok(ts) => ts.max(prewrite.min_commit_ts),
    Err(err) => {
      rollback_key_li(backend, &key_li, start_ts, budget, now).await;
      return Err(err.into());
    }
  };
  let commit = backend
    .commit(CommitReq {
      key_li: key_li.clone(),
      start_ts,
      commit_ts,
      primary,
      budget,
      now,
      request_source: Some("internal_ddl".into()),
    })
    .await;
  if commit.is_err() {
    rollback_key_li(backend, &key_li, start_ts, budget, now).await;
  }
  commit?;
  Ok(mutation_li.len())
}

/// Best-effort release of the locks of one failed backfill transaction.
async fn rollback_key_li<B: KvClient>(
  backend: &B,
  key_li: &[Vec<u8>],
  start_ts: u64,
  budget: TimeoutBudget,
  now: Instant,
) {
  let _ = backend
    .rollback(RollbackReq {
      key_li: key_li.to_vec(),
      start_ts,
      for_update_ts: 0,
      budget,
      now,
    })
    .await;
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
/// entries scanned from the same snapshot. A missing, orphaned or changed
/// entry makes the report dirty.
pub fn admin_check_index(
  spec: &IndexSpec,
  row_li: &[(Row, Handle)],
  entry_li: &[EntryPair],
) -> Result<AdminCheckReport> {
  let mut expected = BTreeMap::new();
  let mut duplicate_n = 0;
  for (row, handle) in row_li {
    if let Some(entry) = spec.entry(row, handle)? {
      let replaced = expected.insert(entry.key, entry.value);
      if spec.unique && replaced.is_some() {
        duplicate_n += 1;
      }
    }
  }
  let actual: BTreeMap<Vec<u8>, Vec<u8>> = entry_li
    .iter()
    .map(|(key, value)| (key.clone(), value.clone()))
    .collect();
  let mut report = AdminCheckReport {
    checked_n: expected.len(),
    mismatch_n: duplicate_n,
    ..AdminCheckReport::default()
  };
  for (key, value) in &expected {
    match actual.get(key) {
      None => {
        report.missing_n += 1;
        report.missing_key_li.push(key.clone());
      }
      Some(stored) if stored != value => report.mismatch_n += 1,
      Some(_) => {}
    }
  }
  for key in actual.keys() {
    if !expected.contains_key(key) {
      report.orphan_n += 1;
      report.orphan_key_li.push(key.clone());
    }
  }
  Ok(report)
}
