//! Distributed table-level DDL write fence and committed-row verification.

use anydb_base::{TimeoutBudget, TimeoutKind, tso_to_hlc_u64};
use anydb_catalog::{CatalogInvalidation, SchemaFence};
use anydb_spi_kv::{KeyRange, KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy};
use ordkey::next_key;

use super::{
  SqlTxn,
  validate::{RangeEpochSet, validate_range_epochs},
};
use crate::{
  error::{Error, Result},
  scope::{decode_epoch, encode_epoch, row_range, ssi_table_range, table_ddl_fence_key},
};

/// Scan page size when verifying committed rows did not change during backfill.
const DDL_ROW_VERIFY_PAGE: usize = 1_024;

/// Tracked table backfill scan fence inside `TxnWriteState`.
pub(in super::super) struct DdlRangeFence {
  pub(in super::super) depth: u16,
  pub(in super::super) phys_table_id: i64,
  pub(in super::super) scan_ts: u64,
}

/// Committed table descriptor metadata registered by `put_ddl_table_fence`.
pub(in super::super) struct DdlPublishedEntry {
  pub(in super::super) depth: u16,
  pub(in super::super) phys_table_id: i64,
  pub(in super::super) fence: SchemaFence,
}

#[inline]
fn same_table_fence(lhs: &SchemaFence, rhs: &SchemaFence) -> bool {
  lhs.org_id == rhs.org_id
    && lhs.db_id == rhs.db_id
    && lhs.schema_id == rhs.schema_id
    && lhs.table_id == rhs.table_id
}

impl<K: KvStore> SqlTxn<K> {
  /// Records a row-level epoch and expected table fence for DML writes.
  ///
  /// Replication apply streams (`txn_source != 0`) bypass local DDL write
  /// fences; ordinary DML writers retain `(phys_table_id, fence.version)` so
  /// commit-time validation enforces `table_ddl_fence_key` in KV across all
  /// cores and nodes.
  pub fn note_table_write_fence(&mut self, phys_table_id: i64, row_key: &[u8], fence: SchemaFence) {
    self.note_table_write(phys_table_id, row_key);
    if self.txn_source != 0 {
      return;
    }
    let depth = self.depth;
    self
      .write()
      .ddl_write_fence_li
      .entry((phys_table_id, fence.version))
      .or_insert((depth, fence));
  }

  /// Acquires an exclusive KV lock on `table_ddl_fence_key(phys_table_id)`,
  /// verifies no concurrent row writes committed since `scan_ts`, and tracks
  /// the table-wide scan fence for in-transaction DDL.
  pub async fn track_ddl_table_fence(&mut self, phys_table_id: i64, scan_ts: u64) -> Result<()> {
    self
      .track_ddl_table_fence_abortable(phys_table_id, scan_ts, || false)
      .await
  }

  /// Abort-aware variant of [`Self::track_ddl_table_fence`] checking `is_aborted`
  /// before acquiring the fence lock and on every verification scan page.
  pub async fn track_ddl_table_fence_abortable(
    &mut self,
    phys_table_id: i64,
    scan_ts: u64,
    is_aborted: impl Fn() -> bool,
  ) -> Result<()> {
    self.guard()?;
    if is_aborted() {
      return Err(Error::Timeout(TimeoutKind::Statement));
    }
    let depth = self.depth;
    if self.write_ref().is_some_and(|state| {
      state.ddl_range_fence_li.iter().any(|entry| {
        entry.depth <= depth && entry.phys_table_id == phys_table_id && entry.scan_ts == scan_ts
      })
    }) {
      return Ok(());
    }
    let fence_key = table_ddl_fence_key(phys_table_id);
    let already_exclusive = self.held_lock_shared(&fence_key) == Some(false);
    if !already_exclusive {
      let deadline = self.budget.effective_deadline_checked()?;
      match self
        .active_txn_mut()?
        .lock_keys(
          &[fence_key.as_slice()],
          LockMode::Exclusive,
          LockWaitPolicy::NoWait,
          deadline,
        )
        .await
      {
        Ok(()) => {}
        Err(KvErr::KeyLocked | KvErr::Conflict) => {
          return Err(Error::Serialization(
            "concurrent DDL or table write active during index build",
          ));
        }
        Err(err) => return Err(err.into()),
      }
    }
    if let Err(err) = verify_committed_rows_unchanged(
      &self.backend,
      phys_table_id,
      scan_ts,
      self.budget,
      &is_aborted,
    )
    .await
    {
      if !already_exclusive {
        let _ = self
          .active_txn_mut()?
          .unlock_keys(&[fence_key.as_slice()])
          .await;
      }
      return Err(err);
    }
    self.mark_locked(&[fence_key], false);
    self.write().ddl_range_fence_li.push(DdlRangeFence {
      depth,
      phys_table_id,
      scan_ts,
    });
    Ok(())
  }

  /// Writes the committed DDL version fence for `phys_table_id` inside this transaction.
  pub fn put_ddl_table_fence(&mut self, phys_table_id: i64, fence: SchemaFence) -> Result<()> {
    let key = table_ddl_fence_key(phys_table_id);
    self.put(&key, &encode_epoch(fence.version))?;
    let depth = self.depth;
    let state = self.write();
    if !state
      .ddl_published_li
      .iter()
      .any(|entry| entry.phys_table_id == phys_table_id && entry.depth <= depth)
    {
      state.ddl_published_li.push(DdlPublishedEntry {
        depth,
        phys_table_id,
        fence,
      });
    }
    Ok(())
  }

  /// Publishes local validator invalidations for committed DDL fences after `KvTxn::commit`.
  pub(in super::super) fn publish_ddl_commit_epochs(&self) {
    let Some(state) = self.write_ref() else {
      return;
    };
    if !state.ddl_published_li.is_empty()
      && let Some(validator) = &self.schema_validator
    {
      for entry in &state.ddl_published_li {
        validator.apply_invalidation(CatalogInvalidation::Table {
          org_id: entry.fence.org_id.get(),
          db_id: entry.fence.db_id.get(),
          schema_id: entry.fence.schema_id.get(),
          table_id: entry.fence.table_id.get(),
          new_epoch: entry.fence.version,
        });
      }
    }
  }

  /// Refreshes a table's planned fence after a same-transaction non-index DDL.
  ///
  /// When an explicit transaction writes rows under `expected_old_ver` and then
  /// executes a non-index DDL (such as `ALTER TABLE ... ADD COLUMN`) that commits
  /// a higher `table_version` without altering indexes, callers must call this
  /// instead of `clear_schema_fence` + `set_schema_fence` alone. Before raising
  /// matching `ddl_write_fence_li` entries to `fence.version`, it verifies in KV
  /// that no concurrent `create_index_in_txn` holds `table_ddl_fence_key` or
  /// already advanced it past `expected_old_ver`.
  pub async fn refresh_non_index_ddl_fence(
    &mut self,
    expected_old_ver: u64,
    fence: SchemaFence,
  ) -> Result<()> {
    let mut pair_li: Vec<(i64, u64)> = self
      .write_ref()
      .map(|state| {
        state
          .ddl_write_fence_li
          .iter()
          .filter_map(|(&(phys, ver), &(_, entry_fence))| {
            if ver == expected_old_ver
              && same_table_fence(&entry_fence, &fence)
              && !state
                .ddl_range_fence_li
                .iter()
                .any(|entry| entry.phys_table_id == phys)
            {
              Some((phys, ver))
            } else {
              None
            }
          })
          .collect()
      })
      .unwrap_or_default();
    if !pair_li.is_empty() {
      self.guard()?;
      let phys_li: Vec<i64> = pair_li.iter().map(|&(phys, _)| phys).collect();
      self.check_ddl_fence_keys(&mut pair_li, true).await?;
      if let Some(state) = self.write.as_deref_mut() {
        for phys in phys_li {
          if let Some((old_depth, _)) = state.ddl_write_fence_li.remove(&(phys, expected_old_ver)) {
            state
              .ddl_write_fence_li
              .entry((phys, fence.version))
              .and_modify(|(existing_depth, existing_fence)| {
                *existing_depth = (*existing_depth).min(old_depth);
                *existing_fence = fence;
              })
              .or_insert((old_depth, fence));
          }
        }
      }
    }
    self.clear_schema_fence(fence.table_id);
    self.set_schema_fence(fence);
    Ok(())
  }

  /// Acquires `LockMode::Shared` on `table_ddl_fence_key(phys)` and verifies
  /// no concurrent `create_index_in_txn` advanced any table past its expected version.
  async fn check_ddl_fence_keys(
    &mut self,
    pair_li: &mut [(i64, u64)],
    record_locks: bool,
  ) -> Result<()> {
    if pair_li.is_empty() {
      return Ok(());
    }
    pair_li.sort_unstable();
    let mut phys_li: Vec<i64> = pair_li.iter().map(|&(phys, _)| phys).collect();
    phys_li.dedup();
    let key_li: Vec<Vec<u8>> = phys_li
      .iter()
      .map(|&phys| table_ddl_fence_key(phys))
      .collect();
    let ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    let deadline = self.budget.effective_deadline_checked()?;
    match self
      .active_txn_mut()?
      .lock_keys(&ref_li, LockMode::Shared, LockWaitPolicy::NoWait, deadline)
      .await
    {
      Ok(()) => {}
      Err(KvErr::KeyLocked | KvErr::Conflict) => {
        return Err(Error::Serialization(
          "concurrent DDL modified table indexes",
        ));
      }
      Err(err) => return Err(err.into()),
    }
    if record_locks {
      let to_mark: Vec<Vec<u8>> = key_li
        .iter()
        .filter(|key| self.held_lock_shared(key).is_none())
        .cloned()
        .collect();
      if !to_mark.is_empty() {
        self.mark_locked(&to_mark, true);
      }
    }
    let val_li = self.backend.batch_get(&ref_li, None, deadline).await?;
    for (&phys, raw_opt) in phys_li.iter().zip(val_li) {
      let Some(raw) = raw_opt else {
        continue;
      };
      let actual_ver = decode_epoch(Some(&raw))?;
      for &(pair_phys, expected_ver) in pair_li.iter() {
        if pair_phys == phys && actual_ver > expected_ver {
          return Err(Error::Serialization(
            "concurrent DDL modified table indexes",
          ));
        }
      }
    }
    Ok(())
  }

  /// Validates uncommitted DML writers against active or committed DDL in KV.
  ///
  /// Acquires `LockMode::Shared` on `table_ddl_fence_key(phys)` before reading
  /// the fence key so any concurrent `create_index_in_txn` holding
  /// `LockMode::Exclusive` conflicts immediately regardless of core or node.
  async fn validate_ddl_write_fences(&mut self) -> Result<()> {
    if self.txn_source != 0 {
      return Ok(());
    }
    let mut pair_li = {
      let Some(state) = self.write_ref() else {
        return Ok(());
      };
      if state.ddl_write_fence_li.is_empty() {
        return Ok(());
      }
      let mut pair_li: Vec<(i64, u64)> = Vec::with_capacity(state.ddl_write_fence_li.len());
      for (&(phys, ver), &(_, fence)) in &state.ddl_write_fence_li {
        if state
          .ddl_range_fence_li
          .iter()
          .any(|entry| entry.phys_table_id == phys)
        {
          continue;
        }
        if let Some(pinned) = self
          .schema_fence_li
          .iter()
          .find(|existing| same_table_fence(existing, &fence))
          && pinned.version != ver
        {
          return Err(Error::Serialization(
            "concurrent DDL modified table indexes",
          ));
        }
        pair_li.push((phys, ver));
      }
      pair_li
    };
    self.check_ddl_fence_keys(&mut pair_li, false).await
  }

  /// Validates Serializable predicate range epochs for in-transaction DDL builds.
  async fn validate_ddl_range_fences(&self) -> Result<()> {
    let Some(state) = self.write_ref() else {
      return Ok(());
    };
    if state.ddl_range_fence_li.is_empty() || !self.isolation.is_serializable() {
      return Ok(());
    }
    let mut seen: Vec<(i64, u64)> = Vec::with_capacity(state.ddl_range_fence_li.len());
    for entry in &state.ddl_range_fence_li {
      if seen.contains(&(entry.phys_table_id, entry.scan_ts)) {
        continue;
      }
      seen.push((entry.phys_table_id, entry.scan_ts));
      let mut range_set = RangeEpochSet::new();
      let (begin, end) = ssi_table_range(entry.phys_table_id).to_kv_bounds();
      range_set.insert(begin, end);
      validate_range_epochs(&self.backend, &range_set, entry.scan_ts, self.budget).await?;
    }
    Ok(())
  }

  /// Validates SSI read/predicate sets before overlay staging.
  pub(in super::super) async fn validate_commit_fences(&mut self, start_ts: u64) -> Result<()> {
    if self.isolation.is_serializable()
      && self
        .write_ref()
        .is_some_and(|state| !state.read_key_li.is_empty() || !state.range_epoch_li.is_empty())
    {
      self.validate_ssi(start_ts).await?;
    }
    Ok(())
  }

  /// Re-validates schema fences, DDL fences, and predicate ranges right before `KvTxn::commit`.
  pub(in super::super) async fn validate_staged_fences(&mut self, start_ts: u64) -> Result<()> {
    self.validate_schema_fence_li().await?;
    self.validate_ddl_write_fences().await?;
    if self.isolation.is_serializable()
      && let Some(state) = self.write.as_deref()
      && !state.range_epoch_li.is_empty()
    {
      validate_range_epochs(&self.backend, &state.range_epoch_li, start_ts, self.budget).await?;
    }
    self.validate_ddl_range_fences().await
  }
}

/// Verifies committed rows of `phys_table_id` did not change between `scan_ts` and latest.
async fn verify_committed_rows_unchanged<K: KvStore>(
  backend: &K,
  phys_table_id: i64,
  scan_ts: u64,
  budget: TimeoutBudget,
  is_aborted: &impl Fn() -> bool,
) -> Result<()> {
  let (mut cursor, end) = row_range(phys_table_id).to_kv_bounds();
  let scan_hlc = tso_to_hlc_u64(scan_ts);
  loop {
    if is_aborted() {
      return Err(Error::Timeout(TimeoutKind::Statement));
    }
    if !end.is_empty() && cursor >= end {
      break;
    }
    let deadline = budget.effective_deadline_checked()?;
    let kv_range = KeyRange::forward(cursor.as_slice(), end.as_slice(), DDL_ROW_VERIFY_PAGE);
    let at_scan = backend.scan(&kv_range, Some(scan_hlc), deadline).await?;
    if is_aborted() {
      return Err(Error::Timeout(TimeoutKind::Statement));
    }
    let at_latest = backend.scan(&kv_range, None, deadline).await?;
    if at_scan != at_latest {
      return Err(Error::Serialization(
        "concurrent table write committed before index build",
      ));
    }
    if at_scan.len() < DDL_ROW_VERIFY_PAGE {
      break;
    }
    let Some(last) = at_scan.last() else {
      break;
    };
    let next = next_key(&last.key);
    if (!end.is_empty() && next.as_slice() >= end.as_slice()) || next <= cursor {
      break;
    }
    cursor = next;
  }
  Ok(())
}
