//! Table-level DDL write fence, zero-RTT steady-state gate, and row-range check.

use std::{cell::Cell, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_catalog::{CatalogInvalidation, SchemaFence};
use anydb_spi_kv::{KeyRange, KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy};
use ordkey::next_key;
use smallvec::SmallVec;

use super::{
  SqlTxn,
  validate::{RangeEpochSet, validate_range_epochs},
};
use crate::{
  error::{Error, Result, budget_deadline, tso_to_hlc_u64},
  scope::{decode_epoch, encode_epoch, row_range, ssi_table_range, table_ddl_fence_key},
};

/// Scan page size when verifying committed rows did not change during backfill.
const DDL_ROW_VERIFY_PAGE: usize = 1_024;

/// Number of lock-free hash buckets tracking per-table in-transaction DDL state.
const DDL_BUCKET_LEN: usize = 1_024;

/// Mask for indexing [`DDL_BUCKET_LEN`] buckets.
const DDL_BUCKET_MASK: usize = DDL_BUCKET_LEN - 1;

/// Thread-local per-core DDL activity and epoch tracker.
struct DdlTracker {
  /// Monotonic counter incremented whenever any `create_index_in_txn` commits on this core.
  global_epoch: Cell<u64>,
  /// Active uncommitted `create_index_in_txn` count per `(keyspace_id, phys_table_id)` bucket.
  active_cnt: [Cell<u64>; DDL_BUCKET_LEN],
  /// In-flight DML `commit_staged` count per `(keyspace_id, phys_table_id)` bucket.
  in_flight_commit_cnt: [Cell<u64>; DDL_BUCKET_LEN],
  /// Highest committed DML TSO observed per `(keyspace_id, phys_table_id)` bucket.
  last_dml_commit_ts: [Cell<u64>; DDL_BUCKET_LEN],
}

impl DdlTracker {
  const fn new() -> Self {
    Self {
      global_epoch: Cell::new(0),
      active_cnt: [const { Cell::new(0) }; DDL_BUCKET_LEN],
      in_flight_commit_cnt: [const { Cell::new(0) }; DDL_BUCKET_LEN],
      last_dml_commit_ts: [const { Cell::new(0) }; DDL_BUCKET_LEN],
    }
  }
}

thread_local! {
  static DDL_TRACKER: DdlTracker = const { DdlTracker::new() };
}

/// Computes the deterministic bucket index for `(keyspace_id, phys_table_id)`.
#[inline]
fn ddl_bucket(keyspace_id: u32, phys_table_id: i64) -> usize {
  let mut h = u64::from(keyspace_id).wrapping_mul(0x9E37_79B9_7F4A_7C15)
    ^ (phys_table_id as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9);
  h ^= h >> 30;
  h = h.wrapping_mul(0x94D0_49BB_1331_11EB);
  ((h ^ (h >> 31)) as usize) & DDL_BUCKET_MASK
}

/// Returns the current global committed `create_index_in_txn` epoch.
#[inline]
pub(in super::super) fn current_ddl_epoch() -> u64 {
  DDL_TRACKER.with(|tracker| tracker.global_epoch.get())
}

/// RAII guard decrementing active DDL count on savepoint rollback, txn rollback, or commit drop.
pub(in super::super) struct DdlActiveSlot {
  bucket: usize,
}

impl Drop for DdlActiveSlot {
  fn drop(&mut self) {
    DDL_TRACKER.with(|tracker| {
      let cell = &tracker.active_cnt[self.bucket];
      cell.set(cell.get().saturating_sub(1));
    });
  }
}

/// Tracked table backfill scan fence inside `TxnWriteState`.
pub(in super::super) struct DdlRangeFence {
  pub(in super::super) depth: u16,
  pub(in super::super) phys_table_id: i64,
  pub(in super::super) scan_ts: u64,
  _active: DdlActiveSlot,
}

/// Committed table descriptor metadata registered by `put_ddl_table_fence`.
pub(in super::super) struct DdlPublishedEntry {
  pub(in super::super) depth: u16,
  pub(in super::super) phys_table_id: i64,
  pub(in super::super) fence: SchemaFence,
}

/// RAII guard tracking DML `commit_staged` overlap with concurrent `create_index_in_txn`.
pub(in super::super) struct DdlCommitGuard {
  bucket_li: SmallVec<[usize; 4]>,
}

impl Drop for DdlCommitGuard {
  fn drop(&mut self) {
    DDL_TRACKER.with(|tracker| {
      for &bucket in &self.bucket_li {
        let cell = &tracker.in_flight_commit_cnt[bucket];
        cell.set(cell.get().saturating_sub(1));
      }
    });
  }
}

impl<K: KvStore> SqlTxn<K> {
  /// Records a row-level epoch and expected table fence for DML writes.
  ///
  /// Steady-state OLTP transactions covered by a `SchemaFence` / live
  /// `SchemaValidator` or an active replication stream (`txn_source != 0`)
  /// skip extra KV probes completely whenever no in-transaction DDL is active.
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

  /// Registers a table-wide scan fence at `scan_ts` for in-transaction DDL.
  pub fn track_ddl_table_fence(&mut self, phys_table_id: i64, scan_ts: u64) -> Result<()> {
    self.guard()?;
    let depth = self.depth;
    let bucket = ddl_bucket(self.keyspace_id.get(), phys_table_id);
    let state = self.write();
    if !state.ddl_range_fence_li.iter().any(|entry| {
      entry.depth <= depth && entry.phys_table_id == phys_table_id && entry.scan_ts == scan_ts
    }) {
      DDL_TRACKER.with(|tracker| {
        let cell = &tracker.active_cnt[bucket];
        cell.set(cell.get().saturating_add(1));
      });
      state.ddl_range_fence_li.push(DdlRangeFence {
        depth,
        phys_table_id,
        scan_ts,
        _active: DdlActiveSlot { bucket },
      });
    }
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

  /// Returns whether any DML commit on `phys_table_id` was observed after `scan_ts`.
  pub fn may_have_committed_dml_after(&self, phys_table_id: i64, scan_ts: u64) -> bool {
    let bucket = ddl_bucket(self.keyspace_id.get(), phys_table_id);
    DDL_TRACKER.with(|tracker| tracker.last_dml_commit_ts[bucket].get() > scan_ts)
  }

  /// Verifies committed rows of `phys_table_id` did not change between `scan_ts` and latest.
  pub async fn verify_ddl_row_range(&self, phys_table_id: i64, scan_ts: u64) -> Result<()> {
    verify_committed_rows_unchanged(&self.backend, phys_table_id, scan_ts, self.budget).await
  }

  /// Arms in-flight commit guards for every table written by this DML transaction.
  pub(in super::super) fn arm_ddl_commit_guards(&self) -> DdlCommitGuard {
    let mut bucket_li: SmallVec<[usize; 4]> = SmallVec::new();
    if let Some(state) = self.write_ref() {
      let ks = self.keyspace_id.get();
      DDL_TRACKER.with(|tracker| {
        for &(phys, _) in state.ddl_write_fence_li.keys() {
          if state
            .ddl_range_fence_li
            .iter()
            .any(|entry| entry.phys_table_id == phys)
          {
            continue;
          }
          let bucket = ddl_bucket(ks, phys);
          if !bucket_li.contains(&bucket) {
            let cell = &tracker.in_flight_commit_cnt[bucket];
            cell.set(cell.get().saturating_add(1));
            bucket_li.push(bucket);
          }
        }
      });
    }
    DdlCommitGuard { bucket_li }
  }

  /// Publishes committed DDL epochs and local validator invalidations after `KvTxn::commit`.
  pub(in super::super) fn publish_ddl_commit_epochs(&self, commit_ts: u64) {
    let Some(state) = self.write_ref() else {
      return;
    };
    let ks = self.keyspace_id.get();
    DDL_TRACKER.with(|tracker| {
      for &(phys, _) in state.ddl_write_fence_li.keys() {
        let bucket = ddl_bucket(ks, phys);
        let cell = &tracker.last_dml_commit_ts[bucket];
        cell.set(cell.get().max(commit_ts));
      }
      if !state.ddl_published_li.is_empty() {
        tracker
          .global_epoch
          .set(tracker.global_epoch.get().saturating_add(1));
      }
    });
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

  /// Validates uncommitted DML writers against committed or active in-transaction DDL.
  async fn validate_ddl_write_fences(&mut self) -> Result<()> {
    if self.txn_source != 0 {
      return Ok(());
    }
    let ddl_epoch_bumped = current_ddl_epoch() != self.ddl_begin_epoch;
    let ks = self.keyspace_id.get();
    let now = self.clock.now_ms(Instant::now());
    let (pair_li, active_phys_li) = {
      let Some(state) = self.write_ref() else {
        return Ok(());
      };
      if state.ddl_write_fence_li.is_empty() {
        return Ok(());
      }
      let mut pair_li: Vec<(i64, u64)> = Vec::new();
      let mut active_phys_li: Vec<i64> = Vec::new();
      for (&(phys, ver), &(_, fence)) in &state.ddl_write_fence_li {
        if state
          .ddl_range_fence_li
          .iter()
          .any(|entry| entry.phys_table_id == phys)
        {
          continue;
        }
        let active_ddl =
          DDL_TRACKER.with(|tracker| tracker.active_cnt[ddl_bucket(ks, phys)].get() > 0);
        let covered_by_schema = self
          .schema_fence_li
          .iter()
          .any(|existing| existing.table_id == fence.table_id)
          || self
            .schema_validator
            .as_ref()
            .is_some_and(|validator| validator.check(&fence, now).is_ok());
        if active_ddl || ddl_epoch_bumped || !covered_by_schema {
          pair_li.push((phys, ver));
          if active_ddl && !active_phys_li.contains(&phys) {
            active_phys_li.push(phys);
          }
        }
      }
      (pair_li, active_phys_li)
    };
    if pair_li.is_empty() {
      return Ok(());
    }
    let deadline = budget_deadline(self.budget)?;
    // When an active in-transaction CREATE INDEX exists on `phys`, hold Shared lock on
    // `table_ddl_fence_key` before reading so the DDL commit cannot interleave past this check.
    if !active_phys_li.is_empty() {
      let mut lock_li: Vec<Vec<u8>> = active_phys_li
        .iter()
        .map(|&phys| table_ddl_fence_key(phys))
        .collect();
      lock_li.sort();
      lock_li.dedup();
      let lock_refs: Vec<&[u8]> = lock_li.iter().map(Vec::as_slice).collect();
      match self
        .active_txn_mut()?
        .lock_keys(
          &lock_refs,
          LockMode::Shared,
          LockWaitPolicy::NoWait,
          deadline,
        )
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
    }
    let mut pair_li = pair_li;
    pair_li.sort_unstable();
    let mut phys_li: Vec<i64> = pair_li.iter().map(|&(phys, _)| phys).collect();
    phys_li.dedup();
    let key_li: Vec<Vec<u8>> = phys_li
      .iter()
      .map(|&phys| table_ddl_fence_key(phys))
      .collect();
    let ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    let val_li = self.backend.batch_get(&ref_li, None, deadline).await?;
    for (&phys, raw_opt) in phys_li.iter().zip(val_li) {
      let Some(raw) = raw_opt else {
        continue;
      };
      let actual_ver = decode_epoch(Some(&raw))?;
      for &(pair_phys, expected_ver) in &pair_li {
        if pair_phys == phys && actual_ver > expected_ver {
          return Err(Error::Serialization(
            "concurrent DDL modified table indexes",
          ));
        }
      }
    }
    Ok(())
  }

  /// Validates in-transaction DDL backfill ranges against concurrent DML commits.
  async fn validate_ddl_range_fences(&self) -> Result<()> {
    let Some(state) = self.write_ref() else {
      return Ok(());
    };
    if state.ddl_range_fence_li.is_empty() {
      return Ok(());
    }
    let ks = self.keyspace_id.get();
    let serializable = self.isolation.is_serializable();
    let mut seen: Vec<(i64, u64)> = Vec::with_capacity(state.ddl_range_fence_li.len());
    for entry in &state.ddl_range_fence_li {
      if seen.contains(&(entry.phys_table_id, entry.scan_ts)) {
        continue;
      }
      seen.push((entry.phys_table_id, entry.scan_ts));
      let bucket = ddl_bucket(ks, entry.phys_table_id);
      if DDL_TRACKER.with(|tracker| tracker.in_flight_commit_cnt[bucket].get() > 0) {
        return Err(Error::Serialization(
          "concurrent table write in commit stage before index build",
        ));
      }
      if serializable {
        let mut range_set = RangeEpochSet::new();
        let (begin, end) = ssi_table_range(entry.phys_table_id).to_kv_bounds();
        range_set.insert(begin, end);
        validate_range_epochs(&self.backend, &range_set, entry.scan_ts, self.budget).await?;
      }
      verify_committed_rows_unchanged(
        &self.backend,
        entry.phys_table_id,
        entry.scan_ts,
        self.budget,
      )
      .await?;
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
) -> Result<()> {
  let (mut cursor, end) = row_range(phys_table_id).to_kv_bounds();
  let scan_hlc = tso_to_hlc_u64(scan_ts);
  loop {
    if !end.is_empty() && cursor >= end {
      break;
    }
    let deadline = budget_deadline(budget)?;
    let kv_range = KeyRange::forward(cursor.as_slice(), end.as_slice(), DDL_ROW_VERIFY_PAGE);
    let at_scan = backend.scan(&kv_range, Some(scan_hlc), deadline).await?;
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
