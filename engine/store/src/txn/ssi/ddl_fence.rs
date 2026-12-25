//! Table-level DDL write fence and index-backfill row-range verification.

use std::time::Instant;

use anydb_base::TimeoutBudget;
use anydb_catalog::SchemaFence;
use anydb_spi_kv::{KeyRange, KvStore};
use ordkey::next_key;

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

impl<K: KvStore> SqlTxn<K> {
  /// Records a row-level epoch and table DDL fence for DML writes.
  ///
  /// Steady-state OLTP transactions covered by a `SchemaFence` or an active
  /// replication stream (`txn_source != 0`) already validate schema epochs or
  /// apply deterministic CDC streams and incur zero extra fence probes.
  pub fn note_table_write_fence(&mut self, phys_table_id: i64, row_key: &[u8], fence: SchemaFence) {
    self.note_table_write(phys_table_id, row_key);
    if self.txn_source != 0
      || self
        .schema_fence_li
        .iter()
        .any(|existing| existing.table_id == fence.table_id)
    {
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
    let state = self.write();
    if !state
      .ddl_range_fence_li
      .iter()
      .any(|&(d, phys, ts)| d <= depth && phys == phys_table_id && ts == scan_ts)
    {
      state
        .ddl_range_fence_li
        .push((depth, phys_table_id, scan_ts));
    }
    Ok(())
  }

  /// Writes the committed DDL version fence for `phys_table_id` inside this transaction.
  pub fn put_ddl_table_fence(&mut self, phys_table_id: i64, table_version: u64) -> Result<()> {
    let key = table_ddl_fence_key(phys_table_id);
    self.put(&key, &encode_epoch(table_version))
  }

  /// Validates uncommitted DML writers against committed in-transaction DDL.
  async fn validate_ddl_write_fences(&self) -> Result<()> {
    if self.txn_source != 0 {
      return Ok(());
    }
    let Some(state) = self.write_ref() else {
      return Ok(());
    };
    if state.ddl_write_fence_li.is_empty() {
      return Ok(());
    }
    let now = self.clock.now_ms(Instant::now());
    let mut pair_li: Vec<(i64, u64)> = state
      .ddl_write_fence_li
      .iter()
      .filter(|(_, (_, fence))| {
        !self
          .schema_fence_li
          .iter()
          .any(|existing| existing.table_id == fence.table_id)
          && !self
            .schema_validator
            .as_ref()
            .is_some_and(|validator| validator.check(fence, now).is_ok())
      })
      .map(|(&(phys, ver), _)| (phys, ver))
      .collect();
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
    let deadline = budget_deadline(self.budget)?;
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
    let mut seen: Vec<(i64, u64)> = Vec::with_capacity(state.ddl_range_fence_li.len());
    for &(_, phys_table_id, scan_ts) in &state.ddl_range_fence_li {
      if seen.contains(&(phys_table_id, scan_ts)) {
        continue;
      }
      seen.push((phys_table_id, scan_ts));
      let mut range_set = RangeEpochSet::new();
      let (begin, end) = ssi_table_range(phys_table_id).to_kv_bounds();
      range_set.insert(begin, end);
      validate_range_epochs(&self.backend, &range_set, scan_ts, self.budget).await?;
      verify_committed_rows_unchanged(&self.backend, phys_table_id, scan_ts, self.budget).await?;
    }
    Ok(())
  }

  /// Validates SSI read/predicate sets and optimistic DDL fences before staging.
  pub(in super::super) async fn validate_commit_fences(&mut self, start_ts: u64) -> Result<()> {
    if self.isolation.is_serializable()
      && self
        .write_ref()
        .is_some_and(|state| !state.read_key_li.is_empty() || !state.range_epoch_li.is_empty())
    {
      self.validate_ssi(start_ts).await?;
    }
    self.validate_ddl_write_fences().await?;
    self.validate_ddl_range_fences().await
  }

  /// Re-validates tracked predicate ranges and DDL build ranges right before commit.
  pub(in super::super) async fn validate_staged_fences(&self, start_ts: u64) -> Result<()> {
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
