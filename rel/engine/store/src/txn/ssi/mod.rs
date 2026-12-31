//! Distributed serializable validation, predicate range epochs and read-set locks.
//!
//! A serializable writer acquires exclusive read-set locks for every key it
//! only read and re-verifies the snapshot values before committing, preventing
//! write skew across concurrent transactions.
//!
//! Predicate epochs live under the table's own `_s` domain ordered by scope and
//! key, so single-shard table writes stay 1PC while range scans track only
//! the exact `[begin, end)` interval they read. Read-write transactions that
//! hold predicate ranges prewrite in 2PC and re-validate their tracked intervals
//! (both live locks and committed epoch keys) before sending phase-two `Commit`.
//!
//! Historical epoch keys are reclaimed in batches below the oldest active
//! serializable snapshot. A writer stamps its epoch keys with its own
//! `start_ts`, so recreating a collected key still differs from every token an
//! in-flight transaction could have recorded.
//!
//! A primary-key equality probe needs no epoch at all: `get`, `batch_get` and
//! their locking variants record every probed row key in the read set, and
//! commit locks and re-validates exactly those keys, so a phantom row can only
//! appear in a key the probe already covers. [`SqlTxn::track_read`] makes that
//! read shape explicit instead of letting a layer infer it from key bytes.

mod validate;

use std::rc::Rc;

use anydb_base::{
  LeaseOwnerId, hio_ctrl::cas_backoff_wait, hlc_to_tso_u64, tso_physical_ms, tso_to_hlc_u64,
};
use anydb_catalog::{
  FIRST_USER_PHYS_TABLE_ID, GcLease, NodeLease, is_cas_conflict, node_lease_key,
};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy, ShardFence,
};
use anydb_spi_type::TableId;
use anydb_tuple::KeyBuf;
use ihash::HashSet;
use ordkey::next_key;

pub(super) use self::validate::{RangeEpochSet, effective_scan_bounds, validate_range_epochs};
use super::{
  SqlTxn,
  merge::PairLi,
  types::{ReadShape, ScanScope, SsiRange},
};

/// Exclusive key-range bounds `[begin, end)` for multi-page scoped scans.
pub type ScanRangeBound = (Vec<u8>, Vec<u8>);

/// Bounded scan request for one R03 `(colocated, shard, table_id)` table.
#[derive(Debug, Clone, Copy)]
pub struct SsiRelScanReq<'a> {
  /// Whether the table uses shard-colocated key prefixes.
  pub colocated: bool,
  /// Shard key prefix bytes.
  pub shard: &'a [u8],
  /// Target R03 table identifier.
  pub table_id: TableId,
  /// Half-open `[begin, end)` KV key bounds.
  pub range: (&'a [u8], &'a [u8]),
  /// Maximum number of rows to return.
  pub limit: u32,
  /// Scan direction (`true` for descending).
  pub reverse: bool,
}
use crate::{
  error::{Error, Result},
  scope::{
    encode_epoch, is_within_rel_table_bounds, is_within_table_bounds, overlaps_user_table_space,
    ssi_range_interval_li, ssi_rel_range_interval_li, ssi_rel_write_key, ssi_table_range,
    ssi_write_key,
  },
};

/// Epoch keys examined and deleted per SSI cleanup batch.
const SSI_GC_PAGE: u32 = 256;

/// Maximum batch retries after one confirmed optimistic conflict.
const SSI_GC_RETRY_MAX: u32 = 16;

/// Node-incarnation safety proof attached to one serializable reader.
///
/// The proof binds the reader snapshot to the durable node lease, the node
/// incarnation generation and the published SSI GC safe point. Dropping the
/// proof releases the node-wide registration so a dead core cannot pin the GC
/// watermark forever.
pub(super) struct SsiSnapshotProof {
  /// Compute node that published the lease.
  pub(super) node_id: u64,
  /// Node incarnation generation observed when the snapshot was registered.
  pub(super) generation: u64,
  /// Owner bytes of the node lease row.
  pub(super) owner_id: LeaseOwnerId,
  /// Snapshot timestamp registered with the node lease.
  pub(super) start_ts: u64,
  /// Hook removing the registration entry from the node board.
  ///
  /// The host owns the registration table, so it lends this proof a callback
  /// instead of a key the store cannot dereference.
  pub(super) release: Rc<dyn Fn()>,
}

impl Drop for SsiSnapshotProof {
  fn drop(&mut self) {
    (self.release)();
  }
}

impl<B: KvStore> SqlTxn<B> {
  /// Tracks the predicate epoch interval `[begin, end)` of one physical table.
  ///
  /// An empty `(begin, end)` pair covers the entire table. Ranges spanning
  /// `_i`, `_r` or raw key space are decomposed into disjoint epoch intervals
  /// so every writable key inside `[begin, end)` is covered.
  pub async fn track_range_epoch(
    &mut self,
    phys_table_id: i64,
    begin: &[u8],
    end: &[u8],
  ) -> Result<()> {
    self.guard()?;
    if !self.isolation.is_serializable() {
      return Ok(());
    }
    let interval_li = ssi_range_interval_li(phys_table_id, begin, end);
    if interval_li.is_empty() {
      return Ok(());
    }
    let range_epoch_li = &mut self.write().range_epoch_li;
    for (ssi_begin, ssi_end) in interval_li {
      range_epoch_li.insert(ssi_begin, ssi_end);
    }
    Ok(())
  }

  /// Validates that `[begin, end)` stays inside its declared [`ScanScope`]
  /// before issuing any storage read.
  pub(super) fn validate_scan_scope(
    &self,
    scope: ScanScope,
    begin: &[u8],
    end: &[u8],
  ) -> Result<()> {
    if !end.is_empty() && begin >= end {
      return Ok(());
    }
    match scope {
      ScanScope::System => {
        if self.isolation.is_serializable() && overlaps_user_table_space(begin, end) {
          return Err(Error::Unsupported(
            "serializable user-table scan requires explicit descriptor scope",
          ));
        }
      }
      ScanScope::Table { phys_table_id } => {
        if phys_table_id < FIRST_USER_PHYS_TABLE_ID {
          return Err(Error::Unsupported(
            "physical table id must be at least 4096",
          ));
        }
        if self.isolation.is_serializable() && !is_within_table_bounds(phys_table_id, begin, end) {
          return Err(Error::Unsupported(
            "serializable table scan escapes physical table bounds",
          ));
        }
      }
    }
    Ok(())
  }

  /// Tracks the predicate epochs a serializable read depends on.
  ///
  /// The read shape is a typed flag so no layer has to guess it: a primary-key
  /// equality probe relies on the row keys it recorded in the read set, while a
  /// predicate candidate list has no bounded key range and tracks the whole
  /// table scope. A caller that passes [`ReadShape::Point`] therefore costs no
  /// extra coordination read and no extra prewrite lock.
  pub async fn track_read(&mut self, shape: ReadShape, phys_table_id: i64) -> Result<()> {
    match shape {
      ReadShape::Point => {
        self.guard()?;
        Ok(())
      }
      ReadShape::Predicate => {
        self.track_range_epoch(phys_table_id, &[], &[]).await?;
        Ok(())
      }
    }
  }

  /// Scans `[range.0, range.1)` under an explicit [`ScanScope`], validating
  /// bounds before reading and tracking exact SSI epoch coverage.
  pub async fn scan_in_scope(
    &mut self,
    scope: ScanScope,
    range: (&[u8], &[u8]),
    limit: u32,
    reverse: bool,
  ) -> Result<PairLi> {
    self.guard()?;
    let (begin, end) = range;
    if let Err(err) = self.validate_scan_scope(scope, begin, end) {
      return self.settle(Err(err));
    }
    if !end.is_empty() && begin >= end {
      return Ok(Vec::new());
    }
    let pair_li = self.scan_untracked(begin, end, limit, reverse).await?;
    if self.isolation.is_serializable() {
      let (eff_begin, eff_end) = effective_scan_bounds(begin, end, limit, reverse, &pair_li);
      match scope {
        ScanScope::System => {}
        ScanScope::Table { phys_table_id } => {
          self
            .track_range_epoch(phys_table_id, &eff_begin, &eff_end)
            .await?;
        }
      }
    }
    Ok(pair_li)
  }

  /// Scans `[range.0, range.1)` and tracks the exact effective SSI predicate
  /// interval for `(target.0, target.1)`.
  pub async fn scan_scoped(
    &mut self,
    phys_table_id: i64,
    range: (&[u8], &[u8]),
    limit: u32,
    reverse: bool,
  ) -> Result<PairLi> {
    self
      .scan_in_scope(ScanScope::Table { phys_table_id }, range, limit, reverse)
      .await
  }

  /// Scans one bounded page from each `[begin, end)` range and tracks every
  /// effective SSI interval actually consumed by the page.
  pub async fn scan_scoped_multi_page(
    &mut self,
    phys_table_id: i64,
    range_li: &[ScanRangeBound],
    limit: u32,
    byte_max: usize,
  ) -> Result<Vec<(PairLi, bool)>> {
    self.guard()?;
    let scope = ScanScope::Table { phys_table_id };
    for (begin, end) in range_li {
      if let Err(err) = self.validate_scan_scope(scope, begin, end) {
        return self.settle(Err(err));
      }
    }
    let page_li = self
      .scan_untracked_multi_page(range_li, limit, byte_max)
      .await?;
    if self.isolation.is_serializable() {
      for ((begin, end), (pair_li, has_more)) in range_li.iter().zip(&page_li) {
        if !end.is_empty() && begin >= end {
          continue;
        }
        if *has_more {
          let Some((last_key, _)) = pair_li.last() else {
            continue;
          };
          let next = next_key(last_key);
          let eff_end = if end.is_empty() || next.as_slice() < end.as_slice() {
            next
          } else {
            end.clone()
          };
          self
            .track_range_epoch(phys_table_id, begin, &eff_end)
            .await?;
        } else {
          self.track_range_epoch(phys_table_id, begin, end).await?;
        }
      }
    }
    Ok(page_li)
  }

  /// Records that this transaction wrote one key of a physical table.
  ///
  /// The epoch key preserves `(domain, key)` ordering inside the table's `_s`
  /// prefix, so single-shard writes stay 1PC and disjoint ranges never collide.
  pub fn note_table_write(&mut self, phys_table_id: i64, row_key: &[u8]) {
    if self.isolation.is_serializable() {
      let depth = self.depth;
      let key = ssi_write_key(phys_table_id, row_key);
      self
        .write()
        .epoch_write_li
        .entry(KeyBuf::from_slice(&key))
        .or_insert(depth);
    }
  }

  /// Tracks the predicate epoch interval `[begin, end)` of one R03 table
  /// `(colocated, shard, table_id)`.
  pub async fn track_rel_range_epoch(
    &mut self,
    colocated: bool,
    shard: &[u8],
    table_id: TableId,
    begin: &[u8],
    end: &[u8],
  ) -> Result<()> {
    self.guard()?;
    if !self.isolation.is_serializable() {
      return Ok(());
    }
    let interval_li = ssi_rel_range_interval_li(colocated, shard, table_id, begin, end)?;
    if interval_li.is_empty() {
      return Ok(());
    }
    let range_epoch_li = &mut self.write().range_epoch_li;
    for (ssi_begin, ssi_end) in interval_li {
      range_epoch_li.insert(ssi_begin, ssi_end);
    }
    Ok(())
  }

  /// Scans `[req.range.0, req.range.1)` inside one R03 `(colocated, shard, table_id)` table,
  /// validating table bounds and registering exact SSI range epochs when serializable.
  pub async fn scan_rel_scoped(&mut self, req: SsiRelScanReq<'_>) -> Result<PairLi> {
    self.guard()?;
    let SsiRelScanReq {
      colocated,
      shard,
      table_id,
      range: (begin, end),
      limit,
      reverse,
    } = req;
    if !end.is_empty() && begin >= end {
      return Ok(Vec::new());
    }
    if self.isolation.is_serializable() {
      match is_within_rel_table_bounds(colocated, shard, table_id, begin, end) {
        Ok(true) => {}
        Ok(false) => {
          return self.settle(Err(Error::Unsupported(
            "serializable table scan escapes physical table bounds",
          )));
        }
        Err(err) => return self.settle(Err(err)),
      }
    }
    let pair_li = self.scan_untracked(begin, end, limit, reverse).await?;
    if self.isolation.is_serializable() {
      let (eff_begin, eff_end) = effective_scan_bounds(begin, end, limit, reverse, &pair_li);
      self
        .track_rel_range_epoch(colocated, shard, table_id, &eff_begin, &eff_end)
        .await?;
    }
    Ok(pair_li)
  }

  /// Records that this transaction wrote one key of an R03 `(colocated, shard, table_id)` table.
  pub fn note_rel_write(
    &mut self,
    colocated: bool,
    shard: &[u8],
    table_id: TableId,
    key: &[u8],
  ) -> Result<()> {
    if self.isolation.is_serializable() {
      let depth = self.depth;
      let ssi_key = ssi_rel_write_key(colocated, shard, table_id, key)?;
      self
        .write()
        .epoch_write_li
        .entry(KeyBuf::from_slice(&ssi_key))
        .or_insert(depth);
    }
    Ok(())
  }

  /// Records an R03 table write on [`Self::system_view`], preserving the caller's
  /// SQL savepoint depth.
  pub(crate) fn note_system_rel_write(
    &mut self,
    colocated: bool,
    shard: &[u8],
    table_id: TableId,
    key: &[u8],
  ) -> Result<()> {
    if self.isolation.is_serializable() {
      let depth = self.depth;
      let ssi_key = ssi_rel_write_key(colocated, shard, table_id, key)?;
      self
        .system_view()
        .write()
        .epoch_write_li
        .entry(KeyBuf::from_slice(&ssi_key))
        .or_insert(depth);
    }
    Ok(())
  }

  /// Acquires exclusive read-set locks for every unprotected read key and
  /// re-verifies that none changed after `start_ts`.
  pub(super) async fn lock_read_set(&mut self, written_li: &HashSet<KeyBuf>) -> Result<()> {
    let Some(state) = self.write_ref() else {
      return Ok(());
    };
    let mut read_li: Vec<KeyBuf> = state
      .read_key_li
      .iter()
      .filter(|key| {
        !written_li.contains(*key)
          && !state.epoch_write_li.contains_key(*key)
          && !state.lock_mode.contains_key(*key)
      })
      .cloned()
      .collect();
    read_li.sort();
    read_li.dedup();
    if read_li.is_empty() {
      return Ok(());
    }
    let deadline = self.budget.effective_deadline_checked()?;
    let ref_li: Vec<&[u8]> = read_li.iter().map(KeyBuf::as_slice).collect();
    if let Err(err) = self
      .active_txn_mut()?
      .lock_keys(
        &ref_li,
        LockMode::Exclusive,
        LockWaitPolicy::NoWait,
        deadline,
      )
      .await
    {
      return Err(match err {
        KvErr::KeyLocked | KvErr::Conflict => Error::Serialization("read set changed"),
        other => Error::from(other),
      });
    }
    let start_hlc = self
      .read_hlc
      .unwrap_or_else(|| tso_to_hlc_u64(self.start_ts()));
    let at_start = self
      .backend
      .batch_get(&ref_li, Some(start_hlc), deadline)
      .await?;
    let at_latest = self.backend.batch_get(&ref_li, None, deadline).await?;
    if at_start != at_latest {
      return Err(Error::Serialization("read set changed"));
    }
    Ok(())
  }

  /// Validates the predicate epochs and the point-read set against fresh data.
  pub(super) async fn validate_ssi(&self, start_ts: u64) -> Result<()> {
    if self.read_conflict(start_ts).await? {
      return Err(Error::Serialization("read set changed"));
    }
    if let Some(state) = self.write_ref()
      && !state.range_epoch_li.is_empty()
    {
      validate_range_epochs(&self.backend, &state.range_epoch_li, start_ts, self.budget).await?;
    }
    Ok(())
  }

  /// Validates the node registration proof that protects this serializable
  /// snapshot from GC reclamation.
  ///
  /// Losing the node lease, its incarnation generation or the published safe
  /// point boundary blocks the commit before any overlaid write is staged.
  pub(super) async fn validate_ssi_snapshot_proof(&self) -> Result<()> {
    let Some(proof) = &self.ssi_snapshot else {
      return Ok(());
    };
    if !self.isolation.is_serializable() {
      return Ok(());
    }
    let start_ts = proof.start_ts;
    let ts = self.fresh_ts().await?;
    let now_ms = tso_physical_ms(ts);
    let keyspace_id = self.keyspace_id().get();
    let k0 = node_lease_key(proof.node_id);
    let k1 = GcLease::node_generation_key(proof.node_id);
    let k2 = GcLease::ssi_safe_point_key(keyspace_id);
    let deadline = self.budget.effective_deadline_checked()?;
    let mut raw_li = self
      .backend
      .batch_get(&[&k0, &k1, &k2], Some(tso_to_hlc_u64(ts)), deadline)
      .await?
      .into_iter();
    let lease_raw = raw_li
      .next()
      .flatten()
      .ok_or(Error::Serialization("snapshot registration lost"))?;
    let lease = NodeLease::decode(&lease_raw)
      .map_err(|_| Error::Serialization("snapshot registration lost"))?;
    if !lease.is_live(now_ms)
      || lease.owner_id != proof.owner_id
      || lease.oldest_active_start_ts == 0
      || lease.oldest_active_start_ts > start_ts
    {
      return Err(Error::Serialization("snapshot registration lost"));
    }
    let generation = raw_li
      .next()
      .flatten()
      .as_deref()
      .map(GcLease::decode_counter)
      .transpose()
      .map_err(|_| Error::Serialization("snapshot registration lost"))?
      .unwrap_or(0);
    if generation == 0 || generation != proof.generation {
      return Err(Error::Serialization("snapshot registration lost"));
    }
    let safe_point = raw_li
      .next()
      .flatten()
      .as_deref()
      .map(GcLease::decode_counter)
      .transpose()
      .map_err(|_| Error::Serialization("snapshot registration lost"))?
      .unwrap_or(0);
    if safe_point > start_ts {
      return Err(Error::Serialization("snapshot below GC safe point"));
    }
    Ok(())
  }

  /// Whether any unprotected read-set key changed after `start_ts`.
  async fn read_conflict(&self, start_ts: u64) -> Result<bool> {
    let Some(state) = self.write_ref() else {
      return Ok(false);
    };
    let ref_li: Vec<&[u8]> = state
      .read_key_li
      .iter()
      .map(KeyBuf::as_slice)
      .filter(|key| {
        !state.overlay.contains_key(*key)
          && !state.epoch_write_li.contains_key(*key)
          && !state.lock_mode.contains_key(*key)
          && !state.flushed.contains_key(*key)
      })
      .collect();
    if ref_li.is_empty() {
      return Ok(false);
    }
    let deadline = self.budget.effective_deadline_checked()?;
    let at_start = self
      .backend
      .batch_get(&ref_li, Some(tso_to_hlc_u64(start_ts)), deadline)
      .await?;
    let at_latest = self.backend.batch_get(&ref_li, None, deadline).await?;
    Ok(at_start != at_latest)
  }

  /// Tracked SSI range intervals `(begin, end)` in `_s` key space.
  pub fn range_epoch_li(&self) -> &[SsiRange] {
    self
      .write_ref()
      .map_or(&[][..], |state| state.range_epoch_li.as_slice())
  }

  /// Epoch keys this transaction will bump at commit.
  pub fn epoch_write_key_li(&self) -> impl Iterator<Item = &[u8]> {
    self
      .write_ref()
      .into_iter()
      .flat_map(|state| state.epoch_write_li.keys().map(KeyBuf::as_slice))
  }

  /// Bumps every epoch row a serializable writer touched.
  pub(super) async fn stage_ssi_write(&mut self) -> Result<()> {
    let Some(state) = self.write_ref() else {
      return Ok(());
    };
    if state.epoch_write_li.is_empty() {
      return Ok(());
    }
    let token = encode_epoch(self.start_ts());
    let key_li: Vec<Vec<u8>> = state
      .epoch_write_li
      .keys()
      .map(|key| key.to_vec())
      .collect();
    for key in &key_li {
      self.bind_write_fence(key)?;
    }
    {
      let txn = self.active_txn_mut()?;
      for key in &key_li {
        txn.put(key.clone(), token.to_vec())?;
      }
    }
    let state = self.write();
    for key in key_li {
      state.staged_key_li.push(KeyBuf::from_slice(&key));
    }
    state.has_kv_write = true;
    Ok(())
  }

  /// Reclaims at most one page of historical epoch keys and returns the
  /// deleted count with the cursor of the next page, or `None` at range end.
  ///
  /// The scheduler calls this once per budgeted page so one infra tick never
  /// deletes an unbounded number of epoch keys.
  pub async fn gc_ssi_epoch_page(
    &self,
    phys_table_id: i64,
    safe_watermark_ts: Option<u64>,
    cursor: &[u8],
  ) -> Result<(usize, Option<Vec<u8>>)> {
    let (begin, end) = ssi_table_range(phys_table_id).to_kv_bounds();
    let start = if cursor.is_empty() {
      begin
    } else {
      cursor.to_vec()
    };
    if !end.is_empty() && start.as_slice() >= end.as_slice() {
      return Ok((0, None));
    }
    self
      .gc_ssi_epoch_page_at(&end, start, safe_watermark_ts)
      .await
  }

  /// Reclaims one `SSI_GC_PAGE` slice starting at `cursor`.
  async fn gc_ssi_epoch_page_at(
    &self,
    end: &[u8],
    cursor: Vec<u8>,
    safe_watermark_ts: Option<u64>,
  ) -> Result<(usize, Option<Vec<u8>>)> {
    // A round without a proven deletion bound must never fall back to its own
    // page timestamp: readers may start after the node lease scan and still
    // depend on the epoch keys this page would otherwise classify as history.
    let Some(safe_watermark_ts) = safe_watermark_ts.filter(|&ts| ts != 0) else {
      return Ok((0, None));
    };
    // Probe the epoch range at LATEST before opening a snapshot transaction so
    // an empty range never pays for reader registration or a scan inside a txn.
    let probe_deadline = self.budget.effective_deadline_checked()?;
    let mut probe_batch = KvBatch::new();
    let probe_status = self
      .backend
      .scan_into(
        &KeyRange::forward(cursor.as_slice(), end, 1),
        None,
        &mut probe_batch,
        probe_deadline,
      )
      .await?;
    if probe_batch.is_empty() && !probe_status.has_more() {
      return Ok((0, None));
    }
    let mut attempt = 0_u32;
    let mut batch = KvBatch::new();
    loop {
      let deadline = self.budget.effective_deadline_checked()?;
      // A retry opens a fresh transaction so prior failures cannot pollute the scan.
      let mut gc_txn = self.backend.begin(deadline).await?;
      let start_ts = hlc_to_tso_u64(gc_txn.start_ts())?;
      let watermark_ts = safe_watermark_ts.min(start_ts);
      batch.clear();
      let status = match gc_txn
        .scan_into(
          &KeyRange::forward(cursor.as_slice(), end, SSI_GC_PAGE as usize),
          &mut batch,
          deadline,
        )
        .await
      {
        Ok(status) => status,
        Err(err) => {
          let _ = gc_txn.rollback().await;
          return Err(err.into());
        }
      };
      if batch.is_empty() {
        let _ = gc_txn.rollback().await;
        if status.has_more() {
          return Err(KvErr::RowTooLarge.into());
        }
        return Ok((0, None));
      }
      let has_next_page = status.has_more() || batch.len() == SSI_GC_PAGE as usize;
      let watermark_raw_li = {
        let ref_li: Vec<&[u8]> = batch.iter().map(|(key, _)| key).collect();
        self
          .backend
          .batch_get(&ref_li, Some(tso_to_hlc_u64(watermark_ts)), deadline)
          .await
      };
      let watermark_raw_li = match watermark_raw_li {
        Ok(raw_li) => raw_li,
        Err(err) => {
          let _ = gc_txn.rollback().await;
          return Err(err.into());
        }
      };
      // Re-filter against the fixed safe watermark after every conflict so a
      // key updated since the previous scan can never enter the delete batch.
      let mut fence_li: Vec<ShardFence> = Vec::new();
      let mut deleted = 0_usize;
      for ((key, val), before) in batch.iter().zip(watermark_raw_li) {
        if before.as_deref() != Some(val) {
          continue;
        }
        let fence = match self.backend.shard_fence(key) {
          Ok(fence) => fence,
          Err(err) => {
            let _ = gc_txn.rollback().await;
            return Err(err.into());
          }
        };
        if !fence_li
          .iter()
          .any(|existing| existing.shard == fence.shard)
        {
          fence_li.push(fence);
        }
        if let Err(err) = gc_txn.delete(key.to_vec()) {
          let _ = gc_txn.rollback().await;
          return Err(err.into());
        }
        deleted = deleted.saturating_add(1);
      }
      if deleted == 0 {
        let _ = gc_txn.rollback().await;
      } else {
        match gc_txn.commit(&fence_li, deadline).await {
          Ok(_) => {}
          Err(err) if is_cas_conflict(&err) => {
            attempt = attempt.saturating_add(1);
            if attempt >= SSI_GC_RETRY_MAX {
              return Err(err.into());
            }
            cas_backoff_wait(attempt, self.budget.effective_deadline())
              .await
              .map_err(|err| self.budget.backoff_error(err))?;
            continue;
          }
          Err(err) => return Err(err.into()),
        }
      }
      if !has_next_page {
        return Ok((deleted, None));
      }
      let Some((last_key, _)) = batch.iter().nth(batch.len() - 1) else {
        return Ok((deleted, None));
      };
      let next = next_key(last_key);
      if (!end.is_empty() && next.as_slice() >= end) || next <= cursor {
        return Ok((deleted, None));
      }
      return Ok((deleted, Some(next)));
    }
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

  /// Re-validates schema fences and predicate ranges right before `KvTxn::commit`.
  pub(in super::super) async fn validate_staged_fences(&mut self, start_ts: u64) -> Result<()> {
    self.validate_schema_fence_li().await?;
    if self.isolation.is_serializable()
      && let Some(state) = self.write.as_deref()
      && !state.range_epoch_li.is_empty()
    {
      validate_range_epochs(&self.backend, &state.range_epoch_li, start_ts, self.budget).await?;
    }
    Ok(())
  }
}
