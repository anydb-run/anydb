//! Distributed serializable validation, predicate range epochs and read-set locks.
//!
//! A serializable writer stages `Op::Lock` for every key it only read and
//! prewrites it with [`PessimisticAction::DoConstraintCheck`]. TiKV 9 otherwise
//! skips the version conflict check of a lock-only prewrite, which would let
//! two concurrent transactions commit a write skew.
//!
//! Predicate epochs live under the table's own `_s` domain ordered by scope and
//! key, so single-region table writes stay 1PC while range scans track only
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

use std::{borrow::Cow, cmp::Ordering, time::Instant, vec::IntoIter};

use anydb_base::{
  LeaseOwnerId, ScopeId, TimeoutBudget, cas_backoff_wait, next_key, tso_physical_ms,
};
use anydb_catalog::{
  FIRST_USER_PHYS_TABLE_ID, GcLease, NodeLease, commit_mutation_li_at, is_cas_conflict,
  node_lease_key,
};
use anydb_kv::{GetReq, KvClient, KvError, MutationEntry, ReadMode, ScanLockReq, ScanReq};
use anydb_kv_proto::kvrpcpb::{Op, PessimisticAction};
use anydb_tuple::KeyBuf;
use hipstr::LocalHipStr;
use ihash::HashSet;

use super::{
  SqlTxn,
  merge::PairLi,
  types::{ReadShape, SCAN_PAGE_MAX, SsiRange},
};

type KeyBoundPair<'a> = (Cow<'a, [u8]>, Cow<'a, [u8]>);
type EpochRow = (Vec<u8>, Vec<u8>);
use crate::{
  error::{Error, Result},
  scope::{
    decode_epoch, encode_epoch, scope_of, ssi_range_bounds, ssi_scope_range, ssi_table_range,
    ssi_write_key, table_of,
  },
};

/// Epoch keys examined and deleted per SSI cleanup batch.
const SSI_GC_PAGE: u32 = 256;

/// Maximum batch retries after one confirmed optimistic conflict.
const SSI_GC_RETRY_MAX: u32 = 16;

/// Request source label of SSI epoch cleanup commits.
const SSI_GC_SOURCE: &str = "internal_ssi_gc";
/// Request source label of snapshot registration proof checks.
const SSI_PROOF_SOURCE: &str = "internal_ssi_proof";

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
  /// Core that owns the registration entry.
  pub(super) core_id: u64,
  /// Unique registration entry identifier inside the core.
  pub(super) reg_id: u64,
  /// Hook removing the registration entry from the node board.
  pub(super) release: fn(u64, u64, u64),
}

impl Drop for SsiSnapshotProof {
  fn drop(&mut self) {
    (self.release)(self.node_id, self.core_id, self.reg_id);
  }
}

impl<B: KvClient> SqlTxn<B> {
  /// Tracks the predicate epoch interval `[begin, end)` of one table or scope.
  ///
  /// An empty `(begin, end)` pair covers the entire table or scope. The read
  /// set stores only the interval and the transaction snapshot timestamp;
  /// commit validates it by streaming both snapshots in key order, so no
  /// per-key epoch copy stays resident.
  pub async fn track_range_epoch(
    &mut self,
    phys_table_id: i64,
    scope_id: Option<ScopeId>,
    begin: &[u8],
    end: &[u8],
  ) -> Result<()> {
    self.guard()?;
    if !self.isolation.is_serializable() {
      return Ok(());
    }
    let (ssi_begin, ssi_end) = ssi_range_bounds(phys_table_id, scope_id, begin, end);
    if ssi_begin >= ssi_end {
      return Ok(());
    }
    insert_interval(&mut self.write().range_epoch_li, ssi_begin, ssi_end);
    Ok(())
  }

  /// Tracks the predicate epochs a serializable read depends on.
  ///
  /// The read shape is a typed flag so no layer has to guess it: a primary-key
  /// equality probe relies on the row keys it recorded in the read set, while a
  /// predicate candidate list has no bounded key range and tracks the whole
  /// table scope. A caller that passes [`ReadShape::Point`] therefore costs no
  /// extra coordination read and no extra prewrite lock.
  pub async fn track_read(
    &mut self,
    shape: ReadShape,
    phys_table_id: i64,
    scope_id: Option<ScopeId>,
  ) -> Result<()> {
    match shape {
      ReadShape::Point => {
        self.guard()?;
        Ok(())
      }
      ReadShape::Predicate => {
        self
          .track_range_epoch(phys_table_id, scope_id, &[], &[])
          .await?;
        Ok(())
      }
    }
  }

  /// Scans `[range.0, range.1)` and tracks the exact effective SSI predicate
  /// interval for `(target.0, target.1)`.
  pub async fn scan_scoped(
    &mut self,
    target: (i64, Option<ScopeId>),
    range: (&[u8], &[u8]),
    limit: u32,
    reverse: bool,
  ) -> Result<PairLi> {
    let (phys_table_id, scope_id) = target;
    let (begin, end) = range;
    let pair_li = self.scan_untracked(begin, end, limit, reverse).await?;
    if !end.is_empty() && begin >= end {
      return Ok(pair_li);
    }
    if self.isolation.is_serializable() {
      let (eff_begin, eff_end) = effective_scan_bounds(begin, end, limit, reverse, &pair_li);
      self
        .track_range_epoch(phys_table_id, scope_id, &eff_begin, &eff_end)
        .await?;
    }
    Ok(pair_li)
  }

  /// Scans one bounded page from each `[begin, end)` range and tracks every
  /// effective SSI interval actually consumed by the page.
  pub async fn scan_scoped_multi_page(
    &mut self,
    target: (i64, Option<ScopeId>),
    range_li: &[anydb_kv::ScanRange],
    limit: u32,
    byte_max: usize,
  ) -> Result<Vec<(PairLi, bool)>> {
    let (phys_table_id, scope_id) = target;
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
            .track_range_epoch(phys_table_id, scope_id, begin, &eff_end)
            .await?;
        } else {
          self
            .track_range_epoch(phys_table_id, scope_id, begin, end)
            .await?;
        }
      }
    }
    Ok(page_li)
  }

  /// Registers the predicate epochs a directly invoked scan depends on.
  ///
  /// `SqlTxn::scan*` callers may not own a `TableStore`, but the range prefix
  /// still encodes the physical table, so the router recovers the table and
  /// tracks only `[begin, end)`. When a caller already resolved the table scope
  /// (a `TableStore` or executor read) the speculative shape is skipped.
  pub(super) async fn track_scan_epoch(&mut self, begin: &[u8], end: &[u8]) -> Result<()> {
    if !self.isolation.is_serializable() {
      return Ok(());
    }
    let Some(table_id) = table_of(begin).or_else(|| table_of(end)) else {
      return Ok(());
    };
    if table_id < FIRST_USER_PHYS_TABLE_ID {
      return Ok(());
    }
    self.guard()?;
    let (unscoped_resolved, scoped_resolved) = self.table_scope_tracked(table_id);
    // Once a table has any unscoped tracking (Mode B), every subsequent direct
    // scan must keep registering its unscoped range even if a `0x04`-prefixed
    // handle earlier caused a candidate scoped interval to be registered too.
    if !scoped_resolved || unscoped_resolved {
      self.track_range_epoch(table_id, None, begin, end).await?;
    }
    if let Some(scope) = scope_of(begin).or_else(|| scope_of(end))
      && (scoped_resolved || !unscoped_resolved)
    {
      self
        .track_range_epoch(table_id, Some(scope), begin, end)
        .await?;
    }
    Ok(())
  }

  /// Reports `(unscoped_tracked, scoped_tracked)` for `phys_table_id`.
  fn table_scope_tracked(&self, phys_table_id: i64) -> (bool, bool) {
    let Some(state) = self.write_ref() else {
      return (false, false);
    };
    let unscoped = ssi_scope_range(phys_table_id, None).to_kv_bounds();
    let table_end = ssi_table_range(phys_table_id).to_kv_bounds().1;
    let has_unscoped = state
      .range_epoch_li
      .iter()
      .any(|(b, e)| b.as_slice() < unscoped.1.as_slice() && e.as_slice() > unscoped.0.as_slice());
    let has_scoped = state
      .range_epoch_li
      .iter()
      .any(|(b, e)| b.as_slice() < table_end.as_slice() && e.as_slice() > unscoped.1.as_slice());
    (has_unscoped, has_scoped)
  }

  /// Records that this transaction wrote one key of a table or scope.
  ///
  /// The epoch key preserves `(scope, domain, key)` ordering inside the table's
  /// `_s` prefix, so single-region writes stay 1PC and disjoint ranges never
  /// collide.
  pub fn note_table_write(
    &mut self,
    phys_table_id: i64,
    scope_id: Option<ScopeId>,
    row_key: &[u8],
  ) {
    if self.isolation.is_serializable() {
      let depth = self.depth;
      let key = ssi_write_key(phys_table_id, scope_id, row_key);
      self
        .write()
        .epoch_write_li
        .entry(KeyBuf::from_slice(&key))
        .or_insert(depth);
    }
  }

  /// Buffers a constraint-checked `Op::Lock` for every unprotected read key.
  pub(super) fn lock_read_set(&mut self, written_li: &HashSet<KeyBuf>) -> Result<()> {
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
    let primary = self
      .txn
      .state()
      .primary
      .clone()
      .or_else(|| read_li.first().map(|key| key.as_slice().to_vec()))
      .ok_or_else(|| Error::Serialization("read-set lock has no primary key"))?;
    let mutation_li: Vec<MutationEntry> = read_li
      .iter()
      .map(|key| {
        MutationEntry::lock(key.as_slice())
          .with_pessimistic_action(PessimisticAction::DoConstraintCheck)
      })
      .collect();
    self.txn.record_mutation_li(mutation_li, &primary)?;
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
      validate_range_epochs(
        &self.backend,
        &state.range_epoch_li,
        start_ts,
        self.budget,
        &self.request_source,
      )
      .await?;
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
    let ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(ts);
    let keyspace_id = self.backend.keyspace().id().get();
    let raw_li = self
      .backend
      .get(GetReq {
        key_li: vec![
          node_lease_key(proof.node_id),
          GcLease::node_generation_key(proof.node_id),
          GcLease::ssi_safe_point_key(keyspace_id),
        ],
        ts,
        mode: ReadMode::Leader,
        budget: self.budget,
        now: Instant::now(),
        request_source: self
          .request_source
          .clone()
          .or_else(|| Some(LocalHipStr::from(SSI_PROOF_SOURCE))),
      })
      .await?
      .into_iter();
    let mut raw_li = raw_li;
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
    let key_li: Vec<&[u8]> = state
      .read_key_li
      .iter()
      .map(KeyBuf::as_slice)
      .filter(|key| {
        !state.overlay.contains_key(*key)
          && !state.epoch_write_li.contains_key(*key)
          && !state.lock_mode.contains_key(*key)
          && !self.txn.state().is_flushed_key(key)
      })
      .collect();
    if key_li.is_empty() {
      return Ok(false);
    }
    let key_li: Vec<Vec<u8>> = key_li.into_iter().map(<[u8]>::to_vec).collect();
    match self
      .snapshot_batch_get(&key_li, start_ts, ReadMode::RcCheckTs)
      .await
    {
      Ok(_) => Ok(false),
      Err(Error::Kv(KvError::Conflict | KvError::KeyLocked(_))) => Ok(true),
      Err(err) => Err(err),
    }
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
    let mut mutation_li = Vec::with_capacity(key_li.len());
    for key in &key_li {
      mutation_li.push(
        MutationEntry::put(key, &token)
          .with_pessimistic_action(PessimisticAction::DoConstraintCheck),
      );
    }
    let primary = self
      .txn
      .state()
      .primary
      .clone()
      .or_else(|| key_li.first().cloned())
      .ok_or_else(|| Error::Serialization("epoch write has no primary key"))?;
    self.txn.record_mutation_li(mutation_li, &primary)?;
    Ok(())
  }

  /// Reclaims historical `_s` predicate-epoch keys of one table or scope in
  /// batches below the serializable safety watermark.
  ///
  /// `safe_watermark_ts` is the fixed deletion bound a GC round proved before
  /// it started scanning node leases; `None` means no proof was obtained and
  /// nothing is deleted. An epoch key is historical only when its value at that
  /// watermark equals its latest committed value: its last update committed
  /// before every active serializable snapshot, so removing it can never hide
  /// a later write from an in-flight transaction. Keys created or changed
  /// after the watermark stay intact. Returns the number of deleted epoch keys.
  pub async fn gc_ssi_epoch(
    &self,
    phys_table_id: i64,
    scope_id: Option<ScopeId>,
    safe_watermark_ts: Option<u64>,
  ) -> Result<usize> {
    let (begin, end) = match scope_id {
      Some(scope) => ssi_scope_range(phys_table_id, Some(scope)).to_kv_bounds(),
      None => ssi_table_range(phys_table_id).to_kv_bounds(),
    };
    let mut cursor = begin;
    let mut deleted = 0_usize;
    loop {
      let (page_deleted, next) = self
        .gc_ssi_epoch_page_at(
          &end,
          cursor,
          safe_watermark_ts,
        )
        .await?;
      deleted += page_deleted;
      let Some(next) = next else {
        break;
      };
      cursor = next;
    }
    Ok(deleted)
  }

  /// Reclaims at most one page of historical epoch keys and returns the
  /// deleted count with the cursor of the next page, or `None` at range end.
  ///
  /// The scheduler calls this once per budgeted page so one infra tick never
  /// deletes an unbounded number of epoch keys.
  pub async fn gc_ssi_epoch_page(
    &self,
    phys_table_id: i64,
    scope_id: Option<ScopeId>,
    safe_watermark_ts: Option<u64>,
    cursor: &[u8],
  ) -> Result<(usize, Option<Vec<u8>>)> {
    let (begin, end) = match scope_id {
      Some(scope) => ssi_scope_range(phys_table_id, Some(scope)).to_kv_bounds(),
      None => ssi_table_range(phys_table_id).to_kv_bounds(),
    };
    let start = if cursor.is_empty() { begin } else { cursor.to_vec() };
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
    let source = self
      .request_source
      .clone()
      .unwrap_or_else(|| LocalHipStr::from(SSI_GC_SOURCE));
    let mut attempt = 0_u32;
    loop {
      self.budget.check(Instant::now())?;
      // A retry is a new transaction: it must not reuse a failed `start_ts`,
      // whose rollback records can turn every key into a permanent conflict.
      let start_ts = self.backend.tso().await?;
      let watermark_ts = safe_watermark_ts.min(start_ts);
      let pair_li = self
        .backend
        .scan(ScanReq {
          begin: cursor.clone(),
          end: end.to_vec(),
          limit: SSI_GC_PAGE,
          ts: start_ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: source.clone(),
          budget: self.budget,
          now: Instant::now(),
        })
        .await?;
      let full_page = pair_li.len() == SSI_GC_PAGE as usize;
      let last_key = pair_li.last().map(|(key, _)| key.clone());
      if pair_li.is_empty() {
        return Ok((0, None));
      }
      let key_li: Vec<Vec<u8>> = pair_li.iter().map(|(key, _)| key.clone()).collect();
      let watermark_raw_li = self
        .snapshot_batch_get(&key_li, watermark_ts, ReadMode::Leader)
        .await?;
      // Re-filter against the fixed safe watermark after every conflict so a
      // key updated since the previous scan can never enter the delete batch.
      let historical_li: Vec<Vec<u8>> = pair_li
        .iter()
        .zip(watermark_raw_li)
        .filter(|((_, latest), before)| before.as_deref() == Some(latest.as_slice()))
        .map(|((key, _), _)| key.clone())
        .collect();
      let deleted = if historical_li.is_empty() {
        0
      } else {
        let Some(primary) = historical_li.first().cloned() else {
          return Ok((0, None));
        };
        let mutation_li: Vec<MutationEntry> = historical_li
          .iter()
          .map(|key| MutationEntry::delete(key))
          .collect();
        match commit_mutation_li_at(
          &self.backend,
          start_ts,
          mutation_li,
          &primary,
          self.budget,
          SSI_GC_SOURCE,
        )
        .await
        {
          Ok(_) => historical_li.len(),
          Err(err) if is_cas_conflict(&err) => {
            attempt = attempt.saturating_add(1);
            if attempt >= SSI_GC_RETRY_MAX {
              return Err(err.into());
            }
            cas_backoff_wait(attempt, self.budget).await?;
            continue;
          }
          Err(err) => return Err(err.into()),
        }
      };
      if !full_page {
        return Ok((deleted, None));
      }
      let Some(last_key) = last_key else {
        return Ok((deleted, None));
      };
      let next = next_key(&last_key);
      if (!end.is_empty() && next.as_slice() >= end) || next <= cursor {
        return Ok((deleted, None));
      }
      return Ok((deleted, Some(next)));
    }
  }
}

/// Checks every tracked SSI interval for live locks and compares the original
/// snapshot with the validation snapshot in key order.
pub(super) async fn validate_range_epochs<B: KvClient>(
  backend: &B,
  range_epoch_li: &[SsiRange],
  start_ts: u64,
  budget: TimeoutBudget,
  request_source: &Option<LocalHipStr<'static>>,
) -> Result<()> {
  if range_epoch_li.is_empty() {
    return Ok(());
  }
  for (begin, end) in range_epoch_li {
    check_range_locks(backend, begin, end, start_ts, budget, request_source).await?;
  }
  let latest_ts = backend.tso().await?;
  let compare = SnapshotCompare {
    backend,
    start_ts,
    latest_ts,
    budget,
    source: request_source
      .clone()
      .unwrap_or_else(|| LocalHipStr::from("internal_sql")),
  };
  for (begin, end) in range_epoch_li {
    compare.validate(begin, end).await?;
  }
  Ok(())
}

/// Validation view of one stored range interval across two snapshots.
struct SnapshotCompare<'a, B: KvClient> {
  backend: &'a B,
  start_ts: u64,
  latest_ts: u64,
  budget: TimeoutBudget,
  source: LocalHipStr<'static>,
}

impl<B: KvClient> SnapshotCompare<'_, B> {
  /// Streams the original and validation snapshots of one interval in key order.
  ///
  /// Keys visible only in the original snapshot were reclaimed historical
  /// epochs and are ignored. Keys visible only in the validation snapshot or
  /// carrying a different epoch token changed the predicate range.
  async fn validate(&self, begin: &[u8], end: &[u8]) -> Result<()> {
    let mut old_scan = PageScan::new(
      self.backend,
      begin,
      end,
      self.start_ts,
      self.budget,
      self.source.clone(),
    );
    let mut new_scan = PageScan::new(
      self.backend,
      begin,
      end,
      self.latest_ts,
      self.budget,
      self.source.clone(),
    );
    let mut old_row = next_epoch_row(&mut old_scan).await?;
    let mut new_row = next_epoch_row(&mut new_scan).await?;
    loop {
      match (&old_row, &new_row) {
        (None, None) => return Ok(()),
        (Some(_), None) => old_row = next_epoch_row(&mut old_scan).await?,
        (None, Some(_)) => return Err(Error::Serialization("predicate range changed")),
        (Some((old_key, old_epoch)), Some((new_key, new_epoch))) => match old_key.cmp(new_key) {
          Ordering::Less => old_row = next_epoch_row(&mut old_scan).await?,
          Ordering::Greater => return Err(Error::Serialization("predicate range changed")),
          Ordering::Equal => {
            if old_epoch != new_epoch {
              return Err(Error::Serialization("predicate range changed"));
            }
            old_row = next_epoch_row(&mut old_scan).await?;
            new_row = next_epoch_row(&mut new_scan).await?;
          }
        },
      }
    }
  }
}

/// Reads and decodes one epoch row from a paged snapshot cursor.
async fn next_epoch_row<B: KvClient>(scan: &mut PageScan<'_, B>) -> Result<Option<(Vec<u8>, u64)>> {
  let Some((key, raw)) = scan.next().await? else {
    return Ok(None);
  };
  Ok(Some((key, decode_epoch(Some(&raw))?)))
}

/// Paged key-ordered scan over one `[begin, end)` interval at one snapshot.
///
/// Only one storage page is resident at a time, so validation memory stays
/// bounded by the page limit instead of the number of epoch keys.
struct PageScan<'a, B: KvClient> {
  backend: &'a B,
  end: Vec<u8>,
  ts: u64,
  budget: TimeoutBudget,
  source: LocalHipStr<'static>,
  cursor: Vec<u8>,
  page: IntoIter<EpochRow>,
  done: bool,
}

impl<'a, B: KvClient> PageScan<'a, B> {
  fn new(
    backend: &'a B,
    begin: &[u8],
    end: &[u8],
    ts: u64,
    budget: TimeoutBudget,
    source: LocalHipStr<'static>,
  ) -> Self {
    Self {
      backend,
      end: end.to_vec(),
      ts,
      budget,
      source,
      cursor: begin.to_vec(),
      page: Vec::new().into_iter(),
      done: false,
    }
  }

  async fn next(&mut self) -> Result<Option<EpochRow>> {
    loop {
      if let Some(row) = self.page.next() {
        return Ok(Some(row));
      }
      if self.done {
        return Ok(None);
      }
      // Drop the exhausted page buffer before requesting the next page.
      self.page = Vec::new().into_iter();
      let page = self
        .backend
        .scan(ScanReq {
          begin: self.cursor.clone(),
          end: self.end.clone(),
          limit: SCAN_PAGE_MAX,
          ts: self.ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: false,
          request_source: self.source.clone(),
          budget: self.budget,
          now: Instant::now(),
        })
        .await?;
      if page.is_empty() {
        self.done = true;
        return Ok(None);
      }
      let full_page = page.len() == SCAN_PAGE_MAX as usize;
      if full_page
        && let Some((last, _)) = page.last()
        && let next = next_key(last)
        && next > self.cursor
        && (self.end.is_empty() || next.as_slice() < self.end.as_slice())
      {
        self.cursor = next;
      } else {
        self.done = true;
      }
      self.page = page.into_iter();
    }
  }
}

/// Scans live locks inside `[begin, end)` to detect concurrent prewrite intents.
async fn check_range_locks<B: KvClient>(
  backend: &B,
  begin: &[u8],
  end: &[u8],
  start_ts: u64,
  budget: TimeoutBudget,
  request_source: &Option<LocalHipStr<'static>>,
) -> Result<()> {
  let mut cursor = begin.to_vec();
  loop {
    let resp = match backend
      .scan_lock(ScanLockReq {
        start: cursor,
        end: end.to_vec(),
        max_version: u64::MAX,
        limit: SCAN_PAGE_MAX,
        max_byte: 0,
        budget,
        now: Instant::now(),
        request_source: request_source.clone(),
      })
      .await
    {
      Ok(resp) => resp,
      Err(err) => return Err(Error::from(err)),
    };
    for lock in &resp.lock_li {
      if lock.lock_ts == start_ts {
        continue;
      }
      if lock.lock_type == Op::SharedLock as i32 && lock.shared_lock_li.is_empty() {
        continue;
      }
      // `min_commit_ts` on an async-commit lock is only a lower bound; the
      // writer could resolve a `commit_ts > latest_ts` before cleanup, so any
      // pending async-commit lock inside the scanned predicate interval conflicts.
      let _logical = backend.keyspace().strip_key(&lock.key)?;
      return Err(Error::Serialization("predicate range locked"));
    }
    let Some(next_start) = resp.next_start else {
      break;
    };
    if !end.is_empty() && next_start.as_slice() >= end {
      break;
    }
    cursor = next_start;
  }
  Ok(())
}

/// Inserts `[begin, end)` and coalesces overlapping or adjacent intervals.
fn insert_interval(existing: &mut Vec<SsiRange>, begin: Vec<u8>, end: Vec<u8>) {
  if begin >= end {
    return;
  }
  existing.push((begin, end));
  existing.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
  let mut write_idx = 0_usize;
  for idx in 1..existing.len() {
    if existing[idx].0 <= existing[write_idx].1 {
      if existing[idx].1 > existing[write_idx].1 {
        existing[write_idx].1 = existing[idx].1.clone();
      }
    } else {
      write_idx += 1;
      if write_idx != idx {
        existing.swap(write_idx, idx);
      }
    }
  }
  existing.truncate(write_idx + 1);
}

/// Tightens `[begin, end)` to the exact key span covered by a limit-bounded scan.
pub(super) fn effective_scan_bounds<'a>(
  begin: &'a [u8],
  end: &'a [u8],
  limit: u32,
  reverse: bool,
  pair_li: &[SsiRange],
) -> KeyBoundPair<'a> {
  if limit == 0 || pair_li.len() < limit as usize {
    return (Cow::Borrowed(begin), Cow::Borrowed(end));
  }
  let Some((last_key, _)) = pair_li.last() else {
    return (Cow::Borrowed(begin), Cow::Borrowed(end));
  };
  if reverse {
    let eff_begin = if last_key.as_slice() > begin {
      Cow::Owned(last_key.clone())
    } else {
      Cow::Borrowed(begin)
    };
    (eff_begin, Cow::Borrowed(end))
  } else {
    let next = next_key(last_key);
    let eff_end = if end.is_empty() || next.as_slice() < end {
      Cow::Owned(next)
    } else {
      Cow::Borrowed(end)
    };
    (Cow::Borrowed(begin), eff_end)
  }
}
