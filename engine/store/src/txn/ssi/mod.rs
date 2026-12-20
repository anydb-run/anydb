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

mod validate;

use std::time::Instant;

use anydb_base::{LeaseOwnerId, ScopeId, cas_backoff_wait, next_key, tso_physical_ms};
use anydb_catalog::{
  FIRST_USER_PHYS_TABLE_ID, GcLease, NodeLease, commit_mutation_li_at, is_cas_conflict,
  node_lease_key,
};
use anydb_kv::{GetReq, KvClient, KvError, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::PessimisticAction;
use anydb_tuple::KeyBuf;
use hipstr::LocalHipStr;
use ihash::HashSet;

use self::validate::insert_interval;
pub(super) use self::validate::{effective_scan_bounds, validate_range_epochs};
use super::{
  SqlTxn,
  merge::PairLi,
  types::{ReadShape, ScanScope, SsiRange},
};
use crate::{
  error::{Error, Result},
  scope::{
    encode_epoch, is_within_scope_bounds, is_within_table_bounds, overlaps_user_table_space,
    ssi_full_table_interval_li, ssi_range_interval_li, ssi_scope_range, ssi_table_range,
    ssi_write_key,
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
  /// An empty `(begin, end)` pair covers the entire table or scope. Ranges
  /// spanning `_i`, `_r` or raw key space are decomposed into disjoint epoch
  /// intervals so every writable key inside `[begin, end)` is covered.
  pub async fn track_range_epoch(
    &mut self,
    phys_table_id: i64,
    scope_id: Option<ScopeId>,
    begin: &[u8],
    end: &[u8],
  ) -> Result<()> {
    self.guard()?;
    if scope_id == Some(ScopeId(0)) {
      return Err(Error::Unsupported("Mode A scope id must be non-zero"));
    }
    if !self.isolation.is_serializable() {
      return Ok(());
    }
    let interval_li = ssi_range_interval_li(phys_table_id, scope_id, begin, end);
    if interval_li.is_empty() {
      return Ok(());
    }
    let range_epoch_li = &mut self.write().range_epoch_li;
    for (ssi_begin, ssi_end) in interval_li {
      insert_interval(range_epoch_li, ssi_begin, ssi_end);
    }
    Ok(())
  }

  /// Tracks the predicate epoch intervals covering `[begin, end)` across an
  /// entire physical table (both unscoped Mode B and all intersecting Mode A
  /// scopes).
  pub async fn track_full_table_range_epoch(
    &mut self,
    phys_table_id: i64,
    begin: &[u8],
    end: &[u8],
  ) -> Result<()> {
    self.guard()?;
    if phys_table_id < FIRST_USER_PHYS_TABLE_ID {
      return Err(Error::Unsupported(
        "physical table id must be at least 1024",
      ));
    }
    if !self.isolation.is_serializable() {
      return Ok(());
    }
    let interval_li = ssi_full_table_interval_li(phys_table_id, begin, end);
    if interval_li.is_empty() {
      return Ok(());
    }
    let range_epoch_li = &mut self.write().range_epoch_li;
    for (ssi_begin, ssi_end) in interval_li {
      insert_interval(range_epoch_li, ssi_begin, ssi_end);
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
      ScanScope::Table {
        phys_table_id,
        scope_id,
      } => {
        if phys_table_id < FIRST_USER_PHYS_TABLE_ID {
          return Err(Error::Unsupported(
            "physical table id must be at least 1024",
          ));
        }
        if scope_id == Some(ScopeId(0)) {
          return Err(Error::Unsupported("Mode A scope id must be non-zero"));
        }
        if self.isolation.is_serializable() {
          if !is_within_table_bounds(phys_table_id, begin, end) {
            return Err(Error::Unsupported(
              "serializable table scan escapes physical table bounds",
            ));
          }
          if let Some(tenant) = scope_id
            && !is_within_scope_bounds(phys_table_id, tenant, begin, end)
          {
            return Err(Error::Unsupported(
              "serializable scoped scan escapes tenant scope bounds",
            ));
          }
        }
      }
      ScanScope::FullTable { phys_table_id } => {
        if phys_table_id < FIRST_USER_PHYS_TABLE_ID {
          return Err(Error::Unsupported(
            "physical table id must be at least 1024",
          ));
        }
        if self.isolation.is_serializable() && !is_within_table_bounds(phys_table_id, begin, end) {
          return Err(Error::Unsupported(
            "serializable full-table scan escapes physical table bounds",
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
        ScanScope::Table {
          phys_table_id,
          scope_id,
        } => {
          self
            .track_range_epoch(phys_table_id, scope_id, &eff_begin, &eff_end)
            .await?;
        }
        ScanScope::FullTable { phys_table_id } => {
          self
            .track_full_table_range_epoch(phys_table_id, &eff_begin, &eff_end)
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
    target: (i64, Option<ScopeId>),
    range: (&[u8], &[u8]),
    limit: u32,
    reverse: bool,
  ) -> Result<PairLi> {
    self
      .scan_in_scope(
        ScanScope::Table {
          phys_table_id: target.0,
          scope_id: target.1,
        },
        range,
        limit,
        reverse,
      )
      .await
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
    self.guard()?;
    let (phys_table_id, scope_id) = target;
    let scope = ScanScope::Table {
      phys_table_id,
      scope_id,
    };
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

