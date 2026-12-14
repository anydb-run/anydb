//! Distributed serializable validation, predicate epochs and read-set locks.
//!
//! A serializable writer stages `Op::Lock` for every key it only read and
//! prewrites it with [`PessimisticAction::DoConstraintCheck`]. TiKV 9 otherwise
//! skips the version conflict check of a lock-only prewrite, which would let
//! two concurrent transactions commit a write skew. Epoch buckets are read and
//! written in one batched round as well, so predicate validation never fans out
//! into per-key RPCs.
//!
//! The table-level epoch is split into [`SSI_EPOCH_BUCKET_CNT`] buckets keyed
//! by the hash of the written primary key: a writer bumps one bucket, while a
//! predicate scan validates the buckets of the table scope it actually read.
//! Writers of disjoint rows therefore never contend on one table-wide key,
//! yet an unseen write always lands in a bucket the scan validated.
//!
//! A primary-key equality probe needs no epoch at all: `get`, `batch_get` and
//! their locking variants record every probed row key in the read set, and
//! commit locks and re-validates exactly those keys, so a phantom row can only
//! appear in a key the probe already covers. [`SqlTxn::track_read`] makes that
//! read shape explicit instead of letting a layer infer it from key bytes.
//!
//! Every validation read stays at the transaction `start_ts`: the read uses
//! [`ReadMode::RcCheckTs`], which turns a newer commit of any key into a write
//! conflict without allocating another PD timestamp. The simulator implements
//! the same protocol check over its version and lock tables.

use anydb_base::ScopeId;
use anydb_catalog::FIRST_USER_PHYS_TABLE_ID;
use anydb_kv::{KvClient, KvError, MutationEntry, ReadMode};
use anydb_kv_proto::kvrpcpb::PessimisticAction;
use anydb_tuple::KeyBuf;
use ihash::HashSet;

use super::{SqlTxn, types::ReadShape};
use crate::{
  error::{Error, Result},
  scope::{
    SSI_EPOCH_BUCKET_CNT, decode_epoch, scope_of, ssi_epoch_bucket, ssi_epoch_bucket_key,
    ssi_epoch_bucket_key_li, ssi_epoch_key, table_of,
  },
};

impl<B: KvClient> SqlTxn<B> {
  /// Reads the predicate epochs of one table or scope at the snapshot.
  ///
  /// A predicate scan calls this before returning rows; commit asserts every
  /// bucket stayed at its snapshot generation, which is what makes a phantom
  /// write visible. A second call for the same scope reuses the recorded
  /// generations instead of issuing another point read. The returned value is
  /// the generation of bucket zero, the table-level row a drop removes.
  pub async fn track_epoch(
    &mut self,
    phys_table_id: i64,
    scope_id: Option<ScopeId>,
  ) -> Result<u64> {
    self.guard()?;
    if !self.isolation.is_serializable() {
      return Ok(0);
    }
    let primary = ssi_epoch_key(phys_table_id, scope_id);
    if !self.epoch_is_exact(phys_table_id, scope_id) {
      let mut key_li = Vec::with_capacity(usize::from(SSI_EPOCH_BUCKET_CNT));
      self.push_missing_epoch_li(&mut key_li, phys_table_id, scope_id);
      self.read_epoch_li(key_li).await?;
      self.mark_epoch_exact(phys_table_id, scope_id);
    }
    Ok(
      self
        .write_ref()
        .and_then(|state| state.epoch_read_li.get(primary.as_slice()))
        .copied()
        .unwrap_or(0),
    )
  }

  /// Tracks the predicate epochs a serializable read depends on.
  ///
  /// The read shape is a typed flag so no layer has to guess it: a primary-key
  /// equality probe relies on the row keys it recorded in the read set, while a
  /// range or secondary-index predicate tracks the epoch buckets of the table
  /// scope. A caller that passes [`ReadShape::Point`] therefore costs no extra
  /// coordination read and no extra prewrite lock.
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
        self.track_epoch(phys_table_id, scope_id).await?;
        Ok(())
      }
    }
  }

  /// Registers the predicate epochs a directly invoked scan depends on.
  ///
  /// `SqlTxn::scan*` callers may not own a `TableStore`, but the range prefix
  /// still encodes the physical table, so the router can recover the fence and
  /// track it once per table. When a caller already resolved the table scope
  /// (a `TableStore` or executor read) the speculative scope is skipped: the
  /// resolved bucket set is the only one a writer of this table can ever bump,
  /// so registering the other shape would read and lock buckets no write can
  /// reach. Only an unresolved table registers both candidates, because an
  /// unsigned Mode B primary key encodes as the same `[0x04, u64_be]` datum as
  /// a Mode A scope and the router cannot tell them apart.
  pub(super) async fn track_scan_epoch(&mut self, begin: &[u8], end: &[u8]) -> Result<()> {
    if !self.isolation.is_serializable() {
      return Ok(());
    }
    let Some(table_id) = table_of(begin).or_else(|| table_of(end)) else {
      return Ok(());
    };
    // Only user tables carry an SSI epoch; system and catalog ranges are
    // fenced by their owning transaction instead.
    if table_id < FIRST_USER_PHYS_TABLE_ID {
      return Ok(());
    }
    self.guard()?;
    let mut key_li = Vec::with_capacity(usize::from(SSI_EPOCH_BUCKET_CNT));
    let mut exact_li: Vec<(i64, Option<u64>)> = Vec::with_capacity(2);
    let scoped = self.table_is_scoped(table_id);
    let unscoped_resolved = self.epoch_is_exact(table_id, None);
    // A resolved scope proves every writer of this table hashes into a scoped
    // bucket set, and an unscoped resolution proves the suffix that looks like
    // a scope datum is really a handle. Either resolution is authoritative, so
    // the shape it rules out never enters the read set.
    if !scoped && !unscoped_resolved {
      self.push_missing_epoch_li(&mut key_li, table_id, None);
      exact_li.push((table_id, None));
    }
    if let Some(scope) = scope_of(begin).or_else(|| scope_of(end))
      && !self.epoch_is_exact(table_id, Some(scope))
      && (scoped || !unscoped_resolved)
    {
      self.push_missing_epoch_li(&mut key_li, table_id, Some(scope));
      exact_li.push((table_id, Some(scope.get())));
    }
    self.read_epoch_li(key_li).await?;
    self.mark_epoch_exact_li(exact_li);
    Ok(())
  }

  /// Appends every epoch bucket of one table or scope not yet read.
  ///
  /// The exact marker answers the common repeated-call case in O(1); otherwise
  /// only the buckets absent from the read set are materialized.
  fn push_missing_epoch_li(
    &self,
    key_li: &mut Vec<Vec<u8>>,
    phys_table_id: i64,
    scope_id: Option<ScopeId>,
  ) {
    if self.epoch_is_exact(phys_table_id, scope_id) {
      return;
    }
    for key in ssi_epoch_bucket_key_li(phys_table_id, scope_id) {
      let known = self
        .write_ref()
        .is_some_and(|state| state.epoch_read_li.contains_key(key.as_slice()));
      if !known {
        key_li.push(key);
      }
    }
  }

  /// Reads one batch of epoch buckets into the serializable read set.
  async fn read_epoch_li(&mut self, key_li: Vec<Vec<u8>>) -> Result<()> {
    if key_li.is_empty() {
      return Ok(());
    }
    let raw_li = self.txn.batch_get(&key_li).await.map_err(Error::from);
    let raw_li = self.settle(raw_li)?;
    let mut epoch_li = Vec::with_capacity(key_li.len());
    for raw in &raw_li {
      epoch_li.push(decode_epoch(raw.as_deref())?);
    }
    let state = self.write();
    for (key, epoch) in key_li.into_iter().zip(epoch_li) {
      state.epoch_read_li.insert(KeyBuf::from_slice(&key), epoch);
    }
    Ok(())
  }

  /// Whether the complete bucket set of one table or scope was read.
  fn epoch_is_exact(&self, phys_table_id: i64, scope_id: Option<ScopeId>) -> bool {
    self.write_ref().is_some_and(|state| {
      state
        .epoch_exact_li
        .contains(&(phys_table_id, scope_pack(scope_id)))
    })
  }

  /// Whether some resolved scope proves the table is scope partitioned.
  fn table_is_scoped(&self, phys_table_id: i64) -> bool {
    self.write_ref().is_some_and(|state| {
      state
        .epoch_exact_li
        .iter()
        .any(|(table_id, scope)| *table_id == phys_table_id && scope.is_some())
    })
  }

  /// Marks one or more complete bucket sets as read.
  fn mark_epoch_exact_li(&mut self, exact_li: Vec<(i64, Option<u64>)>) {
    if exact_li.is_empty() {
      return;
    }
    let state = self.write();
    for (phys_table_id, scope) in exact_li {
      state.epoch_exact_li.insert((phys_table_id, scope));
    }
  }

  /// Marks one complete bucket set as read.
  fn mark_epoch_exact(&mut self, phys_table_id: i64, scope_id: Option<ScopeId>) {
    self.mark_epoch_exact_li(vec![(phys_table_id, scope_pack(scope_id))]);
  }

  /// Records that this transaction wrote one row of a table or scope.
  ///
  /// The bucket is derived from the primary row key through the same constant
  /// as the scan set, so disjoint writers bump different epoch buckets instead
  /// of serializing on one table-wide key. Commit bumps the bucket in the same
  /// TiKV transaction, so two concurrent predicate writers of the same bucket
  /// collide deterministically.
  pub fn note_table_write(
    &mut self,
    phys_table_id: i64,
    scope_id: Option<ScopeId>,
    row_key: &[u8],
  ) {
    if self.isolation.is_serializable() {
      let depth = self.depth;
      let key = ssi_epoch_bucket_key(phys_table_id, scope_id, ssi_epoch_bucket(row_key));
      self
        .write()
        .epoch_write_li
        .entry(KeyBuf::from_slice(&key))
        .or_insert(depth);
    }
  }

  /// Buffers a constraint-checked `Op::Lock` for every unprotected read key.
  ///
  /// The set is exactly the keys this transaction validated: the row keys it
  /// probed plus the epoch buckets of the scopes it tracked. Buckets outside a
  /// resolved scope are never part of the read set, so a scan never prewrites
  /// an epoch row its table cannot write. Keys already holding a pessimistic
  /// lock need no second mutation: the live lock already excludes conflicting
  /// writers until commit, and re-encoding a shared-locked key as `Op::Lock`
  /// would make TiKV 9 reject the prewrite.
  pub(super) fn lock_read_set(&mut self, written_li: &HashSet<KeyBuf>) -> Result<()> {
    let Some(state) = self.write_ref() else {
      return Ok(());
    };
    let mut read_li: Vec<KeyBuf> = state
      .read_key_li
      .iter()
      .chain(state.epoch_read_li.keys())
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
  ///
  /// Both sets share one conflict probe at `start_ts`, so a wide read set
  /// costs one round trip and no extra PD timestamp. Keys this transaction
  /// writes or already locks are protected by the commit itself and stay out
  /// of the probe.
  pub(super) async fn validate_ssi(&self, start_ts: u64) -> Result<()> {
    if self.read_conflict(start_ts).await? {
      return Err(Error::Serialization("read set changed"));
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
      .chain(state.epoch_read_li.keys())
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
    // `RcCheckTs` on the pinned snapshot reports any newer commit of a key as a
    // conflict, which is exactly the point-get SSI probe. The simulator
    // implements the same protocol check over its version table, so no feature
    // gate is needed here.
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

  /// Epoch bucket keys the serializable read set currently protects.
  pub fn epoch_read_key_li(&self) -> impl Iterator<Item = &[u8]> {
    self
      .write_ref()
      .into_iter()
      .flat_map(|state| state.epoch_read_li.keys().map(KeyBuf::as_slice))
  }

  /// Epoch bucket keys this transaction will bump at commit.
  pub fn epoch_write_key_li(&self) -> impl Iterator<Item = &[u8]> {
    self
      .write_ref()
      .into_iter()
      .flat_map(|state| state.epoch_write_li.keys().map(KeyBuf::as_slice))
  }

  /// Bumps every epoch row a serializable writer touched.
  ///
  /// The epoch rows are read at the transaction snapshot: validation already
  /// rejected any newer commit, and the constraint-checked prewrite makes a
  /// concurrent bump collide, so no extra PD timestamp is needed to read the
  /// current value. The prewrite carries `DoConstraintCheck` so a concurrent
  /// predicate writer cannot silently skip the version conflict.
  pub(super) async fn stage_ssi_write(&mut self) -> Result<()> {
    let Some(state) = self.write_ref() else {
      return Ok(());
    };
    if state.epoch_write_li.is_empty() {
      return Ok(());
    }
    let key_li: Vec<Vec<u8>> = state
      .epoch_write_li
      .keys()
      .map(|key| key.to_vec())
      .collect();
    let raw_li = self
      .snapshot_batch_get(&key_li, self.start_ts(), ReadMode::Leader)
      .await?;
    let mut mutation_li = Vec::with_capacity(key_li.len());
    for (key, raw) in key_li.iter().zip(raw_li) {
      let next = decode_epoch(raw.as_deref())?.saturating_add(1);
      mutation_li.push(
        MutationEntry::put(key, &next.to_be_bytes())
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
}

/// Packs an optional scope into the exact-marker key space.
#[inline]
fn scope_pack(scope_id: Option<ScopeId>) -> Option<u64> {
  scope_id.map(ScopeId::get)
}
