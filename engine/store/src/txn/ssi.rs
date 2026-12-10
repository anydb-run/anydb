//! Distributed serializable validation, predicate epochs and read-set locks.
//!
//! A serializable writer stages `Op::Lock` for every key it only read and
//! prewrites it with [`PessimisticAction::DoConstraintCheck`]. TiKV 9 otherwise
//! skips the version conflict check of a lock-only prewrite, which would let
//! two concurrent transactions commit a write skew. Epoch rows are read and
//! written in one batched round as well, so predicate validation never fans out
//! into per-key RPCs.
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

use super::SqlTxn;
use crate::{
  error::{Error, Result},
  scope::{decode_epoch, scope_of, ssi_epoch_key, table_of},
};

impl<B: KvClient> SqlTxn<B> {
  /// Reads the SSI epoch row of one table or scope at the snapshot.
  ///
  /// A predicate scan calls this before returning rows; commit asserts the
  /// epoch did not advance, which is what makes a phantom write visible. A
  /// scan of the same table or scope reuses the recorded value instead of
  /// issuing another point read.
  pub async fn track_epoch(
    &mut self,
    phys_table_id: i64,
    scope_id: Option<ScopeId>,
  ) -> Result<u64> {
    self.guard()?;
    if !self.isolation.is_serializable() {
      return Ok(0);
    }
    let key = ssi_epoch_key(phys_table_id, scope_id);
    if let Some(epoch) = self
      .write_ref()
      .and_then(|state| state.epoch_read_li.get(key.as_slice()))
    {
      return Ok(*epoch);
    }
    let raw = self.txn.get(&key).await.map_err(Error::from);
    let raw = self.settle(raw)?;
    let epoch = decode_epoch(raw.as_deref())?;
    self
      .write()
      .epoch_read_li
      .insert(KeyBuf::from_slice(&key), epoch);
    Ok(epoch)
  }

  /// Registers the predicate epoch a directly invoked scan depends on.
  ///
  /// `SqlTxn::scan*` callers may not own a `TableStore`, but the range prefix
  /// still encodes the physical table, so the router can recover the fence and
  /// track it once per table. A scope-shaped suffix is only a candidate: an
  /// unsigned Mode B primary key encodes as the same `[0x04, u64_be]` datum as
  /// a Mode A scope, so both the unscoped and the scoped epoch are registered.
  /// The extra read is cheap and keeps a phantom write visible when the suffix
  /// was really a handle.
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
    let mut key_li: Vec<Vec<u8>> = Vec::with_capacity(2);
    let known = |key: &[u8]| {
      self
        .write_ref()
        .is_some_and(|state| state.epoch_read_li.contains_key(key))
    };
    let unscoped = ssi_epoch_key(table_id, None);
    if !known(unscoped.as_slice()) {
      key_li.push(unscoped);
    }
    if let Some(scope) = scope_of(begin).or_else(|| scope_of(end)) {
      let scoped = ssi_epoch_key(table_id, Some(scope));
      if !known(scoped.as_slice()) && key_li.first() != Some(&scoped) {
        key_li.push(scoped);
      }
    }
    if key_li.is_empty() {
      return Ok(());
    }
    let raw_li = self.txn.batch_get(&key_li).await.map_err(Error::from);
    let raw_li = self.settle(raw_li)?;
    for (key, raw) in key_li.into_iter().zip(raw_li) {
      let epoch = decode_epoch(raw.as_deref())?;
      self
        .write()
        .epoch_read_li
        .insert(KeyBuf::from_slice(&key), epoch);
    }
    Ok(())
  }

  /// Records that this transaction writes one table or scope.
  ///
  /// Commit bumps the corresponding epoch in the same TiKV transaction, so two
  /// concurrent predicate writers collide deterministically.
  pub fn note_table_write(&mut self, phys_table_id: i64, scope_id: Option<ScopeId>) {
    if self.isolation.is_serializable() {
      let depth = self.depth;
      self
        .write()
        .epoch_write_li
        .entry(KeyBuf::from_slice(&ssi_epoch_key(phys_table_id, scope_id)))
        .or_insert(depth);
    }
  }

  /// Buffers a constraint-checked `Op::Lock` for every unprotected read key.
  ///
  /// Keys already holding a pessimistic lock need no second mutation: the live
  /// lock already excludes conflicting writers until commit, and re-encoding a
  /// shared-locked key as `Op::Lock` would make TiKV 9 reject the prewrite.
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
