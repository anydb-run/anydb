//! Distributed serializable validation, predicate epochs and read-set locks.
//!
//! A serializable writer stages `Op::Lock` for every key it only read and
//! prewrites it with [`PessimisticAction::DoConstraintCheck`]. TiKV 9 otherwise
//! skips the version conflict check of a lock-only prewrite, which would let
//! two concurrent transactions commit a write skew. Epoch rows are read and
//! written in one batched round as well, so predicate validation never fans out
//! into per-key RPCs.

use anydb_base::ScopeId;
use anydb_catalog::FIRST_USER_PHYS_TABLE_ID;
use anydb_kv::{KvClient, MutationEntry, ReadMode};
use anydb_kv_proto::kvrpcpb::PessimisticAction;
use anydb_tuple::KeyBuf;
use ihash::HashSet;

use super::SqlTxn;
use crate::{
  error::{Error, Result},
  scope::{decode_epoch, ssi_epoch_key, table_scope_of},
};

impl SqlTxn {
  /// Reads the SSI epoch row of one table or scope at the snapshot.
  ///
  /// A predicate scan calls this before returning rows; commit asserts the
  /// epoch did not advance, which is what makes a phantom write visible.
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
    let raw = self.txn.get(&key).await.map_err(Error::from);
    let raw = self.settle(raw)?;
    let epoch = decode_epoch(raw.as_deref())?;
    self.epoch_read_li.insert(KeyBuf::from_slice(&key), epoch);
    Ok(epoch)
  }

  /// Registers the predicate epoch a directly invoked scan depends on.
  ///
  /// `SqlTxn::scan*` callers may not own a `TableStore`, but the range prefix
  /// still encodes the physical table, so the router can recover the fence and
  /// track it once per table/scope.
  pub(super) async fn track_scan_epoch(&mut self, begin: &[u8], end: &[u8]) -> Result<()> {
    if !self.isolation.is_serializable() {
      return Ok(());
    }
    let Some((table_id, scope)) = table_scope_of(begin).or_else(|| table_scope_of(end)) else {
      return Ok(());
    };
    // Only user tables carry an SSI epoch; system and catalog ranges are
    // fenced by their owning transaction instead.
    if table_id < FIRST_USER_PHYS_TABLE_ID {
      return Ok(());
    }
    let key = ssi_epoch_key(table_id, scope);
    if self.epoch_read_li.contains_key(key.as_slice()) {
      return Ok(());
    }
    self.track_epoch(table_id, scope).await?;
    Ok(())
  }

  /// Records that this transaction writes one table or scope.
  ///
  /// Commit bumps the corresponding epoch in the same TiKV transaction, so two
  /// concurrent predicate writers collide deterministically.
  pub fn note_table_write(&mut self, phys_table_id: i64, scope_id: Option<ScopeId>) {
    if self.isolation.is_serializable() {
      self
        .epoch_write_li
        .entry(KeyBuf::from_slice(&ssi_epoch_key(phys_table_id, scope_id)))
        .or_insert(self.depth);
    }
  }

  /// Buffers a constraint-checked `Op::Lock` for every unprotected read key.
  ///
  /// Keys already holding a pessimistic lock need no second mutation: the live
  /// lock already excludes conflicting writers until commit, and re-encoding a
  /// shared-locked key as `Op::Lock` would make TiKV 9 reject the prewrite.
  pub(super) fn lock_read_set(&mut self, written_li: &HashSet<KeyBuf>) -> Result<()> {
    let mut read_li: Vec<KeyBuf> = self
      .read_key_li
      .iter()
      .chain(self.epoch_read_li.keys())
      .filter(|key| {
        !written_li.contains(*key)
          && !self.epoch_write_li.contains_key(*key)
          && !self.lock_mode.contains_key(*key)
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
      .unwrap_or_default();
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
    let now_ts = self.backend.tso().await?.max(start_ts);
    if !self.epoch_read_li.is_empty() {
      let entry_li: Vec<(&KeyBuf, &u64)> = self.epoch_read_li.iter().collect();
      let key_li: Vec<Vec<u8>> = entry_li.iter().map(|(key, _)| key.to_vec()).collect();
      let raw_li = self
        .snapshot_batch_get(&key_li, now_ts, ReadMode::Leader)
        .await?;
      for ((_, epoch), raw) in entry_li.into_iter().zip(raw_li) {
        if decode_epoch(raw.as_deref())? != *epoch {
          return Err(Error::Serialization("predicate epoch advanced"));
        }
      }
    }
    for key in &self.read_key_li {
      if self.snapshot_conflict(key.as_slice(), start_ts) {
        return Err(Error::Serialization("point read set changed"));
      }
    }
    Ok(())
  }

  /// Bumps every epoch row a serializable writer touched.
  ///
  /// The PD timestamp is used as returned; the epoch write is an ordinary
  /// transactional put, so the commit's own `start_ts` provides isolation. The
  /// prewrite carries `DoConstraintCheck` so a concurrent predicate writer
  /// cannot silently skip the version conflict.
  pub(super) async fn stage_ssi_write(&mut self) -> Result<()> {
    if self.epoch_write_li.is_empty() {
      return Ok(());
    }
    let key_li: Vec<Vec<u8>> = self.epoch_write_li.keys().map(|key| key.to_vec()).collect();
    let now_ts = self.backend.tso().await?;
    let raw_li = self
      .snapshot_batch_get(&key_li, now_ts, ReadMode::Leader)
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
      .unwrap_or_default();
    self.txn.record_mutation_li(mutation_li, &primary)?;
    Ok(())
  }
}
