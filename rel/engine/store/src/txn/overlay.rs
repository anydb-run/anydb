//! Local mutation overlay, prerequisite assertions and savepoint undo logs.
//!
//! The overlay stacks the writes of one logical key by savepoint depth, so a
//! `ROLLBACK TO` drops exactly the depth it reverses while the enclosing writes
//! survive. Two bookkeeping sets live beside the values: the assertion the first
//! mutation of a key depended on, and the keys whose last pipelined flush was a
//! delete. Both keep a prewrite honest when the latest buffered value alone
//! would lose the original prerequisite.

use std::{collections::BTreeMap, mem::take};

use anydb_index::{Handle, IndexEntry, IndexSpec};
use anydb_spi_kv::{KvErr, KvStore, KvTxn, ShardFence, WriteCond};
use anydb_tuple::KeyBuf;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use smallvec::SmallVec;

use super::{
  SqlTxn,
  ssi::RangeEpochSet,
  types::{
    HeldLockMode, LocalKeyState, MutationOverlay, OverlayEntry, Savepoint, TxnLifecycle, TxnMode,
  },
};
use crate::error::{Error, Result};

/// Local secondary-index entries returned by
/// [`SqlTxn::local_index_delta_li`], ordered by index key.
pub type LocalIndexDeltaLi = Vec<(Vec<u8>, Option<Handle>)>;

/// Flushed value paired with its write precondition.
/// Prerequisite entry recorded in the overlay before a key's value changes.
pub(super) type FlushedEntry = (Option<Vec<u8>>, WriteCond);

/// Monotonic per-shard fence tracker for reads and buffered mutations.
#[derive(Default)]
pub(super) struct TxnShardFences {
  observed: SmallVec<[ShardFence; 4]>,
  write: SmallVec<[ShardFence; 4]>,
}

impl TxnShardFences {
  #[inline]
  pub(super) fn clear(&mut self) {
    self.observed.clear();
    self.write.clear();
  }

  #[inline]
  pub(super) fn write_li(&self) -> &[ShardFence] {
    &self.write
  }
}

/// Lazily allocated write overlay, lock bookkeeping and serializable read set.
pub(super) struct TxnWriteState {
  pub(super) overlay: MutationOverlay,
  /// Precondition the first mutation of a key depended on, tagged with the depth
  /// that produced it.
  ///
  /// A later write of the same key must not drop the precondition: an insert
  /// that required `IfAbsent` and is then updated or deleted still requires the
  /// key to be absent from committed storage, or commit would silently
  /// overwrite a row another transaction committed concurrently.
  pub(super) base_cond: HashMap<KeyBuf, (u16, WriteCond)>,
  /// Keys whose last flushed mutation was a delete.
  ///
  /// A pipelined flush hands the mutations to the KV buffer, so the local
  /// overlay no longer knows the key was deleted. A re-insert of such a key
  /// must not carry `IfAbsent`: the pending delete is not committed state yet.
  pub(super) flushed_delete_li: HashSet<KeyBuf>,
  /// Buffered mutations already flushed into the underlying [`KvTxn`].
  pub(super) flushed: BTreeMap<KeyBuf, FlushedEntry>,
  /// Keys staged into the underlying [`KvTxn`] at commit time.
  pub(super) staged_key_li: Vec<KeyBuf>,
  /// Whether any mutation was written into the underlying [`KvTxn`].
  pub(super) has_kv_write: bool,
  pub(super) lock_mode: HashMap<KeyBuf, HeldLockMode>,
  pub(super) first_locked_depth: HashMap<KeyBuf, u16>,
  pub(super) read_key_li: HashSet<KeyBuf>,
  /// Disjoint half-open SSI range-epoch intervals tracked at `start_ts`.
  pub(super) range_epoch_li: RangeEpochSet,
  pub(super) epoch_write_li: HashMap<KeyBuf, u16>,
}

impl TxnWriteState {
  pub(super) fn new() -> Self {
    Self {
      overlay: MutationOverlay::new(),
      base_cond: HashMap::new(),
      flushed_delete_li: HashSet::new(),
      flushed: BTreeMap::new(),
      staged_key_li: Vec::new(),
      has_kv_write: false,
      lock_mode: HashMap::new(),
      first_locked_depth: HashMap::new(),
      read_key_li: HashSet::new(),
      range_epoch_li: RangeEpochSet::new(),
      epoch_write_li: HashMap::new(),
    }
  }

  /// Precondition a key's next mutation must carry.
  ///
  /// The first mutation wins while it carried a precondition; otherwise the
  /// latest mutation's own precondition applies.
  fn cond_of(&self, key: &KeyBuf, last: &OverlayEntry) -> WriteCond {
    match self.base_cond.get(key).map(|(_, cond)| *cond) {
      Some(cond) if cond != WriteCond::None => cond,
      _ => last.cond,
    }
  }
}

/// Lazily allocated savepoint stack and its per-depth undo logs.
pub(super) struct SavepointLog {
  pub(super) savepoint_li: Vec<Savepoint>,
  pub(super) overlay_log: Vec<HashSet<KeyBuf>>,
  pub(super) lock_mode_log: Vec<HashMap<KeyBuf, HeldLockMode>>,
}

impl SavepointLog {
  pub(super) fn new() -> Self {
    Self {
      savepoint_li: Vec::new(),
      overlay_log: vec![HashSet::new()],
      lock_mode_log: vec![HashMap::new()],
    }
  }
}

impl<B: KvStore> SqlTxn<B> {
  /// Lazily allocates the write state of the first write or SSI read.
  pub(super) fn write(&mut self) -> &mut TxnWriteState {
    self
      .write
      .get_or_insert_with(|| Box::new(TxnWriteState::new()))
  }

  /// Read-only view of the write state, absent until the first write.
  pub(super) fn write_ref(&self) -> Option<&TxnWriteState> {
    self.write.as_deref()
  }

  /// Lazily allocates the savepoint stack of the first savepoint.
  pub(super) fn savepoint_log(&mut self) -> &mut SavepointLog {
    self
      .savepoint_log
      .get_or_insert_with(|| Box::new(SavepointLog::new()))
  }

  /// Buffered local writes, absent until the first write.
  #[inline]
  pub fn overlay(&self) -> Option<&MutationOverlay> {
    self.write_ref().map(|state| &state.overlay)
  }

  /// Local secondary-index entries of one index in key order.
  ///
  /// Each pair is a full index key and `Some(handle)` for a live local entry
  /// or `None` for a deletion. Savepoint rollback has already collapsed the
  /// per-key stacks, so the latest surviving entry is the statement's view.
  pub fn local_index_delta_li(&self, spec: &IndexSpec) -> Result<LocalIndexDeltaLi> {
    let Some(overlay) = self.overlay() else {
      return Ok(Vec::new());
    };
    let prefix = spec.prefix()?;
    let (start, stop) = spec.range()?.to_kv_bounds();
    let mut out = Vec::new();
    for (key, stack) in overlay {
      let bytes = key.as_slice();
      if !bytes.starts_with(&prefix)
        || bytes < start.as_slice()
        || (!stop.is_empty() && bytes >= stop.as_slice())
      {
        continue;
      }
      let Some(last) = stack.last() else {
        continue;
      };
      match &last.value {
        Some(value) => {
          let entry = IndexEntry {
            key: bytes.to_vec(),
            value: value.clone(),
          };
          out.push((bytes.to_vec(), Some(spec.decode(&entry)?.handle)));
        }
        None => out.push((bytes.to_vec(), None)),
      }
    }
    Ok(out)
  }

  /// Local occupancy state of `key` across the overlay and flushed chunks.
  ///
  /// The overlay reflects the surviving savepoint stack; once a pipelined flush
  /// moves a key into the KV buffer, `flushed_delete_li` distinguishes a
  /// pending delete from a live flushed value.
  #[inline]
  pub fn local_key_state(&self, key: &[u8]) -> LocalKeyState {
    if let Some(state) = self.write_ref() {
      if let Some(stack) = state.overlay.get(key)
        && let Some(last) = stack.last()
      {
        return if last.value.is_some() {
          LocalKeyState::Occupied
        } else {
          LocalKeyState::Deleted
        };
      }
      if state.flushed_delete_li.contains(key) {
        return LocalKeyState::Deleted;
      }
    }
    if self
      .write_ref()
      .is_some_and(|state| state.flushed.contains_key(key))
    {
      LocalKeyState::Occupied
    } else {
      LocalKeyState::Unwritten
    }
  }

  /// Depth that owns the first-change precondition of `key`, if any.
  ///
  /// A rolled-back depth drops its preconditions, so the absence of a depth is
  /// what proves a `ROLLBACK TO` trimmed the prerequisite of a subtransaction.
  #[inline]
  pub fn base_assertion_depth(&self, key: &[u8]) -> Option<u16> {
    self
      .write_ref()
      .and_then(|state| state.base_cond.get(key))
      .map(|(depth, _)| *depth)
  }

  /// Records the shard fence of `key` on first observation without overwriting prior epochs.
  pub(super) fn observe_key_fence(&mut self, key: &[u8]) -> Result<()> {
    let fence = self.backend.shard_fence(key).map_err(shard_fence_error)?;
    if self
      .shard_fences
      .observed
      .iter()
      .any(|f| f.shard == fence.shard)
    {
      return Ok(());
    }
    self.shard_fences.observed.push(fence);
    Ok(())
  }

  /// Binds the shard fence of `key` for commit without overwriting prior epochs.
  pub(super) fn bind_write_fence(&mut self, key: &[u8]) -> Result<()> {
    let fence = self.backend.shard_fence(key).map_err(shard_fence_error)?;
    if self
      .shard_fences
      .write
      .iter()
      .any(|f| f.shard == fence.shard)
    {
      return Ok(());
    }
    if let Some(&existing) = self
      .shard_fences
      .observed
      .iter()
      .find(|f| f.shard == fence.shard)
    {
      self.shard_fences.write.push(existing);
      return Ok(());
    }
    self.shard_fences.observed.push(fence);
    self.shard_fences.write.push(fence);
    Ok(())
  }

  /// Replacing a snapshot may not discard a savepoint, another pinned
  /// backend, pending writes or locks owned by this transaction.
  pub fn can_replace_snapshot(&self) -> bool {
    self.depth == 0 && self.system.is_none() && !self.has_write() && !self.has_locks()
  }

  pub(super) fn has_locks(&self) -> bool {
    self
      .write_ref()
      .is_some_and(|state| !state.lock_mode.is_empty())
  }

  /// Whether the other backend already owns uncommitted changes in a split deployment.
  pub fn conflicts_with_write(&self, system: bool) -> bool {
    if system {
      self.has_write()
    } else {
      self.system.as_deref().is_some_and(Self::has_write)
    }
  }

  pub(super) fn has_write(&self) -> bool {
    self.write_ref().is_some_and(|state| {
      !state.overlay.is_empty() || state.has_kv_write || !state.epoch_write_li.is_empty()
    })
  }

  /// Stage a native relation row or index key using the SQL savepoint depth.
  pub(crate) fn stage_system(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
    self.push_overlay(key, value, WriteCond::None, true)
  }

  /// Buffers one put at the current savepoint depth.
  pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
    self.put_with_cond(key, value, WriteCond::None)
  }

  /// Buffers one put with a commit precondition.
  pub fn put_with_cond(&mut self, key: &[u8], value: &[u8], cond: WriteCond) -> Result<()> {
    self.push_overlay(key, Some(value), cond, false)
  }

  /// Buffers one delete at the current savepoint depth.
  pub fn delete(&mut self, key: &[u8]) -> Result<()> {
    self.delete_with_cond(key, WriteCond::None)
  }

  /// Buffers one delete with a commit precondition.
  pub fn delete_with_cond(&mut self, key: &[u8], cond: WriteCond) -> Result<()> {
    self.push_overlay(key, None, cond, false)
  }

  /// Whether the transaction commits optimistically.
  pub(crate) fn is_optimistic(&self) -> bool {
    self.mode == TxnMode::Optimistic
  }

  /// Whether the transaction is optimistic and holds no pessimistic locks.
  ///
  /// A savepoint keeps the transaction lock-free for pipeline purposes even
  /// though `can_pipeline` also forbids flushing under a savepoint.
  pub(crate) fn is_optimistic_lock_free(&self) -> bool {
    self.is_optimistic() && !self.has_locks()
  }

  /// Whether a pipelined flush is legal in the current state.
  pub fn can_pipeline(&self) -> bool {
    self.lifecycle == TxnLifecycle::Active && self.depth == 0 && self.is_optimistic_lock_free()
  }

  /// Persists one optimistic chunk into the underlying KV write buffer and keeps read-your-own-writes.
  pub async fn flush_chunk(&mut self) -> Result<usize> {
    self.guard()?;
    if !self.can_pipeline() {
      return Err(Error::Unsupported(
        "pipelined flush requires an optimistic transaction without locks or a savepoint",
      ));
    }
    let overlay = self.take_overlay();
    self.clear_log();
    let mut cnt = 0;
    for (key, stack) in &overlay {
      let Some(last) = stack.last() else {
        continue;
      };
      let cond = self.write_ref().map_or(last.cond, |state| {
        let overlay_cond = state.cond_of(key, last);
        match state.flushed.get(key.as_slice()) {
          Some((_, prev_cond)) if *prev_cond != WriteCond::None => *prev_cond,
          _ => overlay_cond,
        }
      });
      let deleted = last.value.is_none();
      if let Err(err) = self.bind_write_fence(key.as_slice()) {
        self.lifecycle = TxnLifecycle::Failed;
        return Err(err);
      }
      let result = {
        let txn = self.active_txn_mut()?;
        match &last.value {
          Some(value) => txn.put_cond(key.to_vec(), value.clone(), cond),
          None => txn.delete_cond(key.to_vec(), cond),
        }
      };
      if let Err(err) = result {
        self.lifecycle = TxnLifecycle::Failed;
        return Err(err.into());
      }
      // Remember the flushed delete: re-inserting the key in a later chunk
      // must not assert `IfAbsent` against a row whose delete is still
      // uncommitted.
      let state = self.write();
      state
        .flushed
        .insert(key.clone(), (last.value.clone(), cond));
      if deleted {
        state.flushed_delete_li.insert(key.clone());
      } else {
        state.flushed_delete_li.remove(key.as_slice());
      }
      state.has_kv_write = true;
      cnt += 1;
    }
    // The flushed buffer already carries every first-change precondition.
    if let Some(state) = self.write.as_deref_mut() {
      state.base_cond.clear();
    }
    Ok(cnt)
  }

  /// Moves the overlay into the KV write buffer.
  pub(super) fn stage_overlay(&mut self) -> Result<usize> {
    if self.lifecycle != TxnLifecycle::Active {
      return Err(Error::NotActive);
    }
    let overlay = self.take_overlay();
    self.clear_log();
    let track_staged = self.isolation.is_serializable();
    let mut cnt = 0;
    for (key, stack) in &overlay {
      let Some(last) = stack.last() else {
        continue;
      };
      let cond = self.write_ref().map_or(last.cond, |state| {
        let overlay_cond = state.cond_of(key, last);
        match state.flushed.get(key.as_slice()) {
          Some((_, prev_cond)) if *prev_cond != WriteCond::None => *prev_cond,
          _ => overlay_cond,
        }
      });
      self.bind_write_fence(key.as_slice())?;
      {
        let txn = self.active_txn_mut()?;
        match &last.value {
          Some(value) => txn.put_cond(key.to_vec(), value.clone(), cond)?,
          None => txn.delete_cond(key.to_vec(), cond)?,
        }
      }
      let state = self.write();
      if track_staged {
        state.staged_key_li.push(key.clone());
      }
      state.has_kv_write = true;
      cnt += 1;
    }
    Ok(cnt)
  }

  /// Takes the buffered overlay out of the write state.
  fn take_overlay(&mut self) -> MutationOverlay {
    self
      .write
      .as_mut()
      .map(|state| take(&mut state.overlay))
      .unwrap_or_default()
  }

  /// Pushes one write onto the current depth.
  fn push_overlay(
    &mut self,
    key: &[u8],
    value: Option<&[u8]>,
    cond: WriteCond,
    system: bool,
  ) -> Result<()> {
    self.guard()?;
    if self.system.is_some() && self.conflicts_with_write(system) {
      return Err(Error::Unsupported(
        "cannot write both data and system backends",
      ));
    }
    let buf = KeyBuf::from_slice(key);
    let target = if system {
      self.system_view()
    } else {
      &mut *self
    };
    target.observe_key_fence(key)?;
    self.log_overlay(&buf);
    let depth = self.depth;
    let state = if system { self.system_view() } else { self }.write();
    let value = value.map(<[u8]>::to_vec);
    // Keep the prerequisite of the first mutation: a later put or delete of
    // the same key rewrites the value but must not weaken the precondition.
    state.base_cond.entry(buf.clone()).or_insert((depth, cond));
    match state.overlay.get_mut(&buf) {
      Some(stack) => {
        if let Some(last) = stack.last_mut()
          && last.depth == depth
        {
          last.value = value;
          last.cond = cond;
        } else {
          stack.push(OverlayEntry { depth, value, cond });
        }
      }
      None => {
        state
          .overlay
          .insert(buf, vec![OverlayEntry { depth, value, cond }]);
      }
    }
    Ok(())
  }

  /// Records `key` in the undo log of the current depth.
  ///
  /// Depth zero has no enclosing savepoint to roll back to, so it keeps no
  /// undo log and a base-transaction write never clones its key.
  fn log_overlay(&mut self, key: &KeyBuf) {
    if self.depth == 0 {
      return;
    }
    if let Some(log) = self
      .savepoint_log
      .as_deref_mut()
      .and_then(|state| state.overlay_log.get_mut(self.depth as usize))
    {
      log.insert(key.clone());
    }
  }

  /// Grows the per-depth undo logs so `depth` exists.
  pub(super) fn ensure_depth_log(&mut self, depth: u16) {
    let need = usize::from(depth).saturating_add(1);
    let state = self.savepoint_log();
    while state.overlay_log.len() < need {
      state.overlay_log.push(HashSet::new());
    }
    while state.lock_mode_log.len() < need {
      state.lock_mode_log.push(HashMap::new());
    }
  }

  /// Drops every undo-log entry.
  fn clear_log(&mut self) {
    if let Some(state) = self.savepoint_log.as_deref_mut() {
      state.overlay_log.clear();
      state.overlay_log.push(HashSet::new());
      state.lock_mode_log.clear();
      state.lock_mode_log.push(HashMap::new());
    }
  }
}

/// Maps a missing shard fence to a serialization failure while preserving
/// concrete lock, conflict and epoch errors from the backend fence lookup.
fn shard_fence_error(err: KvErr) -> Error {
  match err {
    KvErr::Unavailable(_) => Error::Serialization("shard fence unavailable"),
    other => Error::Kv(other),
  }
}
