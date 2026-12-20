//! Local mutation overlay, prerequisite assertions and savepoint undo logs.
//!
//! The overlay stacks the writes of one logical key by savepoint depth, so a
//! `ROLLBACK TO` drops exactly the depth it reverses while the enclosing writes
//! survive. Two bookkeeping sets live beside the values: the assertion the first
//! mutation of a key depended on, and the keys whose last pipelined flush was a
//! delete. Both keep a prewrite honest when the latest buffered value alone
//! would lose the original prerequisite.

use std::mem::take;

use anydb_index::{Handle, IndexEntry, IndexSpec};
use anydb_kv::{KvClient, TxnMode};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_tuple::KeyBuf;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  SqlTxn,
  types::{
    HeldLockMode, LocalKeyState, MutationOverlay, OverlayEntry, Savepoint, SsiRange, TxnLifecycle,
  },
};
use crate::error::{Error, Result};

/// Local secondary-index entries returned by
/// [`SqlTxn::local_index_delta_li`], ordered by index key.
pub type LocalIndexDeltaLi = Vec<(Vec<u8>, Option<Handle>)>;

/// Lazily allocated write overlay, lock bookkeeping and serializable read set.
pub(super) struct TxnWriteState {
  pub(super) overlay: MutationOverlay,
  /// Assertion the first mutation of a key depended on, tagged with the depth
  /// that produced it.
  ///
  /// A later write of the same key must not drop the assertion: an insert that
  /// asserted `NotExist` and is then updated or deleted still requires the key
  /// to be absent from committed storage, or the prewrite would silently
  /// overwrite a row another transaction committed concurrently.
  pub(super) base_assertion: HashMap<KeyBuf, (u16, Option<Assertion>)>,
  /// Keys whose last flushed mutation was a delete.
  ///
  /// A pipelined flush hands the mutations to TiKV, so the local overlay no
  /// longer knows the key was deleted. A re-insert of such a key must not carry
  /// `NotExist`: the pending delete is not committed state yet.
  pub(super) flushed_delete_li: HashSet<KeyBuf>,
  pub(super) lock_mode: HashMap<KeyBuf, HeldLockMode>,
  pub(super) first_locked_depth: HashMap<KeyBuf, u16>,
  /// Usage owner records fetched and locked together with their row keys.
  ///
  /// A batched row lock returns the owner record in the same response, so a
  /// later row write reuses it instead of issuing a second lock round trip.
  pub(super) usage_owner_record: HashMap<KeyBuf, Option<Vec<u8>>>,
  pub(super) read_key_li: HashSet<KeyBuf>,
  /// Disjoint half-open SSI range-epoch intervals tracked at `start_ts`.
  pub(super) range_epoch_li: Vec<SsiRange>,
  pub(super) epoch_write_li: HashMap<KeyBuf, u16>,
}

impl TxnWriteState {
  pub(super) fn new() -> Self {
    Self {
      overlay: MutationOverlay::new(),
      base_assertion: HashMap::new(),
      flushed_delete_li: HashSet::new(),
      lock_mode: HashMap::new(),
      first_locked_depth: HashMap::new(),
      usage_owner_record: HashMap::new(),
      read_key_li: HashSet::new(),
      range_epoch_li: Vec::new(),
      epoch_write_li: HashMap::new(),
    }
  }

  /// Assertion a key's next prewrite must carry.
  ///
  /// The first mutation wins while it asserted something; otherwise the latest
  /// mutation's own assertion applies.
  fn assertion_of(&self, key: &KeyBuf, last: &OverlayEntry) -> Option<Assertion> {
    self
      .base_assertion
      .get(key)
      .and_then(|(_, assertion)| *assertion)
      .or(last.assertion)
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

impl<B: KvClient> SqlTxn<B> {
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
    if self.txn.state().is_flushed_key(key) {
      LocalKeyState::Occupied
    } else {
      LocalKeyState::Unwritten
    }
  }

  /// Depth that owns the first-change assertion of `key`, if any.
  ///
  /// A rolled-back depth drops its assertions, so the absence of a depth is
  /// what proves a `ROLLBACK TO` trimmed the prerequisite of a subtransaction.
  #[inline]
  pub fn base_assertion_depth(&self, key: &[u8]) -> Option<u16> {
    self
      .write_ref()
      .and_then(|state| state.base_assertion.get(key))
      .map(|(depth, _)| *depth)
  }

  /// Buffers one put at the current savepoint depth.
  pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
    self.guard()?;
    self.push_overlay(key, Some(value.to_vec()), None);
    Ok(())
  }

  /// Buffers one put with a prewrite assertion.
  pub fn put_with_assertion(
    &mut self,
    key: &[u8],
    value: &[u8],
    assertion: Assertion,
  ) -> Result<()> {
    self.guard()?;
    self.push_overlay(key, Some(value.to_vec()), Some(assertion));
    Ok(())
  }

  /// Buffers one delete at the current savepoint depth.
  pub fn delete(&mut self, key: &[u8]) -> Result<()> {
    self.guard()?;
    self.push_overlay(key, None, None);
    Ok(())
  }

  /// Buffers one delete with a prewrite assertion.
  pub fn delete_with_assertion(&mut self, key: &[u8], assertion: Assertion) -> Result<()> {
    self.guard()?;
    self.push_overlay(key, None, Some(assertion));
    Ok(())
  }

  /// Whether the transaction commits optimistically.
  pub(crate) fn is_optimistic(&self) -> bool {
    self.txn.state().mode == TxnMode::Optimistic
  }

  /// Whether the transaction is optimistic and holds no pessimistic locks.
  ///
  /// A savepoint keeps the transaction lock-free for pipeline purposes even
  /// though `can_pipeline` also forbids flushing under a savepoint.
  pub(crate) fn is_optimistic_lock_free(&self) -> bool {
    self.is_optimistic() && self.txn.state().lock_key_li().is_empty()
  }

  /// Whether a pipelined flush is legal in the current state.
  pub fn can_pipeline(&self) -> bool {
    self.lifecycle == TxnLifecycle::Active && self.depth == 0 && self.is_optimistic_lock_free()
  }

  /// Latest local value of one key, distinguishing a missing cache entry from
  /// a cached delete (`Some(None)`).
  pub(crate) fn local_value(&self, key: &[u8]) -> Option<Option<Vec<u8>>> {
    let state = self.write_ref()?;
    if let Some(stack) = state.overlay.get(key)
      && let Some(last) = stack.last()
    {
      return Some(last.value.clone());
    }
    state.usage_owner_record.get(key).cloned()
  }

  /// Caches the usage owner record returned by a row key lock.
  pub(crate) fn cache_usage_owner(&mut self, owner_key: &[u8], raw: Option<Vec<u8>>) {
    self
      .write()
      .usage_owner_record
      .insert(KeyBuf::from_slice(owner_key), raw);
  }

  /// Persists one optimistic chunk and keeps read-your-own-writes.
  pub async fn flush_chunk(&mut self) -> Result<usize> {
    self.guard()?;
    if !self.can_pipeline() {
      return Err(Error::Unsupported(
        "pipelined flush requires an optimistic transaction without locks or a savepoint",
      ));
    }
    let overlay = self.take_overlay();
    self.clear_log();
    self.note_flushed_sidecar_overlay(&overlay);
    for (key, stack) in &overlay {
      let Some(last) = stack.last() else {
        continue;
      };
      let assertion = self
        .write_ref()
        .map_or(last.assertion, |state| state.assertion_of(key, last));
      let deleted = last.value.is_none();
      let result = match &last.value {
        Some(value) => self
          .txn
          .put_with_assertion(key.as_slice(), value, assertion),
        None => self.txn.delete_with_assertion(key.as_slice(), assertion),
      };
      if let Err(err) = result {
        self.lifecycle = TxnLifecycle::Failed;
        return Err(err.into());
      }
      // Remember the flushed delete: re-inserting the key in a later chunk
      // must not assert `NotExist` against a row whose delete is still
      // uncommitted.
      let state = self.write();
      if deleted {
        state.flushed_delete_li.insert(key.clone());
      } else {
        state.flushed_delete_li.remove(key.as_slice());
      }
    }
    // The chunk already carries every first-change assertion.
    if let Some(state) = self.write.as_deref_mut() {
      state.base_assertion.clear();
    }
    match self.txn.flush_chunk().await {
      Ok(cnt) => Ok(cnt),
      Err(err) => {
        self.lifecycle = TxnLifecycle::Failed;
        Err(err.into())
      }
    }
  }

  /// Moves the overlay into the TiKV write buffer.
  pub(super) fn stage_overlay(&mut self) -> Result<usize> {
    self.txn.state().ensure_active()?;
    let overlay = self.take_overlay();
    self.clear_log();
    let mut cnt = 0;
    for (key, stack) in &overlay {
      let Some(last) = stack.last() else {
        continue;
      };
      let assertion = self
        .write_ref()
        .map_or(last.assertion, |state| state.assertion_of(key, last));
      match &last.value {
        Some(value) => self
          .txn
          .put_with_assertion(key.as_slice(), value, assertion)?,
        None => self.txn.delete_with_assertion(key.as_slice(), assertion)?,
      }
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
  fn push_overlay(&mut self, key: &[u8], value: Option<Vec<u8>>, assertion: Option<Assertion>) {
    let buf = KeyBuf::from_slice(key);
    self.log_overlay(&buf);
    let depth = self.depth;
    let state = self.write();
    // Keep the prerequisite of the first mutation: a later put or delete of
    // the same key rewrites the value but must not weaken the assertion.
    state
      .base_assertion
      .entry(buf.clone())
      .or_insert((depth, assertion));
    match state.overlay.get_mut(&buf) {
      Some(stack) => {
        if let Some(last) = stack.last_mut()
          && last.depth == depth
        {
          last.value = value;
          last.assertion = assertion;
        } else {
          stack.push(OverlayEntry {
            depth,
            value,
            assertion,
          });
        }
      }
      None => {
        state.overlay.insert(
          buf,
          vec![OverlayEntry {
            depth,
            value,
            assertion,
          }],
        );
      }
    }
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
