//! Transaction state shared by every transaction client.

use core::mem::{size_of, take};
use std::time::Instant;

use ihash::{HashMap, HashSet};

use super::{
  MutOp, MutationEntry, ReadMode, TxnCfg, TxnMode, UNDETERMINED_COMMIT,
  flushed_set::{FlushedKeySet, KeyIdxMap, idx_find, idx_push},
};
use crate::error::{KvError, KvResult};

/// One pessimistically locked key and the strength of its lock.
#[derive(Debug, Clone)]
pub struct LockEntry {
  /// Logical key.
  pub key: Vec<u8>,
  /// Whether every acquisition of this key was a shared lock.
  pub shared: bool,
}

/// State shared by every transaction.
#[derive(Debug, Clone)]
pub struct TxnState {
  /// Transaction start timestamp.
  pub(crate) start_ts: u64,
  /// Monotonic instant the transaction opened; lease deadlines start here.
  pub(crate) started_at: Instant,
  /// Concurrency mode.
  pub mode: TxnMode,
  /// Read routing mode.
  pub(crate) read_mode: ReadMode,
  /// Primary logical key.
  pub primary: Option<Vec<u8>>,
  /// Buffered mutations that were not flushed yet.
  pub(crate) buffer: Vec<MutationEntry>,
  /// Latest buffer index per logical key for O(1) RYOW lookup.
  buffer_idx: KeyIdxMap,
  /// Offsets into `buffer` sorted by key bytes for range scans.
  buffer_order_li: Vec<u32>,
  /// Logical keys pessimistically locked by this transaction.
  pub(crate) lock_li: Vec<LockEntry>,
  /// Offsets of `lock_li` by key hash for O(1) lock deduplication.
  lock_idx: KeyIdxMap,
  /// Logical keys already persisted by a pipelined flush.
  pub(crate) flushed_key_li: FlushedKeySet,
  /// Flush chunks still in flight.
  flush_active: u32,
  /// Flush chunks that already completed successfully.
  flush_committed: u32,
  /// Lease attached to every lock.
  pub(crate) lock_ttl_ms: u64,
  /// Transaction source marker.
  pub(crate) txn_source: u64,
  /// Last pipelined flush generation; zero before the first flush.
  pub generation: u64,
  /// Current `for_update_ts` of a pessimistic transaction.
  pub for_update_ts: u64,
  /// Disable the one-phase commit fast path.
  pub(crate) forbid_one_pc: bool,
  /// Whether the asynchronous-commit fast path is disabled.
  pub(crate) forbid_async_commit: bool,
  /// Typed lifecycle phase; replaces five independent boolean flags.
  pub(crate) phase: TxnPhase,
}

/// Compile-time-tracked lifecycle of one Percolator transaction.
///
/// The phase is the only authoritative lifecycle field: a finished transaction
/// can never be reinterpreted as active by a stale boolean, and the commit and
/// rollback methods consume ownership so a caller cannot write after them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnPhase {
  /// Accepts mutations, reads and locks; `flushed` tracks pipelined flushes.
  Active {
    /// Whether a pipelined flush already persisted part of the transaction.
    flushed: bool,
  },
  /// A primary commit or one-phase prewrite was issued.
  CommitAttempted {
    /// Whether a pipelined flush already persisted part of the transaction.
    flushed: bool,
  },
  /// Committed at this timestamp.
  Committed {
    /// Commit timestamp.
    commit_ts: u64,
  },
  /// Rolled back; locks are gone.
  RolledBack,
  /// The issued commit may have landed but cannot be confirmed.
  Undetermined,
}

impl TxnState {
  /// Creates the state of a fresh transaction.
  pub fn new(start_ts: u64, cfg: TxnCfg) -> Self {
    Self {
      start_ts,
      started_at: Instant::now(),
      mode: cfg.mode,
      read_mode: cfg.read_mode,
      primary: None,
      buffer: Vec::new(),
      buffer_idx: HashMap::default(),
      buffer_order_li: Vec::new(),
      lock_li: Vec::new(),
      lock_idx: HashMap::default(),
      flushed_key_li: FlushedKeySet::new(),
      flush_active: 0,
      flush_committed: 0,
      lock_ttl_ms: cfg.lock_ttl_ms(),
      txn_source: cfg.txn_source,
      generation: 0,
      for_update_ts: start_ts,
      forbid_one_pc: cfg.forbid_one_pc,
      forbid_async_commit: cfg.forbid_async_commit,
      phase: TxnPhase::Active { flushed: false },
    }
  }

  /// Current `for_update_ts` of a pessimistic transaction.
  #[inline]
  pub const fn for_update_ts(&self) -> u64 {
    self.for_update_ts
  }

  /// Lock lease covering the whole lifetime since the transaction opened.
  #[inline]
  pub(crate) fn lock_ttl(&self) -> u64 {
    let elapsed = u64::try_from(self.started_at.elapsed().as_millis()).unwrap_or(u64::MAX);
    self.lock_ttl_ms.saturating_add(elapsed)
  }

  /// Pessimistically locked keys and the strength of each lock.
  #[inline]
  pub fn lock_key_li(&self) -> &[LockEntry] {
    &self.lock_li
  }

  /// Buffered mutations pending prewrite or commit.
  #[inline]
  pub fn mutation_li(&self) -> &[MutationEntry] {
    &self.buffer
  }

  /// Whether `key` was already persisted by a pipelined flush.
  #[inline]
  pub fn is_flushed_key(&self, key: &[u8]) -> bool {
    self.is_flushed() && self.flushed_key_li.contains(key)
  }

  /// Keys already persisted by a pipelined flush, in flush order.
  #[inline]
  pub fn flushed_key_li(&self) -> &[Vec<u8>] {
    &self.flushed_key_li.key_li
  }

  /// Number of persisted flushed keys in key-sorted order.
  #[inline]
  pub fn flushed_sorted_len(&self) -> usize {
    if self.is_flushed() {
      self.flushed_key_li.sorted_len()
    } else {
      0
    }
  }

  /// Flushed key at one position in ascending key order.
  #[inline]
  pub fn flushed_sorted_key(&self, pos: usize) -> Option<&[u8]> {
    if self.is_flushed() {
      self.flushed_key_li.sorted_key(pos)
    } else {
      None
    }
  }

  /// Sorted positions of flushed keys in `[begin, end)`.
  #[inline]
  pub fn flushed_sorted_range(&self, begin: &[u8], end: &[u8]) -> (usize, usize) {
    if self.is_flushed() {
      self.flushed_key_li.sorted_range(begin, end)
    } else {
      (0, 0)
    }
  }

  /// Buffered entry at one position in ascending key order.
  #[inline]
  pub(crate) fn buffer_sorted_entry(&self, pos: usize) -> Option<&MutationEntry> {
    let idx = *self.buffer_order_li.get(pos)? as usize;
    self.buffer.get(idx)
  }

  /// Buffered positions covering `[begin, end)`.
  pub(crate) fn buffer_sorted_range(&self, begin: &[u8], end: &[u8]) -> (usize, usize) {
    let start = self
      .buffer_order_li
      .partition_point(|&idx| self.buffer[idx as usize].key.as_slice() < begin);
    let stop = if end.is_empty() {
      self.buffer_order_li.len()
    } else {
      self
        .buffer_order_li
        .partition_point(|&idx| self.buffer[idx as usize].key.as_slice() < end)
    };
    (start, stop)
  }

  /// Heap bytes retained by buffered mutations.
  pub fn buffer_byte(&self) -> usize {
    self
      .buffer
      .iter()
      .map(|entry| entry.key.capacity().saturating_add(entry.value.capacity()))
      .sum::<usize>()
      .saturating_add(
        self
          .buffer
          .capacity()
          .saturating_mul(size_of::<MutationEntry>()),
      )
  }

  /// Whether `key` is currently locked by this transaction.
  #[inline]
  pub fn has_lock(&self, key: &[u8]) -> bool {
    idx_find(&self.lock_idx, &self.lock_li, key, |slot| {
      slot.key.as_slice()
    })
    .is_some()
  }

  /// Offset of `key` in `lock_li`, if held.
  #[inline]
  fn lock_pos(&self, key: &[u8]) -> Option<usize> {
    idx_find(&self.lock_idx, &self.lock_li, key, |slot| {
      slot.key.as_slice()
    })
  }

  /// Whether the transaction still accepts work.
  #[inline]
  pub fn is_active(&self) -> bool {
    matches!(self.phase, TxnPhase::Active { .. })
  }

  /// Current lifecycle phase.
  #[inline]
  pub const fn phase(&self) -> TxnPhase {
    self.phase
  }

  /// Whether a pipelined flush already persisted part of the transaction.
  #[inline]
  pub const fn is_flushed(&self) -> bool {
    matches!(
      self.phase,
      TxnPhase::Active { flushed: true } | TxnPhase::CommitAttempted { flushed: true }
    )
  }

  /// Records a pipelined flush. Only an active transaction may flush.
  #[inline]
  pub fn set_flushed(&mut self) {
    if let TxnPhase::Active { flushed } = &mut self.phase {
      *flushed = true;
    }
  }

  /// Restores the flushed flag after a failed flush chunk.
  #[inline]
  pub(crate) fn restore_flushed(&mut self, flushed: bool) {
    if let TxnPhase::Active { flushed: current } = &mut self.phase {
      *current = flushed;
    }
  }

  /// Records one in-flight flush chunk and the keys it persists.
  pub fn begin_flush_chunk(&mut self, key_li: &[Vec<u8>]) {
    self.flush_active = self.flush_active.saturating_add(1);
    self.set_flushed();
    self.flushed_key_li.insert_li(key_li);
  }

  /// Records that one flush chunk completed successfully.
  pub fn complete_flush_chunk(&mut self) {
    self.flush_active = self.flush_active.saturating_sub(1);
    self.flush_committed = self.flush_committed.saturating_add(1);
  }

  /// Revokes one failed flush chunk.
  ///
  /// Every key loses only this chunk's reference, and the transaction leaves
  /// the flushed phase only once no chunk is in flight and none committed.
  pub fn undo_flush_chunk(&mut self, key_li: &[Vec<u8>]) {
    self.flush_active = self.flush_active.saturating_sub(1);
    self.flushed_key_li.remove_li(key_li);
    if self.flush_active == 0 && self.flush_committed == 0 {
      self.restore_flushed(false);
    }
  }

  /// Moves an active transaction into commit-attempted state.
  #[inline]
  pub fn begin_commit_attempt(&mut self) {
    if let TxnPhase::Active { flushed } = self.phase {
      self.phase = TxnPhase::CommitAttempted { flushed };
    }
  }

  /// Returns a failed commit attempt to the active phase.
  #[inline]
  pub fn cancel_commit_attempt(&mut self) {
    if let TxnPhase::CommitAttempted { flushed } = self.phase {
      self.phase = TxnPhase::Active { flushed };
    }
  }

  /// Marks the transaction committed at `commit_ts`.
  #[inline]
  pub fn mark_committed(&mut self, commit_ts: u64) {
    self.phase = TxnPhase::Committed { commit_ts };
  }

  /// Marks the transaction rolled back.
  #[inline]
  pub fn mark_rolled_back(&mut self) {
    self.phase = TxnPhase::RolledBack;
  }

  /// Marks the commit outcome undetermined.
  #[inline]
  pub fn mark_undetermined(&mut self) {
    self.phase = TxnPhase::Undetermined;
  }

  /// Commit timestamp of a committed transaction.
  #[inline]
  pub const fn commit_ts(&self) -> Option<u64> {
    match self.phase {
      TxnPhase::Committed { commit_ts } => Some(commit_ts),
      _ => None,
    }
  }

  /// Sets the primary key when the transaction has none yet.
  ///
  /// `SELECT ... FOR UPDATE` can acquire a lock before any value is written;
  /// the caller supplies the first locked key so the pessimistic request has a
  /// primary without polluting the write buffer with a lock mutation.
  pub fn ensure_primary(&mut self, key: &[u8]) {
    if self.primary.is_none() {
      self.primary = Some(key.to_vec());
    }
  }

  /// Stops tracking locks released through a subtransaction rollback.
  ///
  /// The surviving keys are compacted in one pass; removing them from both
  /// parallel vectors with `Vec::remove` would shift the tail once per key and
  /// degrade to quadratic time.
  pub fn forget_lock_li(&mut self, key_li: &[Vec<u8>]) {
    if key_li.is_empty() {
      return;
    }
    let remove_set: HashSet<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    let mut kept_li = Vec::with_capacity(self.lock_li.len());
    for entry in self.lock_li.drain(..) {
      if !remove_set.contains(entry.key.as_slice()) {
        kept_li.push(entry);
      }
    }
    self.lock_li = kept_li;
    self.rebuild_lock_idx();
    self.refresh_primary();
  }

  /// Rebuilds the lock hash index after structural changes.
  fn rebuild_lock_idx(&mut self) {
    self.lock_idx.clear();
    for (pos, entry) in self.lock_li.iter().enumerate() {
      idx_push(&mut self.lock_idx, &entry.key, pos);
    }
  }

  /// Drops a primary that is no longer owned by this transaction.
  ///
  /// A failed `NOWAIT` probe or a subtransaction rollback can leave `primary`
  /// pointing at a key this transaction no longer holds. TiKV uses the primary
  /// to resolve locks and roll back, so it must always be one of our own
  /// locked, buffered or flushed keys.
  pub fn refresh_primary(&mut self) {
    let Some(primary) = self.primary.as_ref() else {
      return;
    };
    let owned = idx_find(&self.lock_idx, &self.lock_li, primary, |slot| {
      slot.key.as_slice()
    })
    .is_some()
      || idx_find(&self.buffer_idx, &self.buffer, primary, |slot| {
        slot.key.as_slice()
      })
      .is_some()
      || self.flushed_key_li.contains(primary);
    if owned {
      return;
    }
    self.primary = self
      .lock_li
      .first()
      .map(|entry| &entry.key)
      .or_else(|| self.buffer.first().map(|entry| &entry.key))
      .or_else(|| self.flushed_key_li.first())
      .cloned();
  }

  /// Records one mutation and remembers the first key as primary.
  ///
  /// Repeated writes to one key overwrite the earlier slot in place so a
  /// prewrite or async-commit commit never carries duplicate keys, while a
  /// previously attached assertion, pessimistic action or `for_update_ts`
  /// constraint is preserved.
  pub fn record(&mut self, entry: MutationEntry) -> KvResult<()> {
    self.ensure_active()?;
    if self.primary.is_none() {
      self.primary = Some(entry.key.clone());
    }
    if let Some(idx) = idx_find(&self.buffer_idx, &self.buffer, &entry.key, |slot| {
      slot.key.as_slice()
    }) {
      let slot = &mut self.buffer[idx];
      // A lock-only mutation never replaces a buffered write: the write already
      // carries the value to prewrite, and the lock is tracked separately in
      // `lock_li`. Replacing it would turn the value into a bare lock. A shared
      // lock also never downgrades an already buffered exclusive lock.
      let slot_stronger = matches!(slot.op, MutOp::Put | MutOp::Delete)
        || (slot.op == MutOp::Lock && entry.op == MutOp::SharedLock);
      if matches!(entry.op, MutOp::Lock | MutOp::SharedLock) && slot_stronger {
        slot.pessimistic_action = slot.pessimistic_action.or(entry.pessimistic_action);
        slot.for_update_ts_constraint = slot
          .for_update_ts_constraint
          .or(entry.for_update_ts_constraint);
        return Ok(());
      }
      let assertion = slot.assertion.or(entry.assertion);
      let pessimistic_action = slot.pessimistic_action.or(entry.pessimistic_action);
      let for_update_ts_constraint = slot
        .for_update_ts_constraint
        .or(entry.for_update_ts_constraint);
      *slot = entry;
      slot.assertion = assertion;
      slot.pessimistic_action = pessimistic_action;
      slot.for_update_ts_constraint = for_update_ts_constraint;
      return Ok(());
    }
    let pos = self
      .buffer_order_li
      .partition_point(|&idx| self.buffer[idx as usize].key.as_slice() < entry.key.as_slice());
    let idx = self.buffer.len();
    idx_push(&mut self.buffer_idx, &entry.key, idx);
    self.buffer.push(entry);
    self
      .buffer_order_li
      .insert(pos, u32::try_from(idx).unwrap_or(u32::MAX));
    Ok(())
  }

  #[inline]
  pub(crate) fn latest_buffered(&self, key: &[u8]) -> Option<&MutationEntry> {
    idx_find(&self.buffer_idx, &self.buffer, key, |slot| {
      slot.key.as_slice()
    })
    .and_then(|idx| self.buffer.get(idx))
  }

  pub(crate) fn take_buffer(&mut self) -> Vec<MutationEntry> {
    self.buffer_idx.clear();
    self.buffer_order_li.clear();
    take(&mut self.buffer)
  }

  pub(crate) fn restore_buffer(&mut self, buffer: Vec<MutationEntry>) {
    self.buffer_idx.clear();
    self.buffer_order_li.clear();
    self.buffer_order_li.extend(0..buffer.len() as u32);
    for (idx, entry) in buffer.iter().enumerate() {
      idx_push(&mut self.buffer_idx, &entry.key, idx);
    }
    let key_buffer = &buffer;
    self.buffer_order_li.sort_unstable_by(|&left, &right| {
      key_buffer[left as usize]
        .key
        .cmp(&key_buffer[right as usize].key)
    });
    self.buffer = buffer;
  }

  /// Puts an earlier flushed chunk back in front of the current buffer.
  ///
  /// Mutations recorded after the chunk was taken are newer, so they keep the
  /// slot of the same key when the merged buffer is re-indexed.
  pub(crate) fn restore_buffer_before(&mut self, earlier: Vec<MutationEntry>) {
    if earlier.is_empty() {
      return;
    }
    let current = take(&mut self.buffer);
    let mut merged = earlier;
    {
      let rewritten: HashSet<&[u8]> = current.iter().map(|entry| entry.key.as_slice()).collect();
      merged.retain(|entry| !rewritten.contains(entry.key.as_slice()));
    }
    merged.extend(current);
    self.restore_buffer(merged);
  }

  pub(crate) fn clear_state(&mut self) {
    self.buffer.clear();
    self.buffer_idx.clear();
    self.buffer_order_li.clear();
    self.flushed_key_li.clear();
    self.flush_active = 0;
    self.flush_committed = 0;
    self.lock_li.clear();
    self.lock_idx.clear();
  }

  /// Records successfully acquired locks and whether they are shared.
  ///
  /// A later exclusive acquisition of the same key promotes it out of the
  /// shared set, so commit only treats a key as shared-only when no exclusive
  /// lock ever replaced the shared one.
  pub(crate) fn remember_lock_li(&mut self, key_li: &[Vec<u8>], shared: bool) {
    for key in key_li {
      match self.lock_pos(key) {
        Some(pos) => {
          // A shared acquisition never downgrades a key this transaction
          // already holds exclusively, while an exclusive one always promotes.
          if !shared && let Some(entry) = self.lock_li.get_mut(pos) {
            entry.shared = false;
          }
        }
        None => {
          let pos = self.lock_li.len();
          idx_push(&mut self.lock_idx, key, pos);
          self.lock_li.push(LockEntry {
            key: key.clone(),
            shared,
          });
        }
      }
    }
  }

  /// Whether `key` is held through a shared lock and never through an
  /// exclusive one.
  #[inline]
  pub fn is_shared_lock(&self, key: &[u8]) -> bool {
    self
      .lock_pos(key)
      .and_then(|pos| self.lock_li.get(pos))
      .is_some_and(|entry| entry.shared)
  }

  /// Whether any held lock is shared-only.
  #[inline]
  pub fn held_shared_lock(&self) -> bool {
    self.lock_li.iter().any(|entry| entry.shared)
  }

  /// Whether pipelined flush is legal in the current state.
  #[inline]
  pub fn can_flush(&self) -> bool {
    self.mode == TxnMode::Optimistic && self.lock_li.is_empty()
  }

  /// Advances the flush generation.
  pub fn next_generation(&mut self) -> u64 {
    self.generation = self.generation.saturating_add(1);
    self.generation
  }

  /// Rejects work once the transaction finished.
  pub fn ensure_active(&self) -> KvResult<()> {
    match self.phase {
      TxnPhase::Undetermined => Err(KvError::RegionError(UNDETERMINED_COMMIT)),
      TxnPhase::Active { .. } => Ok(()),
      TxnPhase::CommitAttempted { .. } | TxnPhase::Committed { .. } | TxnPhase::RolledBack => {
        Err(KvError::RegionError("transaction is already finished"))
      }
    }
  }
}
