//! Transaction state shared by the real and mock clients.

use core::mem::{size_of, take};

use ihash::{HashMap, HashSet};
use smallvec::SmallVec;

use super::{MutationEntry, ReadMode, TxnCfg, TxnMode, UNDETERMINED_COMMIT};
use crate::error::{KvError, KvResult};

/// Keys persisted by pipelined flushes.
///
/// Membership is answered by a hash bucket that stores only offsets into the
/// insertion-ordered key list, so each key is kept exactly once instead of
/// being cloned into a separate set. A bucket hit is confirmed against the
/// original bytes, so a collision can never hide a distinct key.
#[derive(Debug, Clone, Default)]
pub(crate) struct FlushedKeySet {
  key_li: Vec<Vec<u8>>,
  idx_map: KeyIdxMap,
}

impl FlushedKeySet {
  /// Creates an empty set.
  pub fn new() -> Self {
    Self::default()
  }

  /// Records one persisted key, keeping only the first occurrence.
  pub fn insert(&mut self, key: Vec<u8>) {
    let hash = ihash::hash64(&key);
    let idx_map = &mut self.idx_map;
    let key_li = &mut self.key_li;
    let bucket = idx_map.entry(hash).or_default();
    if bucket
      .iter()
      .any(|&idx| key_li[idx as usize].as_slice() == key.as_slice())
    {
      return;
    }
    let idx = u32::try_from(key_li.len()).unwrap_or(u32::MAX);
    bucket.push(idx);
    key_li.push(key);
  }

  /// Whether `key` was persisted by a flush.
  #[inline]
  pub fn contains(&self, key: &[u8]) -> bool {
    self.idx_map.get(&ihash::hash64(key)).is_some_and(|bucket| {
      bucket
        .iter()
        .any(|&idx| self.key_li[idx as usize].as_slice() == key)
    })
  }

  /// First persisted key, in flush order.
  #[inline]
  pub fn first(&self) -> Option<&Vec<u8>> {
    self.key_li.first()
  }

  /// Copies the persisted keys in flush order.
  #[inline]
  pub fn clone_key_li(&self) -> Vec<Vec<u8>> {
    self.key_li.clone()
  }

  /// Drops every recorded key.
  pub fn clear(&mut self) {
    self.key_li.clear();
    self.idx_map.clear();
  }

  /// Removes the keys of one failed flush chunk and rebuilds the index.
  pub fn remove_li(&mut self, key_li: &[Vec<u8>]) {
    if key_li.is_empty() {
      return;
    }
    let remove_li: HashSet<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    self
      .key_li
      .retain(|key| !remove_li.contains(key.as_slice()));
    self.idx_map.clear();
    for (idx, key) in self.key_li.iter().enumerate() {
      idx_push(&mut self.idx_map, key, idx);
    }
  }
}

/// Hash-indexed lookup over a key vector that stores each key exactly once.
///
/// The bucket holds only offsets into the owning vector, and every hit is
/// confirmed against the original bytes, so a hash collision can never hide a
/// distinct key. This replaces the per-set `Vec<u8>` clones that used to keep a
/// second copy of every buffer and lock key.
type KeyIdxMap = HashMap<u64, SmallVec<[u32; 1]>>;

/// Appends `idx` to the bucket of `key`.
#[inline]
fn idx_push(idx_map: &mut KeyIdxMap, key: &[u8], idx: usize) {
  let idx = u32::try_from(idx).unwrap_or(u32::MAX);
  idx_map.entry(ihash::hash64(key)).or_default().push(idx);
}

/// Finds the offset of `key` in the indexed vector.
#[inline]
fn idx_find<T>(
  idx_map: &KeyIdxMap,
  key_li: &[T],
  key: &[u8],
  slot_key: impl Fn(&T) -> &[u8],
) -> Option<usize> {
  let bucket = idx_map.get(&ihash::hash64(key))?;
  // The buckets only grow, so the newest offset of a rewritten key is the
  // last one and wins over an older copy.
  bucket.iter().rev().copied().find_map(|idx| {
    let slot = key_li.get(idx as usize)?;
    (slot_key(slot) == key).then_some(idx as usize)
  })
}

/// State shared by the real and mock transactions.
#[derive(Debug, Clone)]
pub struct TxnState {
  /// Transaction start timestamp.
  pub start_ts: u64,
  /// Concurrency mode.
  pub mode: TxnMode,
  /// Read routing mode.
  pub read_mode: ReadMode,
  /// Primary logical key.
  pub primary: Option<Vec<u8>>,
  /// Buffered mutations that were not flushed yet.
  pub(crate) buffer: Vec<MutationEntry>,
  /// Latest buffer index per logical key for O(1) RYOW lookup.
  buffer_idx: KeyIdxMap,
  /// Logical keys pessimistically locked by this transaction.
  pub(crate) lock_li: Vec<Vec<u8>>,
  /// Offsets of `lock_li` by key hash for O(1) lock deduplication.
  lock_idx: KeyIdxMap,
  /// Whether the lock at the same `lock_li` offset is shared-only.
  shared_lock_flag: Vec<bool>,
  /// Logical keys already persisted by a pipelined flush.
  pub(crate) flushed_key_li: FlushedKeySet,
  /// Lease attached to every lock.
  pub lock_ttl_ms: u64,
  /// Transaction source marker.
  pub txn_source: u64,
  /// Nesting depth of `SAVEPOINT`.
  pub savepoint_depth: u32,
  /// Last pipelined flush generation; zero before the first flush.
  pub generation: u64,
  /// Current `for_update_ts` of a pessimistic transaction.
  pub for_update_ts: u64,
  /// Wait on active competing locks and retry write-conflict bumps when blocking.
  pub wait_on_active_lock: bool,
  /// Disable the one-phase commit fast path.
  pub forbid_one_pc: bool,
  /// Whether a pipelined flush already persisted part of the transaction.
  pub flushed: bool,
  /// Whether the transaction committed.
  pub committed: bool,
  /// Whether the transaction rolled back.
  pub rolled_back: bool,
  /// Whether a primary commit or one-phase prewrite was issued.
  pub commit_attempted: bool,
  /// Whether the issued commit may have landed but cannot be confirmed.
  pub commit_undetermined: bool,
}

impl TxnState {
  /// Creates the state of a fresh transaction.
  pub fn new(start_ts: u64, cfg: TxnCfg) -> Self {
    Self {
      start_ts,
      mode: cfg.mode,
      read_mode: cfg.read_mode,
      primary: None,
      buffer: Vec::new(),
      buffer_idx: HashMap::default(),
      lock_li: Vec::new(),
      lock_idx: HashMap::default(),
      shared_lock_flag: Vec::new(),
      flushed_key_li: FlushedKeySet::new(),
      lock_ttl_ms: cfg.lock_ttl_ms(),
      txn_source: cfg.txn_source,
      savepoint_depth: 0,
      generation: 0,
      for_update_ts: start_ts,
      wait_on_active_lock: cfg.wait_on_active_lock,
      forbid_one_pc: cfg.forbid_one_pc,
      flushed: false,
      committed: false,
      rolled_back: false,
      commit_attempted: false,
      commit_undetermined: false,
    }
  }

  /// Logic keys pessimistically locked by this transaction.
  #[inline]
  pub fn lock_key_li(&self) -> &[Vec<u8>] {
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
    self.flushed && self.flushed_key_li.contains(key)
  }

  /// Keys already persisted by a pipelined flush, in flush order.
  #[inline]
  pub fn flushed_key_li(&self) -> &[Vec<u8>] {
    &self.flushed_key_li.key_li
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
    idx_find(&self.lock_idx, &self.lock_li, key, |slot| slot.as_slice()).is_some()
  }

  /// Offset of `key` in `lock_li`, if held.
  #[inline]
  fn lock_pos(&self, key: &[u8]) -> Option<usize> {
    idx_find(&self.lock_idx, &self.lock_li, key, |slot| slot.as_slice())
  }

  /// Whether the transaction still accepts work.
  #[inline]
  pub fn is_active(&self) -> bool {
    !self.committed && !self.rolled_back && !self.commit_undetermined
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
  pub fn forget_lock_li(&mut self, key_li: &[Vec<u8>]) {
    if key_li.is_empty() {
      return;
    }
    let remove_li: HashSet<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    let mut pos = 0;
    while pos < self.lock_li.len() {
      if remove_li.contains(self.lock_li[pos].as_slice()) {
        self.lock_li.remove(pos);
        self.shared_lock_flag.remove(pos);
      } else {
        pos += 1;
      }
    }
    self.rebuild_lock_idx();
    self.refresh_primary();
  }

  /// Rebuilds the lock hash index after structural changes.
  fn rebuild_lock_idx(&mut self) {
    self.lock_idx.clear();
    for (pos, key) in self.lock_li.iter().enumerate() {
      idx_push(&mut self.lock_idx, key, pos);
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
      slot.as_slice()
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
    let idx = self.buffer.len();
    idx_push(&mut self.buffer_idx, &entry.key, idx);
    self.buffer.push(entry);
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
    take(&mut self.buffer)
  }

  pub(crate) fn restore_buffer(&mut self, buffer: Vec<MutationEntry>) {
    self.buffer_idx.clear();
    for (idx, entry) in buffer.iter().enumerate() {
      idx_push(&mut self.buffer_idx, &entry.key, idx);
    }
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
    self.flushed_key_li.clear();
    self.lock_li.clear();
    self.lock_idx.clear();
    self.shared_lock_flag.clear();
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
          if !shared {
            self.shared_lock_flag[pos] = false;
          }
        }
        None => {
          let pos = self.lock_li.len();
          idx_push(&mut self.lock_idx, key, pos);
          self.lock_li.push(key.clone());
          self.shared_lock_flag.push(shared);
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
      .is_some_and(|pos| self.shared_lock_flag.get(pos).copied().unwrap_or(false))
  }

  /// Whether any held lock is shared-only.
  #[inline]
  pub fn held_shared_lock(&self) -> bool {
    self.shared_lock_flag.iter().any(|shared| *shared)
  }

  /// Whether pipelined flush is legal in the current state.
  #[inline]
  pub fn can_flush(&self) -> bool {
    self.mode == TxnMode::Optimistic && self.lock_li.is_empty() && self.savepoint_depth == 0
  }

  /// Advances the flush generation.
  pub fn next_generation(&mut self) -> u64 {
    self.generation = self.generation.saturating_add(1);
    self.generation
  }

  /// Rejects work once the transaction finished.
  pub fn ensure_active(&self) -> KvResult<()> {
    if self.commit_undetermined {
      return Err(KvError::RegionError(UNDETERMINED_COMMIT));
    }
    if !self.is_active() {
      return Err(KvError::RegionError("transaction is already finished"));
    }
    Ok(())
  }
}
