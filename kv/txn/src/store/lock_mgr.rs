//! Shared per-shard `!Send` pessimistic lock manager with O(1) slot lookup,
//! FIFO wait queues, wait-for-graph deadlock detection, and single-clock heap expiry.

use core::{
  cell::{Cell, RefCell},
  cmp::Reverse,
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{
  collections::{BTreeSet, BinaryHeap, VecDeque},
  ops::Bound,
  rc::Rc,
};

use anydb_spi_kv::{KvErr, KvResult, LockMode, LockWaitPolicy};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio_exec::{Deadline, timeout_at, try_now_ms};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{check_deadline, deadline_to_ns};

const DEFAULT_LEASE_TTL_MS: u64 = 30_000;
const HEAP_COMPACT_SLACK: usize = 128;

type UndoEntry = (Vec<u8>, Option<LockMode>);
type HeldByTxnMap = HashMap<(u64, ShardId), HashSet<Vec<u8>>>;
type ShardKeySlotMap = HashMap<ShardId, HashMap<Vec<u8>, KeySlot>>;
type ExpiryHeap = BinaryHeap<Reverse<(u64, u64, ShardId, Vec<u8>)>>;

/// Clock source driving pessimistic lock lease expiration.
#[derive(Clone, Default)]
pub enum PessLockClock {
  /// Reads live monotonic milliseconds from `hio_exec::try_now_ms()`.
  #[default]
  Monotonic,
  /// Uses a caller-provided logical millisecond cell (deterministic testing).
  Custom(Rc<Cell<u64>>),
}

impl PessLockClock {
  #[inline]
  pub(crate) fn now_ms(&self) -> Option<u64> {
    match self {
      Self::Monotonic => try_now_ms().ok(),
      Self::Custom(cell) => Some(cell.get()),
    }
  }
}

pub(super) struct LockReq {
  pub(super) txn_id: u64,
  pub(super) mode: LockMode,
  pub(super) primary: Vec<u8>,
  pub(super) wait: LockWaitPolicy,
  pub(super) deadline: Option<DeadlineMs>,
}

/// Parameters for acquiring one pessimistic key lock on a shard.
pub struct PessAcquireCtx<'a> {
  /// Target shard identifier.
  pub shard: ShardId,
  /// Optional shard epoch attached to the holder lease.
  pub epoch: Option<Epoch>,
  /// Requesting transaction identifier.
  pub txn_id: u64,
  /// Target user key bytes.
  pub key: &'a [u8],
  /// Transaction primary key bytes.
  pub primary: &'a [u8],
  /// Requested pessimistic lock mode.
  pub mode: LockMode,
  /// Wait policy when conflicting holders/waiters exist.
  pub wait: LockWaitPolicy,
  /// Optional lease TTL in milliseconds (`Some(0)` uses default 30s; `None` disables TTL).
  pub lease_ttl_ms: Option<u64>,
}

/// Parameters for waiting on a queued pessimistic lock waiter entry.
pub struct PessWaitCtx<'a> {
  /// Target shard identifier.
  pub shard: ShardId,
  /// Target user key bytes.
  pub key: &'a [u8],
  /// Waiter queue identifier allocated by [`PessLockMgr::try_acquire_key`].
  pub waiter_id: u64,
  /// Requesting transaction identifier.
  pub txn_id: u64,
  /// Requested pessimistic lock mode.
  pub mode: LockMode,
  /// Optional request deadline in monotonic milliseconds.
  pub deadline: Option<DeadlineMs>,
}

/// Outcome of a single non-blocking key lock attempt.
pub enum PessTryAcquire {
  /// Lock granted; yields the caller's previous held mode on re-entrant/upgrade acquisition.
  Granted(Option<LockMode>),
  /// Lock conflicts under [`LockWaitPolicy::NoWait`].
  NoWaitLocked,
  /// Waiting would create a cycle in the wait-for graph.
  ConflictDeadlock,
  /// Waiter entry queued; caller must wait with [`PessLockMgr::wait_for_key`].
  MustWait(PessWaiterGuard),
  /// Existing waiter still blocked behind conflicting holders or earlier waiters.
  StillWaiting,
}

#[derive(Debug, Clone)]
struct KeyLock {
  txn_id: u64,
  mode: LockMode,
  primary: Vec<u8>,
  epoch: Option<Epoch>,
  lock_gen: u64,
  expire_ms: Option<u64>,
}

impl KeyLock {
  #[inline]
  fn is_expired(&self, now_ms: Option<u64>) -> bool {
    matches!((now_ms, self.expire_ms), (Some(now), Some(exp)) if now >= exp)
  }
}

struct WaitEntry {
  waiter_id: u64,
  txn_id: u64,
  mode: LockMode,
  waker: Option<Waker>,
}

#[derive(Default)]
struct KeySlot {
  holder_li: Vec<KeyLock>,
  waiter_li: VecDeque<WaitEntry>,
}

struct PessLockInner {
  clock: PessLockClock,
  slots: ShardKeySlotMap,
  shard_keys: HashMap<ShardId, BTreeSet<Vec<u8>>>,
  shard_epochs: HashMap<ShardId, HashMap<Option<Epoch>, usize>>,
  held_by_txn: HeldByTxnMap,
  waiting_on: HashMap<u64, (ShardId, Vec<u8>)>,
  expiry_heap: ExpiryHeap,
  next_waiter_id: u64,
  next_lock_gen: u64,
  active_slot_cnt: usize,
  total_waiter_cnt: usize,
  live_lock_cnt: usize,
  probe_cnt: u64,
}

impl PessLockInner {
  fn new(clock: PessLockClock) -> Self {
    Self {
      clock,
      slots: HashMap::new(),
      shard_keys: HashMap::new(),
      shard_epochs: HashMap::new(),
      held_by_txn: HashMap::new(),
      waiting_on: HashMap::new(),
      expiry_heap: BinaryHeap::new(),
      next_waiter_id: 1,
      next_lock_gen: 1,
      active_slot_cnt: 0,
      total_waiter_cnt: 0,
      live_lock_cnt: 0,
      probe_cnt: 0,
    }
  }

  #[inline]
  fn bump_probe(&mut self, n: u64) {
    self.probe_cnt = self.probe_cnt.saturating_add(n);
  }

  fn dec_shard_epoch(&mut self, shard: ShardId, epoch: Option<Epoch>) {
    if let Some(ep_map) = self.shard_epochs.get_mut(&shard) {
      if let Some(cnt) = ep_map.get_mut(&epoch) {
        *cnt = cnt.saturating_sub(1);
        if *cnt == 0 {
          ep_map.remove(&epoch);
        }
      }
      if ep_map.is_empty() {
        self.shard_epochs.remove(&shard);
      }
    }
  }

  fn inc_shard_epoch(&mut self, shard: ShardId, epoch: Option<Epoch>) {
    *self
      .shard_epochs
      .entry(shard)
      .or_default()
      .entry(epoch)
      .or_insert(0) += 1;
  }

  fn cleanup_key_if_empty(&mut self, shard: ShardId, key: &[u8]) {
    let remove_key = self
      .slots
      .get(&shard)
      .and_then(|m| m.get(key))
      .is_some_and(|s| s.holder_li.is_empty() && s.waiter_li.is_empty());
    if !remove_key {
      return;
    }
    if let Some(m) = self.slots.get_mut(&shard) {
      m.remove(key);
      if m.is_empty() {
        self.slots.remove(&shard);
      }
    }
    if let Some(key_set) = self.shard_keys.get_mut(&shard) {
      key_set.remove(key);
      if key_set.is_empty() {
        self.shard_keys.remove(&shard);
      }
    }
  }

  fn remove_held_by_txn(&mut self, txn_id: u64, shard: ShardId, key: &[u8]) {
    if let Some(set) = self.held_by_txn.get_mut(&(txn_id, shard)) {
      set.remove(key);
      if set.is_empty() {
        self.held_by_txn.remove(&(txn_id, shard));
      }
    }
  }

  fn compact_heap_if_needed(&mut self) {
    let limit = self
      .live_lock_cnt
      .saturating_mul(2)
      .saturating_add(HEAP_COMPACT_SLACK);
    if self.expiry_heap.len() <= limit {
      return;
    }
    self.expiry_heap.clear();
    for (&shard, m) in &self.slots {
      for (key, slot) in m {
        for h in &slot.holder_li {
          if let Some(exp_ms) = h.expire_ms {
            self
              .expiry_heap
              .push(Reverse((exp_ms, h.lock_gen, shard, key.clone())));
          }
        }
      }
    }
  }

  fn grant_lock(&mut self, ctx: &PessAcquireCtx<'_>) -> Option<LockMode> {
    let expire_ms = ctx.lease_ttl_ms.and_then(|raw_ttl| {
      let ttl = if raw_ttl == 0 {
        DEFAULT_LEASE_TTL_MS
      } else {
        raw_ttl
      };
      self.clock.now_ms().map(|now| now.saturating_add(ttl))
    });
    let lock_gen = self.next_lock_gen;
    self.next_lock_gen = self.next_lock_gen.wrapping_add(1).max(1);

    let key_vec = ctx.key.to_vec();
    let shard_map = self.slots.entry(ctx.shard).or_default();
    let is_new_slot = !shard_map.contains_key(ctx.key);
    let existing_prev = if let Some(slot) = shard_map.get_mut(ctx.key)
      && let Some(existing) = slot.holder_li.iter_mut().find(|h| h.txn_id == ctx.txn_id)
    {
      let prev = existing.mode;
      let old_epoch = existing.epoch;
      if ctx.mode == LockMode::Exclusive {
        existing.mode = LockMode::Exclusive;
      }
      existing.primary.clear();
      existing.primary.extend_from_slice(ctx.primary);
      existing.epoch = ctx.epoch;
      existing.lock_gen = lock_gen;
      existing.expire_ms = expire_ms;
      if old_epoch != ctx.epoch {
        self.dec_shard_epoch(ctx.shard, old_epoch);
        self.inc_shard_epoch(ctx.shard, ctx.epoch);
      }
      Some(Some(prev))
    } else {
      None
    };

    if let Some(prev_opt) = existing_prev {
      if let Some(exp_ms) = expire_ms {
        self
          .expiry_heap
          .push(Reverse((exp_ms, lock_gen, ctx.shard, key_vec)));
        self.compact_heap_if_needed();
      }
      return prev_opt;
    }

    if is_new_slot {
      self
        .shard_keys
        .entry(ctx.shard)
        .or_default()
        .insert(key_vec.clone());
    }
    let slot = self
      .slots
      .entry(ctx.shard)
      .or_default()
      .entry(key_vec.clone())
      .or_default();
    if slot.holder_li.is_empty() {
      self.active_slot_cnt += 1;
    }
    slot.holder_li.push(KeyLock {
      txn_id: ctx.txn_id,
      mode: ctx.mode,
      primary: ctx.primary.to_vec(),
      epoch: ctx.epoch,
      lock_gen,
      expire_ms,
    });
    self.live_lock_cnt += 1;
    self.inc_shard_epoch(ctx.shard, ctx.epoch);
    self
      .held_by_txn
      .entry((ctx.txn_id, ctx.shard))
      .or_default()
      .insert(key_vec.clone());
    if let Some(exp_ms) = expire_ms {
      self
        .expiry_heap
        .push(Reverse((exp_ms, lock_gen, ctx.shard, key_vec)));
      self.compact_heap_if_needed();
    }
    None
  }

  fn would_deadlock(
    &self,
    shard: ShardId,
    waiter_txn: u64,
    target_key: &[u8],
    mode: LockMode,
  ) -> bool {
    let mut stack = Vec::new();
    let mut visited = HashSet::new();

    if let Some(slot) = self.slots.get(&shard).and_then(|m| m.get(target_key)) {
      for h in &slot.holder_li {
        if h.txn_id != waiter_txn && modes_conflict(h.mode, mode) {
          stack.push(h.txn_id);
        }
      }
      for w in &slot.waiter_li {
        if w.txn_id != waiter_txn && modes_conflict(w.mode, mode) {
          stack.push(w.txn_id);
        }
      }
    }

    while let Some(cur) = stack.pop() {
      if cur == waiter_txn {
        return true;
      }
      if !visited.insert(cur) {
        continue;
      }
      let Some((blocked_shard, blocked_key)) = self.waiting_on.get(&cur) else {
        continue;
      };
      let Some(slot) = self
        .slots
        .get(blocked_shard)
        .and_then(|m| m.get(blocked_key))
      else {
        continue;
      };
      let cur_mode = slot
        .waiter_li
        .iter()
        .find(|w| w.txn_id == cur)
        .map_or(LockMode::Exclusive, |w| w.mode);
      for h in &slot.holder_li {
        if h.txn_id != cur && modes_conflict(h.mode, cur_mode) {
          stack.push(h.txn_id);
        }
      }
      for w in &slot.waiter_li {
        if w.txn_id == cur {
          break;
        }
        if modes_conflict(w.mode, cur_mode) {
          stack.push(w.txn_id);
        }
      }
    }
    false
  }

  fn remove_waiter(
    &mut self,
    shard: ShardId,
    key: &[u8],
    waiter_id: u64,
    txn_id: u64,
  ) -> Vec<Waker> {
    if self
      .waiting_on
      .get(&txn_id)
      .is_some_and(|(s, k)| *s == shard && k.as_slice() == key)
    {
      self.waiting_on.remove(&txn_id);
    }
    let w = if let Some(slot) = self.slots.get_mut(&shard).and_then(|m| m.get_mut(key)) {
      let before = slot.waiter_li.len();
      slot.waiter_li.retain(|w| w.waiter_id != waiter_id);
      let removed = before.saturating_sub(slot.waiter_li.len());
      self.total_waiter_cnt = self.total_waiter_cnt.saturating_sub(removed);
      collect_wakers_for_key(slot)
    } else {
      Vec::new()
    };
    self.cleanup_key_if_empty(shard, key);
    w
  }

  fn remove_holder_from_slot(
    &mut self,
    shard: ShardId,
    key: &[u8],
    txn_id: u64,
    _remove_held: bool,
  ) -> Vec<Waker> {
    self.evict_holders_if(shard, key, true, false, |h| h.txn_id == txn_id)
  }

  fn revert_change(
    &mut self,
    shard: ShardId,
    txn_id: u64,
    key: &[u8],
    prev_mode: Option<LockMode>,
  ) -> Vec<Waker> {
    let Some(old_mode) = prev_mode else {
      return self.remove_holder_from_slot(shard, key, txn_id, true);
    };
    let w = if let Some(slot) = self.slots.get_mut(&shard).and_then(|m| m.get_mut(key)) {
      if let Some(h) = slot.holder_li.iter_mut().find(|h| h.txn_id == txn_id) {
        h.mode = old_mode;
      }
      collect_wakers_for_key(slot)
    } else {
      Vec::new()
    };
    self.cleanup_key_if_empty(shard, key);
    w
  }

  fn evict_holders_if<P>(
    &mut self,
    shard: ShardId,
    key: &[u8],
    bump_probe: bool,
    wake_all_waiters: bool,
    mut pred: P,
  ) -> Vec<Waker>
  where
    P: FnMut(&KeyLock) -> bool,
  {
    let mut removed: Vec<(u64, Option<Epoch>)> = Vec::new();
    let mut wakers = Vec::new();
    if let Some(slot) = self.slots.get_mut(&shard).and_then(|m| m.get_mut(key)) {
      if bump_probe {
        self.probe_cnt = self.probe_cnt.saturating_add(1);
      }
      let was_non_empty = !slot.holder_li.is_empty();
      let mut i = 0;
      while i < slot.holder_li.len() {
        if pred(&slot.holder_li[i]) {
          let h = slot.holder_li.swap_remove(i);
          removed.push((h.txn_id, h.epoch));
          self.live_lock_cnt = self.live_lock_cnt.saturating_sub(1);
        } else {
          i += 1;
        }
      }
      if !removed.is_empty() && was_non_empty && slot.holder_li.is_empty() {
        self.active_slot_cnt = self.active_slot_cnt.saturating_sub(1);
      }
      if wake_all_waiters {
        if !removed.is_empty() {
          for w in &mut slot.waiter_li {
            if let Some(waker) = w.waker.take() {
              wakers.push(waker);
            }
          }
        }
      } else if !removed.is_empty() {
        wakers = collect_wakers_for_key(slot);
      }
    }
    for (txn_id, ep) in removed {
      self.dec_shard_epoch(shard, ep);
      self.remove_held_by_txn(txn_id, shard, key);
    }
    self.cleanup_key_if_empty(shard, key);
    wakers
  }

  fn purge_expired(&mut self) -> Vec<Waker> {
    if self.expiry_heap.is_empty() {
      return Vec::new();
    }
    let Some(now_ms) = self.clock.now_ms() else {
      return Vec::new();
    };
    let mut wakers = Vec::new();
    while let Some(Reverse((exp, _, _, _))) = self.expiry_heap.peek() {
      if *exp > now_ms {
        break;
      }
      let Some(Reverse((_, gen_id, shard, key))) = self.expiry_heap.pop() else {
        break;
      };
      wakers.extend(self.evict_holders_if(shard, &key, true, false, |h| {
        h.lock_gen == gen_id && h.is_expired(Some(now_ms))
      }));
    }
    wakers
  }

  fn evict_mismatched_key_epoch(
    &mut self,
    shard: ShardId,
    key: &[u8],
    live_epoch: Epoch,
  ) -> Vec<Waker> {
    self.evict_holders_if(shard, key, false, false, |h| {
      h.epoch.is_some_and(|ep| ep != live_epoch)
    })
  }

  fn purge_shard_matching<F>(
    &mut self,
    shard: ShardId,
    mut should_evict: F,
    wake_waiters: bool,
  ) -> Vec<Waker>
  where
    F: FnMut(Option<Epoch>) -> bool,
  {
    let Some(keys) = self
      .shard_keys
      .get(&shard)
      .map(|s| s.iter().cloned().collect::<Vec<_>>())
    else {
      return Vec::new();
    };
    let mut wakers = Vec::new();
    for key in keys {
      if wake_waiters
        && let Some(slot) = self.slots.get_mut(&shard).and_then(|m| m.get_mut(&key))
      {
        for w in &mut slot.waiter_li {
          if let Some(waker) = w.waker.take() {
            wakers.push(waker);
          }
        }
      }
      wakers.extend(self.evict_holders_if(shard, &key, true, wake_waiters, |h| {
        should_evict(h.epoch)
      }));
    }
    wakers
  }

  fn purge_stale_shards<F>(&mut self, mut is_stale: F) -> Vec<Waker>
  where
    F: FnMut(ShardId, Option<Epoch>) -> bool,
  {
    let shards: Vec<ShardId> = self.shard_keys.keys().copied().collect();
    let mut wakers = Vec::new();
    for shard in shards {
      let whole_stale = is_stale(shard, None);
      let any_epoch_stale = self
        .shard_epochs
        .get(&shard)
        .is_some_and(|m| m.keys().any(|&ep| is_stale(shard, ep)));
      if !whole_stale && !any_epoch_stale {
        continue;
      }
      wakers.extend(self.purge_shard_matching(shard, |ep| is_stale(shard, ep), whole_stale));
    }
    wakers
  }

  fn unlock_keys_inner<K: AsRef<[u8]>>(
    &mut self,
    shard: ShardId,
    txn_id: u64,
    key_li: &[K],
  ) -> Vec<Waker> {
    let mut out = Vec::new();
    for key in key_li {
      out.extend(self.remove_holder_from_slot(shard, key.as_ref(), txn_id, true));
    }
    out
  }

  fn release_txn_shard_inner(&mut self, shard: ShardId, txn_id: u64) -> Vec<Waker> {
    let Some(held_keys) = self.held_by_txn.remove(&(txn_id, shard)) else {
      return Vec::new();
    };
    let mut out = Vec::new();
    for key in held_keys {
      out.extend(self.remove_holder_from_slot(shard, &key, txn_id, false));
    }
    out
  }
}

#[inline]
const fn modes_conflict(a: LockMode, b: LockMode) -> bool {
  !matches!((a, b), (LockMode::Shared, LockMode::Shared))
}

fn holders_conflict(holder_li: &[KeyLock], txn_id: u64, mode: LockMode) -> bool {
  holder_li
    .iter()
    .any(|h| h.txn_id != txn_id && modes_conflict(h.mode, mode))
}

fn can_acquire_now(slot: &KeySlot, txn_id: u64, mode: LockMode, waiter_id: Option<u64>) -> bool {
  if holders_conflict(&slot.holder_li, txn_id, mode) {
    return false;
  }
  if slot.holder_li.iter().any(|h| h.txn_id == txn_id) {
    return true;
  }
  if slot.waiter_li.is_empty() {
    return true;
  }
  for w in &slot.waiter_li {
    if waiter_id == Some(w.waiter_id) {
      break;
    }
    if mode == LockMode::Exclusive || w.mode == LockMode::Exclusive {
      return false;
    }
  }
  true
}

fn collect_wakers_for_key(slot: &KeySlot) -> Vec<Waker> {
  let mut out = Vec::new();
  let mut woke_shared = false;
  for w in &slot.waiter_li {
    if holders_conflict(&slot.holder_li, w.txn_id, w.mode) {
      break;
    }
    match w.mode {
      LockMode::Exclusive => {
        if !woke_shared && let Some(waker) = &w.waker {
          out.push(waker.clone());
        }
        break;
      }
      LockMode::Shared => {
        woke_shared = true;
        if let Some(waker) = &w.waker {
          out.push(waker.clone());
        }
      }
    }
  }
  out
}

fn wake_all(waker_li: Vec<Waker>) {
  for waker in waker_li {
    waker.wake();
  }
}

/// Shareable single-core `!Send` pessimistic lock manager shared by single-shard
/// [`crate::LsmKvStore`] and multi-shard RPC lock services.
#[derive(Clone)]
pub struct PessLockMgr {
  inner: Rc<RefCell<PessLockInner>>,
}

impl Default for PessLockMgr {
  fn default() -> Self {
    Self::new()
  }
}

impl PessLockMgr {
  /// Creates a pessimistic lock manager backed by `hio_exec::try_now_ms()`.
  pub fn new() -> Self {
    Self::with_clock(PessLockClock::Monotonic)
  }

  /// Creates a pessimistic lock manager driven by a caller-supplied [`PessLockClock`].
  pub fn with_clock(clock: PessLockClock) -> Self {
    Self {
      inner: Rc::new(RefCell::new(PessLockInner::new(clock))),
    }
  }

  /// Starts a rollback-safe RAII lock batch guard on `shard` for `txn_id`.
  pub fn begin_batch(&self, shard: ShardId, txn_id: u64, cap: usize) -> PessBatchGuard {
    PessBatchGuard::new(self.clone(), shard, txn_id, cap)
  }

  /// Cumulative slot/heap probes performed on this lock manager.
  pub fn probe_cnt(&self) -> u64 {
    self.inner.borrow().probe_cnt
  }

  /// Number of keys currently holding at least one active lock.
  pub fn active_lock_cnt(&self) -> usize {
    self.inner.borrow().active_slot_cnt
  }

  /// Number of queued lock waiters across all shards and keys.
  pub fn active_waiter_cnt(&self) -> usize {
    self.inner.borrow().total_waiter_cnt
  }

  pub(super) fn waiter_cnt_on(&self, shard: ShardId, key: &[u8]) -> usize {
    self
      .inner
      .borrow()
      .slots
      .get(&shard)
      .and_then(|m| m.get(key))
      .map_or(0, |s| s.waiter_li.len())
  }

  pub(super) fn lock_primary(&self, shard: ShardId, key: &[u8]) -> Option<Vec<u8>> {
    self
      .inner
      .borrow()
      .slots
      .get(&shard)
      .and_then(|m| m.get(key))
      .and_then(|s| s.holder_li.first())
      .map(|h| h.primary.clone())
  }

  /// Purges all expired holder locks according to the manager clock.
  pub fn purge_expired(&self) {
    let wakers = self.inner.borrow_mut().purge_expired();
    wake_all(wakers);
  }

  /// Evicts locks belonging to shards or epochs matched by `is_stale`.
  pub fn purge_stale_shards<F>(&self, is_stale: F)
  where
    F: FnMut(ShardId, Option<Epoch>) -> bool,
  {
    let wakers = self.inner.borrow_mut().purge_stale_shards(is_stale);
    wake_all(wakers);
  }

  /// Evicts all locks held on `shard` and wakes any queued waiters.
  pub fn purge_shard(&self, shard: ShardId) {
    let wakers = self
      .inner
      .borrow_mut()
      .purge_shard_matching(shard, |_| true, true);
    wake_all(wakers);
  }

  /// Evicts locks held on `shard` whose recorded epoch disagrees with `live_epoch`.
  pub fn purge_shard_mismatched_epoch(&self, shard: ShardId, live_epoch: Epoch) {
    let wakers = self.inner.borrow_mut().purge_shard_matching(
      shard,
      |ep| ep.is_some_and(|e| e != live_epoch),
      false,
    );
    wake_all(wakers);
  }

  /// Verifies no foreign transaction currently holds a pessimistic lock on `(shard, key)`.
  pub fn check_write_conflict(
    &self,
    shard: ShardId,
    writer_txn_id: u64,
    key: &[u8],
    live_epoch: Option<Epoch>,
  ) -> KvResult<()> {
    let wakers = {
      let mut inner = self.inner.borrow_mut();
      let mut out = inner.purge_expired();
      if let Some(ep) = live_epoch {
        out.extend(inner.evict_mismatched_key_epoch(shard, key, ep));
      }
      out
    };
    wake_all(wakers);

    let mut inner = self.inner.borrow_mut();
    inner.bump_probe(1);
    let Some(slot) = inner.slots.get(&shard).and_then(|m| m.get(key)) else {
      return Ok(());
    };
    if slot.holder_li.iter().any(|h| h.txn_id != writer_txn_id) {
      return Err(KvErr::KeyLocked);
    }
    Ok(())
  }

  /// Returns `true` if any active lock falls within `[start, end)` on `shard`.
  pub fn has_lock_in_range(
    &self,
    shard: ShardId,
    start: &[u8],
    end: &[u8],
    live_epoch: Option<Epoch>,
  ) -> bool {
    self.purge_expired();
    let upper = if end.is_empty() {
      Bound::Unbounded
    } else {
      Bound::Excluded(end)
    };
    let candidates: Vec<Vec<u8>> = {
      let inner = self.inner.borrow();
      let Some(key_set) = inner.shard_keys.get(&shard) else {
        return false;
      };
      key_set
        .range::<[u8], _>((Bound::Included(start), upper))
        .cloned()
        .collect()
    };
    if let Some(ep) = live_epoch {
      let mut wakers = Vec::new();
      {
        let mut inner = self.inner.borrow_mut();
        for key in &candidates {
          wakers.extend(inner.evict_mismatched_key_epoch(shard, key, ep));
        }
      }
      wake_all(wakers);
    }
    let inner = self.inner.borrow();
    candidates.iter().any(|key| {
      inner
        .slots
        .get(&shard)
        .and_then(|m| m.get(key))
        .is_some_and(|slot| !slot.holder_li.is_empty())
    })
  }

  /// Attempts immediate lock acquisition or enqueues a waiter guard on contention.
  pub fn try_acquire_key(
    &self,
    ctx: &PessAcquireCtx<'_>,
    existing_waiter: Option<u64>,
    live_epoch: Option<Epoch>,
  ) -> PessTryAcquire {
    let (outcome, wakers) = {
      let mut inner = self.inner.borrow_mut();
      let mut out_wakers = inner.purge_expired();
      if let Some(ep) = live_epoch {
        out_wakers.extend(inner.evict_mismatched_key_epoch(ctx.shard, ctx.key, ep));
      }
      inner.bump_probe(1);
      let can_now = inner
        .slots
        .get(&ctx.shard)
        .and_then(|m| m.get(ctx.key))
        .is_none_or(|s| can_acquire_now(s, ctx.txn_id, ctx.mode, existing_waiter));
      if can_now {
        if let Some(waiter_id) = existing_waiter {
          out_wakers.extend(inner.remove_waiter(ctx.shard, ctx.key, waiter_id, ctx.txn_id));
        }
        let prev = inner.grant_lock(ctx);
        if ctx.mode == LockMode::Shared
          && let Some(slot) = inner.slots.get(&ctx.shard).and_then(|m| m.get(ctx.key))
        {
          out_wakers.extend(collect_wakers_for_key(slot));
        }
        (PessTryAcquire::Granted(prev), out_wakers)
      } else if existing_waiter.is_some() {
        (PessTryAcquire::StillWaiting, out_wakers)
      } else if ctx.wait == LockWaitPolicy::NoWait {
        (PessTryAcquire::NoWaitLocked, out_wakers)
      } else if inner.would_deadlock(ctx.shard, ctx.txn_id, ctx.key, ctx.mode) {
        (PessTryAcquire::ConflictDeadlock, out_wakers)
      } else {
        let waiter_id = inner.next_waiter_id;
        inner.next_waiter_id = inner.next_waiter_id.wrapping_add(1).max(1);
        let key_vec = ctx.key.to_vec();
        let is_new = !inner
          .slots
          .get(&ctx.shard)
          .is_some_and(|m| m.contains_key(ctx.key));
        if is_new {
          inner
            .shard_keys
            .entry(ctx.shard)
            .or_default()
            .insert(key_vec.clone());
        }
        let slot = inner
          .slots
          .entry(ctx.shard)
          .or_default()
          .entry(key_vec.clone())
          .or_default();
        slot.waiter_li.push_back(WaitEntry {
          waiter_id,
          txn_id: ctx.txn_id,
          mode: ctx.mode,
          waker: None,
        });
        inner.total_waiter_cnt += 1;
        inner
          .waiting_on
          .insert(ctx.txn_id, (ctx.shard, key_vec.clone()));
        (
          PessTryAcquire::MustWait(PessWaiterGuard::new(
            self.clone(),
            ctx.shard,
            key_vec,
            waiter_id,
            ctx.txn_id,
          )),
          out_wakers,
        )
      }
    };
    wake_all(wakers);
    outcome
  }

  /// Waits until queued waiter `ctx.waiter_id` becomes eligible to acquire the key or times out.
  pub async fn wait_for_key(&self, ctx: &PessWaitCtx<'_>) -> KvResult<()> {
    check_deadline(ctx.deadline)?;
    let fut = LockWaitFut {
      mgr: self.clone(),
      shard: ctx.shard,
      key: ctx.key.to_vec(),
      waiter_id: ctx.waiter_id,
      txn_id: ctx.txn_id,
      mode: ctx.mode,
      deadline: ctx.deadline,
    };
    if let Some(limit_ns) = deadline_to_ns(ctx.deadline)? {
      return match timeout_at(Deadline::Ns(limit_ns), fut).await {
        Ok(res) => res,
        Err(_) => Err(KvErr::LockTimeout),
      };
    }
    fut.await
  }

  /// Releases specific held keys for `txn_id` on `shard` and wakes next eligible waiters.
  pub fn unlock_keys<K: AsRef<[u8]>>(&self, shard: ShardId, txn_id: u64, key_li: &[K]) {
    let wakers = self
      .inner
      .borrow_mut()
      .unlock_keys_inner(shard, txn_id, key_li);
    wake_all(wakers);
  }

  /// Releases all held locks owned by `txn_id` on `shard` and wakes next eligible waiters.
  pub fn release_txn_shard(&self, shard: ShardId, txn_id: u64) {
    let wakers = self.inner.borrow_mut().release_txn_shard_inner(shard, txn_id);
    wake_all(wakers);
  }

  /// Atomically reserves exclusive write locks on pre-sorted keys on shard 0.
  pub(super) fn try_reserve_exclusive_sorted(
    &self,
    txn_id: u64,
    sorted_keys: &[Vec<u8>],
    primary: &[u8],
  ) -> KvResult<()> {
    let mut inner = self.inner.borrow_mut();
    for key in sorted_keys {
      if let Some(slot) = inner.slots.get(&ShardId(0)).and_then(|m| m.get(key))
        && holders_conflict(&slot.holder_li, txn_id, LockMode::Exclusive)
      {
        return Err(KvErr::KeyLocked);
      }
    }
    for key in sorted_keys {
      let ctx = PessAcquireCtx {
        shard: ShardId(0),
        epoch: None,
        txn_id,
        key,
        primary,
        mode: LockMode::Exclusive,
        wait: LockWaitPolicy::NoWait,
        lease_ttl_ms: None,
      };
      let _ = inner.grant_lock(&ctx);
    }
    Ok(())
  }

  /// Acquires locks on shard 0 in canonical sorted key order with rollback on error or cancellation.
  pub(super) async fn lock_batch_sorted(&self, req: &LockReq, key_li: &[&[u8]]) -> KvResult<()> {
    for key in key_li {
      if key.is_empty() {
        return Err(KvErr::InvalidRange);
      }
    }
    if key_li.is_empty() {
      return Ok(());
    }
    let mut sorted_keys: Vec<Vec<u8>> = key_li.iter().map(|k| (*k).to_vec()).collect();
    sorted_keys.sort();
    sorted_keys.dedup();

    let mut guard = self.begin_batch(ShardId(0), req.txn_id, sorted_keys.len());
    for key in &sorted_keys {
      let prev_mode = self.lock_one_key(req, key).await?;
      guard.push(key.clone(), prev_mode);
    }
    guard.commit();
    Ok(())
  }

  async fn lock_one_key(&self, req: &LockReq, key: &[u8]) -> KvResult<Option<LockMode>> {
    check_deadline(req.deadline)?;
    let ctx = PessAcquireCtx {
      shard: ShardId(0),
      epoch: None,
      txn_id: req.txn_id,
      key,
      primary: req.primary.as_slice(),
      mode: req.mode,
      wait: req.wait,
      lease_ttl_ms: None,
    };
    let mut waiter_guard: Option<PessWaiterGuard> = None;
    loop {
      let existing_waiter = waiter_guard.as_ref().map(PessWaiterGuard::waiter_id);
      match self.try_acquire_key(&ctx, existing_waiter, None) {
        PessTryAcquire::Granted(prev_mode) => {
          if let Some(wg) = waiter_guard.take() {
            wg.disarm();
          }
          return Ok(prev_mode);
        }
        PessTryAcquire::NoWaitLocked => return Err(KvErr::KeyLocked),
        PessTryAcquire::ConflictDeadlock => return Err(KvErr::Conflict),
        PessTryAcquire::MustWait(wg) => {
          let waiter_id = wg.waiter_id();
          waiter_guard = Some(wg);
          self
            .wait_for_key(&PessWaitCtx {
              shard: ShardId(0),
              key,
              waiter_id,
              txn_id: req.txn_id,
              mode: req.mode,
              deadline: req.deadline,
            })
            .await?;
        }
        PessTryAcquire::StillWaiting => {
          let Some(waiter_id) = existing_waiter else {
            return Err(KvErr::Internal(Box::from("missing waiter id")));
          };
          self
            .wait_for_key(&PessWaitCtx {
              shard: ShardId(0),
              key,
              waiter_id,
              txn_id: req.txn_id,
              mode: req.mode,
              deadline: req.deadline,
            })
            .await?;
        }
      }
    }
  }
}

/// RAII rollback guard reverting uncommitted key locks acquired during a batch if dropped early.
pub struct PessBatchGuard {
  mgr: PessLockMgr,
  shard: ShardId,
  txn_id: u64,
  undo_li: Vec<UndoEntry>,
  committed: bool,
}

impl PessBatchGuard {
  fn new(mgr: PessLockMgr, shard: ShardId, txn_id: u64, cap: usize) -> Self {
    Self {
      mgr,
      shard,
      txn_id,
      undo_li: Vec::with_capacity(cap),
      committed: false,
    }
  }

  /// Records a granted key lock and its prior mode for reverse rollback on early drop.
  pub fn push(&mut self, key: Vec<u8>, prev_mode: Option<LockMode>) {
    self.undo_li.push((key, prev_mode));
  }

  /// Disarms rollback so all recorded key locks remain held.
  pub fn commit(mut self) {
    self.committed = true;
  }
}

impl Drop for PessBatchGuard {
  fn drop(&mut self) {
    if self.committed || self.undo_li.is_empty() {
      return;
    }
    let wakers = {
      let mut inner = self.mgr.inner.borrow_mut();
      let mut out = Vec::new();
      for (key, prev_mode) in self.undo_li.drain(..).rev() {
        out.extend(inner.revert_change(self.shard, self.txn_id, &key, prev_mode));
      }
      out
    };
    wake_all(wakers);
  }
}

/// RAII guard removing a queued lock waiter if the waiting future is cancelled or times out.
pub struct PessWaiterGuard {
  mgr: PessLockMgr,
  shard: ShardId,
  key: Vec<u8>,
  waiter_id: u64,
  txn_id: u64,
  disarmed: bool,
}

impl PessWaiterGuard {
  fn new(
    mgr: PessLockMgr,
    shard: ShardId,
    key: Vec<u8>,
    waiter_id: u64,
    txn_id: u64,
  ) -> Self {
    Self {
      mgr,
      shard,
      key,
      waiter_id,
      txn_id,
      disarmed: false,
    }
  }

  /// Returns the waiter identifier assigned by [`PessLockMgr::try_acquire_key`].
  #[must_use]
  pub const fn waiter_id(&self) -> u64 {
    self.waiter_id
  }

  /// Disarms waiter cleanup after the lock has been granted and waiter entry popped.
  pub fn disarm(mut self) {
    self.disarmed = true;
  }
}

impl Drop for PessWaiterGuard {
  fn drop(&mut self) {
    if self.disarmed {
      return;
    }
    let wakers = self.mgr.inner.borrow_mut().remove_waiter(
      self.shard,
      &self.key,
      self.waiter_id,
      self.txn_id,
    );
    wake_all(wakers);
  }
}

struct LockWaitFut {
  mgr: PessLockMgr,
  shard: ShardId,
  key: Vec<u8>,
  waiter_id: u64,
  txn_id: u64,
  mode: LockMode,
  deadline: Option<DeadlineMs>,
}

impl Future for LockWaitFut {
  type Output = KvResult<()>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    if check_deadline(this.deadline).is_err() {
      return Poll::Ready(Err(KvErr::LockTimeout));
    }

    let (ready, expired_wakers) = {
      let mut inner = this.mgr.inner.borrow_mut();
      let expired_wakers = inner.purge_expired();
      inner.bump_probe(1);
      let can_now = inner
        .slots
        .get(&this.shard)
        .and_then(|m| m.get(&this.key))
        .is_none_or(|s| can_acquire_now(s, this.txn_id, this.mode, Some(this.waiter_id)));
      if !can_now
        && let Some(slot) = inner
          .slots
          .get_mut(&this.shard)
          .and_then(|m| m.get_mut(&this.key))
        && let Some(entry) = slot
          .waiter_li
          .iter_mut()
          .find(|w| w.waiter_id == this.waiter_id)
      {
        match &mut entry.waker {
          Some(existing) if existing.will_wake(cx.waker()) => {}
          slot_waker => *slot_waker = Some(cx.waker().clone()),
        }
      }
      (can_now, expired_wakers)
    };

    wake_all(expired_wakers);
    if ready {
      Poll::Ready(Ok(()))
    } else {
      Poll::Pending
    }
  }
}
