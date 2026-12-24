//! Per-shard `!Send` pessimistic lock manager with FIFO wait queues, deadlock detection, and lease TTL.

mod wait;

use core::{
  cell::RefCell,
  task::Waker,
};
use std::{
  collections::{BTreeMap, VecDeque},
  ops::Bound,
  rc::Rc,
};

use anydb_spi_kv::{LockMode, LockWaitPolicy};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio_exec::{Deadline, timeout_at, try_now_ms, try_now_ns};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use self::wait::{BatchUndoGuard, LockWaitFut};
use crate::proto::KvRpcErr;

const DEFAULT_LEASE_TTL_MS: u64 = 30_000;

type UndoEntry = (Vec<u8>, Option<LockMode>);
type ShardSlotMap = HashMap<ShardId, BTreeMap<Vec<u8>, KeySlot>>;
type HeldByTxnMap = HashMap<(u64, ShardId), HashSet<Vec<u8>>>;

pub(crate) struct PessLockReq<'a> {
  pub(crate) shard: ShardId,
  pub(crate) epoch: Option<Epoch>,
  pub(crate) txn_id: u64,
  pub(crate) key_li: &'a [Vec<u8>],
  pub(crate) primary: &'a [u8],
  pub(crate) mode: LockMode,
  pub(crate) wait: LockWaitPolicy,
  pub(crate) deadline: Option<DeadlineMs>,
  pub(crate) lease_ttl_ms: u64,
  pub(crate) cell_now_ms: u64,
}

struct GrantLockCtx<'a> {
  shard: ShardId,
  epoch: Option<Epoch>,
  txn_id: u64,
  key: &'a [u8],
  mode: LockMode,
  primary: &'a [u8],
  lease_ttl_ms: u64,
  cell_now_ms: u64,
}

#[derive(Debug, Clone)]
struct KeyLock {
  txn_id: u64,
  mode: LockMode,
  primary: Vec<u8>,
  epoch: Option<Epoch>,
  expire_mono_ms: Option<u64>,
  expire_cell_ms: u64,
  granted_cell_ms: u64,
}

impl KeyLock {
  fn is_expired(&self, mono_now_ms: Option<u64>, cell_now_ms: u64) -> bool {
    if let (Some(now), Some(exp)) = (mono_now_ms, self.expire_mono_ms)
      && now >= exp
    {
      return true;
    }
    cell_now_ms > self.granted_cell_ms && cell_now_ms >= self.expire_cell_ms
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
  shard_slots: ShardSlotMap,
  held_by_txn: HeldByTxnMap,
  waiting_on: HashMap<u64, (ShardId, Vec<u8>)>,
  next_waiter_id: u64,
}

impl PessLockInner {
  fn new() -> Self {
    Self {
      shard_slots: HashMap::new(),
      held_by_txn: HashMap::new(),
      waiting_on: HashMap::new(),
      next_waiter_id: 1,
    }
  }

  fn grant_lock(&mut self, ctx: &GrantLockCtx<'_>) -> Option<LockMode> {
    let ttl = if ctx.lease_ttl_ms == 0 {
      DEFAULT_LEASE_TTL_MS
    } else {
      ctx.lease_ttl_ms
    };
    let expire_mono_ms = try_now_ms().ok().map(|now| now.saturating_add(ttl));
    let expire_cell_ms = ctx.cell_now_ms.saturating_add(ttl);
    let slots = self.shard_slots.entry(ctx.shard).or_default();
    let slot = slots.entry(ctx.key.to_vec()).or_default();
    if let Some(existing) = slot.holder_li.iter_mut().find(|h| h.txn_id == ctx.txn_id) {
      let prev = existing.mode;
      if ctx.mode == LockMode::Exclusive {
        existing.mode = LockMode::Exclusive;
      }
      existing.primary.clear();
      existing.primary.extend_from_slice(ctx.primary);
      existing.epoch = ctx.epoch;
      existing.expire_mono_ms = expire_mono_ms;
      existing.expire_cell_ms = expire_cell_ms;
      existing.granted_cell_ms = ctx.cell_now_ms;
      return Some(prev);
    }
    slot.holder_li.push(KeyLock {
      txn_id: ctx.txn_id,
      mode: ctx.mode,
      primary: ctx.primary.to_vec(),
      epoch: ctx.epoch,
      expire_mono_ms,
      expire_cell_ms,
      granted_cell_ms: ctx.cell_now_ms,
    });
    self
      .held_by_txn
      .entry((ctx.txn_id, ctx.shard))
      .or_default()
      .insert(ctx.key.to_vec());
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

    if let Some(slot) = self.shard_slots.get(&shard).and_then(|m| m.get(target_key)) {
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
        .shard_slots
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

  fn remove_waiter(&mut self, shard: ShardId, key: &[u8], waiter_id: u64, txn_id: u64) -> Vec<Waker> {
    if self
      .waiting_on
      .get(&txn_id)
      .is_some_and(|(s, k)| *s == shard && k.as_slice() == key)
    {
      self.waiting_on.remove(&txn_id);
    }
    if let Some(slots) = self.shard_slots.get_mut(&shard) {
      let w = if let Some(slot) = slots.get_mut(key) {
        slot.waiter_li.retain(|w| w.waiter_id != waiter_id);
        collect_wakers_for_key(slot)
      } else {
        Vec::new()
      };
      cleanup_slot_if_empty(slots, key);
      if slots.is_empty() {
        self.shard_slots.remove(&shard);
      }
      w
    } else {
      Vec::new()
    }
  }

  fn revert_change(
    &mut self,
    shard: ShardId,
    txn_id: u64,
    key: &[u8],
    prev_mode: Option<LockMode>,
  ) -> Vec<Waker> {
    if let Some(slots) = self.shard_slots.get_mut(&shard) {
      let w = if let Some(slot) = slots.get_mut(key) {
        match prev_mode {
          None => {
            slot.holder_li.retain(|h| h.txn_id != txn_id);
            if let Some(set) = self.held_by_txn.get_mut(&(txn_id, shard)) {
              set.remove(key);
              if set.is_empty() {
                self.held_by_txn.remove(&(txn_id, shard));
              }
            }
          }
          Some(old_mode) => {
            if let Some(h) = slot.holder_li.iter_mut().find(|h| h.txn_id == txn_id) {
              h.mode = old_mode;
            }
          }
        }
        collect_wakers_for_key(slot)
      } else {
        Vec::new()
      };
      cleanup_slot_if_empty(slots, key);
      if slots.is_empty() {
        self.shard_slots.remove(&shard);
      }
      w
    } else {
      Vec::new()
    }
  }

  fn purge_expired(&mut self, mono_now_ms: Option<u64>, cell_now_ms: u64) -> Vec<Waker> {
    let mut wakers = Vec::new();
    let mut empty_shards = Vec::new();
    for (&shard, slots) in &mut self.shard_slots {
      let mut empty_keys = Vec::new();
      for (key, slot) in slots.iter_mut() {
        let before = slot.holder_li.len();
        slot.holder_li.retain(|h| {
          if h.is_expired(mono_now_ms, cell_now_ms) {
            if let Some(set) = self.held_by_txn.get_mut(&(h.txn_id, shard)) {
              set.remove(key);
              if set.is_empty() {
                self.held_by_txn.remove(&(h.txn_id, shard));
              }
            }
            false
          } else {
            true
          }
        });
        if slot.holder_li.len() != before {
          wakers.extend(collect_wakers_for_key(slot));
        }
        if slot.holder_li.is_empty() && slot.waiter_li.is_empty() {
          empty_keys.push(key.clone());
        }
      }
      for key in empty_keys {
        slots.remove(&key);
      }
      if slots.is_empty() {
        empty_shards.push(shard);
      }
    }
    for shard in empty_shards {
      self.shard_slots.remove(&shard);
    }
    wakers
  }

  fn purge_stale_shards<F>(&mut self, mut is_stale: F) -> Vec<Waker>
  where
    F: FnMut(ShardId, Option<Epoch>) -> bool,
  {
    let mut wakers = Vec::new();
    let mut empty_shards = Vec::new();
    for (&shard, slots) in &mut self.shard_slots {
      let mut empty_keys = Vec::new();
      for (key, slot) in slots.iter_mut() {
        let before = slot.holder_li.len();
        slot.holder_li.retain(|h| {
          if is_stale(shard, h.epoch) {
            if let Some(set) = self.held_by_txn.get_mut(&(h.txn_id, shard)) {
              set.remove(key);
              if set.is_empty() {
                self.held_by_txn.remove(&(h.txn_id, shard));
              }
            }
            false
          } else {
            true
          }
        });
        if slot.holder_li.len() != before || is_stale(shard, None) {
          for w in &mut slot.waiter_li {
            if let Some(waker) = w.waker.take() {
              wakers.push(waker);
            }
          }
        }
        if slot.holder_li.is_empty() && slot.waiter_li.is_empty() {
          empty_keys.push(key.clone());
        }
      }
      for key in empty_keys {
        slots.remove(&key);
      }
      if slots.is_empty() {
        empty_shards.push(shard);
      }
    }
    for shard in empty_shards {
      self.shard_slots.remove(&shard);
    }
    wakers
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

fn cleanup_slot_if_empty(slots: &mut BTreeMap<Vec<u8>, KeySlot>, key: &[u8]) {
  let empty = slots
    .get(key)
    .is_some_and(|s| s.holder_li.is_empty() && s.waiter_li.is_empty());
  if empty {
    slots.remove(key);
  }
}

fn wake_all(waker_li: Vec<Waker>) {
  for waker in waker_li {
    waker.wake();
  }
}

fn check_deadline(deadline: Option<DeadlineMs>) -> Result<(), KvRpcErr> {
  if let Some(limit) = deadline {
    if limit.get() == 0 {
      return Err(KvRpcErr::Timeout);
    }
    let now = try_now_ms()
      .map_err(|_| KvRpcErr::Internal("hio runtime monotonic clock unavailable".into()))?;
    if now >= limit.get() {
      return Err(KvRpcErr::Timeout);
    }
  }
  Ok(())
}

fn deadline_to_ns(deadline: Option<DeadlineMs>) -> Result<Option<u64>, KvRpcErr> {
  let Some(limit) = deadline else {
    return Ok(None);
  };
  if limit.get() == 0 {
    return Err(KvRpcErr::Timeout);
  }
  let now_ns = try_now_ns()
    .map_err(|_| KvRpcErr::Internal("hio runtime monotonic clock unavailable".into()))?;
  let limit_ns = limit.get().saturating_mul(1_000_000);
  if now_ns >= limit_ns {
    return Err(KvRpcErr::Timeout);
  }
  Ok(Some(limit_ns))
}

/// Shareable single-core `!Send` pessimistic lock manager for [`crate::ShardKvStore`].
#[derive(Clone)]
pub(crate) struct PessLockMgr {
  inner: Rc<RefCell<PessLockInner>>,
}

impl Default for PessLockMgr {
  fn default() -> Self {
    Self::new()
  }
}

impl PessLockMgr {
  pub(crate) fn new() -> Self {
    Self {
      inner: Rc::new(RefCell::new(PessLockInner::new())),
    }
  }

  pub(crate) fn purge_expired(&self, cell_now_ms: u64) {
    let mono_now = try_now_ms().ok();
    let wakers = self.inner.borrow_mut().purge_expired(mono_now, cell_now_ms);
    wake_all(wakers);
  }

  pub(crate) fn purge_stale_shards<F>(&self, is_stale: F)
  where
    F: FnMut(ShardId, Option<Epoch>) -> bool,
  {
    let wakers = self.inner.borrow_mut().purge_stale_shards(is_stale);
    wake_all(wakers);
  }

  pub(crate) fn active_lock_cnt(&self) -> usize {
    self
      .inner
      .borrow()
      .shard_slots
      .values()
      .flat_map(|slots| slots.values())
      .filter(|s| !s.holder_li.is_empty())
      .count()
  }

  pub(crate) fn active_waiter_cnt(&self) -> usize {
    self
      .inner
      .borrow()
      .shard_slots
      .values()
      .flat_map(|slots| slots.values())
      .map(|s| s.waiter_li.len())
      .sum()
  }

  pub(crate) fn check_write_conflict(
    &self,
    shard: ShardId,
    writer_txn_id: u64,
    key: &[u8],
    cell_now_ms: u64,
  ) -> Result<(), KvRpcErr> {
    self.purge_expired(cell_now_ms);
    let inner = self.inner.borrow();
    let Some(slot) = inner.shard_slots.get(&shard).and_then(|m| m.get(key)) else {
      return Ok(());
    };
    if slot.holder_li.iter().any(|h| h.txn_id != writer_txn_id) {
      return Err(KvRpcErr::KeyLocked);
    }
    Ok(())
  }

  pub(crate) fn has_lock_in_range(
    &self,
    shard: ShardId,
    start: &[u8],
    end: &[u8],
    cell_now_ms: u64,
  ) -> bool {
    self.purge_expired(cell_now_ms);
    let upper = if end.is_empty() {
      Bound::Unbounded
    } else {
      Bound::Excluded(end)
    };
    let inner = self.inner.borrow();
    let Some(slots) = inner.shard_slots.get(&shard) else {
      return false;
    };
    slots
      .range::<[u8], _>((Bound::Included(start), upper))
      .any(|(_, slot)| !slot.holder_li.is_empty())
  }

  pub(crate) async fn lock_batch_sorted(&self, req: &PessLockReq<'_>) -> Result<(), KvRpcErr> {
    if req.key_li.is_empty() {
      return Ok(());
    }
    let mut sorted_keys = req.key_li.to_vec();
    sorted_keys.sort();
    sorted_keys.dedup();

    let mut guard = BatchUndoGuard {
      mgr: self.clone(),
      shard: req.shard,
      txn_id: req.txn_id,
      undo_li: Vec::with_capacity(sorted_keys.len()),
      committed: false,
    };
    for key in &sorted_keys {
      let prev_mode = self.lock_one_key(req, key).await?;
      guard.undo_li.push((key.clone(), prev_mode));
    }
    guard.committed = true;
    Ok(())
  }

  async fn lock_one_key(
    &self,
    req: &PessLockReq<'_>,
    key: &[u8],
  ) -> Result<Option<LockMode>, KvRpcErr> {
    check_deadline(req.deadline)?;
    self.purge_expired(req.cell_now_ms);
    let waiter_id = {
      let mut inner = self.inner.borrow_mut();
      let can_now = inner
        .shard_slots
        .get(&req.shard)
        .and_then(|m| m.get(key))
        .is_none_or(|s| can_acquire_now(s, req.txn_id, req.mode, None));
      if can_now {
        return Ok(inner.grant_lock(&GrantLockCtx {
          shard: req.shard,
          epoch: req.epoch,
          txn_id: req.txn_id,
          key,
          mode: req.mode,
          primary: req.primary,
          lease_ttl_ms: req.lease_ttl_ms,
          cell_now_ms: req.cell_now_ms,
        }));
      }
      if req.wait == LockWaitPolicy::NoWait {
        return Err(KvRpcErr::KeyLocked);
      }
      if inner.would_deadlock(req.shard, req.txn_id, key, req.mode) {
        return Err(KvRpcErr::Conflict);
      }
      let waiter_id = inner.next_waiter_id;
      inner.next_waiter_id = inner.next_waiter_id.wrapping_add(1);
      let slots = inner.shard_slots.entry(req.shard).or_default();
      let slot = slots.entry(key.to_vec()).or_default();
      slot.waiter_li.push_back(WaitEntry {
        waiter_id,
        txn_id: req.txn_id,
        mode: req.mode,
        waker: None,
      });
      inner.waiting_on.insert(req.txn_id, (req.shard, key.to_vec()));
      waiter_id
    };

    let fut = LockWaitFut {
      mgr: self.clone(),
      shard: req.shard,
      epoch: req.epoch,
      key: key.to_vec(),
      waiter_id,
      txn_id: req.txn_id,
      mode: req.mode,
      primary: req.primary.to_vec(),
      deadline: req.deadline,
      lease_ttl_ms: req.lease_ttl_ms,
      cell_now_ms: req.cell_now_ms,
      done: false,
    };

    if let Some(limit_ns) = deadline_to_ns(req.deadline)? {
      return match timeout_at(Deadline::Ns(limit_ns), fut).await {
        Ok(res) => res,
        Err(_) => Err(KvRpcErr::Timeout),
      };
    }
    fut.await
  }

  pub(crate) fn unlock_keys(&self, shard: ShardId, txn_id: u64, key_li: &[Vec<u8>]) {
    let wakers = {
      let mut inner = self.inner.borrow_mut();
      let mut out = Vec::new();
      if let Some(slots) = inner.shard_slots.get_mut(&shard) {
        for key in key_li {
          if let Some(slot) = slots.get_mut(key) {
            let before = slot.holder_li.len();
            slot.holder_li.retain(|h| h.txn_id != txn_id);
            if slot.holder_li.len() != before {
              out.extend(collect_wakers_for_key(slot));
            }
          }
          cleanup_slot_if_empty(slots, key);
        }
        if slots.is_empty() {
          inner.shard_slots.remove(&shard);
        }
      }
      if let Some(set) = inner.held_by_txn.get_mut(&(txn_id, shard)) {
        for key in key_li {
          set.remove(key);
        }
        if set.is_empty() {
          inner.held_by_txn.remove(&(txn_id, shard));
        }
      }
      out
    };
    wake_all(wakers);
  }

  pub(crate) fn release_txn_shard(&self, shard: ShardId, txn_id: u64) {
    let wakers = {
      let mut inner = self.inner.borrow_mut();
      let Some(held_keys) = inner.held_by_txn.remove(&(txn_id, shard)) else {
        return;
      };
      let mut out = Vec::new();
      if let Some(slots) = inner.shard_slots.get_mut(&shard) {
        for key in held_keys {
          if let Some(slot) = slots.get_mut(&key) {
            let before = slot.holder_li.len();
            slot.holder_li.retain(|h| h.txn_id != txn_id);
            if slot.holder_li.len() != before {
              out.extend(collect_wakers_for_key(slot));
            }
          }
          cleanup_slot_if_empty(slots, &key);
        }
        if slots.is_empty() {
          inner.shard_slots.remove(&shard);
        }
      }
      out
    };
    wake_all(wakers);
  }
}
