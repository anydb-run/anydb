//! Per-key `!Send` lock manager with FIFO wait queues, deadlock detection, and targeted wakeups.

use core::{
  cell::RefCell,
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{
  collections::{BTreeMap, VecDeque},
  ops::Bound,
  rc::Rc,
};

use anydb_spi_kv::{KvErr, KvResult, LockMode, LockWaitPolicy};
use anydb_spi_type::DeadlineMs;
use hio_exec::{timeout_at, try_now_ns};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{check_deadline, deadline_to_instant};

type UndoEntry = (Vec<u8>, Option<LockMode>);

pub(super) struct LockReq {
  pub(super) txn_id: u64,
  pub(super) mode: LockMode,
  pub(super) primary: Vec<u8>,
  pub(super) wait: LockWaitPolicy,
  pub(super) deadline: Option<DeadlineMs>,
}

#[derive(Debug, Clone)]
struct KeyLock {
  txn_id: u64,
  mode: LockMode,
  primary: Vec<u8>,
}

struct WaitEntry {
  waiter_id: u64,
  txn_id: u64,
  mode: LockMode,
  waker: Option<Waker>,
}

#[derive(Default)]
struct KeySlot {
  holders: Vec<KeyLock>,
  waiters: VecDeque<WaitEntry>,
}

struct LockMgrInner {
  slots: BTreeMap<Vec<u8>, KeySlot>,
  held_by_txn: HashMap<u64, HashSet<Vec<u8>>>,
  waiting_on: HashMap<u64, Vec<u8>>,
  next_waiter_id: u64,
}

impl LockMgrInner {
  fn new() -> Self {
    Self {
      slots: BTreeMap::new(),
      held_by_txn: HashMap::new(),
      waiting_on: HashMap::new(),
      next_waiter_id: 1,
    }
  }

  fn grant_lock(&mut self, txn_id: u64, key: &[u8], mode: LockMode, primary: &[u8]) -> Option<LockMode> {
    let slot = self.slots.entry(key.to_vec()).or_default();
    if let Some(existing) = slot.holders.iter_mut().find(|h| h.txn_id == txn_id) {
      let prev = existing.mode;
      if mode == LockMode::Exclusive {
        existing.mode = LockMode::Exclusive;
      }
      existing.primary.clear();
      existing.primary.extend_from_slice(primary);
      return Some(prev);
    }
    slot.holders.push(KeyLock {
      txn_id,
      mode,
      primary: primary.to_vec(),
    });
    self
      .held_by_txn
      .entry(txn_id)
      .or_default()
      .insert(key.to_vec());
    None
  }

  fn would_deadlock(&self, waiter_txn: u64, target_key: &[u8], mode: LockMode) -> bool {
    let mut stack = Vec::new();
    let mut visited = HashSet::new();

    if let Some(slot) = self.slots.get(target_key) {
      for h in &slot.holders {
        if h.txn_id != waiter_txn && modes_conflict(h.mode, mode) {
          stack.push(h.txn_id);
        }
      }
      for w in &slot.waiters {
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
      let Some(blocked_key) = self.waiting_on.get(&cur) else {
        continue;
      };
      let Some(slot) = self.slots.get(blocked_key) else {
        continue;
      };
      let cur_mode = slot
        .waiters
        .iter()
        .find(|w| w.txn_id == cur)
        .map_or(LockMode::Exclusive, |w| w.mode);
      for h in &slot.holders {
        if h.txn_id != cur && modes_conflict(h.mode, cur_mode) {
          stack.push(h.txn_id);
        }
      }
      for w in &slot.waiters {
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

  fn remove_waiter(&mut self, key: &[u8], waiter_id: u64, txn_id: u64) -> Vec<Waker> {
    if self
      .waiting_on
      .get(&txn_id)
      .is_some_and(|k| k.as_slice() == key)
    {
      self.waiting_on.remove(&txn_id);
    }
    let wakers = if let Some(slot) = self.slots.get_mut(key) {
      slot.waiters.retain(|w| w.waiter_id != waiter_id);
      collect_wakers_for_key(slot)
    } else {
      Vec::new()
    };
    cleanup_slot_if_empty(&mut self.slots, key);
    wakers
  }

  fn revert_change(&mut self, txn_id: u64, key: &[u8], prev_mode: Option<LockMode>) -> Vec<Waker> {
    let wakers = if let Some(slot) = self.slots.get_mut(key) {
      match prev_mode {
        None => {
          slot.holders.retain(|h| h.txn_id != txn_id);
          if let Some(set) = self.held_by_txn.get_mut(&txn_id) {
            set.remove(key);
            if set.is_empty() {
              self.held_by_txn.remove(&txn_id);
            }
          }
        }
        Some(old_mode) => {
          if let Some(h) = slot.holders.iter_mut().find(|h| h.txn_id == txn_id) {
            h.mode = old_mode;
          }
        }
      }
      collect_wakers_for_key(slot)
    } else {
      Vec::new()
    };
    cleanup_slot_if_empty(&mut self.slots, key);
    wakers
  }
}

#[inline]
const fn modes_conflict(a: LockMode, b: LockMode) -> bool {
  !matches!((a, b), (LockMode::Shared, LockMode::Shared))
}

fn holders_conflict(holders: &[KeyLock], txn_id: u64, mode: LockMode) -> bool {
  holders
    .iter()
    .any(|h| h.txn_id != txn_id && modes_conflict(h.mode, mode))
}

fn can_acquire_now(slot: &KeySlot, txn_id: u64, mode: LockMode, waiter_id: Option<u64>) -> bool {
  if holders_conflict(&slot.holders, txn_id, mode) {
    return false;
  }
  if slot.holders.iter().any(|h| h.txn_id == txn_id) {
    return true;
  }
  if slot.waiters.is_empty() {
    return true;
  }
  for w in &slot.waiters {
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
  for w in &slot.waiters {
    if holders_conflict(&slot.holders, w.txn_id, w.mode) {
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
    .is_some_and(|s| s.holders.is_empty() && s.waiters.is_empty());
  if empty {
    slots.remove(key);
  }
}

fn wake_all(wakers: Vec<Waker>) {
  for waker in wakers {
    waker.wake();
  }
}

/// Shareable single-core `!Send` lock manager.
#[derive(Clone)]
pub(super) struct LockMgr {
  inner: Rc<RefCell<LockMgrInner>>,
}

impl LockMgr {
  pub(super) fn new() -> Self {
    Self {
      inner: Rc::new(RefCell::new(LockMgrInner::new())),
    }
  }

  pub(super) fn active_lock_cnt(&self) -> usize {
    self
      .inner
      .borrow()
      .slots
      .values()
      .filter(|s| !s.holders.is_empty())
      .count()
  }

  pub(super) fn active_waiter_cnt(&self) -> usize {
    self
      .inner
      .borrow()
      .slots
      .values()
      .map(|s| s.waiters.len())
      .sum()
  }

  pub(super) fn waiter_cnt_on(&self, key: &[u8]) -> usize {
    self
      .inner
      .borrow()
      .slots
      .get(key)
      .map_or(0, |s| s.waiters.len())
  }

  pub(super) fn lock_primary(&self, key: &[u8]) -> Option<Vec<u8>> {
    self
      .inner
      .borrow()
      .slots
      .get(key)
      .and_then(|s| s.holders.first())
      .map(|h| h.primary.clone())
  }

  pub(super) fn has_lock_in_range(&self, start: &[u8], end: &[u8]) -> bool {
    let upper = if end.is_empty() {
      Bound::Unbounded
    } else {
      Bound::Excluded(end)
    };
    let guard = self.inner.borrow();
    guard
      .slots
      .range::<[u8], _>((Bound::Included(start), upper))
      .any(|(_, slot)| !slot.holders.is_empty())
  }

  /// Atomically reserves exclusive write locks on pre-sorted keys before any async version read.
  pub(super) fn try_reserve_exclusive_sorted(
    &self,
    txn_id: u64,
    sorted_keys: &[Vec<u8>],
    primary: &[u8],
  ) -> KvResult<()> {
    let mut inner = self.inner.borrow_mut();
    for key in sorted_keys {
      if let Some(slot) = inner.slots.get(key)
        && holders_conflict(&slot.holders, txn_id, LockMode::Exclusive)
      {
        return Err(KvErr::KeyLocked);
      }
    }
    for key in sorted_keys {
      let _ = inner.grant_lock(txn_id, key, LockMode::Exclusive, primary);
    }
    Ok(())
  }

  /// Acquires locks in canonical sorted key order with rollback on error or cancellation.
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

    let mut guard = BatchUndoGuard {
      mgr: self.clone(),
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

  async fn lock_one_key(&self, req: &LockReq, key: &[u8]) -> KvResult<Option<LockMode>> {
    let LockReq {
      txn_id,
      mode,
      wait,
      deadline,
      ..
    } = *req;
    let primary = req.primary.as_slice();
    check_deadline(deadline)?;
    let waiter_id = {
      let mut inner = self.inner.borrow_mut();
      let can_now = inner
        .slots
        .get(key)
        .is_none_or(|s| can_acquire_now(s, txn_id, mode, None));
      if can_now {
        return Ok(inner.grant_lock(txn_id, key, mode, primary));
      }
      if wait == LockWaitPolicy::NoWait {
        return Err(KvErr::KeyLocked);
      }
      if inner.would_deadlock(txn_id, key, mode) {
        return Err(KvErr::Conflict);
      }
      let waiter_id = inner.next_waiter_id;
      inner.next_waiter_id = inner.next_waiter_id.wrapping_add(1);
      let slot = inner.slots.entry(key.to_vec()).or_default();
      slot.waiters.push_back(WaitEntry {
        waiter_id,
        txn_id,
        mode,
        waker: None,
      });
      inner.waiting_on.insert(txn_id, key.to_vec());
      waiter_id
    };

    let fut = LockWaitFut {
      mgr: self.clone(),
      key: key.to_vec(),
      waiter_id,
      txn_id,
      mode,
      primary: primary.to_vec(),
      deadline,
      done: false,
    };

    if let Some(limit_instant) = deadline_to_instant(deadline)?
      && try_now_ns().is_ok()
    {
      return match timeout_at(limit_instant, fut).await {
        Ok(res) => res,
        Err(_) => Err(KvErr::LockTimeout),
      };
    }
    fut.await
  }

  pub(super) fn unlock_keys(&self, txn_id: u64, key_li: &[&[u8]]) {
    let wakers = {
      let mut inner = self.inner.borrow_mut();
      let mut out = Vec::new();
      for key in key_li {
        if let Some(slot) = inner.slots.get_mut(*key) {
          let before = slot.holders.len();
          slot.holders.retain(|h| h.txn_id != txn_id);
          if slot.holders.len() != before {
            out.extend(collect_wakers_for_key(slot));
          }
        }
        cleanup_slot_if_empty(&mut inner.slots, key);
        if let Some(set) = inner.held_by_txn.get_mut(&txn_id) {
          set.remove(*key);
          if set.is_empty() {
            inner.held_by_txn.remove(&txn_id);
          }
        }
      }
      out
    };
    wake_all(wakers);
  }

  pub(super) fn release_txn_all(&self, txn_id: u64) {
    let wakers = {
      let mut inner = self.inner.borrow_mut();
      let Some(held_keys) = inner.held_by_txn.remove(&txn_id) else {
        return;
      };
      let mut out = Vec::new();
      for key in held_keys {
        if let Some(slot) = inner.slots.get_mut(&key) {
          let before = slot.holders.len();
          slot.holders.retain(|h| h.txn_id != txn_id);
          if slot.holders.len() != before {
            out.extend(collect_wakers_for_key(slot));
          }
        }
        cleanup_slot_if_empty(&mut inner.slots, &key);
      }
      out
    };
    wake_all(wakers);
  }
}

struct BatchUndoGuard {
  mgr: LockMgr,
  txn_id: u64,
  undo_li: Vec<UndoEntry>,
  committed: bool,
}

impl Drop for BatchUndoGuard {
  fn drop(&mut self) {
    if self.committed || self.undo_li.is_empty() {
      return;
    }
    let wakers = {
      let mut inner = self.mgr.inner.borrow_mut();
      let mut out = Vec::new();
      for (key, prev_mode) in self.undo_li.drain(..).rev() {
        out.extend(inner.revert_change(self.txn_id, &key, prev_mode));
      }
      out
    };
    wake_all(wakers);
  }
}

struct LockWaitFut {
  mgr: LockMgr,
  key: Vec<u8>,
  waiter_id: u64,
  txn_id: u64,
  mode: LockMode,
  primary: Vec<u8>,
  deadline: Option<DeadlineMs>,
  done: bool,
}

impl Future for LockWaitFut {
  type Output = KvResult<Option<LockMode>>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    if check_deadline(this.deadline).is_err() {
      let wakers = this
        .mgr
        .inner
        .borrow_mut()
        .remove_waiter(&this.key, this.waiter_id, this.txn_id);
      wake_all(wakers);
      this.done = true;
      return Poll::Ready(Err(KvErr::LockTimeout));
    }

    let result = {
      let mut inner = this.mgr.inner.borrow_mut();
      let can_now = inner
        .slots
        .get(&this.key)
        .is_none_or(|s| can_acquire_now(s, this.txn_id, this.mode, Some(this.waiter_id)));
      if can_now {
        let _ = inner.remove_waiter(&this.key, this.waiter_id, this.txn_id);
        let prev = inner.grant_lock(this.txn_id, &this.key, this.mode, &this.primary);
        let wakers = if this.mode == LockMode::Shared {
          inner
            .slots
            .get(&this.key)
            .map_or_else(Vec::new, collect_wakers_for_key)
        } else {
          Vec::new()
        };
        Ok((prev, wakers))
      } else {
        if let Some(slot) = inner.slots.get_mut(&this.key)
          && let Some(entry) = slot.waiters.iter_mut().find(|w| w.waiter_id == this.waiter_id)
        {
          match &mut entry.waker {
            Some(existing) if existing.will_wake(cx.waker()) => {}
            slot_waker => *slot_waker = Some(cx.waker().clone()),
          }
        }
        Err(())
      }
    };

    match result {
      Ok((prev, wakers)) => {
        wake_all(wakers);
        this.done = true;
        Poll::Ready(Ok(prev))
      }
      Err(()) => Poll::Pending,
    }
  }
}

impl Drop for LockWaitFut {
  fn drop(&mut self) {
    if self.done {
      return;
    }
    let wakers = self
      .mgr
      .inner
      .borrow_mut()
      .remove_waiter(&self.key, self.waiter_id, self.txn_id);
    wake_all(wakers);
  }
}
