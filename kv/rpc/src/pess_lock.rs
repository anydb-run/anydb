//! Per-shard `!Send` pessimistic lock manager with O(1) key hash index and heap-driven expiry.

mod inner;
mod wait;

use core::{cell::RefCell, task::Waker};
use std::{ops::Bound, rc::Rc};

use anydb_spi_kv::{LockMode, LockWaitPolicy};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio_exec::{Deadline, timeout_at, try_now_ms, try_now_ns};

use self::inner::{KeyLock, KeySlot, PessLockInner, WaitEntry};
pub(crate) use self::wait::{PessBatchGuard, WaiterGuard};
use self::wait::LockWaitFut;
use crate::proto::KvRpcErr;

type UndoEntry = (Vec<u8>, Option<LockMode>);

pub(crate) struct AcquireKeyCtx<'a> {
  pub(crate) shard: ShardId,
  pub(crate) epoch: Option<Epoch>,
  pub(crate) txn_id: u64,
  pub(crate) key: &'a [u8],
  pub(crate) primary: &'a [u8],
  pub(crate) mode: LockMode,
  pub(crate) wait: LockWaitPolicy,
  pub(crate) lease_ttl_ms: u64,
  pub(crate) cell_now_ms: u64,
}

pub(crate) struct WaitKeyCtx<'a> {
  pub(crate) shard: ShardId,
  pub(crate) key: &'a [u8],
  pub(crate) waiter_id: u64,
  pub(crate) txn_id: u64,
  pub(crate) mode: LockMode,
  pub(crate) deadline: Option<DeadlineMs>,
  pub(crate) cell_now_ms: u64,
}

pub(crate) enum TryAcquireOutcome {
  Granted(Option<LockMode>),
  NoWaitLocked,
  ConflictDeadlock,
  MustWait(WaiterGuard),
  StillWaiting,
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

  pub(crate) fn begin_batch(&self, shard: ShardId, txn_id: u64, cap: usize) -> PessBatchGuard {
    PessBatchGuard::new(self.clone(), shard, txn_id, cap)
  }

  pub(crate) fn probe_cnt(&self) -> u64 {
    self.inner.borrow().probe_cnt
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

  pub(crate) fn purge_shard(&self, shard: ShardId) {
    let wakers = self
      .inner
      .borrow_mut()
      .purge_shard_matching(shard, |_| true, true);
    wake_all(wakers);
  }

  pub(crate) fn purge_shard_mismatched_epoch(&self, shard: ShardId, live_epoch: Epoch) {
    let wakers = self.inner.borrow_mut().purge_shard_matching(
      shard,
      |ep| ep.is_some_and(|e| e != live_epoch),
      false,
    );
    wake_all(wakers);
  }

  pub(crate) fn active_lock_cnt(&self) -> usize {
    self.inner.borrow().active_slot_cnt
  }

  pub(crate) fn active_waiter_cnt(&self) -> usize {
    self.inner.borrow().total_waiter_cnt
  }

  pub(crate) fn check_write_conflict(
    &self,
    shard: ShardId,
    writer_txn_id: u64,
    key: &[u8],
    cell_now_ms: u64,
    live_epoch: Option<Epoch>,
  ) -> Result<(), KvRpcErr> {
    let mono_now = try_now_ms().ok();
    let wakers = {
      let mut inner = self.inner.borrow_mut();
      let mut out = inner.purge_expired(mono_now, cell_now_ms);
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
    live_epoch: Option<Epoch>,
  ) -> bool {
    self.purge_expired(cell_now_ms);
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

  pub(crate) fn try_acquire_key(
    &self,
    ctx: &AcquireKeyCtx<'_>,
    existing_waiter: Option<u64>,
    live_epoch: Option<Epoch>,
  ) -> TryAcquireOutcome {
    let mono_now = try_now_ms().ok();
    let (outcome, wakers) = {
      let mut inner = self.inner.borrow_mut();
      let mut out_wakers = inner.purge_expired(mono_now, ctx.cell_now_ms);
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
        (TryAcquireOutcome::Granted(prev), out_wakers)
      } else if existing_waiter.is_some() {
        (TryAcquireOutcome::StillWaiting, out_wakers)
      } else if ctx.wait == LockWaitPolicy::NoWait {
        (TryAcquireOutcome::NoWaitLocked, out_wakers)
      } else if inner.would_deadlock(ctx.shard, ctx.txn_id, ctx.key, ctx.mode) {
        (TryAcquireOutcome::ConflictDeadlock, out_wakers)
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
        inner.waiting_on.insert(ctx.txn_id, (ctx.shard, key_vec.clone()));
        (
          TryAcquireOutcome::MustWait(WaiterGuard::new(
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

  pub(crate) async fn wait_for_key(&self, ctx: &WaitKeyCtx<'_>) -> Result<(), KvRpcErr> {
    check_deadline(ctx.deadline)?;
    let fut = LockWaitFut {
      mgr: self.clone(),
      shard: ctx.shard,
      key: ctx.key.to_vec(),
      waiter_id: ctx.waiter_id,
      txn_id: ctx.txn_id,
      mode: ctx.mode,
      deadline: ctx.deadline,
      cell_now_ms: ctx.cell_now_ms,
    };
    if let Some(limit_ns) = deadline_to_ns(ctx.deadline)? {
      return match timeout_at(Deadline::Ns(limit_ns), fut).await {
        Ok(res) => res,
        Err(_) => Err(KvRpcErr::Timeout),
      };
    }
    fut.await
  }

  pub(crate) fn unlock_keys(&self, shard: ShardId, txn_id: u64, key_li: &[Vec<u8>]) {
    let wakers = self.inner.borrow_mut().unlock_keys_inner(shard, txn_id, key_li);
    wake_all(wakers);
  }

  pub(crate) fn release_txn_shard(&self, shard: ShardId, txn_id: u64) {
    let wakers = self.inner.borrow_mut().release_txn_shard_inner(shard, txn_id);
    wake_all(wakers);
  }
}
