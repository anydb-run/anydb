//! Shared per-shard `!Send` pessimistic lock manager with O(1) slot lookup,
//! FIFO wait queues, wait-for-graph deadlock detection, and single-clock heap expiry.

mod deadlock;
mod wait;

#[cfg(feature = "test-support")]
use core::cell::Cell;
use core::cell::RefCell;
use std::{ops::Bound, rc::Rc};

use anydb_spi_kv::{KvErr, KvResult, LockMode, LockWaitPolicy};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio_exec::{Deadline, timeout_at, try_now_ms};

pub use self::wait::{PessBatchGuard, PessWaiterGuard};
use self::{
  deadlock::{PessLockInner, WaitEntry, can_acquire_now, collect_wakers_for_key, holders_conflict},
  wait::{LockWaitFut, wake_all},
};
use super::{check_deadline, deadline_to_ns};

/// Clock source driving pessimistic lock lease expiration.
#[derive(Clone, Default)]
pub enum PessLockClock {
  /// Reads live monotonic milliseconds from `hio_exec::try_now_ms()`.
  #[default]
  Monotonic,
  /// Uses a caller-provided logical millisecond cell (deterministic testing).
  #[cfg(feature = "test-support")]
  Custom(Rc<Cell<u64>>),
}

impl PessLockClock {
  #[inline]
  pub(crate) fn now_ms(&self) -> Option<u64> {
    match self {
      Self::Monotonic => try_now_ms().ok(),
      #[cfg(feature = "test-support")]
      Self::Custom(cell) => Some(cell.get()),
    }
  }
}

pub(in crate::store) struct LockReq {
  pub(in crate::store) txn_id: u64,
  pub(in crate::store) mode: LockMode,
  pub(in crate::store) primary: Vec<u8>,
  pub(in crate::store) wait: LockWaitPolicy,
  pub(in crate::store) deadline: Option<DeadlineMs>,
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
    Self {
      inner: Rc::new(RefCell::new(PessLockInner::new(PessLockClock::Monotonic))),
    }
  }

  /// Creates a pessimistic lock manager driven by a caller-supplied [`PessLockClock`].
  #[cfg(feature = "test-support")]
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

  pub(in crate::store) fn waiter_cnt_on(&self, shard: ShardId, key: &[u8]) -> usize {
    self
      .inner
      .borrow()
      .slots
      .get(&shard)
      .and_then(|m| m.get(key))
      .map_or(0, |s| s.waiter_li.len())
  }

  pub(in crate::store) fn lock_primary(&self, shard: ShardId, key: &[u8]) -> Option<Vec<u8>> {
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
    let wakers = self
      .inner
      .borrow_mut()
      .release_txn_shard_inner(shard, txn_id);
    wake_all(wakers);
  }

  /// Atomically reserves exclusive write locks across real `(shard, key)` pairs.
  pub fn try_reserve_exclusive_sharded(
    &self,
    txn_id: u64,
    sorted_items: &[(ShardId, Vec<u8>)],
    primary: &[u8],
  ) -> KvResult<()> {
    let (wakers, res) = {
      let mut inner = self.inner.borrow_mut();
      let expired_wakers = inner.purge_expired();
      let mut conflict = false;
      for (shard, key) in sorted_items {
        if let Some(slot) = inner.slots.get(shard).and_then(|m| m.get(key))
          && holders_conflict(&slot.holder_li, txn_id, LockMode::Exclusive)
        {
          conflict = true;
          break;
        }
      }
      if conflict {
        (expired_wakers, Err(KvErr::KeyLocked))
      } else {
        for (shard, key) in sorted_items {
          let ctx = PessAcquireCtx {
            shard: *shard,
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
        (expired_wakers, Ok(()))
      }
    };
    wake_all(wakers);
    res
  }

  /// Acquires locks across real `(shard, key)` targets in canonical order with atomic rollback.
  pub(in crate::store) async fn lock_batch_sharded(
    &self,
    req: &LockReq,
    shard_keys: &[(ShardId, &[u8])],
  ) -> KvResult<()> {
    for (_, key) in shard_keys {
      if key.is_empty() {
        return Err(KvErr::InvalidRange);
      }
    }
    if shard_keys.is_empty() {
      return Ok(());
    }
    let mut sorted_items: Vec<(ShardId, Vec<u8>)> = shard_keys
      .iter()
      .map(|(shard, key)| (*shard, (*key).to_vec()))
      .collect();
    sorted_items.sort();
    sorted_items.dedup();

    let mut guard = self.begin_batch(sorted_items[0].0, req.txn_id, sorted_items.len());
    for (shard, key) in &sorted_items {
      let prev_mode = self.lock_one_key(*shard, req, key).await?;
      guard.push_on(*shard, key.clone(), prev_mode);
    }
    guard.commit();
    Ok(())
  }

  async fn lock_one_key(
    &self,
    shard: ShardId,
    req: &LockReq,
    key: &[u8],
  ) -> KvResult<Option<LockMode>> {
    check_deadline(req.deadline)?;
    let ctx = PessAcquireCtx {
      shard,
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
              shard,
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
              shard,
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
