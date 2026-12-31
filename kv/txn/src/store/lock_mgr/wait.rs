//! Async lock wait future and RAII rollback/waiter guards for [`PessLockMgr`].

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use anydb_spi_kv::{KvErr, KvResult, LockMode};
use anydb_spi_type::{DeadlineMs, ShardId};

use super::{PessLockMgr, deadlock::can_acquire_now};
use crate::store::check_deadline;

type UndoEntry = (ShardId, Vec<u8>, Option<LockMode>);

pub(super) fn wake_all(waker_li: Vec<Waker>) {
  for waker in waker_li {
    waker.wake();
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
  pub(super) fn new(mgr: PessLockMgr, shard: ShardId, txn_id: u64, cap: usize) -> Self {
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
    self.undo_li.push((self.shard, key, prev_mode));
  }

  /// Records a granted key lock on an explicit `shard` for cross-shard batch rollback.
  pub(in crate::store) fn push_on(
    &mut self,
    shard: ShardId,
    key: Vec<u8>,
    prev_mode: Option<LockMode>,
  ) {
    self.undo_li.push((shard, key, prev_mode));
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
      for (shard, key, prev_mode) in self.undo_li.drain(..).rev() {
        out.extend(inner.revert_change(shard, self.txn_id, &key, prev_mode));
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
  pub(super) fn new(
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
    let wakers =
      self
        .mgr
        .inner
        .borrow_mut()
        .remove_waiter(self.shard, &self.key, self.waiter_id, self.txn_id);
    wake_all(wakers);
  }
}

pub(super) struct LockWaitFut {
  pub(super) mgr: PessLockMgr,
  pub(super) shard: ShardId,
  pub(super) key: Vec<u8>,
  pub(super) waiter_id: u64,
  pub(super) txn_id: u64,
  pub(super) mode: LockMode,
  pub(super) deadline: Option<DeadlineMs>,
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
