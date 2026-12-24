//! Async lock wait future and RAII rollback/waiter guards for [`PessLockMgr`].

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

use anydb_spi_kv::LockMode;
use anydb_spi_type::{DeadlineMs, ShardId};
use hio_exec::try_now_ms;

use super::{PessLockMgr, UndoEntry, can_acquire_now, check_deadline, wake_all};
use crate::proto::KvRpcErr;

pub(crate) struct PessBatchGuard {
  mgr: PessLockMgr,
  shard: ShardId,
  txn_id: u64,
  undo_li: Vec<UndoEntry>,
  committed: bool,
}

impl PessBatchGuard {
  pub(crate) fn new(mgr: PessLockMgr, shard: ShardId, txn_id: u64, cap: usize) -> Self {
    Self {
      mgr,
      shard,
      txn_id,
      undo_li: Vec::with_capacity(cap),
      committed: false,
    }
  }

  pub(crate) fn push(&mut self, key: Vec<u8>, prev_mode: Option<LockMode>) {
    self.undo_li.push((key, prev_mode));
  }

  pub(crate) fn commit(mut self) {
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

pub(crate) struct WaiterGuard {
  mgr: PessLockMgr,
  shard: ShardId,
  key: Vec<u8>,
  waiter_id: u64,
  txn_id: u64,
  disarmed: bool,
}

impl WaiterGuard {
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

  pub(crate) const fn waiter_id(&self) -> u64 {
    self.waiter_id
  }

  pub(crate) fn disarm(mut self) {
    self.disarmed = true;
  }
}

impl Drop for WaiterGuard {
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

pub(super) struct LockWaitFut {
  pub(super) mgr: PessLockMgr,
  pub(super) shard: ShardId,
  pub(super) key: Vec<u8>,
  pub(super) waiter_id: u64,
  pub(super) txn_id: u64,
  pub(super) mode: LockMode,
  pub(super) deadline: Option<DeadlineMs>,
  pub(super) cell_now_ms: u64,
}

impl Future for LockWaitFut {
  type Output = Result<(), KvRpcErr>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    if check_deadline(this.deadline).is_err() {
      return Poll::Ready(Err(KvRpcErr::Timeout));
    }

    let mono_now = try_now_ms().ok();
    let (ready, expired_wakers) = {
      let mut inner = this.mgr.inner.borrow_mut();
      let expired_wakers = inner.purge_expired(mono_now, this.cell_now_ms);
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
