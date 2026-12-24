//! Async lock wait future and transactional batch rollback guard for [`PessLockMgr`].

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

use anydb_spi_kv::LockMode;
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio_exec::try_now_ms;

use super::{
  GrantLockCtx, PessLockMgr, UndoEntry, can_acquire_now, check_deadline, collect_wakers_for_key,
  wake_all,
};
use crate::proto::KvRpcErr;

pub(super) struct BatchUndoGuard {
  pub(super) mgr: PessLockMgr,
  pub(super) shard: ShardId,
  pub(super) txn_id: u64,
  pub(super) undo_li: Vec<UndoEntry>,
  pub(super) committed: bool,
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
        out.extend(inner.revert_change(self.shard, self.txn_id, &key, prev_mode));
      }
      out
    };
    wake_all(wakers);
  }
}

pub(super) struct LockWaitFut {
  pub(super) mgr: PessLockMgr,
  pub(super) shard: ShardId,
  pub(super) epoch: Option<Epoch>,
  pub(super) key: Vec<u8>,
  pub(super) waiter_id: u64,
  pub(super) txn_id: u64,
  pub(super) mode: LockMode,
  pub(super) primary: Vec<u8>,
  pub(super) deadline: Option<DeadlineMs>,
  pub(super) lease_ttl_ms: u64,
  pub(super) cell_now_ms: u64,
  pub(super) done: bool,
}

impl Future for LockWaitFut {
  type Output = Result<Option<LockMode>, KvRpcErr>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    if check_deadline(this.deadline).is_err() {
      let wakers = this.mgr.inner.borrow_mut().remove_waiter(
        this.shard,
        &this.key,
        this.waiter_id,
        this.txn_id,
      );
      wake_all(wakers);
      this.done = true;
      return Poll::Ready(Err(KvRpcErr::Timeout));
    }

    let mono_now = try_now_ms().ok();
    let result = {
      let mut inner = this.mgr.inner.borrow_mut();
      let expired_wakers = inner.purge_expired(mono_now, this.cell_now_ms);
      let can_now = inner
        .shard_slots
        .get(&this.shard)
        .and_then(|m| m.get(&this.key))
        .is_none_or(|s| can_acquire_now(s, this.txn_id, this.mode, Some(this.waiter_id)));
      if can_now {
        let mut wakers = expired_wakers;
        wakers.extend(inner.remove_waiter(
          this.shard,
          &this.key,
          this.waiter_id,
          this.txn_id,
        ));
        let prev = inner.grant_lock(&GrantLockCtx {
          shard: this.shard,
          epoch: this.epoch,
          txn_id: this.txn_id,
          key: &this.key,
          mode: this.mode,
          primary: &this.primary,
          lease_ttl_ms: this.lease_ttl_ms,
          cell_now_ms: this.cell_now_ms,
        });
        if this.mode == LockMode::Shared
          && let Some(slot) = inner.shard_slots.get(&this.shard).and_then(|m| m.get(&this.key))
        {
          wakers.extend(collect_wakers_for_key(slot));
        }
        Ok((prev, wakers))
      } else {
        if let Some(slot) = inner
          .shard_slots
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
        Err(expired_wakers)
      }
    };

    match result {
      Ok((prev, wakers)) => {
        wake_all(wakers);
        this.done = true;
        Poll::Ready(Ok(prev))
      }
      Err(expired_wakers) => {
        wake_all(expired_wakers);
        Poll::Pending
      }
    }
  }
}

impl Drop for LockWaitFut {
  fn drop(&mut self) {
    if self.done {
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
