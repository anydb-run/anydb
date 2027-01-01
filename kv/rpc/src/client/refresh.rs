//! Bounded, single-flight topology refresh hub with monotonic deadline and cancellation cleanup.

use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  pin::pin,
  task::{Poll, Waker},
};
use std::{collections::VecDeque, rc::Rc};

use anydb_cluster_topo::{TopoDelta, TopoSnapshot};
use anydb_spi_type::ShardId;
use hio_exec::{Deadline, sleep_until, try_now_ns};
use hio_rpc::CallBudget;
use ihash::HashMap;

use crate::proto::KvRpcErr;

const MAX_TOPO_REFRESH_QUEUE: usize = 1024;

/// Authoritative topology update returned by a client-side refresh subscriber.
#[derive(Debug, Clone)]
pub(super) enum TopoUpdate {
  Snapshot(TopoSnapshot),
  Deltas(Vec<TopoDelta>),
}

struct ShardRefreshSlot {
  req_id: u64,
  shard: ShardId,
  in_queue: bool,
  waiter_cnt: usize,
  fire_and_forget: bool,
  outcome: Option<Option<TopoUpdate>>,
  waker_li: Vec<(u64, Waker)>,
}

type SharedShardRefresh = Rc<RefCell<ShardRefreshSlot>>;

struct RefreshWaiterGuard<'a> {
  hub: &'a TopoRefreshHub,
  slot: SharedShardRefresh,
  waiter_id: u64,
}

impl Drop for RefreshWaiterGuard<'_> {
  fn drop(&mut self) {
    let (req_id, shard, remove_entry, dec_queued) = {
      let mut s = self.slot.borrow_mut();
      s.waker_li.retain(|(wid, _)| *wid != self.waiter_id);
      s.waiter_cnt = s.waiter_cnt.saturating_sub(1);
      let remove = s.waiter_cnt == 0 && !s.fire_and_forget && s.outcome.is_none();
      let dec = remove && s.in_queue;
      if remove {
        s.in_queue = false;
      }
      (s.req_id, s.shard, remove, dec)
    };
    if dec_queued {
      self
        .hub
        .queued_live
        .set(self.hub.queued_live.get().saturating_sub(1));
    }
    if remove_entry {
      let should_remove_shard = self
        .hub
        .by_shard
        .borrow()
        .get(&shard)
        .is_some_and(|cur| cur.borrow().req_id == req_id);
      if should_remove_shard {
        self.hub.by_shard.borrow_mut().remove(&shard);
      }
      self.hub.by_req_id.borrow_mut().remove(&req_id);
    }
  }
}

/// Single-core `!Send` request hub coalescing per-shard refreshes with bounded queue and timeouts.
#[derive(Default)]
pub(super) struct TopoRefreshHub {
  next_req_id: Cell<u64>,
  next_waiter_id: Cell<u64>,
  queue: RefCell<VecDeque<u64>>,
  queued_live: Cell<usize>,
  by_shard: RefCell<HashMap<ShardId, SharedShardRefresh>>,
  by_req_id: RefCell<HashMap<u64, SharedShardRefresh>>,
  sub_waker: RefCell<Option<Waker>>,
  closed: Cell<bool>,
}

impl TopoRefreshHub {
  pub(super) fn new() -> Self {
    Self::default()
  }

  pub(super) fn pending_counts(&self) -> (usize, usize) {
    (self.queued_live.get(), self.by_req_id.borrow().len())
  }

  pub(super) fn close(&self) {
    self.closed.set(true);
    self.queued_live.set(0);
    self.queue.borrow_mut().clear();
    self.by_shard.borrow_mut().clear();
    let pending: Vec<_> = self
      .by_req_id
      .borrow_mut()
      .drain()
      .map(|(_, s)| s)
      .collect();
    for slot in pending {
      let wakers: Vec<Waker> = {
        let mut s = slot.borrow_mut();
        s.in_queue = false;
        s.outcome = Some(None);
        s.waker_li.drain(..).map(|(_, w)| w).collect()
      };
      for w in wakers {
        w.wake();
      }
    }
    if let Some(w) = self.sub_waker.borrow_mut().take() {
      w.wake();
    }
  }

  pub(super) async fn next_request(&self) -> Option<(u64, ShardId)> {
    poll_fn(|cx| {
      loop {
        let next_id = self.queue.borrow_mut().pop_front();
        let Some(req_id) = next_id else {
          break;
        };
        if let Some(slot) = self.by_req_id.borrow().get(&req_id) {
          let mut s = slot.borrow_mut();
          if s.in_queue {
            s.in_queue = false;
            self
              .queued_live
              .set(self.queued_live.get().saturating_sub(1));
          }
          if (s.waiter_cnt > 0 || s.fire_and_forget) && s.outcome.is_none() {
            return Poll::Ready(Some((req_id, s.shard)));
          }
        }
      }
      if self.closed.get() {
        return Poll::Ready(None);
      }
      *self.sub_waker.borrow_mut() = Some(cx.waker().clone());
      Poll::Pending
    })
    .await
  }

  pub(super) fn finish(&self, id: u64, update: Option<TopoUpdate>) {
    let Some(slot) = self.by_req_id.borrow_mut().remove(&id) else {
      return;
    };
    let shard = slot.borrow().shard;
    let same_shard_req = self
      .by_shard
      .borrow()
      .get(&shard)
      .is_some_and(|cur| cur.borrow().req_id == id);
    if same_shard_req {
      self.by_shard.borrow_mut().remove(&shard);
    }
    let wakers: Vec<Waker> = {
      let mut s = slot.borrow_mut();
      if s.in_queue {
        s.in_queue = false;
        self
          .queued_live
          .set(self.queued_live.get().saturating_sub(1));
      }
      s.outcome = Some(update);
      s.waker_li.drain(..).map(|(_, w)| w).collect()
    };
    for w in wakers {
      w.wake();
    }
  }

  /// Allocates one per-shard refresh slot and appends it to the bounded queue.
  fn enqueue_slot(
    &self,
    shard: ShardId,
    waiter_cnt: usize,
    fire_and_forget: bool,
  ) -> Option<SharedShardRefresh> {
    if self.closed.get() || self.by_shard.borrow().len() >= MAX_TOPO_REFRESH_QUEUE {
      return None;
    }
    let req_id = {
      let next = self.next_req_id.get().wrapping_add(1).max(1);
      self.next_req_id.set(next);
      next
    };
    let slot = Rc::new(RefCell::new(ShardRefreshSlot {
      req_id,
      shard,
      in_queue: true,
      waiter_cnt,
      fire_and_forget,
      outcome: None,
      waker_li: Vec::new(),
    }));
    self.by_shard.borrow_mut().insert(shard, Rc::clone(&slot));
    self.by_req_id.borrow_mut().insert(req_id, Rc::clone(&slot));
    {
      let mut queue = self.queue.borrow_mut();
      if queue.len() >= MAX_TOPO_REFRESH_QUEUE * 2 {
        let by_req_id = self.by_req_id.borrow();
        queue.retain(|id| by_req_id.contains_key(id));
      }
      queue.push_back(req_id);
    }
    self.queued_live.set(self.queued_live.get() + 1);
    if let Some(w) = self.sub_waker.borrow_mut().take() {
      w.wake();
    }
    Some(slot)
  }

  pub(super) fn nudge(&self, shard: ShardId) {
    if self.closed.get() {
      return;
    }
    let active = self
      .by_shard
      .borrow()
      .get(&shard)
      .is_some_and(|slot| slot.borrow().outcome.is_none());
    if active {
      return;
    }
    let _ = self.enqueue_slot(shard, 0, true);
  }

  pub(super) async fn request(
    &self,
    shard: ShardId,
    deadline_ns: u64,
  ) -> Result<Option<TopoUpdate>, KvRpcErr> {
    check_budget_deadline(deadline_ns)?;
    if self.closed.get() {
      return Ok(None);
    }

    let waiter_id = {
      let next = self.next_waiter_id.get().wrapping_add(1).max(1);
      self.next_waiter_id.set(next);
      next
    };

    let existing = self.by_shard.borrow().get(&shard).cloned();
    let slot = if let Some(slot) = existing
      && slot.borrow().outcome.is_none()
    {
      slot.borrow_mut().waiter_cnt += 1;
      slot
    } else {
      let Some(slot) = self.enqueue_slot(shard, 1, false) else {
        return Ok(None);
      };
      slot
    };

    let _guard = RefreshWaiterGuard {
      hub: self,
      slot: Rc::clone(&slot),
      waiter_id,
    };

    let wait_fut = poll_fn(|cx| {
      if let Err(err) = check_budget_deadline(deadline_ns) {
        return Poll::Ready(Err(err));
      }
      let mut s = slot.borrow_mut();
      if let Some(out) = &s.outcome {
        return Poll::Ready(Ok(out.clone()));
      }
      if self.closed.get() {
        return Poll::Ready(Ok(None));
      }
      if let Some((_, w)) = s.waker_li.iter_mut().find(|(wid, _)| *wid == waiter_id) {
        if !w.will_wake(cx.waker()) {
          w.clone_from(cx.waker());
        }
      } else {
        s.waker_li.push((waiter_id, cx.waker().clone()));
      }
      Poll::Pending
    });

    timeout_at_deadline(deadline_ns, wait_fut).await?
  }
}

pub(super) fn budget_deadline_ns(budget: CallBudget) -> Result<u64, KvRpcErr> {
  // Check the runtime monotonic clock before reading deadline_ns(): budgets
  // built outside `hio::run` have no nanosecond view and must fail closed with
  // Internal instead of collapsing into Timeout.
  let now_ns = try_now_ns()
    .map_err(|_| KvRpcErr::Internal("hio runtime monotonic clock unavailable".into()))?;
  let deadline_ns = budget.deadline_ns().ok_or(KvRpcErr::Timeout)?;
  if now_ns >= deadline_ns || budget.is_expired() {
    return Err(KvRpcErr::Timeout);
  }
  Ok(deadline_ns)
}

pub(super) fn check_budget_deadline(deadline_ns: u64) -> Result<(), KvRpcErr> {
  let now_ns = try_now_ns()
    .map_err(|_| KvRpcErr::Internal("hio runtime monotonic clock unavailable".into()))?;
  if now_ns >= deadline_ns {
    return Err(KvRpcErr::Timeout);
  }
  Ok(())
}

/// Races `fut` against `Deadline::Ns(deadline_ns)`, checking the deadline first once armed.
///
/// Ready fast paths finish on the first poll without arming the timer wheel. Once `fut`
/// suspends and arms the deadline timer, subsequent polls check `sleep` before polling `fut`
/// so a co-fired operation never succeeds past an expired budget.
pub(super) async fn timeout_at_deadline<T, F: Future<Output = T>>(
  deadline_ns: u64,
  fut: F,
) -> Result<T, KvRpcErr> {
  check_budget_deadline(deadline_ns)?;
  let mut fut = pin!(fut);
  let mut sleep = pin!(sleep_until(Deadline::Ns(deadline_ns)));
  let mut armed = false;
  poll_fn(|cx| {
    if armed && sleep.as_mut().poll(cx).is_ready() {
      return Poll::Ready(Err(KvRpcErr::Timeout));
    }
    if let Poll::Ready(val) = fut.as_mut().poll(cx) {
      sleep.cancel();
      return Poll::Ready(Ok(val));
    }
    if !armed {
      if sleep.as_mut().poll(cx).is_ready() {
        return Poll::Ready(Err(KvRpcErr::Timeout));
      }
      armed = true;
    }
    Poll::Pending
  })
  .await
}

pub(super) async fn run_with_budget<T, Fut: Future<Output = Result<T, KvRpcErr>>>(
  budget: CallBudget,
  fut: Fut,
) -> Result<T, KvRpcErr> {
  let deadline_ns = budget_deadline_ns(budget)?;
  timeout_at_deadline(deadline_ns, fut).await?
}
