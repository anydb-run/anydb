//! Group-commit leader loop, waiter cancellation/handoff guards, and sync submission.

use core::{
  cell::RefCell,
  future::Future,
  mem,
  pin::{Pin, pin},
  task::{Context, Poll},
};
use std::{rc::Rc, time::Duration};

use anydb_kv_format::WalOp;
use anydb_spi_obj::{ObjKey, ObjStore};
use hio_exec::{Either, select, sleep, try_now_ns, yield_now};

use crate::{
  GatePermit,
  error::{LsmErr, LsmResult},
  group::{CommitTsGuard, SyncSlotState, SyncWaiter, peek_slot_waker, take_done_waker},
  group_commit::{
    Inner, LsmState, invalidate_wal_cache, record_uploaded_wal_seg, validate_engine_write,
  },
  persist::{WalSegLimits, build_wal_segments_with_frozen, upload_wal_segments},
};

struct SyncCancelGuard<O, C> {
  inner: Rc<Inner<O, C>>,
  waiter_id: u64,
  slot: Rc<RefCell<SyncSlotState>>,
  finished: bool,
}

impl<O, C> Drop for SyncCancelGuard<O, C> {
  fn drop(&mut self) {
    if self.finished {
      return;
    }
    {
      let mut slot_st = self.slot.borrow_mut();
      if matches!(*slot_st, SyncSlotState::Done(_)) {
        return;
      }
      *slot_st = SyncSlotState::Cancelled;
    }
    let (removed, handoff_waker) = {
      let mut st = self.inner.state.borrow_mut();
      let removed = if let Some(idx) = st.sync_queue.iter().position(|w| w.id == self.waiter_id)
        && let Some(removed) = st.sync_queue.remove(idx)
      {
        st.queued_sync_bytes = st.queued_sync_bytes.saturating_sub(removed.approx_bytes);
        Some(removed)
      } else {
        None
      };
      let handoff_waker = if !st.leader_active
        && let Some(front) = st.sync_queue.front()
      {
        peek_slot_waker(&front.slot)
      } else {
        None
      };
      (removed, handoff_waker)
    };
    drop(removed);
    self.inner.bp_notify.notify_waiter_li();
    if let Some(w) = handoff_waker {
      w.wake();
    }
  }
}

struct LeaderGuard<O, C> {
  inner: Rc<Inner<O, C>>,
  in_flight_batch: Vec<SyncWaiter>,
  base_seq: u64,
  last_flushed: Option<u64>,
  written_keys: Vec<(u64, u64, ObjKey)>,
  last_launch: Option<(u64, u64)>,
}

impl<O, C> LeaderGuard<O, C> {
  fn finalize_batch(&mut self, io_err: Option<LsmErr>, dropping: bool) {
    let (wakers, dropped) = {
      let mut st = self.inner.state.borrow_mut();
      if dropping {
        st.leader_active = false;
      }
      st.wal_io_busy = false;
      st.sync_wal_io_busy = false;
      st.in_flight_wal_bytes = 0;
      for (first_seq, last_seq, key) in self.written_keys.drain(..) {
        record_uploaded_wal_seg(&mut st, self.inner.cfg.shard_id, first_seq, last_seq, key);
      }
      let durable_up_to = self.last_flushed.take();
      if let Some(seq) = durable_up_to {
        self.inner.trim_pending(&mut st, seq);
        st.durable_wal_seq = st.durable_wal_seq.max(seq);
      }

      let retry = self.inner.in_flight_commits.borrow_mut().check_batch(
        self.base_seq,
        self.last_launch.take(),
        durable_up_to,
        &self.in_flight_batch,
      );
      let mut out = Vec::with_capacity(self.in_flight_batch.len());
      let mut dropped = Vec::new();
      let mut first_unwritten = false;
      let mut first_apply_err: Option<LsmErr> = None;
      let mut requeue = Vec::new();
      for (i, waiter) in self.in_flight_batch.drain(..).enumerate() {
        let seq = self.base_seq.saturating_add(i as u64);
        let is_durable = durable_up_to.is_some_and(|durable| seq <= durable);
        if dropping && !is_durable {
          requeue.push(waiter);
          continue;
        }
        let res = if !is_durable && let Some(ref err) = io_err {
          first_unwritten = true;
          Err(err.clone())
        } else if first_unwritten {
          // If `seq` was already persisted, never allow subsequent writes to reuse it.
          if is_durable {
            st.next_seq = st.next_seq.max(seq.saturating_add(1));
          }
          Err(
            first_apply_err
              .clone()
              .or_else(|| io_err.clone())
              .unwrap_or(LsmErr::Closed),
          )
        } else {
          match self.inner.apply_visible(&mut st, &waiter.op_li, seq) {
            Ok(()) => {
              st.next_seq = st.next_seq.max(seq.saturating_add(1));
              st.durable_wal_seq = st.durable_wal_seq.max(seq);
              Ok(seq)
            }
            Err(err) => {
              // If `seq` was already persisted, never allow subsequent writes to reuse it.
              if is_durable {
                st.next_seq = st.next_seq.max(seq.saturating_add(1));
              }
              first_unwritten = true;
              first_apply_err = Some(err.clone());
              Err(err)
            }
          }
        };
        if is_durable
          && res.is_err()
          && let Some(guard) = &waiter.registration
        {
          guard.failed_apply();
        }
        if let Some(wk) = take_done_waker(&waiter.slot, res) {
          out.push(wk);
        }
        dropped.push(waiter);
      }

      if retry && !first_unwritten {
        self.inner.in_flight_commits.borrow_mut().retire_retry();
      }
      if !requeue.is_empty() {
        for waiter in requeue.into_iter().rev() {
          let keep = {
            let mut slot = waiter.slot.borrow_mut();
            match *slot {
              SyncSlotState::InFlight { ref waker } => {
                let w = waker.clone();
                *slot = SyncSlotState::Queued { waker: w };
                true
              }
              SyncSlotState::Queued { .. } => true,
              SyncSlotState::Done(_) | SyncSlotState::Cancelled => false,
            }
          };
          if keep {
            st.queued_sync_bytes = st.queued_sync_bytes.saturating_add(waiter.approx_bytes);
            st.sync_queue.push_front(waiter);
          } else {
            dropped.push(waiter);
          }
        }
      }
      if dropping {
        for waiter in &st.sync_queue {
          if let Some(w) = peek_slot_waker(&waiter.slot) {
            out.push(w);
            break;
          }
        }
      }
      (out, dropped)
    };
    drop(dropped);
    self.inner.wal_io_notify.notify_waiter_li();
    self.inner.bp_notify.notify_waiter_li();
    for wk in wakers {
      wk.wake();
    }
  }
}

impl<O, C> Drop for LeaderGuard<O, C> {
  fn drop(&mut self) {
    self.finalize_batch(None, true);
  }
}

struct SyncSlotFut<O, C> {
  inner: Rc<Inner<O, C>>,
  slot: Rc<RefCell<SyncSlotState>>,
}

impl<O, C> Future for SyncSlotFut<O, C> {
  type Output = Option<LsmResult<u64>>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    let mut slot_st = this.slot.borrow_mut();
    match &mut *slot_st {
      SyncSlotState::Done(_) => {
        let prev = mem::replace(&mut *slot_st, SyncSlotState::Cancelled);
        if let SyncSlotState::Done(res) = prev {
          Poll::Ready(Some(res))
        } else {
          Poll::Ready(None)
        }
      }
      SyncSlotState::Cancelled => Poll::Ready(None),
      SyncSlotState::Queued { waker } => {
        if !this.inner.state.borrow().leader_active {
          return Poll::Ready(None);
        }
        match waker {
          Some(existing) if existing.will_wake(cx.waker()) => {}
          dst => *dst = Some(cx.waker().clone()),
        }
        Poll::Pending
      }
      SyncSlotState::InFlight { waker } => {
        match waker {
          Some(existing) if existing.will_wake(cx.waker()) => {}
          dst => *dst = Some(cx.waker().clone()),
        }
        Poll::Pending
      }
    }
  }
}

pub(crate) async fn submit_sync_write<O: ObjStore, C>(
  inner: &Rc<Inner<O, C>>,
  op_li: Vec<WalOp>,
  approx_bytes: usize,
  registration: Option<CommitTsGuard>,
  permits: Vec<GatePermit>,
) -> LsmResult<u64> {
  validate_engine_write(inner, &op_li, approx_bytes)?;
  let slot = Rc::new(RefCell::new(SyncSlotState::Queued { waker: None }));
  let (waiter_id, wake_leader) = {
    let mut st = inner.state.borrow_mut();
    if st.closed {
      return Err(LsmErr::Closed);
    }
    let id = st.next_waiter_id;
    st.next_waiter_id = st.next_waiter_id.wrapping_add(1);
    st.queued_sync_bytes = st.queued_sync_bytes.saturating_add(approx_bytes);
    st.sync_queue.push_back(SyncWaiter {
      registration,
      _permits: permits,
      id,
      op_li,
      approx_bytes,
      slot: Rc::clone(&slot),
    });
    let hit_budget = st.queued_sync_bytes >= inner.cfg.wal_group_max_bytes
      || st.sync_queue.len() >= inner.cfg.wal_group_max_records;
    if hit_budget {
      st.force_flush_now = true;
    }
    (id, hit_budget)
  };
  if wake_leader {
    inner.leader_notify.notify_waiter_li();
  }

  let mut cancel_guard = SyncCancelGuard {
    inner: Rc::clone(inner),
    waiter_id,
    slot: Rc::clone(&slot),
    finished: false,
  };

  loop {
    let done = {
      let mut slot_st = slot.borrow_mut();
      if matches!(*slot_st, SyncSlotState::Done(_)) {
        let prev = mem::replace(&mut *slot_st, SyncSlotState::Cancelled);
        if let SyncSlotState::Done(res) = prev {
          Some(res)
        } else {
          None
        }
      } else {
        None
      }
    };
    if let Some(res) = done {
      cancel_guard.finished = true;
      return res;
    }

    let become_leader = {
      let mut st = inner.state.borrow_mut();
      if st.leader_active {
        false
      } else {
        st.leader_active = true;
        true
      }
    };
    if become_leader {
      run_group_commit_leader(inner).await;
    } else {
      let fut = SyncSlotFut {
        inner: Rc::clone(inner),
        slot: Rc::clone(&slot),
      };
      if let Some(res) = fut.await {
        cancel_guard.finished = true;
        return res;
      }
    }
  }
}

pub(crate) async fn run_group_commit_leader<O: ObjStore, C>(inner: &Rc<Inner<O, C>>) {
  let mut guard = LeaderGuard {
    inner: Rc::clone(inner),
    in_flight_batch: Vec::new(),
    base_seq: 0,
    last_flushed: None,
    written_keys: Vec::new(),
    last_launch: None,
  };

  loop {
    let mut dropped = Vec::new();
    let should_coalesce = {
      let mut st = inner.state.borrow_mut();
      prune_cancelled(&mut st, &mut dropped);
      if st.sync_queue.is_empty() {
        break;
      }
      !st.force_flush_now
        && !st.closed
        && st.queued_sync_bytes < inner.cfg.wal_group_max_bytes
        && st.sync_queue.len() < inner.cfg.wal_group_max_records
    };
    drop(dropped);

    if should_coalesce {
      // Allow same-turn concurrent writes to enqueue into one group commit (FIFO past LIFO slot).
      yield_now().await;
      let wait_ms = inner.cfg.wal_group_flush_interval_ms;
      if wait_ms > 0 && try_now_ns().is_ok() {
        let mut sleep_fut = pin!(sleep(Duration::from_millis(wait_ms)));
        loop {
          let mut notified = pin!(inner.leader_notify.notified());
          notified.as_mut().enable();
          let ready = {
            let st = inner.state.borrow();
            st.force_flush_now
              || st.closed
              || st.sync_queue.is_empty()
              || st.queued_sync_bytes >= inner.cfg.wal_group_max_bytes
              || st.sync_queue.len() >= inner.cfg.wal_group_max_records
          };
          if ready {
            break;
          }
          match select(notified, sleep_fut.as_mut()).await {
            Either::Left(()) => continue,
            Either::Right(()) => break,
          }
        }
      }
    }

    let _wal_guard = inner.wal_gate.lock().await;
    let mut dropped = Vec::new();
    let prepared = {
      let mut st = inner.state.borrow_mut();
      prune_cancelled(&mut st, &mut dropped);
      let mut batch_bytes = 0_usize;
      while let Some(front) = st.sync_queue.front() {
        let is_cancelled = matches!(*front.slot.borrow(), SyncSlotState::Cancelled);
        if is_cancelled {
          if let Some(removed) = st.sync_queue.pop_front() {
            st.queued_sync_bytes = st.queued_sync_bytes.saturating_sub(removed.approx_bytes);
            dropped.push(removed);
          }
          continue;
        }
        if !guard.in_flight_batch.is_empty()
          && (guard.in_flight_batch.len() >= inner.cfg.wal_group_max_records
            || batch_bytes.saturating_add(front.approx_bytes)
              > inner.effective_wal_group_bytes().max(1))
        {
          break;
        }
        let Some(waiter) = st.sync_queue.pop_front() else {
          break;
        };
        st.queued_sync_bytes = st.queued_sync_bytes.saturating_sub(waiter.approx_bytes);
        batch_bytes = batch_bytes.saturating_add(waiter.approx_bytes);
        {
          let mut slot = waiter.slot.borrow_mut();
          let prev_waker = match &mut *slot {
            SyncSlotState::Queued { waker } | SyncSlotState::InFlight { waker } => waker.take(),
            SyncSlotState::Done(_) | SyncSlotState::Cancelled => None,
          };
          *slot = SyncSlotState::InFlight { waker: prev_waker };
        }
        guard.in_flight_batch.push(waiter);
      }

      if guard.in_flight_batch.is_empty() {
        break;
      }

      guard.base_seq = st.next_seq;
      guard.last_flushed = None;
      guard.written_keys.clear();
      let split_at = st
        .in_flight_flush
        .as_ref()
        .map(|f| f.flushed_seq)
        .or(st.pending_flush_seq);
      match build_wal_segments_with_frozen(
        &st.pending_wal,
        &st.frozen_wal_segs,
        guard.base_seq,
        &guard.in_flight_batch,
        WalSegLimits {
          group_max_bytes: inner.effective_wal_group_bytes(),
          obj_max_bytes: inner.wal_obj_max_bytes,
          split_at,
        },
      ) {
        Ok((segments, new_frozen)) => {
          st.frozen_wal_segs.extend(new_frozen);
          st.wal_io_busy = true;
          st.sync_wal_io_busy = true;
          st.in_flight_wal_bytes = batch_bytes;
          st.force_flush_now = false;
          Ok(segments)
        }
        Err(err) => Err(err),
      }
    };
    drop(dropped);
    let segments = match prepared {
      Ok(segs) => segs,
      Err(err) => {
        let mut wakers = Vec::new();
        for w in guard.in_flight_batch.drain(..) {
          if let Some(wk) = take_done_waker(&w.slot, Err(err.clone())) {
            wakers.push(wk);
          }
        }
        for wk in wakers {
          wk.wake();
        }
        continue;
      }
    };
    let io_err = upload_wal_segments(
      &inner.obj,
      &inner.cfg,
      segments,
      |first_seq, last_seq| {
        guard.last_launch = Some((first_seq, last_seq));
        invalidate_wal_cache(&mut inner.state.borrow_mut(), inner.cfg.shard_id, first_seq);
      },
      |first_seq, last_seq, key| {
        invalidate_wal_cache(&mut inner.state.borrow_mut(), inner.cfg.shard_id, first_seq);
        guard.written_keys.push((first_seq, last_seq, key));
        guard.last_flushed = Some(last_seq);
      },
    )
    .await
    .err();
    guard.finalize_batch(io_err, false);
  }
}

fn prune_cancelled(st: &mut LsmState, dropped: &mut Vec<SyncWaiter>) {
  while let Some(front) = st.sync_queue.front() {
    if !matches!(*front.slot.borrow(), SyncSlotState::Cancelled) {
      break;
    }
    if let Some(removed) = st.sync_queue.pop_front() {
      st.queued_sync_bytes = st.queued_sync_bytes.saturating_sub(removed.approx_bytes);
      dropped.push(removed);
    }
  }
}
