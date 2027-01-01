//! Group-commit leader loop, waiter cancellation/handoff guards, and sync submission.

use core::{
  cell::RefCell,
  future::Future,
  mem,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{collections::VecDeque, rc::Rc, time::Duration};

use anydb_kv_format::{WalOp, WalRecord};
use anydb_spi_obj::{ObjKey, ObjStore};
use hio_exec::{Either, select, sleep, try_now_ns, yield_now};

use crate::{
  GatePermit,
  error::{LsmErr, LsmResult},
  group::{CommitTsGuard, SyncSlotState, SyncWaiter, peek_slot_waker, take_done_waker},
  group_commit::{
    Inner, LsmState, invalidate_wal_cache, record_uploaded_wal_seg, validate_engine_write,
  },
  persist::{
    PreparedWalUpload, WalSegLimits, build_wal_segments_with_frozen, prepare_wal_upload,
    upload_prepared_wal_segments,
  },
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

#[derive(Default)]
struct WalUploadProgress {
  last_flushed: Option<u64>,
  written_keys: Vec<(u64, u64, ObjKey)>,
  last_launch: Option<(u64, u64)>,
}

struct StagedWalBatch {
  waiters: Vec<SyncWaiter>,
  base_seq: u64,
  batch_bytes: usize,
  prepared: PreparedWalUpload,
}

struct LeaderGuard<O, C> {
  inner: Rc<Inner<O, C>>,
  in_flight_batch: Vec<SyncWaiter>,
  base_seq: u64,
  progress: Rc<RefCell<WalUploadProgress>>,
  staged_batch: Option<StagedWalBatch>,
}

fn set_wal_busy<O, C>(st: &mut LsmState, inner: &Inner<O, C>, in_flight_bytes: usize) {
  st.wal_io_busy = true;
  st.sync_wal_io_busy = true;
  st.in_flight_wal_bytes = in_flight_bytes;
  st.force_flush_now = st.queued_sync_bytes >= inner.cfg.wal_group_max_bytes
    || st.sync_queue.len() >= inner.cfg.wal_group_max_records;
}

fn clear_wal_busy(st: &mut LsmState) {
  st.wal_io_busy = false;
  st.sync_wal_io_busy = false;
  st.in_flight_wal_bytes = 0;
}

impl<O, C> LeaderGuard<O, C> {
  fn reset_progress(&self) {
    let mut progress = self.progress.borrow_mut();
    progress.last_flushed = None;
    progress.written_keys.clear();
    progress.last_launch = None;
  }

  fn finalize_batch(&mut self, io_err: Option<LsmErr>, dropping: bool) {
    let mut notify_wal_idle = false;
    let (wakers, dropped) = {
      let mut st = self.inner.state.borrow_mut();
      if dropping {
        st.leader_active = false;
      }
      let mut progress = self.progress.borrow_mut();
      for (first_seq, last_seq, key) in progress.written_keys.drain(..) {
        record_uploaded_wal_seg(&mut st, self.inner.cfg.shard_id, first_seq, last_seq, key);
      }
      let durable_up_to = progress.last_flushed.take();
      if let Some(seq) = durable_up_to {
        self.inner.trim_pending(&mut st, seq);
        st.durable_wal_seq = st.durable_wal_seq.max(seq);
      }

      let retry = self.inner.in_flight_commits.borrow_mut().check_batch(
        self.base_seq,
        progress.last_launch.take(),
        durable_up_to,
        &self.in_flight_batch,
      );
      drop(progress);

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

      if !dropping
        && io_err.is_none()
        && !first_unwritten
        && let Some(staged) = self.staged_batch.as_ref()
      {
        set_wal_busy(&mut st, &self.inner, staged.batch_bytes);
      } else {
        clear_wal_busy(&mut st);
        notify_wal_idle = true;
        if let Some(staged) = self.staged_batch.take() {
          if dropping {
            requeue_waiters_front(&mut st, staged.waiters, &mut dropped);
          } else if st.closed {
            fail_waiters(staged.waiters, &LsmErr::Closed, &mut out, &mut dropped);
          } else if self
            .inner
            .in_flight_commits
            .borrow()
            .has_unregistered_uncertain()
          {
            fail_waiters(staged.waiters, &LsmErr::Uncertain, &mut out, &mut dropped);
          } else if let Some(err @ LsmErr::Fenced { .. }) = io_err.as_ref() {
            fail_waiters(staged.waiters, err, &mut out, &mut dropped);
          } else {
            requeue_waiters_front(&mut st, staged.waiters, &mut dropped);
          }
        }
      }

      if !requeue.is_empty() {
        requeue_waiters_front(&mut st, requeue, &mut dropped);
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
    if notify_wal_idle {
      self.inner.wal_io_notify.notify_waiter_li();
    }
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

fn requeue_waiters_front(
  st: &mut LsmState,
  waiters: Vec<SyncWaiter>,
  dropped: &mut Vec<SyncWaiter>,
) {
  for waiter in waiters.into_iter().rev() {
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

fn fail_waiters(
  waiters: Vec<SyncWaiter>,
  err: &LsmErr,
  out: &mut Vec<Waker>,
  dropped: &mut Vec<SyncWaiter>,
) {
  for waiter in waiters {
    if let Some(wk) = take_done_waker(&waiter.slot, Err(err.clone())) {
      out.push(wk);
    }
    dropped.push(waiter);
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
    let wake_leader = hit_budget || (st.leader_active && st.wal_io_busy);
    (id, wake_leader)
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
    progress: Rc::default(),
    staged_batch: None,
  };
  let mut wal_guard = None;

  loop {
    let (slot_a_prepared, slot_a_bytes) = if let Some(mut staged) = guard.staged_batch.take() {
      if staged
        .waiters
        .iter()
        .any(|w| matches!(*w.slot.borrow(), SyncSlotState::Cancelled))
      {
        let mut dropped = Vec::new();
        {
          let mut st = inner.state.borrow_mut();
          requeue_waiters_front(&mut st, staged.waiters, &mut dropped);
          clear_wal_busy(&mut st);
        }
        drop(staged.prepared);
        drop(dropped);
        inner.wal_io_notify.notify_waiter_li();
        inner.bp_notify.notify_waiter_li();
        drop(wal_guard.take());
        continue;
      }
      if wal_guard.is_none() {
        wal_guard = Some(inner.wal_gate.lock().await);
      }
      set_wal_busy(&mut inner.state.borrow_mut(), inner, staged.batch_bytes);
      guard.in_flight_batch = mem::take(&mut staged.waiters);
      guard.base_seq = staged.base_seq;
      guard.reset_progress();
      (staged.prepared, staged.batch_bytes)
    } else {
      drop(wal_guard.take());
      let mut dropped = Vec::new();
      let (is_empty, should_yield) = {
        let mut st = inner.state.borrow_mut();
        prune_cancelled(&mut st, &mut dropped);
        if st.sync_queue.is_empty() {
          (true, false)
        } else {
          // Idle direct path: yield once for same-turn peers without sleeping
          // `wal_group_flush_interval_ms`.
          let yield_once = !st.wal_io_busy
            && !st.force_flush_now
            && !st.closed
            && st.queued_sync_bytes < inner.cfg.wal_group_max_bytes
            && st.sync_queue.len() < inner.cfg.wal_group_max_records;
          (false, yield_once)
        }
      };
      drop(dropped);
      if is_empty {
        break;
      }
      if should_yield {
        yield_now().await;
      }

      wal_guard = Some(inner.wal_gate.lock().await);
      match prepare_slot_a(inner, &mut guard) {
        Ok(Some(ready)) => ready,
        Ok(None) => break,
        Err(err) => {
          let mut wakers = Vec::new();
          let mut dropped = Vec::new();
          let batch = mem::take(&mut guard.in_flight_batch);
          fail_waiters(batch, &err, &mut wakers, &mut dropped);
          drop(dropped);
          for wk in wakers {
            wk.wake();
          }
          continue;
        }
      }
    };

    let io_err = {
      let progress = Rc::clone(&guard.progress);
      let mut upload_fut = pin!(upload_prepared_wal_segments(
        &inner.obj,
        &inner.cfg,
        slot_a_prepared,
        |first_seq, last_seq| {
          progress.borrow_mut().last_launch = Some((first_seq, last_seq));
          invalidate_wal_cache(&mut inner.state.borrow_mut(), inner.cfg.shard_id, first_seq);
        },
        |first_seq, last_seq, key| {
          invalidate_wal_cache(&mut inner.state.borrow_mut(), inner.cfg.shard_id, first_seq);
          let mut p = progress.borrow_mut();
          p.written_keys.push((first_seq, last_seq, key));
          p.last_flushed = Some(last_seq);
        },
      ));
      drive_slot_a_with_slot_b(inner, &mut guard, slot_a_bytes, upload_fut.as_mut()).await
    };
    guard.finalize_batch(io_err, false);
  }
}

fn encode_slot_upload<O, C>(
  inner: &Inner<O, C>,
  pending: &VecDeque<(WalRecord, usize)>,
  frozen: &VecDeque<(u64, u64)>,
  base_seq: u64,
  waiters: &[SyncWaiter],
  split_at: Option<u64>,
) -> LsmResult<(PreparedWalUpload, Vec<(u64, u64)>)> {
  let limits = WalSegLimits {
    group_max_bytes: inner.effective_wal_group_bytes(),
    obj_max_bytes: inner.wal_obj_max_bytes,
    split_at,
  };
  let (segments, new_frozen) =
    build_wal_segments_with_frozen(pending, frozen, base_seq, waiters, limits)?;
  Ok((prepare_wal_upload(&inner.cfg, segments)?, new_frozen))
}

fn prepare_slot_a<O: ObjStore, C>(
  inner: &Rc<Inner<O, C>>,
  guard: &mut LeaderGuard<O, C>,
) -> LsmResult<Option<(PreparedWalUpload, usize)>> {
  if inner
    .in_flight_commits
    .borrow()
    .has_unregistered_uncertain()
  {
    let (wakers, dropped) = {
      let mut st = inner.state.borrow_mut();
      let (mut out, mut dropped) = (Vec::new(), Vec::new());
      let drained: Vec<SyncWaiter> = st.sync_queue.drain(..).collect();
      st.queued_sync_bytes = 0;
      fail_waiters(drained, &LsmErr::Uncertain, &mut out, &mut dropped);
      (out, dropped)
    };
    drop(dropped);
    for wk in wakers {
      wk.wake();
    }
    return Ok(None);
  }

  let mut dropped = Vec::new();
  let prepared = {
    let mut st = inner.state.borrow_mut();
    let batch_bytes = pop_sync_batch(&mut st, inner, &mut guard.in_flight_batch, &mut dropped);
    if guard.in_flight_batch.is_empty() {
      drop(st);
      drop(dropped);
      return Ok(None);
    }
    guard.base_seq = st.next_seq;
    guard.reset_progress();
    let split_at = st
      .in_flight_flush
      .as_ref()
      .map(|f| f.flushed_seq)
      .or(st.pending_flush_seq);
    match encode_slot_upload(
      inner,
      &st.pending_wal,
      &st.frozen_wal_segs,
      guard.base_seq,
      &guard.in_flight_batch,
      split_at,
    ) {
      Ok((upload, new_frozen)) => {
        st.frozen_wal_segs.extend(new_frozen);
        set_wal_busy(&mut st, inner, batch_bytes);
        Ok(Some((upload, batch_bytes)))
      }
      Err(err) => Err(err),
    }
  };
  drop(dropped);
  prepared
}

async fn drive_slot_a_with_slot_b<O: ObjStore, C, Fut>(
  inner: &Rc<Inner<O, C>>,
  guard: &mut LeaderGuard<O, C>,
  slot_a_bytes: usize,
  mut upload_fut: Pin<&mut Fut>,
) -> Option<LsmErr>
where
  Fut: Future<Output = LsmResult<()>>,
{
  let slot_b_base_seq = guard
    .base_seq
    .saturating_add(guard.in_flight_batch.len() as u64);

  loop {
    if guard.staged_batch.is_some() {
      return upload_fut.as_mut().await.err();
    }
    let (has_work, immediate) = check_slot_b_queue(inner);
    if !has_work {
      let mut notified = pin!(inner.leader_notify.notified());
      notified.as_mut().enable();
      if check_slot_b_queue(inner).0 {
        continue;
      }
      match select(upload_fut.as_mut(), notified).await {
        Either::Left(res) => return res.err(),
        Either::Right(()) => continue,
      }
    }

    if !immediate {
      match select(upload_fut.as_mut(), yield_now()).await {
        Either::Left(res) => return res.err(),
        Either::Right(()) => {}
      }
      let wait_ms = inner.cfg.wal_group_flush_interval_ms;
      if wait_ms > 0 && try_now_ns().is_ok() {
        let mut sleep_fut = pin!(sleep(Duration::from_millis(wait_ms)));
        loop {
          let mut notified = pin!(inner.leader_notify.notified());
          notified.as_mut().enable();
          let (work_now, imm_now) = check_slot_b_queue(inner);
          if !work_now || imm_now {
            break;
          }
          match select(upload_fut.as_mut(), select(notified, sleep_fut.as_mut())).await {
            Either::Left(res) => return res.err(),
            Either::Right(Either::Left(())) => continue,
            Either::Right(Either::Right(())) => break,
          }
        }
      }
    }

    stage_slot_b(inner, guard, slot_a_bytes, slot_b_base_seq);
  }
}

fn check_slot_b_queue<O, C>(inner: &Rc<Inner<O, C>>) -> (bool, bool) {
  let mut dropped = Vec::new();
  let res = {
    let mut st = inner.state.borrow_mut();
    prune_cancelled(&mut st, &mut dropped);
    let immediate = st.force_flush_now
      || st.closed
      || st.queued_sync_bytes >= inner.effective_wal_group_bytes()
      || st.sync_queue.len() >= inner.cfg.wal_group_max_records;
    (!st.sync_queue.is_empty(), immediate)
  };
  drop(dropped);
  res
}

fn stage_slot_b<O: ObjStore, C>(
  inner: &Rc<Inner<O, C>>,
  guard: &mut LeaderGuard<O, C>,
  slot_a_bytes: usize,
  slot_b_base_seq: u64,
) {
  let (mut dropped, mut waiters, mut fail_wakers) = (Vec::new(), Vec::new(), Vec::new());
  let (empty_pending, empty_frozen) = (VecDeque::new(), VecDeque::new());

  {
    let mut st = inner.state.borrow_mut();
    let batch_bytes = pop_sync_batch(&mut st, inner, &mut waiters, &mut dropped);
    if waiters.is_empty() {
      drop(st);
      drop(dropped);
      return;
    }
    match encode_slot_upload(
      inner,
      &empty_pending,
      &empty_frozen,
      slot_b_base_seq,
      &waiters,
      None,
    ) {
      Ok((prepared, _)) => {
        set_wal_busy(&mut st, inner, slot_a_bytes.saturating_add(batch_bytes));
        guard.staged_batch = Some(StagedWalBatch {
          waiters,
          base_seq: slot_b_base_seq,
          batch_bytes,
          prepared,
        });
      }
      Err(err) => fail_waiters(waiters, &err, &mut fail_wakers, &mut dropped),
    }
  }
  drop(dropped);
  for wk in fail_wakers {
    wk.wake();
  }
}

fn pop_sync_batch<O, C>(
  st: &mut LsmState,
  inner: &Inner<O, C>,
  batch: &mut Vec<SyncWaiter>,
  dropped: &mut Vec<SyncWaiter>,
) -> usize {
  prune_cancelled(st, dropped);
  let mut batch_bytes = 0_usize;
  while let Some(front) = st.sync_queue.front() {
    if matches!(*front.slot.borrow(), SyncSlotState::Cancelled) {
      if let Some(removed) = st.sync_queue.pop_front() {
        st.queued_sync_bytes = st.queued_sync_bytes.saturating_sub(removed.approx_bytes);
        dropped.push(removed);
      }
      continue;
    }
    if !batch.is_empty()
      && (batch.len() >= inner.cfg.wal_group_max_records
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
    batch.push(waiter);
  }
  batch_bytes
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
