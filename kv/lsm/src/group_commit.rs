//! Shared LSM engine state, group-commit leader loop, and backpressure futures.

use core::{
  cell::RefCell,
  future::Future,
  mem,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{
  collections::{BTreeMap, VecDeque},
  rc::Rc,
  time::Duration,
};

use anydb_kv_format::{Manifest, SstMeta, WalOp, WalRecord};
use anydb_spi_obj::{CodecKind, ObjKey, ObjStore, PutCond};
use hio_exec::{Sleep, sleep, try_now_ns, yield_now};
use hio_sync::Mutex;

use crate::{
  config::{LsmCfg, TierStatSnapshot},
  error::{LsmErr, LsmResult},
  group::{
    SyncSlotState, SyncWaiter, WaitQueue, YieldOnce, peek_slot_waker, take_done_waker, wake_all,
  },
  keys::{map_obj_err, wal_key},
  persist::{build_wal_segments, trim_pending_up_to},
  replay::{MemTable, apply_wal_to_mem},
  wal_read::WalSegCache,
};

pub(crate) struct ImmLayer {
  pub(crate) max_seq: u64,
  pub(crate) table: Rc<MemTable>,
}

#[derive(Clone)]
pub(crate) struct InFlightFlush {
  pub(crate) gen_id: u64,
  pub(crate) layer_cnt: usize,
  pub(crate) flushed_seq: u64,
  pub(crate) sst_meta: Option<SstMeta>,
}

pub(crate) struct LsmState {
  pub(crate) active: MemTable,
  pub(crate) active_byte: usize,
  pub(crate) active_max_seq: u64,
  pub(crate) imm_li: Vec<ImmLayer>,
  pub(crate) pending_wal: VecDeque<(WalRecord, usize)>,
  pub(crate) pending_wal_bytes: usize,
  pub(crate) sync_queue: VecDeque<SyncWaiter>,
  pub(crate) queued_sync_bytes: usize,
  pub(crate) next_waiter_id: u64,
  pub(crate) in_flight_wal_bytes: usize,
  pub(crate) wal_io_busy: bool,
  pub(crate) wal_io_waiters: WaitQueue,
  pub(crate) flush_busy: bool,
  pub(crate) leader_active: bool,
  pub(crate) leader_waker: Option<Waker>,
  pub(crate) force_flush_now: bool,
  pub(crate) bp_waiters: WaitQueue,
  pub(crate) closed: bool,
  pub(crate) next_seq: u64,
  pub(crate) durable_wal_seq: u64,
  pub(crate) manifest: Rc<Manifest>,
  pub(crate) manifest_ckpt_ver: Option<u64>,
  pub(crate) manifest_edits_since_ckpt: u64,
  pub(crate) manifest_pub_ver: Option<u64>,
  pub(crate) in_flight_flush: Option<InFlightFlush>,
  pub(crate) wal_seg_cache: WalSegCache,
  pub(crate) sealed_wal_index: BTreeMap<u64, ObjKey>,
  pub(crate) sealed_wal_seeded: bool,
}

pub(crate) type CommitTsMap = Rc<RefCell<BTreeMap<(u64, u32), usize>>>;

/// RAII guard registering an in-flight commit timestamp so CDC holds `resolved_ts` below it.
pub struct CommitTsGuard {
  pub(crate) map: CommitTsMap,
  pub(crate) ts: (u64, u32),
}

impl Drop for CommitTsGuard {
  fn drop(&mut self) {
    let mut m = self.map.borrow_mut();
    if let Some(cnt) = m.get_mut(&self.ts) {
      *cnt = cnt.saturating_sub(1);
      if *cnt == 0 {
        m.remove(&self.ts);
      }
    }
  }
}

pub(crate) struct Inner<O, C> {
  pub(crate) cfg: LsmCfg,
  pub(crate) obj: O,
  pub(crate) cache: C,
  pub(crate) wal_gate: Mutex<()>,
  pub(crate) flush_gate: Mutex<()>,
  pub(crate) in_flight_commits: CommitTsMap,
  pub(crate) tier_stats: RefCell<TierStatSnapshot>,
  pub(crate) state: RefCell<LsmState>,
}

impl<O, C> Inner<O, C> {
  pub(crate) fn apply_visible(
    &self,
    st: &mut LsmState,
    op_li: &[WalOp],
    seq: u64,
  ) -> LsmResult<()> {
    let mut active_byte = st.active_byte;
    apply_wal_to_mem(&mut st.active, &mut active_byte, op_li)?;
    st.active_byte = active_byte;
    st.active_max_seq = seq;
    if st.active_byte >= self.cfg.memtable_max_byte {
      let table = Rc::new(mem::take(&mut st.active));
      st.active_byte = 0;
      st.active_max_seq = 0;
      st.imm_li.push(ImmLayer {
        max_seq: seq,
        table,
      });
    }
    Ok(())
  }

  pub(crate) fn fence_mode(&self) -> PutCond {
    PutCond::fence(self.cfg.scope.clone(), self.cfg.epoch).with_codec(CodecKind::Raw)
  }

  pub(crate) fn trim_pending(&self, st: &mut LsmState, up_to_seq: u64) {
    let removed = trim_pending_up_to(&mut st.pending_wal, up_to_seq);
    st.pending_wal_bytes = st.pending_wal_bytes.saturating_sub(removed);
  }
}

pub(crate) struct WalIoGuard<O, C> {
  inner: Rc<Inner<O, C>>,
  active: bool,
}

impl<O, C> WalIoGuard<O, C> {
  pub(crate) fn enter(inner: &Rc<Inner<O, C>>, in_flight_bytes: usize) -> Self {
    let mut st = inner.state.borrow_mut();
    st.wal_io_busy = true;
    st.in_flight_wal_bytes = in_flight_bytes;
    Self {
      inner: Rc::clone(inner),
      active: true,
    }
  }

  pub(crate) fn finish(mut self) {
    self.release();
  }

  fn release(&mut self) {
    if !self.active {
      return;
    }
    self.active = false;
    let wakers = {
      let mut st = self.inner.state.borrow_mut();
      st.wal_io_busy = false;
      st.in_flight_wal_bytes = 0;
      let mut out = st.wal_io_waiters.take_all();
      out.extend(st.bp_waiters.take_all());
      out
    };
    wake_all(wakers);
  }
}

impl<O, C> Drop for WalIoGuard<O, C> {
  fn drop(&mut self) {
    self.release();
  }
}

pub(crate) struct FlushBusyGuard<O, C> {
  inner: Rc<Inner<O, C>>,
}

impl<O, C> FlushBusyGuard<O, C> {
  pub(crate) fn enter(inner: &Rc<Inner<O, C>>) -> Self {
    inner.state.borrow_mut().flush_busy = true;
    Self {
      inner: Rc::clone(inner),
    }
  }
}

impl<O, C> Drop for FlushBusyGuard<O, C> {
  fn drop(&mut self) {
    let wakers = {
      let mut st = self.inner.state.borrow_mut();
      st.flush_busy = false;
      st.bp_waiters.take_all()
    };
    wake_all(wakers);
  }
}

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
    let wakers = {
      let mut st = self.inner.state.borrow_mut();
      if let Some(idx) = st.sync_queue.iter().position(|w| w.id == self.waiter_id)
        && let Some(removed) = st.sync_queue.remove(idx)
      {
        st.queued_sync_bytes = st.queued_sync_bytes.saturating_sub(removed.approx_bytes);
      }
      let mut out = st.bp_waiters.take_all();
      if !st.leader_active
        && let Some(front) = st.sync_queue.front()
        && let Some(w) = peek_slot_waker(&front.slot)
      {
        out.push(w);
      }
      out
    };
    wake_all(wakers);
  }
}

struct LeaderGuard<O, C> {
  inner: Rc<Inner<O, C>>,
  in_flight_batch: Vec<SyncWaiter>,
}

impl<O, C> Drop for LeaderGuard<O, C> {
  fn drop(&mut self) {
    let wakers = {
      let mut st = self.inner.state.borrow_mut();
      st.leader_active = false;
      st.leader_waker = None;
      st.wal_io_busy = false;
      st.in_flight_wal_bytes = 0;
      for waiter in self.in_flight_batch.drain(..).rev() {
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
        }
      }
      let mut out = st.wal_io_waiters.take_all();
      out.extend(st.bp_waiters.take_all());
      for waiter in &st.sync_queue {
        if let Some(w) = peek_slot_waker(&waiter.slot) {
          out.push(w);
          break;
        }
      }
      out
    };
    wake_all(wakers);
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

struct WaitQueueFut<O, C> {
  inner: Rc<Inner<O, C>>,
  waiter_id: Option<u64>,
  is_bp: bool,
  done: bool,
}

impl<O, C> Future for WaitQueueFut<O, C> {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    if this.waiter_id.is_some() {
      this.done = true;
      return Poll::Ready(());
    }
    let mut st = this.inner.state.borrow_mut();
    let queue = if this.is_bp {
      &mut st.bp_waiters
    } else {
      &mut st.wal_io_waiters
    };
    let id = queue.register();
    queue.update_waker(id, cx.waker());
    this.waiter_id = Some(id);
    Poll::Pending
  }
}

impl<O, C> Drop for WaitQueueFut<O, C> {
  fn drop(&mut self) {
    if self.done {
      return;
    }
    if let Some(id) = self.waiter_id.take() {
      let mut st = self.inner.state.borrow_mut();
      if self.is_bp {
        st.bp_waiters.remove(id);
      } else {
        st.wal_io_waiters.remove(id);
      }
    }
  }
}

struct LeaderWaitFut<O, C> {
  inner: Rc<Inner<O, C>>,
  sleep: Sleep,
}

impl<O, C> Future for LeaderWaitFut<O, C> {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: `sleep` is structurally pinned and never moved out of `LeaderWaitFut`.
    let this = unsafe { self.get_unchecked_mut() };
    let ready = {
      let st = this.inner.state.borrow();
      st.force_flush_now
        || st.closed
        || st.queued_sync_bytes >= this.inner.cfg.wal_group_max_bytes
        || st.sync_queue.len() >= this.inner.cfg.wal_group_max_records
    };
    if ready {
      this.inner.state.borrow_mut().leader_waker = None;
      return Poll::Ready(());
    }
    this.inner.state.borrow_mut().leader_waker = Some(cx.waker().clone());
    // SAFETY: `sleep` is structurally pinned and never moved out of `LeaderWaitFut`.
    let sleep_pin = unsafe { Pin::new_unchecked(&mut this.sleep) };
    if sleep_pin.poll(cx).is_ready() {
      this.inner.state.borrow_mut().leader_waker = None;
      return Poll::Ready(());
    }
    Poll::Pending
  }
}

impl<O, C> Drop for LeaderWaitFut<O, C> {
  fn drop(&mut self) {
    self.inner.state.borrow_mut().leader_waker = None;
  }
}

pub(crate) async fn wait_wal_io_idle<O, C>(inner: &Rc<Inner<O, C>>) {
  while inner.state.borrow().wal_io_busy {
    WaitQueueFut {
      inner: Rc::clone(inner),
      waiter_id: None,
      is_bp: false,
      done: false,
    }
    .await;
  }
}

pub(crate) async fn wait_bp_signal<O, C>(inner: &Rc<Inner<O, C>>) {
  WaitQueueFut {
    inner: Rc::clone(inner),
    waiter_id: None,
    is_bp: true,
    done: false,
  }
  .await;
}

pub(crate) async fn submit_sync_write<O: ObjStore, C>(
  inner: &Rc<Inner<O, C>>,
  op_li: Vec<WalOp>,
  approx_bytes: usize,
) -> LsmResult<u64> {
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
      id,
      op_li,
      approx_bytes,
      slot: Rc::clone(&slot),
    });
    let hit_budget = st.queued_sync_bytes >= inner.cfg.wal_group_max_bytes
      || st.sync_queue.len() >= inner.cfg.wal_group_max_records;
    let waker = if hit_budget {
      st.force_flush_now = true;
      st.leader_waker.take()
    } else {
      None
    };
    (id, waker)
  };
  if let Some(w) = wake_leader {
    w.wake();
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
  };

  loop {
    let should_coalesce = {
      let mut st = inner.state.borrow_mut();
      prune_cancelled(&mut st);
      if st.sync_queue.is_empty() {
        break;
      }
      !st.force_flush_now
        && !st.closed
        && st.queued_sync_bytes < inner.cfg.wal_group_max_bytes
        && st.sync_queue.len() < inner.cfg.wal_group_max_records
    };

    if should_coalesce {
      // Allow same-turn concurrent writes to enqueue into one group commit (FIFO past LIFO slot).
      if try_now_ns().is_ok() {
        yield_now().await;
      } else {
        YieldOnce(false).await;
      }
      let wait_ms = inner.cfg.wal_group_flush_interval_ms;
      let still_wait = wait_ms > 0 && try_now_ns().is_ok() && {
        let st = inner.state.borrow();
        !st.force_flush_now
          && !st.closed
          && !st.sync_queue.is_empty()
          && st.queued_sync_bytes < inner.cfg.wal_group_max_bytes
          && st.sync_queue.len() < inner.cfg.wal_group_max_records
      };
      if still_wait {
        LeaderWaitFut {
          inner: Rc::clone(inner),
          sleep: sleep(Duration::from_millis(wait_ms)),
        }
        .await;
      }
    }

    let _wal_guard = inner.wal_gate.lock().await;
    let prepared = {
      let mut st = inner.state.borrow_mut();
      prune_cancelled(&mut st);
      let mut batch_bytes = 0_usize;
      while let Some(front) = st.sync_queue.front() {
        let is_cancelled = matches!(*front.slot.borrow(), SyncSlotState::Cancelled);
        if is_cancelled {
          if let Some(removed) = st.sync_queue.pop_front() {
            st.queued_sync_bytes = st.queued_sync_bytes.saturating_sub(removed.approx_bytes);
          }
          continue;
        }
        if !guard.in_flight_batch.is_empty()
          && (guard.in_flight_batch.len() >= inner.cfg.wal_group_max_records
            || batch_bytes.saturating_add(front.approx_bytes) > inner.cfg.wal_group_max_bytes)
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

      let base_seq = st.next_seq;
      let split_at = st.in_flight_flush.as_ref().map(|f| f.flushed_seq);
      match build_wal_segments(&st.pending_wal, base_seq, &guard.in_flight_batch, split_at) {
        Ok(segments) => {
          st.wal_io_busy = true;
          st.in_flight_wal_bytes = batch_bytes;
          st.force_flush_now = false;
          Ok((base_seq, segments))
        }
        Err(err) => Err(err),
      }
    };

    let (base_seq, segments) = match prepared {
      Ok(pair) => pair,
      Err(err) => {
        let mut wakers = Vec::new();
        for w in guard.in_flight_batch.drain(..) {
          if let Some(wk) = take_done_waker(&w.slot, Err(err.clone())) {
            wakers.push(wk);
          }
        }
        wake_all(wakers);
        continue;
      }
    };

    let mut io_err = None;
    let mut last_flushed = None;
    let mut written_keys: Vec<(u64, ObjKey)> = Vec::new();
    for (first_seq, last_seq, payload) in segments {
      let key = match wal_key(inner.cfg.shard_id, first_seq) {
        Ok(k) => k,
        Err(err) => {
          io_err = Some(err);
          break;
        }
      };
      if let Err(err) = inner.obj.put(&key, &payload, inner.fence_mode()).await {
        io_err = Some(map_obj_err(err));
        break;
      }
      written_keys.push((first_seq, key));
      last_flushed = Some(last_seq);
    }

    let wakers = {
      let mut st = inner.state.borrow_mut();
      st.wal_io_busy = false;
      st.in_flight_wal_bytes = 0;
      if st.sealed_wal_seeded {
        for (first_seq, key) in written_keys {
          st.sealed_wal_index.insert(first_seq, key);
        }
      }
      let mut out = st.wal_io_waiters.take_all();
      out.extend(st.bp_waiters.take_all());

      if let Some(seq) = last_flushed {
        inner.trim_pending(&mut st, seq);
        st.durable_wal_seq = st.durable_wal_seq.max(seq);
      }
      let mut first_unwritten = false;
      for (i, waiter) in guard.in_flight_batch.drain(..).enumerate() {
        let seq = base_seq.saturating_add(i as u64);
        let res = if let Some(ref err) = io_err
          && last_flushed.is_none_or(|durable| seq > durable)
        {
          first_unwritten = true;
          Err(err.clone())
        } else if first_unwritten {
          Err(io_err.clone().unwrap_or(LsmErr::Closed))
        } else {
          match inner.apply_visible(&mut st, &waiter.op_li, seq) {
            Ok(()) => {
              st.next_seq = st.next_seq.max(seq.saturating_add(1));
              st.durable_wal_seq = st.durable_wal_seq.max(seq);
              Ok(seq)
            }
            Err(err) => {
              // If `seq` was already persisted, never allow subsequent writes to reuse it.
              if last_flushed.is_some_and(|durable| seq <= durable) {
                st.next_seq = st.next_seq.max(seq.saturating_add(1));
              }
              first_unwritten = true;
              Err(err)
            }
          }
        };
        if let Some(wk) = take_done_waker(&waiter.slot, res) {
          out.push(wk);
        }
      }
      out
    };
    wake_all(wakers);
  }
}

fn prune_cancelled(st: &mut LsmState) {
  while let Some(front) = st.sync_queue.front() {
    if matches!(*front.slot.borrow(), SyncSlotState::Cancelled) {
      if let Some(removed) = st.sync_queue.pop_front() {
        st.queued_sync_bytes = st.queued_sync_bytes.saturating_sub(removed.approx_bytes);
      }
    } else {
      break;
    }
  }
}
