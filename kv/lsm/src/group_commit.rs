//! Shared LSM engine state, group-commit leader loop, and backpressure futures.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  mem,
  pin::{Pin, pin},
  task::{Context, Poll},
};
use std::{
  collections::{BTreeMap, VecDeque},
  rc::Rc,
  time::Duration,
};

use anydb_kv_format::{Manifest, SstMeta, WalOp, WalRecord};
use anydb_spi_obj::{CodecKind, ObjKey, ObjStore, PutCond};
use hio_exec::{Either, JoinHandle, select, sleep, try_now_ns, try_spawn_local, yield_now};
use hio_sync::{Mutex, Notify};
use ihash::HashSet;

use crate::{
  config::{LsmCfg, TierStatSnapshot},
  error::{LsmErr, LsmResult},
  group::{SyncSlotState, SyncWaiter, peek_slot_waker, take_done_waker},
  keys::{map_obj_err, wal_key},
  level_view::LevelView,
  persist::{build_wal_segments, trim_pending_up_to},
  replay::{MemTable, apply_wal_to_mem},
  wal_read::WalSegCache,
};

pub(crate) type BgWalSpawnFn<O, C> = fn(&Rc<Inner<O, C>>);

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
  pub(crate) sync_wal_io_busy: bool,
  pub(crate) flush_busy: bool,
  pub(crate) leader_active: bool,
  pub(crate) bg_wal_active: bool,
  pub(crate) force_flush_now: bool,
  pub(crate) closed: bool,
  pub(crate) next_seq: u64,
  pub(crate) durable_wal_seq: u64,
  pub(crate) manifest: Rc<Manifest>,
  pub(crate) level_view: Rc<LevelView>,
  pub(crate) live_sst_ids: HashSet<u64>,
  pub(crate) manifest_ckpt_ver: Option<u64>,
  pub(crate) manifest_edits_since_ckpt: u64,
  pub(crate) manifest_pub_ver: Option<u64>,
  pub(crate) in_flight_flush: Option<InFlightFlush>,
  pub(crate) bg_wal_handle: Option<JoinHandle<()>>,
  pub(crate) wal_seg_cache: WalSegCache,
  pub(crate) wal_write_gen: u64,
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
  pub(crate) wal_io_notify: Notify,
  pub(crate) bp_notify: Notify,
  pub(crate) leader_notify: Notify,
  pub(crate) bg_wal_spawn: Cell<Option<BgWalSpawnFn<O, C>>>,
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
    {
      let mut st = self.inner.state.borrow_mut();
      st.wal_io_busy = false;
      st.in_flight_wal_bytes = 0;
    }
    self.inner.wal_io_notify.notify_waiter_li();
    self.inner.bp_notify.notify_waiter_li();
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
    self.inner.state.borrow_mut().flush_busy = false;
    self.inner.bp_notify.notify_waiter_li();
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
    let handoff_waker = {
      let mut st = self.inner.state.borrow_mut();
      if let Some(idx) = st.sync_queue.iter().position(|w| w.id == self.waiter_id)
        && let Some(removed) = st.sync_queue.remove(idx)
      {
        st.queued_sync_bytes = st.queued_sync_bytes.saturating_sub(removed.approx_bytes);
      }
      if !st.leader_active
        && let Some(front) = st.sync_queue.front()
      {
        peek_slot_waker(&front.slot)
      } else {
        None
      }
    };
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
  written_keys: Vec<(u64, ObjKey)>,
}

impl<O, C> LeaderGuard<O, C> {
  fn finalize_batch(&mut self, io_err: Option<LsmErr>, dropping: bool) {
    let wakers = {
      let mut st = self.inner.state.borrow_mut();
      if dropping {
        st.leader_active = false;
      }
      st.wal_io_busy = false;
      st.sync_wal_io_busy = false;
      st.in_flight_wal_bytes = 0;
      if st.sealed_wal_seeded {
        for (first_seq, key) in self.written_keys.drain(..) {
          invalidate_wal_cache(&mut st, first_seq);
          st.sealed_wal_index.insert(first_seq, key);
        }
      } else {
        for (first_seq, _) in self.written_keys.drain(..) {
          invalidate_wal_cache(&mut st, first_seq);
        }
      }
      let durable_up_to = self.last_flushed.take();
      if let Some(seq) = durable_up_to {
        self.inner.trim_pending(&mut st, seq);
        st.durable_wal_seq = st.durable_wal_seq.max(seq);
      }

      let mut out = Vec::with_capacity(self.in_flight_batch.len());
      let mut first_unwritten = false;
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
          Err(io_err.clone().unwrap_or(LsmErr::Closed))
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
              Err(err)
            }
          }
        };
        if let Some(wk) = take_done_waker(&waiter.slot, res) {
          out.push(wk);
        }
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
      out
    };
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

pub(crate) async fn wait_wal_io_idle<O, C>(inner: &Rc<Inner<O, C>>) {
  loop {
    let mut notified = pin!(inner.wal_io_notify.notified());
    notified.as_mut().enable();
    if !inner.state.borrow().wal_io_busy {
      return;
    }
    notified.await;
  }
}

pub(crate) async fn wait_sync_wal_io_idle<O, C>(inner: &Rc<Inner<O, C>>) {
  loop {
    let mut notified = pin!(inner.wal_io_notify.notified());
    notified.as_mut().enable();
    if !inner.state.borrow().sync_wal_io_busy {
      return;
    }
    notified.await;
  }
}

pub(crate) async fn wait_bp_signal<O, C>(inner: &Rc<Inner<O, C>>) {
  inner.bp_notify.notified().await;
}

pub(crate) async fn flush_wal_inner<O: ObjStore, C>(
  inner: &Rc<Inner<O, C>>,
) -> LsmResult<Option<u64>> {
  inner.state.borrow_mut().force_flush_now = true;
  inner.leader_notify.notify_waiter_li();
  let _wal_guard = inner.wal_gate.lock().await;
  let (segments, pending_bytes) = {
    let mut st = inner.state.borrow_mut();
    st.force_flush_now = false;
    if st.pending_wal.is_empty() {
      return Ok(None);
    }
    let split_at = st.in_flight_flush.as_ref().map(|f| f.flushed_seq);
    (
      build_wal_segments(
        &st.pending_wal,
        0,
        &[],
        split_at,
        inner.cfg.wal_group_max_bytes,
      )?,
      st.pending_wal_bytes,
    )
  };
  let io_guard = WalIoGuard::enter(inner, pending_bytes);
  let mut final_seq = None;
  for (first_seq, last_seq, payload) in segments {
    let key = wal_key(inner.cfg.shard_id, first_seq)?;
    {
      let mut st = inner.state.borrow_mut();
      invalidate_wal_cache(&mut st, first_seq);
    }
    inner
      .obj
      .put(&key, &payload, inner.fence_mode())
      .await
      .map_err(map_obj_err)?;
    let mut st = inner.state.borrow_mut();
    invalidate_wal_cache(&mut st, first_seq);
    if st.sealed_wal_seeded {
      st.sealed_wal_index.insert(first_seq, key);
    }
    inner.trim_pending(&mut st, last_seq);
    st.durable_wal_seq = st.durable_wal_seq.max(last_seq);
    final_seq = Some(last_seq);
  }
  io_guard.finish();
  Ok(final_seq)
}

#[inline]
fn invalidate_wal_cache(st: &mut LsmState, first_seq: u64) {
  st.wal_seg_cache.remove(first_seq);
  st.wal_write_gen = st.wal_write_gen.saturating_add(1);
}

struct BgWalGuard<O, C> {
  inner: Rc<Inner<O, C>>,
}

impl<O, C> Drop for BgWalGuard<O, C> {
  fn drop(&mut self) {
    let mut st = self.inner.state.borrow_mut();
    st.bg_wal_active = false;
    st.bg_wal_handle = None;
  }
}

async fn run_bg_wal_flusher<O: ObjStore, C>(inner: Rc<Inner<O, C>>) {
  let _guard = BgWalGuard {
    inner: Rc::clone(&inner),
  };
  loop {
    let should_flush = {
      let st = inner.state.borrow();
      !st.pending_wal.is_empty()
        && (st.closed
          || st.force_flush_now
          || st.pending_wal_bytes >= inner.cfg.wal_group_max_bytes)
    };
    if !should_flush {
      break;
    }
    if flush_wal_inner(&inner).await.is_err() {
      break;
    }
    yield_now().await;
  }
}

pub(crate) fn spawn_bg_wal_flusher<O: ObjStore + 'static, C: 'static>(inner: &Rc<Inner<O, C>>) {
  {
    let mut st = inner.state.borrow_mut();
    if st.bg_wal_active || st.closed {
      return;
    }
    st.bg_wal_active = true;
  }
  let inner_bg = Rc::clone(inner);
  match try_spawn_local(async move {
    run_bg_wal_flusher(inner_bg).await;
  }) {
    Ok(handle) => {
      let mut st = inner.state.borrow_mut();
      if st.bg_wal_active {
        st.bg_wal_handle = Some(handle);
      }
    }
    Err(_) => {
      inner.state.borrow_mut().bg_wal_active = false;
    }
  }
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

      guard.base_seq = st.next_seq;
      guard.last_flushed = None;
      guard.written_keys.clear();
      let split_at = st.in_flight_flush.as_ref().map(|f| f.flushed_seq);
      match build_wal_segments(
        &st.pending_wal,
        guard.base_seq,
        &guard.in_flight_batch,
        split_at,
        inner.cfg.wal_group_max_bytes,
      ) {
        Ok(segments) => {
          st.wal_io_busy = true;
          st.sync_wal_io_busy = true;
          st.in_flight_wal_bytes = batch_bytes;
          st.force_flush_now = false;
          Ok(segments)
        }
        Err(err) => Err(err),
      }
    };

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

    let mut io_err = None;
    for (first_seq, last_seq, payload) in segments {
      let key = match wal_key(inner.cfg.shard_id, first_seq) {
        Ok(k) => k,
        Err(err) => {
          io_err = Some(err);
          break;
        }
      };
      {
        let mut st = inner.state.borrow_mut();
        invalidate_wal_cache(&mut st, first_seq);
      }
      if let Err(err) = inner.obj.put(&key, &payload, inner.fence_mode()).await {
        io_err = Some(map_obj_err(err));
        break;
      }
      {
        let mut st = inner.state.borrow_mut();
        invalidate_wal_cache(&mut st, first_seq);
      }
      guard.written_keys.push((first_seq, key));
      guard.last_flushed = Some(last_seq);
    }

    guard.finalize_batch(io_err, false);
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
