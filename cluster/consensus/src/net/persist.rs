//! Configuration, stats, and serial persistence queue types for `WitnessNode`.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  mem::take,
  pin::pin,
  rc::Rc,
};

use hio_exec::{Deadline, Either, select, timeout_at};
use hio_rpc::RpcConn;
use hio_sync::{Notify, Semaphore};
use hio_trait::UdpDriver;
use ihash::HashMap;
use quepaxa_io::{ConsensusErr, Envelope, PersistId, PersistMode, PersistRecord, Slot};

use super::NodeInner;
use crate::{
  driver::StoredSnapshot,
  error::{DriverErr, DriverResult},
  spool::{SnapSpoolStore, finish_spool_cleanup},
  store::{DurableLog, SnapPayloadStore},
};

pub(super) struct PersistPermit {
  sem: Rc<Semaphore>,
  cnt: usize,
}

impl PersistPermit {
  pub(super) fn new(sem: Rc<Semaphore>, cnt: usize) -> Self {
    Self { sem, cnt }
  }
}

impl Drop for PersistPermit {
  fn drop(&mut self) {
    if self.cnt > 0 {
      self.sem.add_permit(self.cnt);
    }
  }
}

struct PersistWaiterInner {
  done: RefCell<Option<DriverResult<()>>>,
  notify: Notify,
  pending_waiters: Rc<Cell<usize>>,
  finished: Cell<bool>,
}

impl Drop for PersistWaiterInner {
  fn drop(&mut self) {
    if !self.finished.get() {
      self.finished.set(true);
      let cur = self.pending_waiters.get();
      self.pending_waiters.set(cur.saturating_sub(1));
    }
  }
}

#[derive(Clone)]
pub(super) struct PersistWaiter(Rc<PersistWaiterInner>);

impl PersistWaiter {
  pub(super) fn new(pending_waiters: &Rc<Cell<usize>>) -> Self {
    pending_waiters.set(pending_waiters.get().saturating_add(1));
    Self(Rc::new(PersistWaiterInner {
      done: RefCell::new(None),
      notify: Notify::new(),
      pending_waiters: Rc::clone(pending_waiters),
      finished: Cell::new(false),
    }))
  }

  pub(super) fn finish(&self, res: DriverResult<()>) {
    if !self.0.finished.replace(true) {
      let cur = self.0.pending_waiters.get();
      self.0.pending_waiters.set(cur.saturating_sub(1));
    }
    let mut done = self.0.done.borrow_mut();
    if done.is_none() {
      *done = Some(res);
    }
    drop(done);
    self.0.notify.notify_waiter_li();
  }

  pub(super) async fn wait(&self) -> DriverResult<()> {
    loop {
      if let Some(res) = self.0.done.borrow().clone() {
        return res;
      }
      let mut fut = pin!(self.0.notify.notified());
      fut.as_mut().enable();
      fut.await;
    }
  }
}

pub(super) struct UnpersistedSlotsGuard {
  map: Rc<RefCell<HashMap<Slot, usize>>>,
  slots: Vec<Slot>,
}

impl UnpersistedSlotsGuard {
  pub(super) fn track(
    map: &Rc<RefCell<HashMap<Slot, usize>>>,
    records: &[PersistRecord],
  ) -> Option<Self> {
    let mut slots = Vec::new();
    for rec in records {
      if let PersistRecord::Register { slot, .. } | PersistRecord::Decided { slot, .. } = rec
        && !slots.contains(slot)
      {
        slots.push(*slot);
      }
    }
    if slots.is_empty() {
      return None;
    }
    {
      let mut guard = map.borrow_mut();
      for &slot in &slots {
        *guard.entry(slot).or_insert(0) += 1;
      }
    }
    Some(Self {
      map: Rc::clone(map),
      slots,
    })
  }
}

impl Drop for UnpersistedSlotsGuard {
  fn drop(&mut self) {
    if self.slots.is_empty() {
      return;
    }
    let mut map = self.map.borrow_mut();
    for slot in self.slots.drain(..) {
      if let Some(cnt) = map.get_mut(&slot) {
        if *cnt <= 1 {
          map.remove(&slot);
        } else {
          *cnt -= 1;
        }
      }
    }
  }
}

pub(super) struct PersistJob<L: DurableLog> {
  pub(super) id: Option<PersistId>,
  pub(super) mode: PersistMode,
  pub(super) records: Vec<PersistRecord>,
  pub(super) then: Vec<Envelope>,
  pub(super) spool_reader: Option<<L::Spool as SnapSpoolStore>::Reader>,
  pub(super) waiter: PersistWaiter,
  pub(super) permit: PersistPermit,
  pub(super) slots_guard: Option<UnpersistedSlotsGuard>,
}

pub(super) enum PersistWork<L: DurableLog> {
  Jobs(Vec<PersistJob<L>>),
  PruneSnapshots,
}

pub(super) struct PersistQueue<L: DurableLog> {
  pub(super) queue: VecDeque<PersistJob<L>>,
  pub(super) prune_pending: bool,
  pub(super) failed: Option<DriverErr>,
  pub(super) drained_notify: Rc<Notify>,
}

impl<L: DurableLog> PersistQueue<L> {
  pub(super) fn new() -> Self {
    Self {
      queue: VecDeque::new(),
      prune_pending: false,
      failed: None,
      drained_notify: Rc::new(Notify::new()),
    }
  }
}

const MAX_PERSIST_BATCH: usize = 64;

struct InFlightSlot<L: DurableLog> {
  id: Option<PersistId>,
  then: Vec<Envelope>,
  spool_reader: Option<<L::Spool as SnapSpoolStore>::Reader>,
  waiter: Option<PersistWaiter>,
  permit: Option<PersistPermit>,
  slots_guard: Option<UnpersistedSlotsGuard>,
}

struct BatchInFlightGuard<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static> {
  inner: Rc<NodeInner<D, L, C>>,
  slots: Vec<InFlightSlot<L>>,
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static>
  BatchInFlightGuard<D, L, C>
{
  fn new(
    inner: Rc<NodeInner<D, L, C>>,
    jobs: Vec<PersistJob<L>>,
  ) -> (Self, PersistMode, Vec<Vec<PersistRecord>>) {
    let mode = jobs[0].mode;
    let mut records_li = Vec::with_capacity(jobs.len());
    let mut slots = Vec::with_capacity(jobs.len());
    for job in jobs {
      records_li.push(job.records);
      slots.push(InFlightSlot {
        id: job.id,
        then: job.then,
        spool_reader: job.spool_reader,
        waiter: Some(job.waiter),
        permit: Some(job.permit),
        slots_guard: job.slots_guard,
      });
    }
    (Self { inner, slots }, mode, records_li)
  }

  fn finish_all(&mut self, res: DriverResult<()>) {
    self.inner.persist_in_flight.set(0);
    for slot in &mut self.slots {
      drop(slot.spool_reader.take());
      drop(slot.slots_guard.take());
      if let Some(w) = slot.waiter.take() {
        w.finish(res.clone());
      }
      drop(slot.permit.take());
    }
    self.inner.notify_persist_drained();
  }
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static> Drop
  for BatchInFlightGuard<D, L, C>
{
  fn drop(&mut self) {
    self.inner.persist_in_flight.set(0);
    for slot in &mut self.slots {
      drop(slot.spool_reader.take());
      drop(slot.slots_guard.take());
      if let Some(w) = slot.waiter.take() {
        w.finish(Err(DriverErr::Closed));
      }
      drop(slot.permit.take());
    }
    self.inner.notify_persist_drained();
  }
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static> NodeInner<D, L, C> {
  pub(super) fn has_unpersisted_slot(&self, slot: Slot) -> bool {
    self.unpersisted_slots.borrow().contains_key(&slot)
  }

  pub(super) fn enqueue_persist_job(
    &self,
    id: Option<PersistId>,
    mode: PersistMode,
    records: Vec<PersistRecord>,
    then: Vec<Envelope>,
    spool_reader: Option<<L::Spool as SnapSpoolStore>::Reader>,
    permit: Option<PersistPermit>,
  ) -> Result<PersistWaiter, PersistWaiter> {
    let waiter = PersistWaiter::new(&self.pending_persist_waiters);
    let mut pq = self.persist_queue.borrow_mut();
    if let Some(err) = &pq.failed {
      drop(permit);
      drop(spool_reader);
      waiter.finish(Err(err.clone()));
      return Ok(waiter);
    }
    if self.closed.get() {
      drop(permit);
      drop(spool_reader);
      waiter.finish(Err(DriverErr::Closed));
      return Ok(waiter);
    }
    let Some(job_permit) = permit else {
      drop(spool_reader);
      drop(pq);
      let err = DriverErr::InvalidState("missing persist permit".into());
      waiter.finish(Err(err.clone()));
      self.fence_and_notify(err);
      return Err(waiter);
    };
    let slots_guard = UnpersistedSlotsGuard::track(&self.unpersisted_slots, &records);
    pq.queue.push_back(PersistJob {
      id,
      mode,
      records,
      then,
      spool_reader,
      waiter: waiter.clone(),
      permit: job_permit,
      slots_guard,
    });
    let cur = pq.queue.len() + self.persist_in_flight.get();
    drop(pq);
    self.persist_notify.notify_one();
    self.update_stats(|s| {
      if cur > s.peak_pending_persist {
        s.peak_pending_persist = cur;
      }
    });
    Ok(waiter)
  }

  pub(super) fn enqueue_persist_barrier(&self, permit: PersistPermit) -> PersistWaiter {
    match self.enqueue_persist_job(
      None,
      PersistMode::Append,
      Vec::new(),
      Vec::new(),
      None,
      Some(permit),
    ) {
      Ok(w) | Err(w) => w,
    }
  }

  pub(super) fn schedule_prune_snapshots(&self) {
    if self.closed.get() {
      return;
    }
    let notify = {
      let mut pq = self.persist_queue.borrow_mut();
      if pq.prune_pending {
        return;
      }
      pq.prune_pending = true;
      true
    };
    if notify {
      self.persist_notify.notify_one();
    }
  }

  pub(super) async fn next_persist_batch(&self) -> Option<PersistWork<L>> {
    loop {
      if self.closed.get()
        || self.replica.borrow().is_fenced()
        || self.persist_queue.borrow().failed.is_some()
      {
        return None;
      }
      {
        let mut pq = self.persist_queue.borrow_mut();
        if let Some(first) = pq.queue.pop_front() {
          let mut batch = Vec::with_capacity(1);
          let is_append = matches!(first.mode, PersistMode::Append);
          batch.push(first);
          if is_append {
            while batch.len() < MAX_PERSIST_BATCH
              && matches!(
                pq.queue.front().map(|job| job.mode),
                Some(PersistMode::Append)
              )
            {
              if let Some(next) = pq.queue.pop_front() {
                batch.push(next);
              }
            }
          }
          self.persist_in_flight.set(batch.len());
          return Some(PersistWork::Jobs(batch));
        }
        if pq.prune_pending {
          pq.prune_pending = false;
          return Some(PersistWork::PruneSnapshots);
        }
      }
      let mut fut = pin!(self.persist_notify.notified());
      fut.as_mut().enable();
      fut.await;
    }
  }

  pub(super) fn notify_persist_drained(&self) {
    let notify = Rc::clone(&self.persist_queue.borrow().drained_notify);
    notify.notify_waiter_li();
  }

  pub(super) fn has_queued_or_inflight_persist(&self) -> bool {
    self.persist_in_flight.get() > 0 || !self.persist_queue.borrow().queue.is_empty()
  }

  pub(super) async fn wait_persist_drained(&self) -> DriverResult<()> {
    loop {
      if self.closed.get() {
        return Err(DriverErr::Closed);
      }
      if self.replica.borrow().is_fenced() {
        return Err(DriverErr::Consensus(ConsensusErr::Fenced));
      }
      if let Some(err) = self.persist_queue.borrow().failed.clone() {
        return Err(err);
      }
      if !self.has_queued_or_inflight_persist() && !self.replica.borrow().has_pending_persist() {
        return Ok(());
      }
      let notify = Rc::clone(&self.persist_queue.borrow().drained_notify);
      let mut fut = pin!(notify.notified());
      fut.as_mut().enable();
      if self.closed.get() {
        return Err(DriverErr::Closed);
      }
      if self.replica.borrow().is_fenced() {
        return Err(DriverErr::Consensus(ConsensusErr::Fenced));
      }
      if let Some(err) = self.persist_queue.borrow().failed.clone() {
        return Err(err);
      }
      if !self.has_queued_or_inflight_persist() && !self.replica.borrow().has_pending_persist() {
        return Ok(());
      }
      let mut stop = pin!(self.wait_shutdown());
      match select(stop.as_mut(), fut).await {
        Either::Left(()) => return Err(DriverErr::Closed),
        Either::Right(()) => {}
      }
    }
  }

  pub(super) fn fail_all_persist(&self, err: DriverErr) {
    self.persist_sem.close();
    let notify = {
      let mut pq = self.persist_queue.borrow_mut();
      pq.failed = Some(err.clone());
      while let Some(job) = pq.queue.pop_front() {
        job.waiter.finish(Err(err.clone()));
      }
      Rc::clone(&pq.drained_notify)
    };
    self.persist_notify.notify_one();
    notify.notify_waiter_li();
  }

  pub(super) fn try_acquire_persist_permit_unfenced(&self) -> Option<PersistPermit> {
    if self.closed.get() || self.persist_queue.borrow().failed.is_some() {
      return None;
    }
    let permit = self.persist_sem.try_acquire(1).ok()?;
    permit.forget();
    Some(PersistPermit::new(Rc::clone(&self.persist_sem), 1))
  }

  pub(super) fn try_acquire_persist_permit(&self) -> Option<PersistPermit> {
    if self.replica.borrow().is_fenced() || self.persist_barrier.get() > 0 {
      return None;
    }
    self.try_acquire_persist_permit_unfenced()
  }

  fn check_persist_gate(&self) -> DriverResult<()> {
    if self.closed.get() {
      return Err(DriverErr::Closed);
    }
    if self.replica.borrow().is_fenced() {
      return Err(DriverErr::Consensus(ConsensusErr::Fenced));
    }
    if let Some(err) = self.persist_queue.borrow().failed.clone() {
      return Err(err);
    }
    Ok(())
  }

  pub(super) async fn acquire_persist_permit(&self) -> DriverResult<PersistPermit> {
    self.acquire_persist_permit_inner(false).await
  }

  async fn acquire_persist_permit_inner(
    &self,
    bypass_barrier: bool,
  ) -> DriverResult<PersistPermit> {
    loop {
      self.check_persist_gate()?;
      if !bypass_barrier && self.persist_barrier.get() > 0 {
        let mut fut = pin!(self.persist_barrier_done.notified());
        fut.as_mut().enable();
        self.check_persist_gate()?;
        if self.persist_barrier.get() > 0 {
          let mut stop = pin!(self.wait_shutdown());
          match select(stop.as_mut(), fut).await {
            Either::Left(()) => return Err(DriverErr::Closed),
            Either::Right(()) => continue,
          }
        }
      }
      let permit = match self.persist_sem.acquire(1).await {
        Ok(p) => p,
        Err(_closed) => {
          self.check_persist_gate()?;
          return Err(DriverErr::Consensus(ConsensusErr::Fenced));
        }
      };
      permit.forget();
      let guard = PersistPermit::new(Rc::clone(&self.persist_sem), 1);
      self.check_persist_gate()?;
      if !bypass_barrier && self.persist_barrier.get() > 0 {
        drop(guard);
        continue;
      }
      return Ok(guard);
    }
  }

  /// Waits until all queued/in-flight persistence settles and acquires a fresh permit,
  /// re-running `check` before and after permit acquisition.
  pub(super) async fn acquire_drained_persist_permit_at(
    &self,
    deadline: Option<Deadline>,
    mut check: impl FnMut() -> DriverResult<()>,
  ) -> DriverResult<Option<PersistPermit>> {
    loop {
      let wait_fut = self.wait_persist_drained();
      match deadline {
        Some(dl) => match timeout_at(dl, wait_fut).await {
          Ok(res) => res?,
          Err(_elapsed) => return Ok(None),
        },
        None => wait_fut.await?,
      }
      check()?;
      let permit = match deadline {
        Some(dl) => match timeout_at(dl, self.acquire_persist_permit_inner(true)).await {
          Ok(res) => res?,
          Err(_elapsed) => return Ok(None),
        },
        None => self.acquire_persist_permit_inner(true).await?,
      };
      if self.has_queued_or_inflight_persist() || self.replica.borrow().has_pending_persist() {
        drop(permit);
        continue;
      }
      check()?;
      return Ok(Some(permit));
    }
  }
}

pub(super) async fn persist_loop<
  D: UdpDriver + 'static,
  L: DurableLog + 'static,
  C: RpcConn + 'static,
>(
  inner: Rc<NodeInner<D, L, C>>,
  mut log: L,
) {
  'persist: while let Some(work) = inner.next_persist_batch().await {
    let batch = match work {
      PersistWork::PruneSnapshots => {
        if inner.closed.get() {
          break;
        }
        let keep_epoch = inner.current_keep_snap_epoch();
        let pinned = inner.collect_pinned_snap_epochs();
        if log
          .snap_store()
          .prune_snapshots(keep_epoch, &pinned)
          .await
          .is_err()
        {
          inner.update_stats(|s| {
            s.snap_prune_err = s.snap_prune_err.saturating_add(1);
          });
        }
        continue;
      }
      PersistWork::Jobs(batch) => batch,
    };
    let (mut guard, mode, mut records_li) = BatchInFlightGuard::new(Rc::clone(&inner), batch);
    if inner.closed.get() {
      guard.finish_all(Err(DriverErr::Closed));
      break;
    }
    let res = match mode {
      PersistMode::Append => {
        if records_li.iter().all(Vec::is_empty) {
          Ok(())
        } else if records_li.len() == 1 {
          log.append_batch(&records_li[0]).await
        } else {
          let total: usize = records_li.iter().map(Vec::len).sum();
          let mut combined = Vec::with_capacity(total);
          for mut recs in records_li.drain(..) {
            combined.append(&mut recs);
          }
          let out = log.append_batch(&combined).await;
          records_li.push(combined);
          out
        }
      }
      PersistMode::Replace => {
        let stale_replace = {
          let local_next = inner.replica.borrow().next_commit_slot();
          records_li[0].iter().find_map(|rec| match rec {
            PersistRecord::Meta {
              next_commit_slot, ..
            } if *next_commit_slot < local_next.0 => Some((*next_commit_slot, local_next)),
            _ => None,
          })
        };
        if let Some((meta_next, local_next)) = stale_replace {
          if let Some(reader) = guard.slots[0].spool_reader.take() {
            finish_spool_cleanup(reader, &inner.snap_spool_cleanup_errs).await;
          }
          let id = guard.slots[0].id;
          let permit = guard.slots[0].permit.take();
          if inner.replica.borrow().is_fenced() {
            drop(permit);
            let fenced_err = DriverErr::Consensus(ConsensusErr::Fenced);
            inner.fail_all_persist(fenced_err.clone());
            guard.finish_all(Err(fenced_err));
            inner.wake_tick();
            inner.sync_read_barrier_wake();
            break 'persist;
          }
          let follow = inner.replica.borrow_mut().abort_stale_replace(id);
          inner.apply_actions(follow, permit.into_iter().collect());
          guard.finish_all(Err(DriverErr::Consensus(ConsensusErr::StaleSnapshot {
            snap_slot: Slot(meta_next),
            local_slot: local_next,
          })));
          inner.wake_tick();
          inner.sync_read_barrier_wake();
          if inner.replica.borrow().is_fenced() {
            break 'persist;
          }
          continue 'persist;
        }
        match guard.slots[0].spool_reader.take() {
          Some(reader) => {
            log
              .replace_checkpoint_spooled(&records_li[0], reader, &inner.snap_spool_cleanup_errs)
              .await
          }
          None => log.replace_checkpoint(&records_li[0]).await,
        }
      }
    };
    match res {
      Ok(()) => {
        if inner.closed.get() {
          guard.finish_all(Err(DriverErr::Closed));
          break;
        }
        let log_epoch = log.epoch();
        inner.last_persisted_epoch.set(log_epoch);
        for recs in &records_li {
          for rec in recs {
            match rec {
              PersistRecord::Snapshot(snap) => {
                let mut ls = inner.last_snapshot.borrow_mut();
                if ls
                  .as_ref()
                  .is_none_or(|prev| snap.through_slot >= prev.through_slot())
                {
                  *ls = Some(StoredSnapshot::Inline(snap.clone()));
                }
              }
              PersistRecord::SnapshotMeta(meta) => {
                let mut ls = inner.last_snapshot.borrow_mut();
                if ls
                  .as_ref()
                  .is_none_or(|prev| meta.through_slot >= prev.through_slot())
                {
                  *ls = Some(StoredSnapshot::External {
                    epoch: log_epoch,
                    meta: meta.clone(),
                  });
                }
              }
              _ => {}
            }
          }
        }
        let total = guard.slots.len();
        for idx in 0..total {
          if inner.replica.borrow().is_fenced() {
            let fenced_err = DriverErr::Consensus(ConsensusErr::Fenced);
            inner.fail_all_persist(fenced_err.clone());
            guard.finish_all(Err(fenced_err));
            inner.wake_tick();
            inner.sync_read_barrier_wake();
            break 'persist;
          }
          let then = take(&mut guard.slots[idx].then);
          let id = guard.slots[idx].id;
          inner.send_envelopes(then);
          let mut permits = Vec::new();
          if let Some(p) = guard.slots[idx].permit.take() {
            permits.push(p);
          }
          let follow_res = if let Some(id) = guard.slots[idx].id {
            let mut rep = inner.replica.borrow_mut();
            if rep.is_fenced() {
              Err(ConsensusErr::Fenced)
            } else {
              rep.step_persisted_with(id, |emitted| {
                let needed = emitted.saturating_add(1);
                while permits.len() < needed {
                  let Some(extra) = inner.try_acquire_persist_permit_unfenced() else {
                    return false;
                  };
                  permits.push(extra);
                }
                true
              })
            }
          } else if inner.replica.borrow().is_fenced() {
            Err(ConsensusErr::Fenced)
          } else {
            Ok(Vec::new())
          };
          inner
            .persist_in_flight
            .set(total.saturating_sub(idx.saturating_add(1)));
          match follow_res {
            Ok(follow) => {
              let _ = inner.apply_actions(follow, permits);
              inner.wake_tick();
              if inner.replica.borrow().is_fenced() {
                guard.finish_all(Err(DriverErr::Consensus(ConsensusErr::Fenced)));
                break 'persist;
              }
              drop(guard.slots[idx].slots_guard.take());
              if let Some(w) = guard.slots[idx].waiter.take() {
                w.finish(Ok(()));
              }
            }
            Err(err) => {
              drop(permits);
              let drv_err = DriverErr::from(err);
              inner.fail_all_persist(drv_err.clone());
              guard.finish_all(Err(drv_err));
              inner.wake_tick();
              inner.sync_read_barrier_wake();
              break 'persist;
            }
          }
        }
        drop(guard);
        if matches!(mode, PersistMode::Replace) {
          inner.schedule_prune_snapshots();
        }
      }
      Err(err) => {
        inner.fence_and_notify(err.clone());
        guard.finish_all(Err(err));
        break 'persist;
      }
    }
  }
}
