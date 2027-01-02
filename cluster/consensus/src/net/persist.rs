//! Configuration, stats, and serial persistence queue types for `WitnessNode`.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  mem::take,
  pin::pin,
  rc::Rc,
  time::Duration,
};

use hio_exec::{Deadline, Either, select, timeout_at};
use hio_rpc::{RpcConn, ServerLimits};
use hio_sync::{Notify, Semaphore};
use hio_trait::UdpDriver;
use quepaxa_io::{ConsensusErr, Envelope, PersistId, PersistMode, PersistRecord, Slot};

use super::NodeInner;
use crate::{
  driver::StoredSnapshot,
  error::{DriverErr, DriverResult},
  snap::SnapStreamCfg,
  spool::{SnapSpoolStore, finish_spool_cleanup},
  store::{DurableLog, SnapPayloadStore},
};

/// Configuration controlling witness networking, tick driving, deduplication, and snapshot limits.
#[derive(Debug, Clone)]
pub struct WitnessNetCfg {
  /// Interval between logical `Input::Tick` steps.
  pub tick_interval: Duration,
  /// Per-envelope unary RPC timeout.
  pub rpc_timeout: Duration,
  /// Timeout for establishing a peer plaintext QUIC connection.
  pub connect_timeout: Duration,
  /// Delay after a failed dial before retrying a peer.
  pub reconnect_backoff: Duration,
  /// Overall timeout for a single snapshot stream transfer.
  pub snap_timeout: Duration,
  /// Maximum payload bytes per snapshot chunk frame.
  pub snap_chunk_byte: usize,
  /// Strict upper bound on simultaneous in-flight snapshot queue bytes per node.
  pub max_snap_queue_bytes: usize,
  /// Upper bound on total accepted snapshot payload size.
  pub max_snap_total_bytes: usize,
  /// Approximate serialized byte cap for each sliced `CatchUpReply` envelope.
  pub max_catchup_batch_bytes: usize,
  /// Maximum queued outbound bytes per peer before dropping oldest entries.
  pub max_peer_queue_bytes: usize,
  /// Maximum tracked entries in the RPC idempotency table.
  pub idem_cap: usize,
  /// Retention window for RPC idempotency entries.
  pub idem_ttl: Duration,
  /// Maximum tracked entries in the semantic envelope deduplication cache.
  pub dedup_cap: usize,
  /// Maximum simultaneous queued and in-flight persistence batches per node.
  pub max_pending_persist_batches: usize,
  /// Server admission limits for the embedded `hio_rpc::RpcServer`.
  pub server_limits: ServerLimits,
}

impl Default for WitnessNetCfg {
  fn default() -> Self {
    Self {
      tick_interval: Duration::from_millis(50),
      rpc_timeout: Duration::from_millis(500),
      connect_timeout: Duration::from_millis(500),
      reconnect_backoff: Duration::from_millis(50),
      snap_timeout: Duration::from_secs(5),
      snap_chunk_byte: 8 * 1024,
      max_snap_queue_bytes: 32 * 1024,
      max_snap_total_bytes: 16 * 1024 * 1024,
      max_catchup_batch_bytes: 64 * 1024,
      max_peer_queue_bytes: 1024 * 1024,
      idem_cap: 4096,
      idem_ttl: Duration::from_secs(30),
      dedup_cap: 4096,
      max_pending_persist_batches: 256,
      server_limits: ServerLimits::default(),
    }
  }
}

impl WitnessNetCfg {
  pub(super) fn snap_stream_cfg(&self) -> SnapStreamCfg {
    SnapStreamCfg {
      chunk_byte: self.snap_chunk_byte,
      max_queue_bytes: self.max_snap_queue_bytes,
      max_total_bytes: self.max_snap_total_bytes,
      timeout: self.snap_timeout,
    }
  }
}

/// Live networking, deduplication, and snapshot budget counters for a [`super::WitnessNode`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WitnessNetStats {
  /// Outbound envelopes sent successfully.
  pub sent_envelopes: u64,
  /// Outbound envelopes dropped due to blocked peer, full outbox, or send failure.
  pub dropped_envelopes: u64,
  /// Inbound envelopes accepted and delivered to the driver.
  pub recv_envelopes: u64,
  /// Inbound RPC retries deduplicated by `hio_rpc::IdemTable`.
  pub rpc_dedup_hits: u64,
  /// Inbound envelopes skipped by semantic deduplication.
  pub semantic_dedup_hits: u64,
  /// Outbound snapshot chunk frames served.
  pub snap_sent_chunks: u64,
  /// Completed inbound snapshot installations.
  pub snap_installed: u64,
  /// Failed inbound snapshot pull attempts (dial, stream, timeout, or peer error).
  pub snap_pull_err: u64,
  /// Failed inbound snapshot installation or persistence steps.
  pub snap_install_err: u64,
  /// Failed asynchronous snapshot spool file cleanup operations.
  pub snap_spool_cleanup_err: u64,
  /// Failed external snapshot pruning operations.
  pub snap_prune_err: u64,
  /// Peak simultaneously queued outbound bytes across peers.
  pub peak_outbox_bytes: usize,
  /// Current reserved snapshot queue bytes.
  pub cur_snap_queue_bytes: usize,
  /// Peak simultaneously reserved snapshot queue bytes.
  pub peak_snap_queue_bytes: usize,
  /// Number of `CatchUpReply` envelopes produced after batch slicing.
  pub catchup_slices: u64,
  /// Currently active shutdown waiters registered on `AbortSource`.
  pub live_shutdown_waiters: usize,
  /// Persistence jobs currently waiting in the queue.
  pub persist_queue_len: usize,
  /// Persistence jobs queued or actively executing in `persist_loop`.
  pub pending_persist_jobs: usize,
  /// Unsettled `PersistWaiter` instances across queued and in-flight jobs.
  pub pending_persist_waiters: usize,
  /// Currently leased per-core persistence batch permits.
  pub leased_persist_permits: usize,
  /// Peak simultaneous queued plus in-flight persistence jobs observed.
  pub peak_pending_persist: usize,
  /// Currently tracked communication peers (voters plus catch-up candidates).
  pub active_peer_count: usize,
  /// Currently live `peer_sender_loop` tasks.
  pub active_peer_tasks: usize,
  /// Currently open outbound QUIC peer connections.
  pub active_peer_conns: usize,
  /// Current queued outbound envelope bytes across all peers.
  pub cur_outbox_bytes: usize,
  /// Whether an inbound snapshot pull task is currently active.
  pub snap_pull_active: bool,
  /// Rejected address updates targeting unknown peers.
  pub rejected_addr_updates: u64,
  /// Outbound QUIC connection dial attempts across peer endpoints.
  pub dial_attempts: u64,
  /// Failover switches to another candidate endpoint after unavailability or failure.
  pub endpoint_failovers: u64,
  /// Number of failed `try_spawn_local` attempts for connection retirement draining.
  pub retire_spawn_err: u64,
  /// Number of retiring connections dropped because the evicted queue reached its cap.
  pub retire_evict_drop: u64,
}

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

pub(super) struct PersistJob<L: DurableLog> {
  pub(super) id: PersistId,
  pub(super) mode: PersistMode,
  pub(super) records: Vec<PersistRecord>,
  pub(super) then: Vec<Envelope>,
  pub(super) spool_reader: Option<<L::Spool as SnapSpoolStore>::Reader>,
  pub(super) waiter: PersistWaiter,
  pub(super) permit: PersistPermit,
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
  id: PersistId,
  then: Vec<Envelope>,
  spool_reader: Option<<L::Spool as SnapSpoolStore>::Reader>,
  waiter: Option<PersistWaiter>,
  permit: Option<PersistPermit>,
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
      });
    }
    (Self { inner, slots }, mode, records_li)
  }

  fn finish_all(&mut self, res: DriverResult<()>) {
    self.inner.persist_in_flight.set(0);
    for slot in &mut self.slots {
      drop(slot.spool_reader.take());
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
      if let Some(w) = slot.waiter.take() {
        w.finish(Err(DriverErr::Closed));
      }
      drop(slot.permit.take());
    }
    self.inner.notify_persist_drained();
  }
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static> NodeInner<D, L, C> {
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
        Err(_) => {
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
          Err(_) => return Ok(None),
        },
        None => wait_fut.await?,
      }
      check()?;
      let permit = match deadline {
        Some(dl) => match timeout_at(dl, self.acquire_persist_permit_inner(true)).await {
          Ok(res) => res?,
          Err(_) => return Ok(None),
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
        if records_li.len() == 1 {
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
          let _ = inner.apply_actions(follow, permit.into_iter().collect());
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
          let follow_res = {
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
