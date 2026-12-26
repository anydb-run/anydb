//! Configuration, stats, and serial persistence queue types for `WitnessNode`.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  mem::take,
  pin::pin,
  rc::Rc,
  time::Duration,
};

use hio_rpc::ServerLimits;
use hio_sync::{Notify, Semaphore};
use hio_trait::UdpDriver;
use quepaxa_io::{ConsensusErr, Envelope, PersistId, PersistMode, PersistRecord};

use super::NodeInner;
use crate::{
  error::{DriverErr, DriverResult},
  snap::SnapStreamCfg,
  spool::SnapSpoolStore,
  store::DurableLog,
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
    self.0.notify.notify_one();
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

pub(super) struct PersistJob {
  pub(super) id: PersistId,
  pub(super) mode: PersistMode,
  pub(super) records: Vec<PersistRecord>,
  pub(super) then: Vec<Envelope>,
  pub(super) waiter: PersistWaiter,
  pub(super) permit: PersistPermit,
}

pub(super) struct PersistQueue {
  pub(super) queue: VecDeque<PersistJob>,
  pub(super) failed: Option<DriverErr>,
}

impl PersistQueue {
  pub(super) fn new() -> Self {
    Self {
      queue: VecDeque::new(),
      failed: None,
    }
  }
}

const MAX_PERSIST_BATCH: usize = 64;

struct InFlightSlot {
  id: PersistId,
  then: Vec<Envelope>,
  waiter: Option<PersistWaiter>,
  permit: Option<PersistPermit>,
}

struct BatchInFlightGuard<D: UdpDriver, S: SnapSpoolStore> {
  inner: Rc<NodeInner<D, S>>,
  slots: Vec<InFlightSlot>,
}

impl<D: UdpDriver, S: SnapSpoolStore> BatchInFlightGuard<D, S> {
  fn new(
    inner: Rc<NodeInner<D, S>>,
    jobs: Vec<PersistJob>,
  ) -> (Self, PersistMode, Vec<Vec<PersistRecord>>) {
    let mode = jobs[0].mode;
    let mut records_li = Vec::with_capacity(jobs.len());
    let mut slots = Vec::with_capacity(jobs.len());
    for job in jobs {
      records_li.push(job.records);
      slots.push(InFlightSlot {
        id: job.id,
        then: job.then,
        waiter: Some(job.waiter),
        permit: Some(job.permit),
      });
    }
    (Self { inner, slots }, mode, records_li)
  }

  fn finish_all(&mut self, res: DriverResult<()>) {
    self.inner.persist_in_flight.set(0);
    for slot in &mut self.slots {
      if let Some(w) = slot.waiter.take() {
        w.finish(res.clone());
      }
      drop(slot.permit.take());
    }
  }
}

impl<D: UdpDriver, S: SnapSpoolStore> Drop for BatchInFlightGuard<D, S> {
  fn drop(&mut self) {
    self.inner.persist_in_flight.set(0);
    for slot in &mut self.slots {
      if let Some(w) = slot.waiter.take() {
        w.finish(Err(DriverErr::Closed));
      }
      drop(slot.permit.take());
    }
  }
}

impl<D: UdpDriver + 'static, S: SnapSpoolStore> NodeInner<D, S> {
  pub(super) async fn next_persist_batch(&self) -> Option<Vec<PersistJob>> {
    loop {
      if self.closed.get() {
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
          return Some(batch);
        }
      }
      let mut fut = pin!(self.persist_notify.notified());
      fut.as_mut().enable();
      fut.await;
    }
  }

  pub(super) fn fail_all_persist(&self, err: DriverErr) {
    self.persist_sem.close();
    let mut pq = self.persist_queue.borrow_mut();
    pq.failed = Some(err.clone());
    while let Some(job) = pq.queue.pop_front() {
      job.waiter.finish(Err(err.clone()));
    }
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
    if self.replica.borrow().is_fenced() {
      return None;
    }
    self.try_acquire_persist_permit_unfenced()
  }

  pub(super) async fn acquire_persist_permit(&self) -> DriverResult<PersistPermit> {
    if self.closed.get() {
      return Err(DriverErr::Closed);
    }
    if self.replica.borrow().is_fenced() {
      return Err(DriverErr::Consensus(ConsensusErr::Fenced));
    }
    if let Some(err) = self.persist_queue.borrow().failed.clone() {
      return Err(err);
    }
    let permit = match self.persist_sem.acquire(1).await {
      Ok(p) => p,
      Err(_) => {
        if self.closed.get() {
          return Err(DriverErr::Closed);
        }
        if self.replica.borrow().is_fenced() {
          return Err(DriverErr::Consensus(ConsensusErr::Fenced));
        }
        if let Some(err) = self.persist_queue.borrow().failed.clone() {
          return Err(err);
        }
        return Err(DriverErr::Consensus(ConsensusErr::Fenced));
      }
    };
    permit.forget();
    let guard = PersistPermit::new(Rc::clone(&self.persist_sem), 1);
    if self.closed.get() {
      return Err(DriverErr::Closed);
    }
    if self.replica.borrow().is_fenced() {
      return Err(DriverErr::Consensus(ConsensusErr::Fenced));
    }
    if let Some(err) = self.persist_queue.borrow().failed.clone() {
      return Err(err);
    }
    Ok(guard)
  }
}

pub(super) async fn persist_loop<D: UdpDriver + 'static, L: DurableLog + 'static>(
  inner: Rc<NodeInner<D, L::Spool>>,
  mut log: L,
) {
  while let Some(batch) = inner.next_persist_batch().await {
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
      PersistMode::Replace => log.replace_checkpoint(&records_li[0]).await,
    };
    match res {
      Ok(()) => {
        if inner.closed.get() {
          guard.finish_all(Err(DriverErr::Closed));
          break;
        }
        for recs in &records_li {
          for rec in recs {
            if let PersistRecord::Snapshot(snap) = rec {
              let mut ls = inner.last_snapshot.borrow_mut();
              if ls
                .as_ref()
                .is_none_or(|prev| snap.through_slot >= prev.through_slot)
              {
                *ls = Some(snap.clone());
              }
            }
          }
        }
        let total = guard.slots.len();
        for idx in 0..total {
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
              if let Some(w) = guard.slots[idx].waiter.take() {
                w.finish(Ok(()));
              }
            }
            Err(err) => {
              drop(permits);
              guard.finish_all(Err(DriverErr::from(err)));
              break;
            }
          }
        }
      }
      Err(err) => {
        let fence_acts = inner.replica.borrow_mut().fence();
        let _ = inner.apply_actions(fence_acts, Vec::new());
        inner.fail_all_persist(err.clone());
        guard.finish_all(Err(err));
        break;
      }
    }
  }
}
