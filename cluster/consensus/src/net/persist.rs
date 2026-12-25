//! Configuration, stats, and serial persistence queue types for `WitnessNode`.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  future::poll_fn,
  rc::Rc,
  task::{Poll, Waker},
  time::Duration,
};

use hio_rpc::ServerLimits;
use hio_sync::Semaphore;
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
  done: Option<DriverResult<()>>,
  waker: Option<Waker>,
  pending_waiters: Rc<Cell<usize>>,
  finished: bool,
}

impl Drop for PersistWaiterInner {
  fn drop(&mut self) {
    if !self.finished {
      self.finished = true;
      let cur = self.pending_waiters.get();
      self.pending_waiters.set(cur.saturating_sub(1));
    }
  }
}

#[derive(Clone)]
pub(super) struct PersistWaiter(Rc<RefCell<PersistWaiterInner>>);

impl PersistWaiter {
  pub(super) fn new(pending_waiters: &Rc<Cell<usize>>) -> Self {
    pending_waiters.set(pending_waiters.get().saturating_add(1));
    Self(Rc::new(RefCell::new(PersistWaiterInner {
      done: None,
      waker: None,
      pending_waiters: Rc::clone(pending_waiters),
      finished: false,
    })))
  }

  pub(super) fn finish(&self, res: DriverResult<()>) {
    let waker = {
      let mut st = self.0.borrow_mut();
      if !st.finished {
        st.finished = true;
        let cur = st.pending_waiters.get();
        st.pending_waiters.set(cur.saturating_sub(1));
      }
      if st.done.is_none() {
        st.done = Some(res);
      }
      st.waker.take()
    };
    if let Some(w) = waker {
      w.wake();
    }
  }

  pub(super) async fn wait(&self) -> DriverResult<()> {
    struct WakerClearGuard<'a>(&'a RefCell<PersistWaiterInner>);
    impl Drop for WakerClearGuard<'_> {
      fn drop(&mut self) {
        let _ = self.0.borrow_mut().waker.take();
      }
    }
    let _guard = WakerClearGuard(&self.0);
    poll_fn(|cx| {
      let mut st = self.0.borrow_mut();
      if let Some(res) = st.done.clone() {
        return Poll::Ready(res);
      }
      st.waker = Some(cx.waker().clone());
      Poll::Pending
    })
    .await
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
  pub(super) task_waker: Option<Waker>,
}

impl PersistQueue {
  pub(super) fn new() -> Self {
    Self {
      queue: VecDeque::new(),
      failed: None,
      task_waker: None,
    }
  }
}

struct InFlightGuard<D: UdpDriver, S: SnapSpoolStore> {
  inner: Rc<NodeInner<D, S>>,
  waiter: Option<PersistWaiter>,
  permit: Option<PersistPermit>,
}

impl<D: UdpDriver, S: SnapSpoolStore> InFlightGuard<D, S> {
  fn new(inner: Rc<NodeInner<D, S>>, waiter: PersistWaiter, permit: PersistPermit) -> Self {
    Self {
      inner,
      waiter: Some(waiter),
      permit: Some(permit),
    }
  }

  fn mark_idle(&self) {
    self.inner.persist_in_flight.set(false);
  }

  fn take_permit(&mut self) -> Option<PersistPermit> {
    self.permit.take()
  }

  fn finish(&mut self, res: DriverResult<()>) {
    self.inner.persist_in_flight.set(false);
    if let Some(w) = self.waiter.take() {
      w.finish(res);
    }
    drop(self.permit.take());
  }
}

impl<D: UdpDriver, S: SnapSpoolStore> Drop for InFlightGuard<D, S> {
  fn drop(&mut self) {
    self.inner.persist_in_flight.set(false);
    if let Some(w) = self.waiter.take() {
      w.finish(Err(DriverErr::Closed));
    }
    drop(self.permit.take());
  }
}

impl<D: UdpDriver + 'static, S: SnapSpoolStore> NodeInner<D, S> {
  pub(super) async fn next_persist_job(&self) -> Option<PersistJob> {
    poll_fn(|cx| {
      if self.closed.get() {
        return Poll::Ready(None);
      }
      let mut pq = self.persist_queue.borrow_mut();
      if let Some(job) = pq.queue.pop_front() {
        self.persist_in_flight.set(true);
        return Poll::Ready(Some(job));
      }
      pq.task_waker = Some(cx.waker().clone());
      Poll::Pending
    })
    .await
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
  while let Some(job) = inner.next_persist_job().await {
    let mut guard = InFlightGuard::new(Rc::clone(&inner), job.waiter, job.permit);
    if inner.closed.get() {
      guard.finish(Err(DriverErr::Closed));
      break;
    }
    let res = match job.mode {
      PersistMode::Append => log.append_batch(&job.records).await,
      PersistMode::Replace => log.replace_checkpoint(&job.records).await,
    };
    match res {
      Ok(()) => {
        if inner.closed.get() {
          guard.finish(Err(DriverErr::Closed));
          break;
        }
        for rec in &job.records {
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
        if job.mode.is_replace()
          && let Some(through) = job.records.iter().find_map(|r| match r {
            PersistRecord::Snapshot(s) => Some(s.through_slot),
            _ => None,
          })
        {
          inner.prune_committed(through);
        }
        inner.send_envelopes(job.then);
        let mut permits = Vec::new();
        if let Some(p) = guard.take_permit() {
          permits.push(p);
        }
        let follow_res = {
          let mut rep = inner.replica.borrow_mut();
          if rep.is_fenced() {
            Err(ConsensusErr::Fenced)
          } else {
            rep.step_persisted_with(job.id, |emitted| {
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
        match follow_res {
          Ok(follow) => {
            guard.mark_idle();
            let _ = inner.apply_actions(follow, permits);
            guard.finish(Ok(()));
          }
          Err(err) => {
            drop(permits);
            guard.finish(Err(DriverErr::from(err)));
          }
        }
      }
      Err(err) => {
        let fence_acts = inner.replica.borrow_mut().fence();
        let _ = inner.apply_actions(fence_acts, Vec::new());
        inner.fail_all_persist(err.clone());
        guard.finish(Err(err));
        break;
      }
    }
  }
}
