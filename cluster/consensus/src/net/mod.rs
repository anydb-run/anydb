//! Single-core `!Send` witness RPC networking, serial persistence queue, tick driver, and snapshot transfer.

mod handler;
mod inner;
mod peer;
mod persist;

use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, VecDeque},
  marker::PhantomData,
  mem::take,
  net::SocketAddr,
  rc::Rc,
};

use anydb_spi_cluster::ConsensusEvent;
use hio::{
  Either, JoinHandle, select, spawn_local,
  time::{Deadline, sleep, timeout_at},
};
use hio_quic_plain::PlainEndpoint;
use hio_rpc::{IdemTable, RpcServer, ServerMetrics};
use hio_sync::{AbortSource, Notify, Semaphore};
use hio_trait::UdpDriver;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use memento_hash::NodeId;
use quepaxa_io::{ConsensusErr, Slot, Snapshot, ValueKey, VoterConfig};

pub use self::{
  handler::WitnessExtHandler,
  persist::{WitnessNetCfg, WitnessNetStats},
};
use self::{
  handler::WitnessRpcHandler,
  inner::{DrainingPeer, NodeInner, PeerEntry},
  peer::{PeerLink, peer_sender_loop},
  persist::{PersistQueue, persist_loop},
};
use crate::{
  dedup::EnvelopeDedup,
  driver::{CommittedEntry, WitnessDriver, collect_recovered_events},
  error::{DriverErr, DriverResult},
  snap::SnapBudget,
  store::DurableLog,
};

/// Outcome of a deadline-bounded proposal admission on [`WitnessNode`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProposeOutcome {
  /// Proposal was admitted to `Replica` and locally persisted.
  Persisted {
    /// Globally unique value key assigned to the proposal.
    key: ValueKey,
    /// Initial log slot hint assigned for contention.
    slot: Slot,
  },
  /// Deadline elapsed before `Replica::propose` admission; no command entered the replica.
  AdmissionTimedOut,
  /// Proposal entered `Replica` as `(key, slot)`, then persistence confirmation timed out.
  PersistTimedOut {
    /// Globally unique value key assigned at admission.
    key: ValueKey,
    /// Initial log slot hint assigned at admission.
    slot: Slot,
  },
}

/// Running single-core witness node driven by `hio_rpc`, a serial persistence task, and a timer tick.
pub struct WitnessNode<D: UdpDriver + 'static, L: DurableLog + 'static> {
  inner: Rc<NodeInner<D>>,
  persist_task: RefCell<Option<JoinHandle<()>>>,
  server_task: RefCell<Option<JoinHandle<()>>>,
  tick_task: RefCell<Option<JoinHandle<()>>>,
  _log: PhantomData<L>,
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static> WitnessNode<D, L> {
  /// Starts a witness node serving `server_ep` and dialing peers over `client_ep`.
  pub fn start(
    driver: WitnessDriver<L>,
    server_ep: PlainEndpoint<D>,
    client_ep: PlainEndpoint<D>,
    cfg: WitnessNetCfg,
  ) -> DriverResult<Self> {
    let local_addr = server_ep
      .local_addr()
      .map_err(|e| DriverErr::Rpc(e.to_string().into()))?;
    let (replica, log, last_snapshot, recovered_out) = driver.into_parts();
    let snap_spool = log.snap_spool();
    let self_id = replica.self_id();
    let initial_peers = replica.comm_peer_li();
    let server = RpcServer::with_limits(server_ep, cfg.server_limits);
    let snap_budget = SnapBudget::new(cfg.max_snap_queue_bytes);
    let idem = IdemTable::new(cfg.idem_cap, cfg.idem_ttl);
    let dedup = RefCell::new(EnvelopeDedup::new(cfg.dedup_cap));
    let persist_budget = cfg.max_pending_persist_batches.max(1);

    let mut committed = BTreeMap::new();
    let events: VecDeque<ConsensusEvent> = collect_recovered_events(
      recovered_out.installed_snapshots,
      &recovered_out.commits,
      &recovered_out.config_changes,
    )
    .into();
    for entry in recovered_out.commits {
      committed.insert(entry.slot, entry);
    }

    let event_notify = Rc::new(Notify::new());
    if !events.is_empty() {
      event_notify.notify_one();
    }

    let inner = Rc::new(NodeInner {
      self_id,
      local_addr,
      cfg,
      replica: RefCell::new(replica),
      last_snapshot: RefCell::new(last_snapshot),
      committed: RefCell::new(committed),
      events: RefCell::new(events),
      event_notify,
      ext_handler: RefCell::new(None),
      persist_queue: RefCell::new(PersistQueue::new()),
      persist_sem: Rc::new(Semaphore::new(persist_budget)),
      persist_in_flight: Cell::new(false),
      pending_persist_waiters: Rc::new(Cell::new(0)),
      server,
      client_ep,
      peers: RefCell::new(HashMap::new()),
      draining_peers: RefCell::new(Vec::new()),
      active_peer_tasks: Cell::new(0),
      blocked: RefCell::new(HashSet::new()),
      idem,
      dedup,
      snap_budget,
      snap_spool,
      snap_spool_cleanup_errs: Cell::new(0),
      snap_backoff: RefCell::new(HashMap::new()),
      snap_pull_active: Cell::new(false),
      snap_pull_peer: Cell::new(None),
      snap_pull_task: RefCell::new(None),
      next_idem: Cell::new(1),
      stats: Cell::new(WitnessNetStats::default()),
      closed: Cell::new(false),
      shutdown: AbortSource::new(),
      live_shutdown_waiters: Cell::new(0),
    });

    {
      let mut peers = inner.peers.borrow_mut();
      for peer in initial_peers {
        let link = Rc::new(PeerLink::new(peer));
        let task = spawn_local(peer_sender_loop(Rc::clone(&inner), Rc::clone(&link)));
        peers.insert(peer, PeerEntry { link, task });
      }
    }

    let persist_inner = Rc::clone(&inner);
    let persist_task = spawn_local(persist_loop(persist_inner, log));

    let srv_inner = Rc::clone(&inner);
    let server_task = spawn_local(async move {
      let handler = WitnessRpcHandler {
        inner: Rc::clone(&srv_inner),
      };
      let _ = srv_inner.server.serve(handler).await;
    });

    let tick_inner = Rc::clone(&inner);
    let tick_interval = tick_inner.cfg.tick_interval;
    let tick_task = spawn_local(async move {
      loop {
        if tick_inner.closed.get() {
          break;
        }
        match select(sleep(tick_interval), tick_inner.wait_shutdown()).await {
          Either::Left(()) => {
            if !tick_inner.closed.get() {
              let permit = tick_inner.try_acquire_persist_permit();
              let acts = tick_inner.replica.borrow_mut().step_tick(permit.is_some());
              if let Ok(acts) = acts {
                let _ = tick_inner.apply_actions(acts, permit.into_iter().collect());
              }
            }
          }
          Either::Right(()) => break,
        }
      }
    });

    Ok(Self {
      inner,
      persist_task: RefCell::new(Some(persist_task)),
      server_task: RefCell::new(Some(server_task)),
      tick_task: RefCell::new(Some(tick_task)),
      _log: PhantomData,
    })
  }

  /// Identifier of this witness replica.
  pub fn self_id(&self) -> NodeId {
    self.inner.self_id
  }

  /// Bound local UDP address of this node's RPC server.
  pub fn local_addr(&self) -> SocketAddr {
    self.inner.local_addr
  }

  /// Registers or clears an extension RPC handler multiplexed on this node's server.
  pub fn set_ext_handler(&self, handler: Option<Rc<dyn WitnessExtHandler<D>>>) {
    *self.inner.ext_handler.borrow_mut() = handler;
  }

  /// Returns the shared notifier signaled whenever new consensus events are queued.
  pub fn event_notify(&self) -> Rc<Notify> {
    Rc::clone(&self.inner.event_notify)
  }

  /// Returns the current sorted witness voter list from the committed configuration.
  pub fn member_li(&self) -> Vec<NodeId> {
    self.inner.replica.borrow().member_li().to_vec()
  }

  /// Returns all current communication peers (voters plus catch-up candidates).
  pub fn comm_peer_li(&self) -> Vec<NodeId> {
    self.inner.replica.borrow().comm_peer_li()
  }

  /// Clones the committed voter configuration currently governing new slots.
  pub fn committed_cfg(&self) -> VoterConfig {
    self.inner.replica.borrow().committed_cfg().clone()
  }

  /// Updates the reachable socket address for a known `peer`, failing explicitly when unknown.
  pub fn try_set_peer_addr(&self, peer: NodeId, addr: SocketAddr) -> DriverResult<()> {
    self.inner.set_peer_addr_checked(peer, addr)
  }

  /// Opens catch-up communication for a non-voting candidate at `addr`.
  pub fn add_candidate(&self, peer: NodeId, addr: SocketAddr) -> DriverResult<()> {
    if self.inner.closed.get() {
      return Err(DriverErr::Closed);
    }
    let acts = self.inner.replica.borrow_mut().add_learner(peer)?;
    self.inner.sync_peers();
    self.inner.set_peer_addr_checked(peer, addr)?;
    let _ = self.inner.apply_actions(acts, Vec::new());
    Ok(())
  }

  /// Removes a non-voting catch-up candidate and tears down its sender task and queue.
  pub fn remove_candidate(&self, peer: NodeId) -> DriverResult<()> {
    if self.inner.closed.get() {
      return Err(DriverErr::Closed);
    }
    self.inner.replica.borrow_mut().remove_learner(peer)?;
    self.inner.sync_peers();
    Ok(())
  }

  /// Initiates a catch-up-gated reconfiguration to `target_voters` with automatic finalization.
  pub async fn begin_reconfig(
    &self,
    target_voters: Vec<NodeId>,
    candidate_addrs: Vec<(NodeId, SocketAddr)>,
  ) -> DriverResult<()> {
    if self.inner.closed.get() {
      return Err(DriverErr::Closed);
    }
    let permit = self.inner.acquire_persist_permit().await?;
    let waiter = {
      let acts = self
        .inner
        .replica
        .borrow_mut()
        .begin_reconfig(target_voters)?;
      self.inner.sync_peers();
      for (id, addr) in candidate_addrs {
        self.inner.set_peer_addr_checked(id, addr)?;
      }
      self.inner.apply_actions(acts, vec![permit])
    };
    if let Some(w) = waiter {
      w.wait().await?;
    }
    Ok(())
  }

  /// Proposes `ConfigCmd::Joint` immediately once candidates have caught up.
  pub async fn propose_joint(&self, target_voters: Vec<NodeId>) -> DriverResult<()> {
    if self.inner.closed.get() {
      return Err(DriverErr::Closed);
    }
    let permit = self.inner.acquire_persist_permit().await?;
    let waiter = {
      let acts = self
        .inner
        .replica
        .borrow_mut()
        .propose_joint(target_voters)?;
      self.inner.sync_peers();
      self.inner.apply_actions(acts, vec![permit])
    };
    if let Some(w) = waiter {
      w.wait().await?;
    }
    Ok(())
  }

  /// Finalizes an already-committed `Joint` configuration into `Single`.
  pub async fn propose_finalize(&self) -> DriverResult<()> {
    if self.inner.closed.get() {
      return Err(DriverErr::Closed);
    }
    let permit = self.inner.acquire_persist_permit().await?;
    let waiter = {
      let acts = self.inner.replica.borrow_mut().propose_finalize()?;
      self.inner.apply_actions(acts, vec![permit])
    };
    if let Some(w) = waiter {
      w.wait().await?;
    }
    Ok(())
  }

  /// Blocks or unblocks traffic to/from `peer` to model network partitions cleanly.
  pub fn set_peer_blocked(&self, peer: NodeId, blocked: bool) {
    if blocked {
      self.inner.blocked.borrow_mut().insert(peer);
      let link = self
        .inner
        .peers
        .borrow()
        .get(&peer)
        .map(|e| Rc::clone(&e.link));
      if let Some(link) = link {
        let dropped = link.clear_queue();
        link.invalidate_conn();
        if dropped > 0 {
          self.inner.update_stats(|s| {
            s.dropped_envelopes = s.dropped_envelopes.saturating_add(dropped as u64);
          });
        }
      }
    } else {
      self.inner.blocked.borrow_mut().remove(&peer);
      self.inner.snap_backoff.borrow_mut().remove(&peer);
      let link = self
        .inner
        .peers
        .borrow()
        .get(&peer)
        .map(|e| Rc::clone(&e.link));
      if let Some(link) = link {
        link.wake();
      }
    }
  }

  /// Admits a proposal and awaits local durable persistence without blocking on quorum commit.
  pub async fn propose(&self, payload: Vec<u8>) -> DriverResult<(ValueKey, Slot)> {
    match self.propose_inner(payload, None).await? {
      ProposeOutcome::Persisted { key, slot } => Ok((key, slot)),
      ProposeOutcome::AdmissionTimedOut | ProposeOutcome::PersistTimedOut { .. } => {
        Err(DriverErr::Closed)
      }
    }
  }

  /// Admits a proposal and awaits local durable persistence within `deadline`.
  ///
  /// Distinguishes pre-admission permit timeout (`ProposeOutcome::AdmissionTimedOut`) from
  /// post-admission persistence wait timeout (`ProposeOutcome::PersistTimedOut`).
  pub async fn propose_with_deadline(
    &self,
    payload: Vec<u8>,
    deadline: Deadline,
  ) -> DriverResult<ProposeOutcome> {
    self.propose_inner(payload, Some(deadline)).await
  }

  async fn propose_inner(
    &self,
    payload: Vec<u8>,
    deadline: Option<Deadline>,
  ) -> DriverResult<ProposeOutcome> {
    if self.inner.closed.get() {
      return Err(DriverErr::Closed);
    }
    let max_payload = self.inner.replica.borrow().max_payload_byte();
    if payload.len() > max_payload {
      return Err(DriverErr::Consensus(ConsensusErr::PayloadTooLarge {
        len: payload.len(),
        max: max_payload,
      }));
    }
    let permit = match deadline {
      Some(dl) => match timeout_at(dl, self.inner.acquire_persist_permit()).await {
        Ok(res) => res?,
        Err(_) => return Ok(ProposeOutcome::AdmissionTimedOut),
      },
      None => self.inner.acquire_persist_permit().await?,
    };
    let (slot_hint, key, waiter) = {
      let mut rep = self.inner.replica.borrow_mut();
      let slot_hint = rep.next_open_slot_hint();
      let (key, acts) = rep.propose(payload)?;
      drop(rep);
      let waiter = self.inner.apply_actions(acts, vec![permit]);
      (slot_hint, key, waiter)
    };
    if let Some(w) = waiter {
      match deadline {
        Some(dl) => match timeout_at(dl, w.wait()).await {
          Ok(res) => res?,
          Err(_) => {
            return Ok(ProposeOutcome::PersistTimedOut {
              key,
              slot: slot_hint,
            });
          }
        },
        None => w.wait().await?,
      }
    }
    Ok(ProposeOutcome::Persisted {
      key,
      slot: slot_hint,
    })
  }

  /// Compacts witness state through `slot` with an opaque verified snapshot image.
  pub async fn compact_through(&self, slot: Slot, state_byte: Vec<u8>) -> DriverResult<Snapshot> {
    self
      .compact_through_inner(slot, state_byte, None)
      .await?
      .ok_or(DriverErr::Closed)
  }

  /// Compacts witness state through `slot` within `deadline`, returning `Ok(None)` on timeout.
  pub async fn compact_through_with_deadline(
    &self,
    slot: Slot,
    state_byte: Vec<u8>,
    deadline: Deadline,
  ) -> DriverResult<Option<Snapshot>> {
    self
      .compact_through_inner(slot, state_byte, Some(deadline))
      .await
  }

  async fn compact_through_inner(
    &self,
    slot: Slot,
    state_byte: Vec<u8>,
    deadline: Option<Deadline>,
  ) -> DriverResult<Option<Snapshot>> {
    if self.inner.closed.get() {
      return Err(DriverErr::Closed);
    }
    let permit = match deadline {
      Some(dl) => match timeout_at(dl, self.inner.acquire_persist_permit()).await {
        Ok(res) => res?,
        Err(_) => return Ok(None),
      },
      None => self.inner.acquire_persist_permit().await?,
    };
    let (snap, waiter) = {
      let (snap, action) = self
        .inner
        .replica
        .borrow_mut()
        .compact_through(slot, state_byte)?;
      let waiter = self.inner.apply_actions(vec![action], vec![permit]);
      (snap, waiter)
    };
    if let Some(w) = waiter {
      match deadline {
        Some(dl) => match timeout_at(dl, w.wait()).await {
          Ok(res) => res?,
          Err(_) => return Ok(None),
        },
        None => w.wait().await?,
      }
    }
    Ok(Some(snap))
  }

  /// Advances the discrete consensus clock by one tick without blocking.
  pub fn tick_once(&self) -> DriverResult<()> {
    if self.inner.closed.get() {
      return Err(DriverErr::Closed);
    }
    let permit = self.inner.try_acquire_persist_permit();
    let acts = self
      .inner
      .replica
      .borrow_mut()
      .step_tick(permit.is_some())?;
    let _ = self.inner.apply_actions(acts, permit.into_iter().collect());
    Ok(())
  }

  /// Permanently fences this witness node and drops unfinished local proposals.
  pub fn fence(&self) {
    let acts = self.inner.replica.borrow_mut().fence();
    let _ = self.inner.apply_actions(acts, Vec::new());
    self
      .inner
      .fail_all_persist(DriverErr::Consensus(ConsensusErr::Fenced));
  }

  /// Returns `true` when this witness node has permanently self-fenced.
  pub fn is_fenced(&self) -> bool {
    self.inner.replica.borrow().is_fenced()
  }

  /// Drains ordered commits, installed snapshots, and dropped-proposal notifications.
  pub fn drain_events(&self) -> Vec<ConsensusEvent> {
    self.inner.events.borrow_mut().drain(..).collect()
  }

  /// Highest durably and contiguously committed slot, if any.
  pub fn committed_slot(&self) -> Option<Slot> {
    self.inner.replica.borrow().committed_slot()
  }

  /// Next uncommitted slot index.
  pub fn next_commit_slot(&self) -> Slot {
    self.inner.replica.borrow().next_commit_slot()
  }

  /// Current monotonic logical tick clock of the replica.
  pub fn tick_now(&self) -> u64 {
    self.inner.replica.borrow().tick_now()
  }

  /// Latest verified snapshot persisted or installed on this node.
  pub fn last_snapshot(&self) -> Option<Snapshot> {
    self.inner.last_snapshot.borrow().clone()
  }

  /// Returns a committed entry retained since the latest compaction/snapshot.
  pub fn committed_entry(&self, slot: Slot) -> Option<CommittedEntry> {
    self.inner.committed.borrow().get(&slot).cloned()
  }

  /// Returns the number of uncompacted committed entries currently retained in memory.
  pub fn committed_len(&self) -> usize {
    self.inner.committed.borrow().len()
  }

  /// Clones all uncompacted committed entries retained in memory.
  pub fn committed_entries(&self) -> BTreeMap<Slot, CommittedEntry> {
    self.inner.committed.borrow().clone()
  }

  /// Returns live networking, deduplication, and snapshot budget statistics.
  pub fn stats(&self) -> WitnessNetStats {
    let mut s = self.inner.stats.get();
    s.cur_snap_queue_bytes = self.inner.snap_budget.in_use();
    s.peak_snap_queue_bytes = self.inner.snap_budget.peak_bytes();
    s.live_shutdown_waiters = self.inner.live_shutdown_waiters.get();
    s.persist_queue_len = self.inner.persist_queue.borrow().queue.len();
    s.pending_persist_jobs = s.persist_queue_len + usize::from(self.inner.persist_in_flight.get());
    s.pending_persist_waiters = self.inner.pending_persist_waiters.get();
    s.leased_persist_permits = self
      .inner
      .persist_sem
      .limit()
      .saturating_sub(self.inner.persist_sem.available_permit());
    s.active_peer_count = self.inner.peers.borrow().len();
    s.active_peer_tasks = self.inner.active_peer_tasks.get();
    s.active_peer_conns = self.inner.active_peer_conns();
    s.cur_outbox_bytes = self.inner.total_outbox_bytes();
    s.snap_pull_active = self.inner.snap_pull_active.get();
    s.snap_spool_cleanup_err = self.inner.snap_spool_cleanup_errs.get();
    s
  }

  /// Returns admission and task counters from the embedded `hio_rpc::RpcServer`.
  pub fn server_metrics(&self) -> ServerMetrics {
    self.inner.server.metrics()
  }

  /// Stops accepting new work, settles queued persistence waiters, and awaits clean shutdown.
  pub async fn shutdown(&self) {
    *self.inner.ext_handler.borrow_mut() = None;
    self.inner.signal_shutdown();
    self.inner.server.begin_drain();
    let tick_task = self.tick_task.borrow_mut().take();
    if let Some(t) = tick_task {
      t.cancel();
      let _ = t.await;
    }
    let snap_pull_task = self.inner.snap_pull_task.borrow_mut().take();
    if let Some(t) = snap_pull_task {
      t.cancel();
      let _ = t.await;
    }
    if let Some(root) = &self.inner.snap_spool {
      let errs = root.drain_pending_unlinks().await;
      if errs > 0 {
        self.inner.snap_spool_cleanup_errs.set(
          self
            .inner
            .snap_spool_cleanup_errs
            .get()
            .saturating_add(errs),
        );
      }
    }
    let entries: Vec<PeerEntry<D>> = self
      .inner
      .peers
      .borrow_mut()
      .drain()
      .map(|(_, e)| e)
      .collect();
    let draining: Vec<DrainingPeer<D>> = take(&mut *self.inner.draining_peers.borrow_mut());

    let mut conns = Vec::new();
    for entry in entries {
      let _ = entry.link.mark_removed();
      entry.task.cancel();
      let _ = entry.task.await;
      if let Some((_, conn)) = entry.link.conn.borrow_mut().take() {
        conns.push(conn);
      }
    }
    for (link, task) in draining {
      let _ = link.mark_removed();
      task.cancel();
      let _ = task.await;
      if let Some((_, conn)) = link.conn.borrow_mut().take() {
        conns.push(conn);
      }
    }
    let server_task = self.server_task.borrow_mut().take();
    if let Some(t) = server_task {
      t.cancel();
      let _ = t.await;
    }
    for conn in conns {
      conn.close().await;
    }
    let persist_task = self.persist_task.borrow_mut().take();
    if let Some(t) = persist_task {
      let _ = t.await;
    }
  }
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static> Drop for WitnessNode<D, L> {
  fn drop(&mut self) {
    *self.inner.ext_handler.borrow_mut() = None;
    self.inner.signal_shutdown();
    self.inner.server.begin_drain();
    if let Some(t) = self.tick_task.borrow_mut().take() {
      t.abort();
    }
    if let Some(t) = self.inner.snap_pull_task.borrow_mut().take() {
      t.abort();
    }
    for (_, entry) in self.inner.peers.borrow_mut().drain() {
      let _ = entry.link.mark_removed();
      entry.task.abort();
    }
    for (link, task) in self.inner.draining_peers.borrow_mut().drain(..) {
      let _ = link.mark_removed();
      task.abort();
    }
    if let Some(t) = self.server_task.borrow_mut().take() {
      t.abort();
    }
    if let Some(t) = self.persist_task.borrow_mut().take() {
      t.abort();
    }
  }
}
