//! Single-core `!Send` witness RPC networking, serial persistence queue, tick driver, and snapshot transfer.

mod burst;
mod cfg;
mod events;
mod handler;
mod inner;
mod node_ops;
mod outbox;
mod peer;
mod persist;
mod persist_wait;
mod snap_pull;
mod witness_server;

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  hash::BuildHasher,
  marker::PhantomData,
  mem::take,
  net::SocketAddr,
  rc::Rc,
};

use hio_ctrl::KeyedCooldown;
use hio_exec::{Either, JoinHandle, select, sleep, spawn_local};
use hio_quic_plain::{PlainConn, PlainEndpoint, PlainEndpointSet};
use hio_rpc::{RpcConn, RpcServer, RpcSetServer, ServerMetrics};
use hio_sync::{AbortSource, Notify, Semaphore};
use hio_trait::UdpDriver;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt, IBuildHasher};
use memento_hash::NodeId;
use quepaxa_io::{ConsensusErr, Slot, Snapshot, SnapshotMeta, ValueKey, VoterConfig};

use self::{
  burst::peer_sender_loop,
  events::{NodeEvent, event_size_bytes},
  handler::WitnessRpcHandler,
  inner::{DrainingPeer, IDLE_QUIESCE_TICKS, NodeInner, PeerEntry},
  peer::PeerLink,
  persist::{PersistQueue, persist_loop},
  witness_server::{WitnessTransportOps, endpoint_set_local_addrs},
};
pub use self::{
  cfg::{WitnessNetCfg, WitnessNetStats},
  handler::WitnessStreamExtHandler,
  witness_server::{PlainWitnessTransport, WitnessTransport},
};
use crate::{
  dedup::EnvelopeDedup,
  driver::{StoredSnapshot, WitnessDriver, collect_recovered_events},
  error::{DriverErr, DriverResult},
  snap_budget::SnapBudget,
  spool::SnapSpoolStore,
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
pub struct WitnessNode<
  D: UdpDriver + 'static,
  L: DurableLog + 'static,
  C: RpcConn + 'static = PlainConn<D>,
> {
  inner: Rc<NodeInner<D, L, C>>,
  persist_task: RefCell<Option<JoinHandle<()>>>,
  server_task: RefCell<Option<JoinHandle<()>>>,
  tick_task: RefCell<Option<JoinHandle<()>>>,
  _log: PhantomData<L>,
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static> WitnessNode<D, L, PlainConn<D>> {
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
    let server = RpcServer::with_limits(server_ep, cfg.server_limits);
    let transport = PlainWitnessTransport::new(server, vec![local_addr], client_ep, None);
    Self::start_with_transport(driver, transport, cfg)
  }

  /// Starts a witness node accepting RPCs on every socket of `server_set` and dialing peers
  /// through `client_ep` plus the optional opposite-family `alt_client_ep`.
  pub fn start_multipath(
    driver: WitnessDriver<L>,
    server_set: PlainEndpointSet<D>,
    client_ep: PlainEndpoint<D>,
    alt_client_ep: Option<PlainEndpoint<D>>,
    cfg: WitnessNetCfg,
  ) -> DriverResult<Self> {
    let local_addrs = endpoint_set_local_addrs(&server_set)?;
    let server = RpcSetServer::with_limits(server_set, cfg.server_limits);
    let transport = PlainWitnessTransport::from_set(server, local_addrs, client_ep, alt_client_ep);
    Self::start_with_transport(driver, transport, cfg)
  }
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static> WitnessNode<D, L, C> {
  /// Starts a witness node using a custom [`WitnessTransport`] over any [`RpcConn`].
  pub fn start_with_transport<T: WitnessTransport<C>>(
    driver: WitnessDriver<L>,
    transport: T,
    cfg: WitnessNetCfg,
  ) -> DriverResult<Self> {
    let local_addrs = transport.local_addrs().to_vec();
    let Some(local_addr) = local_addrs.first().copied() else {
      return Err(DriverErr::InvalidState(
        "witness server has no bound local address".into(),
      ));
    };
    let transport = Rc::new(transport);
    let transport_ops: Rc<dyn WitnessTransportOps<C>> = transport.clone();
    let (replica, log, last_snapshot, recovered_out, recovered_external) = driver.into_parts();
    let snap_spool = log.snap_spool();
    let snap_store = log.snap_store();
    let log_epoch = log.epoch();
    let self_id = replica.self_id();
    // The remote RPC cache outlives sender restarts. Heartbeats may leave
    // before the new incarnation is durable, so seed each start independently.
    // An OutItem keeps its allocated key when the transport reconnects.
    let first_idem = IBuildHasher::new().hash_one((self_id.0, replica.incarnation()));
    let init_cfg_epoch = replica.committed_cfg().cfg_epoch;
    let initial_peers = replica.comm_peer_li();
    let snap_recv_budget = SnapBudget::new(cfg.max_snap_queue_bytes);
    let snap_send_budget = SnapBudget::new(cfg.max_snap_queue_bytes);
    let dedup = RefCell::new(EnvelopeDedup::new(cfg.dedup_cap));
    let persist_budget = cfg.max_pending_persist_batches.max(1);

    let mut events: VecDeque<NodeEvent> = VecDeque::new();
    if let Some((epoch, meta)) = recovered_external {
      events.push_back(NodeEvent::ExternalSnapshot { epoch, meta });
    }
    for ev in collect_recovered_events(
      recovered_out.installed_snapshots,
      &recovered_out.commits,
      &recovered_out.config_changes,
      &recovered_out.skipped_slots,
    ) {
      events.push_back(NodeEvent::Ready(ev));
    }

    let event_notify = Rc::new(Notify::new());
    if !events.is_empty() {
      event_notify.notify_one();
    }
    let needs_boot_ticks = !events.is_empty()
      || replica.committed_slot().is_some()
      || !replica.committed_cfg().is_voter(self_id)
      || replica.has_pending_effective_config()
      || replica.has_uncommitted_pipeline();
    let initial_idle_streak = if needs_boot_ticks {
      0
    } else {
      IDLE_QUIESCE_TICKS
    };

    let fenced_notified = Cell::new(replica.is_fenced());
    let event_bytes: usize = events.iter().map(event_size_bytes).sum();
    let inner = Rc::new(NodeInner {
      self_id,
      local_addr,
      local_addrs,
      cfg,
      replica: RefCell::new(replica),
      fenced_notified,
      last_cfg_epoch: Cell::new(init_cfg_epoch),
      last_persisted_epoch: Cell::new(log_epoch),
      last_snapshot: RefCell::new(last_snapshot),
      events: RefCell::new(events),
      event_bytes: Cell::new(event_bytes),
      event_notify,
      drain_in_flight: Cell::new(false),
      drain_in_flight_done: Notify::new(),
      active_snap_readers: RefCell::new(HashMap::new()),
      stream_ext_handler: RefCell::new(None),
      persist_queue: RefCell::new(PersistQueue::new()),
      unpersisted_slots: Rc::new(RefCell::new(HashMap::new())),
      persist_notify: Notify::new(),
      persist_sem: Rc::new(Semaphore::new(persist_budget)),
      persist_in_flight: Cell::new(0),
      persist_barrier: Cell::new(0),
      persist_barrier_done: Notify::new(),
      pending_persist_waiters: Rc::new(Cell::new(0)),
      transport: Rc::clone(&transport_ops),
      peers: RefCell::new(HashMap::new()),
      draining_peers: RefCell::new(Vec::new()),
      total_outbox_bytes_acc: Rc::new(Cell::new(0)),
      retire_spawn_err: Rc::new(Cell::new(0)),
      retire_evict_drop: Rc::new(Cell::new(0)),
      active_peer_tasks: Cell::new(0),
      blocked: RefCell::new(HashSet::new()),
      idem: RefCell::new(HashMap::new()),
      dedup,
      snap_recv_budget,
      snap_send_budget,
      snap_spool,
      snap_store,
      snap_spool_cleanup_errs: Cell::new(0),
      snap_backoff: RefCell::new(KeyedCooldown::new()),
      snap_pull: RefCell::new(None),
      next_snap_pull_id: Cell::new(1),
      next_idem: Cell::new(first_idem.max(1)),
      stats: Cell::new(WitnessNetStats::default()),
      closed: Cell::new(false),
      shutdown: AbortSource::new(),
      live_shutdown_waiters: Cell::new(0),
      live_rpc_handlers: Cell::new(0),
      rpc_handler_idle: Notify::new(),
      tick_wake: Notify::new(),
      read_barrier_wake: Notify::new(),
      read_barrier_seq: Cell::new(0),
      tick_idle_streak: Cell::new(initial_idle_streak),
      tick_quiesce_limit: IDLE_QUIESCE_TICKS,
      _driver: PhantomData,
    });

    {
      let mut peers = inner.peers.borrow_mut();
      for peer in initial_peers {
        let link = Rc::new(PeerLink::new(
          peer,
          Rc::clone(&inner.total_outbox_bytes_acc),
          Rc::clone(&inner.transport),
          Rc::clone(&inner.retire_spawn_err),
          Rc::clone(&inner.retire_evict_drop),
        ));
        let task = spawn_local(peer_sender_loop(Rc::clone(&inner), Rc::clone(&link)));
        peers.insert(peer, PeerEntry { link, task });
      }
    }

    let persist_inner = Rc::clone(&inner);
    let persist_task = spawn_local(persist_loop(persist_inner, log));

    let srv_inner = Rc::clone(&inner);
    let srv_transport = Rc::clone(&transport);
    let server_task = spawn_local(async move {
      let handler = WitnessRpcHandler::new(Rc::clone(&srv_inner));
      if let Err(err) = srv_transport.serve(handler).await
        && !srv_inner.closed.get()
      {
        *srv_inner.stream_ext_handler.borrow_mut() = None;
        srv_inner.fail_all_persist(DriverErr::Rpc(err.to_string().into()));
        srv_inner.signal_shutdown();
        srv_inner.transport.begin_drain();
      }
    });

    let tick_inner = Rc::clone(&inner);
    let tick_interval = tick_inner.cfg.tick_interval;
    let tick_task = spawn_local(async move {
      loop {
        if tick_inner.closed.get() || tick_inner.replica.borrow().is_fenced() {
          break;
        }
        if !tick_inner.should_tick() {
          match select(tick_inner.tick_wake.notified(), tick_inner.wait_shutdown()).await {
            Either::Left(()) => continue,
            Either::Right(()) => break,
          }
        }
        match select(sleep(tick_interval), tick_inner.wait_shutdown()).await {
          Either::Left(()) => {
            if !tick_inner.closed.get() {
              match tick_inner.step_tick_once() {
                Ok(()) => {}
                Err(DriverErr::Consensus(ConsensusErr::Fenced)) => break,
                Err(err) => {
                  tick_inner.fence_and_notify(err);
                  break;
                }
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

  /// Every bound local UDP address of this node's RPC server, in binding order.
  pub fn local_addr_li(&self) -> &[SocketAddr] {
    &self.inner.local_addrs
  }

  /// Registers or clears a transport-agnostic stream extension RPC handler on this node's server.
  pub fn set_stream_ext_handler(
    &self,
    handler: Option<Rc<dyn WitnessStreamExtHandler<C::Stream>>>,
  ) {
    *self.inner.stream_ext_handler.borrow_mut() = handler;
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

  /// Returns this witness replica's monotonically increasing startup incarnation.
  pub fn incarnation(&self) -> u64 {
    self.inner.replica.borrow().incarnation()
  }

  /// Returns the monotonically increasing committed voter configuration epoch.
  pub fn cfg_epoch(&self) -> u64 {
    self.inner.replica.borrow().committed_cfg().cfg_epoch
  }

  /// Returns `true` when this witness node has permanently self-fenced.
  pub fn is_fenced(&self) -> bool {
    self.inner.replica.borrow().is_fenced()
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

  /// Latest verified snapshot metadata persisted or installed on this node without loading payload bytes.
  pub fn last_snapshot_meta(&self) -> Option<SnapshotMeta> {
    self
      .inner
      .last_snapshot
      .borrow()
      .as_ref()
      .map(StoredSnapshot::meta)
  }

  /// Latest verified inline snapshot persisted or installed on this node.
  ///
  /// Returns `None` for externally spooled snapshots without blocking on disk I/O;
  /// use [`Self::last_snapshot_async`] or [`Self::stream_external_snapshot`] instead.
  pub fn last_snapshot(&self) -> Option<Snapshot> {
    let stored = self.inner.last_snapshot.borrow().clone()?;
    match stored {
      StoredSnapshot::Inline(snap) => Some(snap),
      StoredSnapshot::External { .. } => None,
    }
  }

  /// Returns live networking, deduplication, and snapshot budget statistics.
  pub fn stats(&self) -> WitnessNetStats {
    let mut s = self.inner.stats.get();
    s.cur_snap_queue_bytes = self
      .inner
      .snap_recv_budget
      .in_use()
      .max(self.inner.snap_send_budget.in_use());
    s.peak_snap_queue_bytes = self
      .inner
      .snap_recv_budget
      .peak_bytes()
      .max(self.inner.snap_send_budget.peak_bytes());
    s.live_shutdown_waiters = self.inner.live_shutdown_waiters.get();
    s.persist_queue_len = self.inner.persist_queue.borrow().queue.len();
    s.pending_persist_jobs = s.persist_queue_len + self.inner.persist_in_flight.get();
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
    s.snap_pull_active = self.inner.snap_pull_active();
    s.snap_spool_cleanup_err = self.inner.snap_spool_cleanup_errs.get();
    s.retire_spawn_err = self.inner.retire_spawn_err.get();
    s.retire_evict_drop = self.inner.retire_evict_drop.get();
    s
  }

  /// Returns admission and task counters from the embedded `hio_rpc::RpcServer`.
  pub fn server_metrics(&self) -> ServerMetrics {
    self.inner.transport.metrics()
  }

  /// Stops accepting new work, settles queued persistence waiters, and awaits clean shutdown.
  pub async fn shutdown(&self) {
    *self.inner.stream_ext_handler.borrow_mut() = None;
    self.inner.signal_shutdown();
    self.inner.transport.begin_drain();
    cancel_task(&self.tick_task).await;
    self.inner.cancel_snap_pull().await;
    self
      .inner
      .snap_spool
      .drain_pending_unlinks(&self.inner.snap_spool_cleanup_errs)
      .await;
    let all_peers: Vec<DrainingPeer<C>> = self
      .inner
      .peers
      .borrow_mut()
      .drain()
      .map(|(_, e)| (e.link, e.task))
      .chain(take(&mut *self.inner.draining_peers.borrow_mut()))
      .collect();
    let (mut conns, mut retire_tasks) = (Vec::new(), Vec::new());
    for (link, task) in all_peers {
      conns.extend(link.take_conn());
      let (retired, rt) = link.take_retiring();
      conns.extend(retired);
      retire_tasks.extend(rt);
      let _ = link.mark_removed();
      task.cancel();
      let _ = task.await;
      conns.extend(link.take_conn());
      let (retired, rt) = link.take_retiring();
      conns.extend(retired);
      retire_tasks.extend(rt);
    }
    cancel_task(&self.server_task).await;
    for conn in conns {
      self.inner.transport.close_conn(conn).await;
    }
    for rt in retire_tasks {
      let _ = rt.await;
    }
    self.inner.transport.shutdown().await;
    self.inner.wait_rpc_handlers_drained().await;
    let persist_task = self.persist_task.borrow_mut().take();
    if let Some(t) = persist_task {
      let _ = t.await;
    }
  }
}

async fn cancel_task(slot: &RefCell<Option<JoinHandle<()>>>) {
  let task = slot.borrow_mut().take();
  if let Some(t) = task {
    t.cancel();
    let _ = t.await;
  }
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static> Drop
  for WitnessNode<D, L, C>
{
  fn drop(&mut self) {
    *self.inner.stream_ext_handler.borrow_mut() = None;
    self.inner.signal_shutdown();
    self.inner.transport.begin_drain();
    if let Some(t) = self.tick_task.borrow_mut().take() {
      t.abort();
    }
    self.inner.abort_snap_pull();
    for (_, entry) in self.inner.peers.borrow_mut().drain() {
      let _ = entry.link.mark_removed();
      entry.task.abort();
      entry.link.abort_retiring();
    }
    for (link, task) in self.inner.draining_peers.borrow_mut().drain(..) {
      let _ = link.mark_removed();
      task.abort();
      link.abort_retiring();
    }
    if let Some(t) = self.server_task.borrow_mut().take() {
      t.abort();
    }
    if let Some(t) = self.persist_task.borrow_mut().take() {
      t.abort();
    }
  }
}
