//! Single-core `!Send` witness RPC networking, serial persistence queue, tick driver, and snapshot transfer.

mod handler;
mod peer;
mod persist;

use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, VecDeque},
  future::poll_fn,
  marker::PhantomData,
  mem::take,
  net::SocketAddr,
  rc::Rc,
  task::{Poll, Waker},
};

use anydb_spi_cluster::{
  CommittedEntry as SpiCommittedEntry, ConsensusEvent, DropReason as SpiDropReason,
  Slot as SpiSlot, ValueKey as SpiValueKey,
};
use anydb_spi_type::NodeId as SpiNodeId;
use hio::{Either, JoinHandle, select, spawn_local, time::sleep};
use hio_quic_plain::PlainEndpoint;
use hio_rpc::{IdemTable, RpcClient, RpcServer, ServerMetrics};
use hio_trait::UdpDriver;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use memento_hash::NodeId;
use quepaxa_io::{Action, ConsensusErr, DropReason, Envelope, Input, Msg, Replica, Slot, Snapshot, ValueKey};

pub use self::persist::{WitnessNetCfg, WitnessNetStats};
use self::{
  handler::WitnessRpcHandler,
  peer::{OutItem, PeerLink, ensure_conn, peer_sender_loop},
  persist::{PersistJob, PersistQueue, PersistWaiter, persist_loop},
};
use crate::{
  dedup::EnvelopeDedup,
  driver::{CommittedEntry, WitnessDriver},
  error::{DriverErr, DriverResult},
  proto::{approx_envelope_bytes, slice_catchup_envelope},
  snap::{SnapBudget, fetch_snap_stream},
  store::DurableLog,
};

struct NodeInner<D: UdpDriver> {
  self_id: NodeId,
  local_addr: SocketAddr,
  cfg: WitnessNetCfg,
  replica: RefCell<Replica>,
  last_snapshot: RefCell<Option<Snapshot>>,
  committed: RefCell<BTreeMap<Slot, CommittedEntry>>,
  events: RefCell<VecDeque<ConsensusEvent>>,
  persist_queue: RefCell<PersistQueue>,
  server: RpcServer<D>,
  client_ep: PlainEndpoint<D>,
  peers: HashMap<NodeId, Rc<PeerLink<D>>>,
  blocked: RefCell<HashSet<NodeId>>,
  idem: IdemTable,
  dedup: RefCell<EnvelopeDedup>,
  snap_budget: SnapBudget,
  snap_pull_active: Cell<bool>,
  snap_pull_task: RefCell<Option<JoinHandle<()>>>,
  next_idem: Cell<u64>,
  stats: Cell<WitnessNetStats>,
  closed: Cell<bool>,
  shutdown_wakers: RefCell<Vec<Waker>>,
}

struct SnapPullGuard<'a, D: UdpDriver> {
  inner: &'a NodeInner<D>,
}

impl<D: UdpDriver> Drop for SnapPullGuard<'_, D> {
  fn drop(&mut self) {
    self.inner.snap_pull_active.set(false);
    let _ = self.inner.snap_pull_task.borrow_mut().take();
  }
}

fn map_drop_reason(reason: DropReason) -> SpiDropReason {
  match reason {
    DropReason::Preempted => SpiDropReason::Preempted,
    DropReason::SnapshotCovered => SpiDropReason::SnapshotCovered,
    DropReason::Fenced => SpiDropReason::Fenced,
  }
}

impl<D: UdpDriver + 'static> NodeInner<D> {
  fn alloc_idem_key(&self) -> u64 {
    let id = self.next_idem.get();
    self.next_idem.set(id.wrapping_add(1).max(1));
    let salt = self.self_id.0.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    id ^ salt
  }

  pub(super) fn is_blocked(&self, peer: NodeId) -> bool {
    self.blocked.borrow().contains(&peer)
  }

  pub(super) fn update_stats(&self, f: impl FnOnce(&mut WitnessNetStats)) {
    let mut s = self.stats.get();
    f(&mut s);
    self.stats.set(s);
  }

  fn total_outbox_bytes(&self) -> usize {
    self
      .peers
      .values()
      .map(|p| p.outbox.borrow().queued_bytes)
      .sum()
  }

  pub(super) async fn wait_shutdown(&self) {
    poll_fn(|cx| {
      if self.closed.get() {
        return Poll::Ready(());
      }
      self.shutdown_wakers.borrow_mut().push(cx.waker().clone());
      Poll::Pending
    })
    .await
  }

  fn signal_shutdown(&self) {
    self.closed.set(true);
    self.snap_budget.close();
    let wakers: Vec<Waker> = take(&mut *self.shutdown_wakers.borrow_mut());
    for w in wakers {
      w.wake();
    }
    let persist_waker = {
      let mut pq = self.persist_queue.borrow_mut();
      while let Some(job) = pq.queue.pop_front() {
        job.waiter.finish(Err(DriverErr::Closed));
      }
      pq.task_waker.take()
    };
    if let Some(w) = persist_waker {
      w.wake();
    }
    for link in self.peers.values() {
      link.wake();
    }
  }

  async fn next_persist_job(&self) -> Option<PersistJob> {
    poll_fn(|cx| {
      if self.closed.get() {
        return Poll::Ready(None);
      }
      let mut pq = self.persist_queue.borrow_mut();
      if let Some(job) = pq.queue.pop_front() {
        return Poll::Ready(Some(job));
      }
      pq.task_waker = Some(cx.waker().clone());
      Poll::Pending
    })
    .await
  }

  fn fail_all_persist(&self, err: DriverErr) {
    let mut pq = self.persist_queue.borrow_mut();
    pq.failed = Some(err.clone());
    while let Some(job) = pq.queue.pop_front() {
      job.waiter.finish(Err(err.clone()));
    }
  }

  fn prune_committed(&self, through: Slot) {
    let mut map = self.committed.borrow_mut();
    if let Some(next_slot) = through.0.checked_add(1) {
      *map = map.split_off(&Slot(next_slot));
    } else {
      map.clear();
    }
  }

  fn send_envelopes(&self, outbound: Vec<Envelope>) {
    if outbound.is_empty() {
      return;
    }
    let mut peak = self.stats.get().peak_outbox_bytes;
    let mut dropped_cnt = 0_u64;
    let mut slice_cnt = 0_u64;

    for env in outbound {
      let is_catchup = matches!(
        env.msg,
        Msg::CatchUpReply {
          snap_slot: None,
          ..
        }
      );
      let batch_li = slice_catchup_envelope(env, self.cfg.max_catchup_batch_bytes);
      if is_catchup {
        slice_cnt = slice_cnt.saturating_add(batch_li.len() as u64);
      }
      for sliced in batch_li {
        if self.is_blocked(sliced.to) {
          dropped_cnt = dropped_cnt.saturating_add(1);
          continue;
        }
        let Some(link) = self.peers.get(&sliced.to) else {
          dropped_cnt = dropped_cnt.saturating_add(1);
          continue;
        };
        let approx_bytes = approx_envelope_bytes(&sliced);
        let item = OutItem {
          idem_key: self.alloc_idem_key(),
          approx_bytes,
          env: sliced,
        };
        let (dropped, _) = link.push(item, self.cfg.max_peer_queue_bytes);
        dropped_cnt = dropped_cnt.saturating_add(dropped as u64);
        let total = self.total_outbox_bytes();
        if total > peak {
          peak = total;
        }
      }
    }

    if dropped_cnt > 0 || slice_cnt > 0 || peak > self.stats.get().peak_outbox_bytes {
      self.update_stats(|s| {
        s.dropped_envelopes = s.dropped_envelopes.saturating_add(dropped_cnt);
        s.catchup_slices = s.catchup_slices.saturating_add(slice_cnt);
        if peak > s.peak_outbox_bytes {
          s.peak_outbox_bytes = peak;
        }
      });
    }
  }

  fn apply_actions(self: &Rc<Self>, actions: Vec<Action>) -> Option<PersistWaiter> {
    let mut immediate_env = Vec::new();
    let mut need_snaps = Vec::new();
    let mut last_waiter = None;

    for act in actions {
      match act {
        Action::Persist {
          id,
          mode,
          records,
          then,
        } => {
          let waiter = PersistWaiter::new();
          let mut pq = self.persist_queue.borrow_mut();
          if let Some(err) = &pq.failed {
            waiter.finish(Err(err.clone()));
          } else if self.closed.get() {
            waiter.finish(Err(DriverErr::Closed));
          } else {
            pq.queue.push_back(PersistJob {
              id,
              mode,
              records,
              then,
              waiter: waiter.clone(),
            });
            if let Some(w) = pq.task_waker.take() {
              w.wake();
            }
          }
          last_waiter = Some(waiter);
        }
        Action::Send(env) => immediate_env.push(env),
        Action::Commit { slot, key, payload } => {
          self.committed.borrow_mut().entry(slot).or_insert(CommittedEntry {
            slot,
            key,
            payload: payload.clone(),
          });
          self
            .events
            .borrow_mut()
            .push_back(ConsensusEvent::Commit(SpiCommittedEntry {
              slot: SpiSlot(slot.0),
              key: SpiValueKey {
                origin: SpiNodeId(key.origin.0),
                seq: key.seq,
              },
              payload,
            }));
        }
        Action::SnapshotInstalled(snap) => {
          {
            let mut ls = self.last_snapshot.borrow_mut();
            if ls
              .as_ref()
              .is_none_or(|prev| snap.through_slot >= prev.through_slot)
            {
              *ls = Some(snap.clone());
            }
          }
          self.prune_committed(snap.through_slot);
          self.events.borrow_mut().push_back(ConsensusEvent::Snapshot {
            through: SpiSlot(snap.through_slot.0),
            state_byte: snap.state_byte,
          });
        }
        Action::Dropped { key, slot, reason } => {
          self
            .events
            .borrow_mut()
            .push_back(ConsensusEvent::ProposalDropped {
              key: SpiValueKey {
                origin: SpiNodeId(key.origin.0),
                seq: key.seq,
              },
              slot: slot.map(|s| SpiSlot(s.0)),
              reason: map_drop_reason(reason),
            });
        }
        Action::NeedSnapshot { peer, through } => {
          need_snaps.push((peer, through));
        }
      }
    }

    self.send_envelopes(immediate_env);

    if !self.closed.get()
      && !self.snap_pull_active.get()
      && let Some((peer, through)) = need_snaps
        .into_iter()
        .filter(|(p, _)| !self.is_blocked(*p))
        .filter(|(p, _)| self.peers.get(p).is_some_and(|l| l.addr.borrow().is_some()))
        .max_by_key(|(_, s)| *s)
    {
      self.start_snap_pull(peer, through);
    }

    last_waiter
  }

  fn start_snap_pull(self: &Rc<Self>, peer: NodeId, min_slot: Slot) {
    let Some(link) = self.peers.get(&peer).cloned() else {
      return;
    };
    self.snap_pull_active.set(true);
    let inner = Rc::clone(self);
    let handle = spawn_local(async move {
      let _guard = SnapPullGuard { inner: &inner };
      if inner.closed.get() || inner.is_blocked(peer) {
        return;
      }
      let Some(conn) = ensure_conn(&inner, &link).await else {
        return;
      };
      let client = RpcClient::new(conn);
      let snap = match fetch_snap_stream(
        &client,
        inner.self_id,
        min_slot,
        inner.cfg.snap_stream_cfg(),
        &inner.snap_budget,
      )
      .await
      {
        Ok(s) => s,
        Err(_) => return,
      };
      if inner.closed.get() {
        return;
      }
      let waiter = {
        let mut rep = inner.replica.borrow_mut();
        match rep.step(Input::InstallSnapshot(snap)) {
          Ok(acts) => inner.apply_actions(acts),
          Err(ConsensusErr::StaleSnapshot { .. }) => return,
          Err(_) => return,
        }
      };
      if let Some(w) = waiter
        && w.wait().await.is_ok()
      {
        inner.update_stats(|s| {
          s.snap_installed = s.snap_installed.saturating_add(1);
        });
      }
    });
    *self.snap_pull_task.borrow_mut() = Some(handle);
  }
}

/// Running single-core witness node driven by `hio_rpc`, a serial persistence task, and a timer tick.
pub struct WitnessNode<D: UdpDriver + 'static, L: DurableLog + 'static> {
  inner: Rc<NodeInner<D>>,
  persist_task: RefCell<Option<JoinHandle<()>>>,
  server_task: RefCell<Option<JoinHandle<()>>>,
  tick_task: RefCell<Option<JoinHandle<()>>>,
  peer_tasks: RefCell<Vec<JoinHandle<()>>>,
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
    let (replica, log, last_snapshot) = driver.into_parts();
    let self_id = replica.self_id();
    let mut peers = HashMap::new();
    for &peer in replica.member_li() {
      if peer != self_id {
        peers.insert(peer, Rc::new(PeerLink::new(peer)));
      }
    }
    let server = RpcServer::with_limits(server_ep, cfg.server_limits);
    let snap_budget = SnapBudget::new(cfg.max_snap_queue_bytes);
    let idem = IdemTable::new(cfg.idem_cap, cfg.idem_ttl);
    let dedup = RefCell::new(EnvelopeDedup::new(cfg.dedup_cap));

    let inner = Rc::new(NodeInner {
      self_id,
      local_addr,
      cfg,
      replica: RefCell::new(replica),
      last_snapshot: RefCell::new(last_snapshot),
      committed: RefCell::new(BTreeMap::new()),
      events: RefCell::new(VecDeque::new()),
      persist_queue: RefCell::new(PersistQueue::new()),
      server,
      client_ep,
      peers,
      blocked: RefCell::new(HashSet::new()),
      idem,
      dedup,
      snap_budget,
      snap_pull_active: Cell::new(false),
      snap_pull_task: RefCell::new(None),
      next_idem: Cell::new(1),
      stats: Cell::new(WitnessNetStats::default()),
      closed: Cell::new(false),
      shutdown_wakers: RefCell::new(Vec::new()),
    });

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
              let acts = tick_inner.replica.borrow_mut().step(Input::Tick);
              if let Ok(acts) = acts {
                let _ = tick_inner.apply_actions(acts);
              }
            }
          }
          Either::Right(()) => break,
        }
      }
    });

    let mut peer_tasks = Vec::with_capacity(inner.peers.len());
    for link in inner.peers.values() {
      let p_inner = Rc::clone(&inner);
      let p_link = Rc::clone(link);
      peer_tasks.push(spawn_local(peer_sender_loop(p_inner, p_link)));
    }

    Ok(Self {
      inner,
      persist_task: RefCell::new(Some(persist_task)),
      server_task: RefCell::new(Some(server_task)),
      tick_task: RefCell::new(Some(tick_task)),
      peer_tasks: RefCell::new(peer_tasks),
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

  /// Updates the reachable socket address for `peer`, invalidating any stale connection.
  pub fn set_peer_addr(&self, peer: NodeId, addr: SocketAddr) {
    if let Some(link) = self.inner.peers.get(&peer) {
      link.set_addr(addr);
    }
  }

  /// Blocks or unblocks traffic to/from `peer` to model network partitions cleanly.
  pub fn set_peer_blocked(&self, peer: NodeId, blocked: bool) {
    if blocked {
      self.inner.blocked.borrow_mut().insert(peer);
      if let Some(link) = self.inner.peers.get(&peer) {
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
      if let Some(link) = self.inner.peers.get(&peer) {
        link.wake();
      }
    }
  }

  /// Admits a proposal and awaits local durable persistence without blocking on quorum commit.
  pub async fn propose(&self, payload: Vec<u8>) -> DriverResult<(ValueKey, Slot)> {
    let (slot_hint, key, waiter) = {
      let mut rep = self.inner.replica.borrow_mut();
      let slot_hint = rep.next_open_slot_hint();
      let (key, acts) = rep.propose(payload)?;
      drop(rep);
      let waiter = self.inner.apply_actions(acts);
      (slot_hint, key, waiter)
    };
    if let Some(w) = waiter {
      w.wait().await?;
    }
    Ok((key, slot_hint))
  }

  /// Compacts witness state through `slot` with an opaque verified snapshot image.
  pub async fn compact_through(&self, slot: Slot, state_byte: Vec<u8>) -> DriverResult<Snapshot> {
    let (snap, waiter) = {
      let (snap, action) = self
        .inner
        .replica
        .borrow_mut()
        .compact_through(slot, state_byte)?;
      let waiter = self.inner.apply_actions(vec![action]);
      (snap, waiter)
    };
    if let Some(w) = waiter {
      w.wait().await?;
    }
    Ok(snap)
  }

  /// Advances the discrete consensus clock by one tick without blocking.
  pub fn tick_once(&self) -> DriverResult<()> {
    let acts = self.inner.replica.borrow_mut().step(Input::Tick)?;
    let _ = self.inner.apply_actions(acts);
    Ok(())
  }

  /// Permanently fences this witness node and drops unfinished local proposals.
  pub fn fence(&self) {
    let acts = self.inner.replica.borrow_mut().fence();
    let _ = self.inner.apply_actions(acts);
    self.inner.fail_all_persist(DriverErr::Consensus(ConsensusErr::Fenced));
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
    s
  }

  /// Returns admission and task counters from the embedded `hio_rpc::RpcServer`.
  pub fn server_metrics(&self) -> ServerMetrics {
    self.inner.server.metrics()
  }

  /// Stops background loops, drains the RPC server, and closes outbound connections.
  pub async fn shutdown(&self) {
    self.inner.signal_shutdown();
    if let Some(t) = self.tick_task.borrow_mut().take() {
      t.abort();
    }
    if let Some(t) = self.persist_task.borrow_mut().take() {
      t.abort();
    }
    if let Some(t) = self.inner.snap_pull_task.borrow_mut().take() {
      t.abort();
    }
    let peer_tasks: Vec<JoinHandle<()>> = take(&mut *self.peer_tasks.borrow_mut());
    for t in peer_tasks {
      t.abort();
    }
    self.inner.server.begin_drain();
    if let Some(t) = self.server_task.borrow_mut().take() {
      t.abort();
    }
    let mut conns = Vec::new();
    for link in self.inner.peers.values() {
      let _ = link.clear_queue();
      if let Some((_, conn)) = link.conn.borrow_mut().take() {
        conns.push(conn);
      }
    }
    for conn in conns {
      conn.close().await;
    }
  }
}
