//! Single-core `!Send` witness RPC networking, tick driver, dedup, and budgeted snapshot transfer.

mod handler;
mod peer;

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  future::poll_fn,
  mem::take,
  net::SocketAddr,
  rc::Rc,
  task::{Poll, Waker},
  time::Duration,
};

use hio::{Either, JoinHandle, select, spawn_local, time::sleep};
use hio_quic_plain::PlainEndpoint;
use hio_rpc::{IdemTable, RpcClient, RpcServer, ServerLimits, ServerMetrics};
use hio_trait::UdpDriver;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use memento_hash::NodeId;
use quepaxa_io::{ConsensusErr, Msg, Slot, Snapshot};

use self::{
  handler::WitnessRpcHandler,
  peer::{OutItem, PeerLink, ensure_conn, peer_sender_loop},
};
use crate::{
  dedup::EnvelopeDedup,
  driver::{CommittedEntry, StepOut, WitnessDriver},
  error::{DriverErr, DriverResult},
  proto::{approx_envelope_bytes, slice_catchup_envelope},
  snap::{SnapBudget, SnapStreamCfg, fetch_snap_stream},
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

/// Live networking, deduplication, and snapshot budget counters for a [`WitnessNode`].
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
  /// Peak simultaneously queued outbound bytes across peers.
  pub peak_outbox_bytes: usize,
  /// Current reserved snapshot queue bytes.
  pub cur_snap_queue_bytes: usize,
  /// Peak simultaneously reserved snapshot queue bytes.
  pub peak_snap_queue_bytes: usize,
  /// Number of `CatchUpReply` envelopes produced after batch slicing.
  pub catchup_slices: u64,
}

pub(super) struct NodeInner<D: UdpDriver, L: DurableLog> {
  pub(super) self_id: NodeId,
  local_addr: SocketAddr,
  pub(super) cfg: WitnessNetCfg,
  pub(super) driver: RefCell<WitnessDriver<L>>,
  committed: RefCell<BTreeMap<Slot, CommittedEntry>>,
  server: RpcServer<D>,
  pub(super) client_ep: PlainEndpoint<D>,
  peers: HashMap<NodeId, Rc<PeerLink<D>>>,
  blocked: RefCell<HashSet<NodeId>>,
  pub(super) idem: IdemTable,
  pub(super) dedup: RefCell<EnvelopeDedup>,
  pub(super) snap_budget: SnapBudget,
  snap_pull_active: Cell<bool>,
  snap_pull_task: RefCell<Option<JoinHandle<()>>>,
  next_idem: Cell<u64>,
  stats: Cell<WitnessNetStats>,
  pub(super) closed: Cell<bool>,
  shutdown_wakers: RefCell<Vec<Waker>>,
}

struct SnapPullGuard<'a, D: UdpDriver, L: DurableLog> {
  inner: &'a NodeInner<D, L>,
}

impl<D: UdpDriver, L: DurableLog> Drop for SnapPullGuard<'_, D, L> {
  fn drop(&mut self) {
    self.inner.snap_pull_active.set(false);
    let _ = self.inner.snap_pull_task.borrow_mut().take();
  }
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static> NodeInner<D, L> {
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
    for link in self.peers.values() {
      link.wake();
    }
  }

  pub(super) fn apply_step_out(self: &Rc<Self>, out: StepOut) {
    if !out.commits.is_empty() {
      let mut map = self.committed.borrow_mut();
      for entry in out.commits {
        map.entry(entry.slot).or_insert(entry);
      }
    }

    let mut peak = self.stats.get().peak_outbox_bytes;
    let mut dropped_cnt = 0_u64;
    let mut slice_cnt = 0_u64;

    for env in out.outbound {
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

    if !self.closed.get()
      && !self.snap_pull_active.get()
      && let Some((peer, through)) = out
        .need_snapshots
        .into_iter()
        .filter(|(p, _)| !self.is_blocked(*p))
        .filter(|(p, _)| self.peers.get(p).is_some_and(|l| l.addr.borrow().is_some()))
        .max_by_key(|(_, s)| *s)
    {
      self.start_snap_pull(peer, through);
    }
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
      let res = inner.driver.borrow_mut().install_snapshot(snap);
      match res {
        Ok(step_out) => {
          inner.update_stats(|s| {
            s.snap_installed = s.snap_installed.saturating_add(1);
          });
          inner.apply_step_out(step_out);
        }
        Err(DriverErr::Consensus(ConsensusErr::StaleSnapshot { .. })) => {}
        Err(_) => {}
      }
    });
    *self.snap_pull_task.borrow_mut() = Some(handle);
  }
}

/// Running single-core witness node driven by `hio_rpc` and a non-blocking timer tick.
pub struct WitnessNode<D: UdpDriver + 'static, L: DurableLog + 'static> {
  inner: Rc<NodeInner<D, L>>,
  server_task: RefCell<Option<JoinHandle<()>>>,
  tick_task: RefCell<Option<JoinHandle<()>>>,
  peer_tasks: RefCell<Vec<JoinHandle<()>>>,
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
    let self_id = driver.replica().self_id();
    let mut peers = HashMap::new();
    for &peer in driver.member_li() {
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
      driver: RefCell::new(driver),
      committed: RefCell::new(BTreeMap::new()),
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
            if !tick_inner.closed.get()
              && let Ok(out) = tick_inner.driver.borrow_mut().tick()
            {
              tick_inner.apply_step_out(out);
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
      server_task: RefCell::new(Some(server_task)),
      tick_task: RefCell::new(Some(tick_task)),
      peer_tasks: RefCell::new(peer_tasks),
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

  /// Submits a proposal without blocking on network transmission.
  pub fn propose(&self, payload: Vec<u8>) -> DriverResult<()> {
    let out = self.inner.driver.borrow_mut().propose(payload)?;
    self.inner.apply_step_out(out);
    Ok(())
  }

  /// Compacts witness state through `slot` with an opaque verified snapshot image.
  pub fn compact_through(&self, slot: Slot, state_byte: Vec<u8>) -> DriverResult<Snapshot> {
    let (snap, out) = self
      .inner
      .driver
      .borrow_mut()
      .compact_through(slot, state_byte)?;
    self.inner.apply_step_out(out);
    Ok(snap)
  }

  /// Advances the discrete consensus clock by one tick without blocking.
  pub fn tick_once(&self) -> DriverResult<()> {
    let out = self.inner.driver.borrow_mut().tick()?;
    self.inner.apply_step_out(out);
    Ok(())
  }

  /// Highest contiguously committed slot, if any.
  pub fn committed_slot(&self) -> Option<Slot> {
    self.inner.driver.borrow().committed_slot()
  }

  /// Next uncommitted slot index.
  pub fn next_commit_slot(&self) -> Slot {
    self.inner.driver.borrow().next_commit_slot()
  }

  /// Latest verified snapshot persisted or installed on this node.
  pub fn last_snapshot(&self) -> Option<Snapshot> {
    self.inner.driver.borrow().last_snapshot().cloned()
  }

  /// Returns a committed entry observed during this node's current lifetime.
  pub fn committed_entry(&self, slot: Slot) -> Option<CommittedEntry> {
    self.inner.committed.borrow().get(&slot).cloned()
  }

  /// Clones all committed entries observed during this node's current lifetime.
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
