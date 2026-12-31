//! Shared single-core `!Send` witness node state, action executor, and dynamic peer lifecycle.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  marker::PhantomData,
  net::SocketAddr,
  pin::pin,
  rc::Rc,
  time::Duration,
};

use anydb_spi_cluster::{
  CommittedEntry as SpiCommittedEntry, ConsensusEvent, DropReason as SpiDropReason,
  Slot as SpiSlot, ValueKey as SpiValueKey,
};
use anydb_spi_type::{NodeEndpointSet, NodeId as SpiNodeId};
use hio_ctrl::KeyedCooldown;
use hio_exec::{JoinHandle, spawn_local, timeout, try_now_ns};
use hio_quic_plain::PlainConn;
use hio_rpc::{IdemTable, RpcConn};
use hio_sync::{AbortSource, Notify, Semaphore};
use hio_trait::UdpDriver;
use ihash::{HashMap, HashSet};
use memento_hash::NodeId;
use quepaxa_io::{
  Action, ConsensusErr, DropReason, Envelope, Msg, PersistMode, Replica, Slot, SnapshotMeta,
};

use super::{
  burst::peer_sender_loop,
  handler::WitnessStreamExtHandler,
  outbox::OutItem,
  peer::PeerLink,
  persist::{
    PersistJob, PersistPermit, PersistQueue, PersistWaiter, WitnessNetCfg, WitnessNetStats,
  },
  snap_pull::SnapPullReg,
  witness_server::WitnessTransportOps,
};
use crate::{
  dedup::EnvelopeDedup,
  driver::StoredSnapshot,
  error::{DriverErr, DriverResult},
  proto::{approx_envelope_bytes, slice_catchup_envelope},
  snap_budget::SnapBudget,
  spool::SnapSpoolStore,
  store::DurableLog,
};

pub(super) enum NodeEvent {
  Ready(ConsensusEvent),
  ExternalSnapshot { epoch: u64, meta: SnapshotMeta },
}

/// Hard upper bound on queued consensus events before the node self-fences.
pub(super) const MAX_EVENT_QUEUE_ITEMS: usize = 65_536;
/// Hard upper bound on queued consensus event payload bytes before the node self-fences.
pub(super) const MAX_EVENT_QUEUE_BYTES: usize = 64 * 1024 * 1024;

pub(super) fn event_size_bytes(ev: &NodeEvent) -> usize {
  match ev {
    NodeEvent::Ready(ConsensusEvent::Commit(entry)) => entry.payload.len(),
    NodeEvent::Ready(ConsensusEvent::Snapshot { state_byte, .. }) => state_byte.len(),
    NodeEvent::Ready(_) | NodeEvent::ExternalSnapshot { .. } => 64,
  }
}

pub(super) enum PushEventStatus {
  Pushed,
  Fenced,
  Overflow,
}

pub(super) const IDLE_QUIESCE_TICKS: u32 = 16;
const RPC_HANDLER_DRAIN_TIMEOUT: Duration = Duration::from_millis(100);

pub(super) struct PeerEntry<C: RpcConn> {
  pub(super) link: Rc<PeerLink<C>>,
  pub(super) task: JoinHandle<()>,
}

pub(super) type DrainingPeer<C> = (Rc<PeerLink<C>>, JoinHandle<()>);
pub(super) type StreamExtHandlerSlot<St> = RefCell<Option<Rc<dyn WitnessStreamExtHandler<St>>>>;

pub(super) struct NodeInner<D: UdpDriver, L: DurableLog, C: RpcConn = PlainConn<D>> {
  pub(super) self_id: NodeId,
  /// Primary local address, always `local_addrs[0]`.
  pub(super) local_addr: SocketAddr,
  /// Every local address this node accepts witness RPC traffic on.
  pub(super) local_addrs: Vec<SocketAddr>,
  pub(super) cfg: WitnessNetCfg,
  pub(super) replica: RefCell<Replica>,
  pub(super) last_cfg_epoch: Cell<u64>,
  pub(super) last_persisted_epoch: Cell<u64>,
  pub(super) last_snapshot: RefCell<Option<StoredSnapshot>>,
  pub(super) events: RefCell<VecDeque<NodeEvent>>,
  pub(super) event_bytes: Cell<usize>,
  pub(super) event_notify: Rc<Notify>,
  pub(super) stream_ext_handler: StreamExtHandlerSlot<C::Stream>,
  pub(super) persist_queue: RefCell<PersistQueue<L>>,
  pub(super) persist_notify: Notify,
  pub(super) persist_sem: Rc<Semaphore>,
  pub(super) persist_in_flight: Cell<usize>,
  pub(super) pending_persist_waiters: Rc<Cell<usize>>,
  pub(super) transport: Rc<dyn WitnessTransportOps<C>>,
  pub(super) peers: RefCell<HashMap<NodeId, PeerEntry<C>>>,
  pub(super) draining_peers: RefCell<Vec<DrainingPeer<C>>>,
  pub(super) total_outbox_bytes_acc: Rc<Cell<usize>>,
  pub(super) active_peer_tasks: Cell<usize>,
  pub(super) blocked: RefCell<HashSet<NodeId>>,
  pub(super) idem: IdemTable,
  pub(super) dedup: RefCell<EnvelopeDedup>,
  pub(super) snap_recv_budget: SnapBudget,
  pub(super) snap_send_budget: SnapBudget,
  pub(super) snap_spool: L::Spool,
  pub(super) snap_store: L::SnapStore,
  pub(super) snap_spool_cleanup_errs: Cell<u64>,
  pub(super) snap_backoff: RefCell<KeyedCooldown<NodeId, Slot>>,
  pub(super) snap_pull: RefCell<Option<SnapPullReg>>,
  pub(super) next_snap_pull_id: Cell<u64>,
  pub(super) next_idem: Cell<u64>,
  pub(super) stats: Cell<WitnessNetStats>,
  pub(super) closed: Cell<bool>,
  pub(super) shutdown: AbortSource,
  pub(super) live_shutdown_waiters: Cell<usize>,
  pub(super) live_rpc_handlers: Cell<usize>,
  pub(super) rpc_handler_idle: Notify,
  pub(super) tick_wake: Notify,
  pub(super) read_barrier_wake: Notify,
  pub(super) read_barrier_seq: Cell<u64>,
  pub(super) tick_idle_streak: Cell<u32>,
  pub(super) tick_quiesce_limit: u32,
  pub(super) _driver: PhantomData<D>,
}

fn map_drop_reason(reason: DropReason) -> SpiDropReason {
  match reason {
    DropReason::Preempted => SpiDropReason::Preempted,
    DropReason::SnapshotCovered => SpiDropReason::SnapshotCovered,
    DropReason::Fenced => SpiDropReason::Fenced,
  }
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static> NodeInner<D, L, C> {
  fn alloc_idem_key(&self) -> u64 {
    let id = self.next_idem.get();
    self.next_idem.set(id.wrapping_add(1).max(1));
    let salt = self.self_id.0.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    id ^ salt
  }

  pub(super) fn clear_events(&self) {
    self.events.borrow_mut().clear();
    self.event_bytes.set(0);
  }

  pub(super) fn push_event(&self, ev: NodeEvent) -> PushEventStatus {
    if self.replica.borrow().is_fenced() {
      return PushEventStatus::Fenced;
    }
    let sz = event_size_bytes(&ev);
    let mut queue = self.events.borrow_mut();
    let next_bytes = self.event_bytes.get().saturating_add(sz);
    if queue.len() >= MAX_EVENT_QUEUE_ITEMS || next_bytes > MAX_EVENT_QUEUE_BYTES {
      return PushEventStatus::Overflow;
    }
    queue.push_back(ev);
    self.event_bytes.set(next_bytes);
    PushEventStatus::Pushed
  }

  pub(super) fn pop_event_front(&self) -> Option<NodeEvent> {
    let ev = self.events.borrow_mut().pop_front()?;
    let next = self.event_bytes.get().saturating_sub(event_size_bytes(&ev));
    self.event_bytes.set(next);
    Some(ev)
  }

  pub(super) fn push_event_front(&self, ev: NodeEvent) {
    if self.replica.borrow().is_fenced() {
      return;
    }
    let sz = event_size_bytes(&ev);
    self.events.borrow_mut().push_front(ev);
    self
      .event_bytes
      .set(self.event_bytes.get().saturating_add(sz));
  }

  fn record_event(&self, ev: NodeEvent, pushed: &mut bool) -> bool {
    match self.push_event(ev) {
      PushEventStatus::Pushed => {
        *pushed = true;
        true
      }
      PushEventStatus::Fenced => true,
      PushEventStatus::Overflow => {
        let _ = self.replica.borrow_mut().fence();
        self.clear_events();
        self.fail_all_persist(DriverErr::Consensus(ConsensusErr::Fenced));
        self.wake_tick();
        self.sync_read_barrier_wake();
        false
      }
    }
  }

  pub(super) fn wake_tick(&self) {
    self.tick_idle_streak.set(0);
    self.tick_wake.notify_one();
  }

  pub(super) fn sync_read_barrier_wake(&self) {
    let (seq, fenced_pending) = {
      let rep = self.replica.borrow();
      (
        rep.read_barrier_finished_seq(),
        rep.is_fenced() && rep.pending_read_barrier_count() > 0,
      )
    };
    if seq != self.read_barrier_seq.get() || fenced_pending {
      self.read_barrier_seq.set(seq);
      self.read_barrier_wake.notify_waiter_li();
    }
  }

  pub(super) fn step_tick_once(self: &Rc<Self>) -> DriverResult<()> {
    let permit = self.try_acquire_persist_permit();
    let acts = self.replica.borrow_mut().step_tick(permit.is_some())?;
    let has_work = acts.iter().any(|act| match act {
      Action::Send(env) => !matches!(env.msg, Msg::Heartbeat { .. }),
      _ => true,
    });
    let _ = self.apply_actions(acts, permit.into_iter().collect());
    self.note_tick_outcome(has_work);
    Ok(())
  }

  pub(super) fn enter_rpc_handler(&self) {
    self
      .live_rpc_handlers
      .set(self.live_rpc_handlers.get().saturating_add(1));
  }

  pub(super) fn leave_rpc_handler(&self) {
    let next = self.live_rpc_handlers.get().saturating_sub(1);
    self.live_rpc_handlers.set(next);
    if next == 0 {
      self.rpc_handler_idle.notify_waiter_li();
    }
  }

  pub(super) async fn wait_rpc_handlers_drained(&self) {
    if self.live_rpc_handlers.get() == 0 {
      return;
    }
    let drained = async {
      loop {
        let mut fut = pin!(self.rpc_handler_idle.notified());
        fut.as_mut().enable();
        if self.live_rpc_handlers.get() == 0 {
          break;
        }
        fut.await;
      }
    };
    let _ = timeout(RPC_HANDLER_DRAIN_TIMEOUT, drained).await;
  }

  pub(super) fn should_tick(&self) -> bool {
    if self.closed.get() {
      return false;
    }
    if self.tick_idle_streak.get() < self.tick_quiesce_limit
      || self.snap_pull_active()
      || self.pending_persist_waiters.get() > 0
      || self.persist_in_flight.get() > 0
      || !self.persist_queue.borrow().queue.is_empty()
    {
      return true;
    }
    let replica = self.replica.borrow();
    replica.has_pending_effective_config() || replica.has_uncommitted_pipeline()
  }

  pub(super) fn note_tick_outcome(&self, active_work: bool) {
    if active_work {
      self.tick_idle_streak.set(0);
    } else {
      let next = self
        .tick_idle_streak
        .get()
        .saturating_add(1)
        .min(self.tick_quiesce_limit);
      self.tick_idle_streak.set(next);
    }
  }

  pub(super) fn is_blocked(&self, peer: NodeId) -> bool {
    self.blocked.borrow().contains(&peer)
  }

  pub(super) fn update_stats(&self, f: impl FnOnce(&mut WitnessNetStats)) {
    let mut s = self.stats.get();
    f(&mut s);
    self.stats.set(s);
  }

  #[inline]
  pub(super) fn total_outbox_bytes(&self) -> usize {
    self.total_outbox_bytes_acc.get()
  }

  pub(super) fn active_peer_conns(&self) -> usize {
    self
      .peers
      .borrow()
      .values()
      .filter(|e| e.link.conn.borrow().is_some())
      .count()
  }

  pub(super) async fn wait_shutdown(&self) {
    struct WaiterCountGuard<'a>(&'a Cell<usize>);
    impl Drop for WaiterCountGuard<'_> {
      fn drop(&mut self) {
        self.0.set(self.0.get().saturating_sub(1));
      }
    }
    self
      .live_shutdown_waiters
      .set(self.live_shutdown_waiters.get().saturating_add(1));
    let _guard = WaiterCountGuard(&self.live_shutdown_waiters);
    self.shutdown.aborted().await;
  }

  pub(super) fn signal_shutdown(&self) {
    self.closed.set(true);
    self.wake_tick();
    self.read_barrier_wake.notify_waiter_li();
    self.shutdown.abort();
    self.persist_sem.close();
    self.snap_recv_budget.close();
    self.snap_send_budget.close();
    {
      let mut pq = self.persist_queue.borrow_mut();
      while let Some(job) = pq.queue.pop_front() {
        job.waiter.finish(Err(DriverErr::Closed));
      }
    }
    self.persist_notify.notify_one();
    for entry in self.peers.borrow().values() {
      entry.link.wake();
    }
    for (link, _) in self.draining_peers.borrow().iter() {
      link.wake();
    }
  }

  /// Synchronizes peer links and sender tasks with `Replica::comm_peer_li`.
  pub(super) fn sync_peers(self: &Rc<Self>) {
    self
      .draining_peers
      .borrow_mut()
      .retain(|(link, _)| !link.is_finished());

    if self.closed.get() {
      return;
    }
    let desired = self.replica.borrow().comm_peer_li();
    let removed_ids: Vec<NodeId> = self
      .peers
      .borrow()
      .keys()
      .copied()
      .filter(|id| desired.binary_search(id).is_err())
      .collect();

    if !removed_ids.is_empty() {
      let mut dropped_total = 0_u64;
      let mut removed_entries = Vec::with_capacity(removed_ids.len());
      {
        let mut peers = self.peers.borrow_mut();
        for id in &removed_ids {
          if let Some(entry) = peers.remove(id) {
            let dropped = entry.link.mark_removed();
            dropped_total = dropped_total.saturating_add(dropped as u64);
            removed_entries.push((entry.link, entry.task));
          }
        }
      }
      {
        let mut blocked = self.blocked.borrow_mut();
        for id in &removed_ids {
          blocked.remove(id);
        }
      }
      {
        let mut backoff = self.snap_backoff.borrow_mut();
        for id in &removed_ids {
          backoff.remove(id);
        }
      }
      for id in &removed_ids {
        self.cancel_snap_pull_for_peer(*id);
      }
      self.draining_peers.borrow_mut().extend(removed_entries);
      if dropped_total > 0 {
        self.update_stats(|s| {
          s.dropped_envelopes = s.dropped_envelopes.saturating_add(dropped_total);
        });
      }
    }

    let missing_ids: Vec<NodeId> = {
      let peers = self.peers.borrow();
      desired
        .into_iter()
        .filter(|id| !peers.contains_key(id))
        .collect()
    };
    if !missing_ids.is_empty() {
      let mut new_entries = Vec::with_capacity(missing_ids.len());
      for id in missing_ids {
        let link = Rc::new(PeerLink::new(
          id,
          Rc::clone(&self.total_outbox_bytes_acc),
          Rc::clone(&self.transport),
        ));
        let task = spawn_local(peer_sender_loop(Rc::clone(self), Rc::clone(&link)));
        new_entries.push((id, PeerEntry { link, task }));
      }
      let mut peers = self.peers.borrow_mut();
      for (id, entry) in new_entries {
        peers.entry(id).or_insert(entry);
      }
      self.wake_tick();
    } else if !removed_ids.is_empty() {
      self.wake_tick();
    }
  }

  pub(super) fn set_peer_endpoints_checked(
    &self,
    peer: NodeId,
    endpoints: NodeEndpointSet,
  ) -> DriverResult<()> {
    let link = self
      .peers
      .borrow()
      .get(&peer)
      .map(|entry| Rc::clone(&entry.link));
    if let Some(link) = link {
      let res = link.set_endpoints(endpoints);
      if res.is_ok() {
        self.wake_tick();
      }
      res
    } else {
      self.update_stats(|s| {
        s.rejected_addr_updates = s.rejected_addr_updates.saturating_add(1);
      });
      Err(DriverErr::Consensus(ConsensusErr::NotMember(peer)))
    }
  }

  pub(super) fn send_envelopes(&self, outbound: Vec<Envelope>) {
    if outbound.is_empty() || self.closed.get() {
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
      let total_slices = batch_li.len();
      for (idx, sliced) in batch_li.into_iter().enumerate() {
        if self.is_blocked(sliced.to) {
          dropped_cnt = dropped_cnt.saturating_add((total_slices - idx) as u64);
          break;
        }
        let link = self
          .peers
          .borrow()
          .get(&sliced.to)
          .map(|e| Rc::clone(&e.link));
        let Some(link) = link else {
          dropped_cnt = dropped_cnt.saturating_add((total_slices - idx) as u64);
          break;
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
        if is_catchup && dropped > 0 {
          let rem = total_slices.saturating_sub(idx + 1);
          dropped_cnt = dropped_cnt.saturating_add(rem as u64);
          break;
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

  pub(super) fn apply_actions(
    self: &Rc<Self>,
    actions: Vec<Action>,
    permits: Vec<PersistPermit>,
  ) -> Option<PersistWaiter> {
    self.apply_actions_with_spool(actions, permits, None)
  }

  pub(super) fn apply_actions_with_spool(
    self: &Rc<Self>,
    actions: Vec<Action>,
    permits: Vec<PersistPermit>,
    mut spool_reader: Option<<L::Spool as SnapSpoolStore>::Reader>,
  ) -> Option<PersistWaiter> {
    let mut permit_iter = permits.into_iter();
    let mut immediate_env = Vec::new();
    let mut need_snaps = Vec::new();
    let mut last_waiter = None;
    let mut cfg_changed = false;
    let mut pushed_event = false;
    let mut non_hb_activity = false;
    let has_snap_installed = actions.iter().any(|act| {
      matches!(
        act,
        Action::SnapshotInstalled(_) | Action::SnapshotMetaInstalled(_)
      )
    });

    for act in actions {
      match act {
        Action::Persist {
          id,
          mode,
          records,
          then,
        } => {
          non_hb_activity = true;
          let job_spool = if matches!(mode, PersistMode::Replace) {
            spool_reader.take()
          } else {
            None
          };
          let job_permit = permit_iter
            .next()
            .or_else(|| self.try_acquire_persist_permit());
          let waiter = PersistWaiter::new(&self.pending_persist_waiters);
          let mut pq = self.persist_queue.borrow_mut();
          if let Some(err) = &pq.failed {
            drop(job_permit);
            drop(job_spool);
            waiter.finish(Err(err.clone()));
          } else if self.closed.get() {
            drop(job_permit);
            drop(job_spool);
            waiter.finish(Err(DriverErr::Closed));
          } else if let Some(job_permit) = job_permit {
            pq.queue.push_back(PersistJob {
              id,
              mode,
              records,
              then,
              spool_reader: job_spool,
              waiter: waiter.clone(),
              permit: job_permit,
            });
            let cur = pq.queue.len() + self.persist_in_flight.get();
            drop(pq);
            self.persist_notify.notify_one();
            self.update_stats(|s| {
              if cur > s.peak_pending_persist {
                s.peak_pending_persist = cur;
              }
            });
          } else {
            drop(job_spool);
            waiter.finish(Err(DriverErr::InvalidState(
              "missing persist permit".into(),
            )));
          }
          last_waiter = Some(waiter);
        }
        Action::Send(env) => {
          if !matches!(env.msg, Msg::Heartbeat { .. }) {
            non_hb_activity = true;
          }
          immediate_env.push(env);
        }
        Action::Commit { slot, key, payload } => {
          non_hb_activity = true;
          if !self.record_event(
            NodeEvent::Ready(ConsensusEvent::Commit(SpiCommittedEntry {
              slot: SpiSlot(slot.0),
              key: SpiValueKey {
                origin: SpiNodeId(key.origin.0),
                incarnation: key.incarnation,
                seq: key.seq,
              },
              payload,
            })),
            &mut pushed_event,
          ) {
            return last_waiter;
          }
        }
        Action::Skip { slot } => {
          non_hb_activity = true;
          if !self.record_event(
            NodeEvent::Ready(ConsensusEvent::Skip {
              slot: SpiSlot(slot.0),
            }),
            &mut pushed_event,
          ) {
            return last_waiter;
          }
        }
        Action::SnapshotInstalled(snap) => {
          non_hb_activity = true;
          {
            let mut ls = self.last_snapshot.borrow_mut();
            if ls
              .as_ref()
              .is_none_or(|prev| snap.through_slot >= prev.through_slot())
            {
              *ls = Some(StoredSnapshot::Inline(snap.clone()));
            }
          }
          if !self.record_event(
            NodeEvent::Ready(ConsensusEvent::Snapshot {
              through: SpiSlot(snap.through_slot.0),
              state_byte: snap.state_byte,
            }),
            &mut pushed_event,
          ) {
            return last_waiter;
          }
        }
        Action::SnapshotMetaInstalled(meta) => {
          non_hb_activity = true;
          let epoch = self.last_persisted_epoch.get();
          {
            let mut ls = self.last_snapshot.borrow_mut();
            if ls
              .as_ref()
              .is_none_or(|prev| meta.through_slot >= prev.through_slot())
            {
              *ls = Some(StoredSnapshot::External {
                epoch,
                meta: meta.clone(),
              });
            }
          }
          if !self.record_event(
            NodeEvent::ExternalSnapshot { epoch, meta },
            &mut pushed_event,
          ) {
            return last_waiter;
          }
        }
        Action::ConfigChanged { decided_slot, .. } => {
          non_hb_activity = true;
          cfg_changed = true;
          if !has_snap_installed
            && let Some(cfg_slot) = decided_slot
            && !self.record_event(
              NodeEvent::Ready(ConsensusEvent::ConfigChanged {
                slot: SpiSlot(cfg_slot.0),
              }),
              &mut pushed_event,
            )
          {
            return last_waiter;
          }
        }
        Action::Dropped { key, slot, reason } => {
          non_hb_activity = true;
          if !self.record_event(
            NodeEvent::Ready(ConsensusEvent::ProposalDropped {
              key: SpiValueKey {
                origin: SpiNodeId(key.origin.0),
                incarnation: key.incarnation,
                seq: key.seq,
              },
              slot: slot.map(|s| SpiSlot(s.0)),
              reason: map_drop_reason(reason),
            }),
            &mut pushed_event,
          ) {
            return last_waiter;
          }
        }
        Action::NeedSnapshot { peer, through } => {
          non_hb_activity = true;
          need_snaps.push((peer, through));
        }
      }
    }

    let cur_cfg_epoch = self.replica.borrow().committed_cfg().cfg_epoch;
    if cur_cfg_epoch != self.last_cfg_epoch.get() {
      self.last_cfg_epoch.set(cur_cfg_epoch);
      cfg_changed = true;
    }
    if cfg_changed {
      self.sync_peers();
    }
    if pushed_event {
      self.event_notify.notify_one();
    }
    self.send_envelopes(immediate_env);

    if !self.closed.get() && !self.snap_pull_active() && !need_snaps.is_empty() {
      match try_now_ns() {
        Ok(now_ns) => {
          let cand = {
            let peers = self.peers.borrow();
            need_snaps
              .into_iter()
              .filter(|(p, through)| {
                !self.is_blocked(*p) && !self.is_snap_backoff(*p, *through, now_ns)
              })
              .filter(|(p, _)| {
                peers
                  .get(p)
                  .is_some_and(|e| !e.link.is_removed() && e.link.has_endpoints())
              })
              .max_by_key(|(_, s)| *s)
          };
          if let Some((peer, through)) = cand {
            self.start_snap_pull(peer, through);
          }
        }
        Err(_) => {
          self.update_stats(|s| {
            s.snap_pull_err = s.snap_pull_err.saturating_add(1);
          });
        }
      }
    }

    if non_hb_activity {
      self.wake_tick();
    }
    self.sync_read_barrier_wake();

    last_waiter
  }
}
