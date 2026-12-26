//! Shared single-core `!Send` witness node state, action executor, and dynamic peer lifecycle.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  net::SocketAddr,
  rc::Rc,
  time::Duration,
};

use anydb_spi_cluster::{
  CommittedEntry as SpiCommittedEntry, ConsensusEvent, DropReason as SpiDropReason,
  Slot as SpiSlot, ValueKey as SpiValueKey,
};
use anydb_spi_type::NodeId as SpiNodeId;
use hio::{Either, JoinHandle, select, spawn_local, time::try_now_ns};
use hio_quic_plain::PlainEndpoint;
use hio_rpc::{IdemTable, RpcClient, RpcServer};
use hio_sync::{AbortSource, Notify, Semaphore};
use hio_trait::UdpDriver;
use ihash::{HashMap, HashSet};
use memento_hash::NodeId;
use quepaxa_io::{Action, ConsensusErr, DropReason, Envelope, Input, Msg, Replica, Slot, Snapshot};

use super::{
  handler::WitnessExtHandler,
  peer::{OutItem, PeerLink, ensure_conn, peer_sender_loop},
  persist::{
    PersistJob, PersistPermit, PersistQueue, PersistWaiter, WitnessNetCfg, WitnessNetStats,
  },
};
use crate::{
  dedup::EnvelopeDedup,
  error::{DriverErr, DriverResult},
  proto::{approx_envelope_bytes, slice_catchup_envelope},
  snap::{SnapPullCtx, fetch_snap_stream},
  snap_budget::SnapBudget,
  spool::SnapSpoolStore,
};

pub(super) struct SnapPullBackoff {
  pub(super) min_slot: Slot,
  pub(super) failures: u32,
  pub(super) retry_after_ns: u64,
}

pub(super) struct PeerEntry<D: UdpDriver> {
  pub(super) link: Rc<PeerLink<D>>,
  pub(super) task: JoinHandle<()>,
}

pub(super) type DrainingPeer<D> = (Rc<PeerLink<D>>, JoinHandle<()>);
pub(super) type ExtHandlerSlot<D> = RefCell<Option<Rc<dyn WitnessExtHandler<D>>>>;

pub(super) struct NodeInner<D: UdpDriver, S: SnapSpoolStore> {
  pub(super) self_id: NodeId,
  pub(super) local_addr: SocketAddr,
  pub(super) cfg: WitnessNetCfg,
  pub(super) replica: RefCell<Replica>,
  pub(super) last_cfg_epoch: Cell<u64>,
  pub(super) last_snapshot: RefCell<Option<Snapshot>>,
  pub(super) events: RefCell<VecDeque<ConsensusEvent>>,
  pub(super) event_notify: Rc<Notify>,
  pub(super) ext_handler: ExtHandlerSlot<D>,
  pub(super) persist_queue: RefCell<PersistQueue>,
  pub(super) persist_notify: Notify,
  pub(super) persist_sem: Rc<Semaphore>,
  pub(super) persist_in_flight: Cell<bool>,
  pub(super) pending_persist_waiters: Rc<Cell<usize>>,
  pub(super) server: RpcServer<D>,
  pub(super) client_ep: PlainEndpoint<D>,
  pub(super) peers: RefCell<HashMap<NodeId, PeerEntry<D>>>,
  pub(super) draining_peers: RefCell<Vec<DrainingPeer<D>>>,
  pub(super) total_outbox_bytes_acc: Rc<Cell<usize>>,
  pub(super) active_peer_tasks: Cell<usize>,
  pub(super) blocked: RefCell<HashSet<NodeId>>,
  pub(super) idem: IdemTable,
  pub(super) dedup: RefCell<EnvelopeDedup>,
  pub(super) snap_recv_budget: SnapBudget,
  pub(super) snap_send_budget: SnapBudget,
  pub(super) snap_spool: S,
  pub(super) snap_spool_cleanup_errs: Cell<u64>,
  pub(super) snap_backoff: RefCell<HashMap<NodeId, SnapPullBackoff>>,
  pub(super) snap_pull_active: Cell<bool>,
  pub(super) snap_pull_peer: Cell<Option<NodeId>>,
  pub(super) snap_pull_task: RefCell<Option<JoinHandle<()>>>,
  pub(super) next_idem: Cell<u64>,
  pub(super) stats: Cell<WitnessNetStats>,
  pub(super) closed: Cell<bool>,
  pub(super) shutdown: AbortSource,
  pub(super) live_shutdown_waiters: Cell<usize>,
}

struct SnapPullGuard<'a, D: UdpDriver, S: SnapSpoolStore> {
  inner: &'a NodeInner<D, S>,
}

impl<D: UdpDriver, S: SnapSpoolStore> Drop for SnapPullGuard<'_, D, S> {
  fn drop(&mut self) {
    self.inner.snap_pull_active.set(false);
    self.inner.snap_pull_peer.set(None);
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

impl<D: UdpDriver + 'static, S: SnapSpoolStore> NodeInner<D, S> {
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
        if self.snap_pull_peer.get() == Some(*id) {
          self.snap_pull_active.set(false);
          self.snap_pull_peer.set(None);
          if let Some(t) = self.snap_pull_task.borrow_mut().take() {
            t.cancel();
          }
        }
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
        let link = Rc::new(PeerLink::new(id, Rc::clone(&self.total_outbox_bytes_acc)));
        let task = spawn_local(peer_sender_loop(Rc::clone(self), Rc::clone(&link)));
        new_entries.push((id, PeerEntry { link, task }));
      }
      let mut peers = self.peers.borrow_mut();
      for (id, entry) in new_entries {
        peers.entry(id).or_insert(entry);
      }
    }
  }

  pub(super) fn set_peer_addr_checked(&self, peer: NodeId, addr: SocketAddr) -> DriverResult<()> {
    let link = self
      .peers
      .borrow()
      .get(&peer)
      .map(|entry| Rc::clone(&entry.link));
    if let Some(link) = link {
      link.set_addr(addr);
      Ok(())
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
    let mut permit_iter = permits.into_iter();
    let mut immediate_env = Vec::new();
    let mut need_snaps = Vec::new();
    let mut last_waiter = None;
    let mut cfg_changed = false;
    let mut pushed_event = false;
    let has_snap_installed = actions
      .iter()
      .any(|act| matches!(act, Action::SnapshotInstalled(_)));

    for act in actions {
      match act {
        Action::Persist {
          id,
          mode,
          records,
          then,
        } => {
          let job_permit = permit_iter
            .next()
            .or_else(|| self.try_acquire_persist_permit());
          let waiter = PersistWaiter::new(&self.pending_persist_waiters);
          let mut pq = self.persist_queue.borrow_mut();
          if let Some(err) = &pq.failed {
            drop(job_permit);
            waiter.finish(Err(err.clone()));
          } else if self.closed.get() {
            drop(job_permit);
            waiter.finish(Err(DriverErr::Closed));
          } else if let Some(job_permit) = job_permit {
            pq.queue.push_back(PersistJob {
              id,
              mode,
              records,
              then,
              waiter: waiter.clone(),
              permit: job_permit,
            });
            let cur = pq.queue.len() + usize::from(self.persist_in_flight.get());
            drop(pq);
            self.persist_notify.notify_one();
            self.update_stats(|s| {
              if cur > s.peak_pending_persist {
                s.peak_pending_persist = cur;
              }
            });
          } else {
            waiter.finish(Err(DriverErr::InvalidState(
              "missing persist permit".into(),
            )));
          }
          last_waiter = Some(waiter);
        }
        Action::Send(env) => immediate_env.push(env),
        Action::Commit { slot, key, payload } => {
          self
            .events
            .borrow_mut()
            .push_back(ConsensusEvent::Commit(SpiCommittedEntry {
              slot: SpiSlot(slot.0),
              key: SpiValueKey {
                origin: SpiNodeId(key.origin.0),
                incarnation: key.incarnation,
                seq: key.seq,
              },
              payload,
            }));
          pushed_event = true;
        }
        Action::Skip { slot } => {
          self.events.borrow_mut().push_back(ConsensusEvent::Skip {
            slot: SpiSlot(slot.0),
          });
          pushed_event = true;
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
          self
            .events
            .borrow_mut()
            .push_back(ConsensusEvent::Snapshot {
              through: SpiSlot(snap.through_slot.0),
              state_byte: snap.state_byte,
            });
          pushed_event = true;
        }
        Action::ConfigChanged { decided_slot, .. } => {
          cfg_changed = true;
          if !has_snap_installed && let Some(cfg_slot) = decided_slot {
            self
              .events
              .borrow_mut()
              .push_back(ConsensusEvent::ConfigChanged {
                slot: SpiSlot(cfg_slot.0),
              });
            pushed_event = true;
          }
        }
        Action::Dropped { key, slot, reason } => {
          self
            .events
            .borrow_mut()
            .push_back(ConsensusEvent::ProposalDropped {
              key: SpiValueKey {
                origin: SpiNodeId(key.origin.0),
                incarnation: key.incarnation,
                seq: key.seq,
              },
              slot: slot.map(|s| SpiSlot(s.0)),
              reason: map_drop_reason(reason),
            });
          pushed_event = true;
        }
        Action::NeedSnapshot { peer, through } => {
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

    if !self.closed.get() && !self.snap_pull_active.get() && !need_snaps.is_empty() {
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
                  .is_some_and(|e| !e.link.is_removed() && e.link.addr.borrow().is_some())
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

    last_waiter
  }

  fn is_snap_backoff(&self, peer: NodeId, min_slot: Slot, now_ns: u64) -> bool {
    self
      .snap_backoff
      .borrow()
      .get(&peer)
      .is_some_and(|b| b.min_slot == min_slot && now_ns < b.retry_after_ns)
  }

  fn record_snap_failure(&self, peer: NodeId, min_slot: Slot) {
    let Ok(now_ns) = try_now_ns() else {
      self.update_stats(|s| {
        s.snap_pull_err = s.snap_pull_err.saturating_add(1);
      });
      return;
    };
    let clamped = self
      .cfg
      .reconnect_backoff
      .clamp(Duration::from_millis(20), Duration::from_secs(2));
    let base_ns = clamped.as_nanos() as u64;
    let mut map = self.snap_backoff.borrow_mut();
    let entry = map.entry(peer).or_insert(SnapPullBackoff {
      min_slot,
      failures: 0,
      retry_after_ns: 0,
    });
    if entry.min_slot == min_slot {
      entry.failures = entry.failures.saturating_add(1);
    } else {
      entry.min_slot = min_slot;
      entry.failures = 1;
    }
    let shift = entry.failures.saturating_sub(1).min(5);
    let delay_ns = base_ns.saturating_mul(1_u64 << shift).min(2_000_000_000);
    entry.retry_after_ns = now_ns.saturating_add(delay_ns);
  }

  fn start_snap_pull(self: &Rc<Self>, peer: NodeId, min_slot: Slot) {
    let link = self.peers.borrow().get(&peer).map(|e| Rc::clone(&e.link));
    let Some(link) = link else {
      return;
    };
    self.snap_pull_active.set(true);
    self.snap_pull_peer.set(Some(peer));
    let inner = Rc::clone(self);
    let handle = spawn_local(async move {
      let _guard = SnapPullGuard { inner: &inner };
      inner
        .snap_spool
        .drain_pending_unlinks(&inner.snap_spool_cleanup_errs)
        .await;
      if inner.closed.get() || link.is_removed() || inner.is_blocked(peer) {
        return;
      }
      let Some(conn) = ensure_conn(&inner, &link).await else {
        if !inner.closed.get() && !link.is_removed() && !inner.is_blocked(peer) {
          inner.update_stats(|s| {
            s.snap_pull_err = s.snap_pull_err.saturating_add(1);
          });
          inner.record_snap_failure(peer, min_slot);
        }
        return;
      };
      let client = RpcClient::new(conn);
      let snap = match select(
        fetch_snap_stream(
          &client,
          inner.self_id,
          min_slot,
          inner.cfg.snap_stream_cfg(),
          SnapPullCtx {
            budget: &inner.snap_recv_budget,
            spool_store: &inner.snap_spool,
            cleanup_errs: &inner.snap_spool_cleanup_errs,
          },
        ),
        select(inner.wait_shutdown(), link.wait_removed()),
      )
      .await
      {
        Either::Left(Ok(s)) => s,
        Either::Left(Err(_)) => {
          inner.update_stats(|s| {
            s.snap_pull_err = s.snap_pull_err.saturating_add(1);
          });
          inner.record_snap_failure(peer, min_slot);
          return;
        }
        Either::Right(_) => return,
      };
      if inner.closed.get() || link.is_removed() {
        return;
      }
      let Ok(permit) = inner.acquire_persist_permit().await else {
        return;
      };
      let waiter = {
        let step_res = {
          let mut rep = inner.replica.borrow_mut();
          rep.step(Input::InstallSnapshot(snap))
        };
        match step_res {
          Ok(acts) => inner.apply_actions(acts, vec![permit]),
          Err(ConsensusErr::StaleSnapshot { .. }) => {
            let _ = inner.snap_backoff.borrow_mut().remove(&peer);
            return;
          }
          Err(_) => {
            inner.update_stats(|s| {
              s.snap_install_err = s.snap_install_err.saturating_add(1);
            });
            inner.record_snap_failure(peer, min_slot);
            return;
          }
        }
      };
      if let Some(w) = waiter {
        match w.wait().await {
          Ok(()) => {
            let _ = inner.snap_backoff.borrow_mut().remove(&peer);
            inner.update_stats(|s| {
              s.snap_installed = s.snap_installed.saturating_add(1);
            });
          }
          Err(_) => {
            inner.update_stats(|s| {
              s.snap_install_err = s.snap_install_err.saturating_add(1);
            });
            inner.record_snap_failure(peer, min_slot);
          }
        }
      }
    });
    *self.snap_pull_task.borrow_mut() = Some(handle);
  }
}
