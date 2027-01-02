//! Proposal admission, peer endpoint updates, reconfiguration, compaction, and fencing operations on `WitnessNode`.

use std::{net::SocketAddr, pin::pin, rc::Rc};

use anydb_spi_type::{NetClass, NodeEndpointSet, PlaneMask};
use hio_exec::{Deadline, Either, select, timeout_at};
use hio_rpc::RpcConn;
use hio_sync::AbortToken;
use hio_trait::UdpDriver;
use ihash::{HashSet, HashSetExt};
use memento_hash::NodeId;
use quepaxa_io::{Action, ConsensusErr, ReadId, Slot, Snapshot, ValueKey};

use super::{ProposeOutcome, WitnessNode, inner::NodeInner};
use crate::{
  error::{DriverErr, DriverResult},
  spool::SnapSpoolStore,
  store::DurableLog,
};

/// Removes a pending slotless read barrier when its waiter future is dropped early.
struct ReadBarrierGuard<'a, D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static> {
  inner: &'a Rc<NodeInner<D, L, C>>,
  read_id: ReadId,
  armed: bool,
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static>
  ReadBarrierGuard<'_, D, L, C>
{
  fn disarm(&mut self) {
    self.armed = false;
  }
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static> Drop
  for ReadBarrierGuard<'_, D, L, C>
{
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    let Ok(mut rep) = self.inner.replica.try_borrow_mut() else {
      return;
    };
    let (_, act_li) = rep.cancel_read_barrier_with_actions(self.read_id);
    let mut actions = Vec::new();
    for act in act_li {
      if let Some(env) = rep.read_action_envelope(act) {
        actions.push(Action::Send(env));
      }
    }
    drop(rep);
    self.inner.apply_actions(actions, Vec::new());
  }
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static> WitnessNode<D, L, C>
where
  L::Spool: SnapSpoolStore,
{
  /// Updates the ordered candidate endpoints for a known `peer`, failing explicitly when unknown.
  pub fn try_set_peer_endpoints(
    &self,
    peer: NodeId,
    endpoints: NodeEndpointSet,
  ) -> DriverResult<()> {
    self.inner.set_peer_endpoints_checked(peer, endpoints)
  }

  /// Updates the reachable socket address for a known `peer`, failing explicitly when unknown.
  pub fn try_set_peer_addr(&self, peer: NodeId, addr: SocketAddr) -> DriverResult<()> {
    self.try_set_peer_endpoints(peer, control_endpoint_set(addr)?)
  }

  /// Returns the currently connected candidate address for `peer`, if any.
  pub fn peer_active_addr(&self, peer: NodeId) -> Option<SocketAddr> {
    self
      .inner
      .peers
      .borrow()
      .get(&peer)
      .and_then(|e| e.link.active_addr())
  }

  /// Returns the configured candidate endpoint set for `peer`, if any.
  pub fn peer_endpoints(&self, peer: NodeId) -> Option<NodeEndpointSet> {
    self
      .inner
      .peers
      .borrow()
      .get(&peer)
      .and_then(|e| e.link.endpoint_set())
  }

  /// Opens catch-up communication for a non-voting candidate with ordered `endpoints`.
  pub fn add_candidate_endpoints(
    &self,
    peer: NodeId,
    endpoints: NodeEndpointSet,
  ) -> DriverResult<()> {
    if self.inner.closed.get() {
      return Err(DriverErr::Closed);
    }
    validate_candidate_endpoints(self.inner.self_id, &[peer], &[peer], &[(peer, &endpoints)])?;
    let acts = self.inner.replica.borrow_mut().add_learner(peer)?;
    self.inner.sync_peers();
    self.inner.set_peer_endpoints_checked(peer, endpoints)?;
    let _ = self.inner.apply_actions(acts, Vec::new());
    self.inner.wake_tick();
    Ok(())
  }

  /// Opens catch-up communication for a non-voting candidate at `addr`.
  pub fn add_candidate(&self, peer: NodeId, addr: SocketAddr) -> DriverResult<()> {
    self.add_candidate_endpoints(peer, control_endpoint_set(addr)?)
  }

  /// Removes a non-voting catch-up candidate and tears down its sender task and queue.
  pub fn remove_candidate(&self, peer: NodeId) -> DriverResult<()> {
    if self.inner.closed.get() {
      return Err(DriverErr::Closed);
    }
    self.inner.replica.borrow_mut().remove_learner(peer)?;
    self.inner.sync_peers();
    self.inner.wake_tick();
    Ok(())
  }

  /// Initiates a catch-up-gated reconfiguration to `target_voters` with ordered candidate endpoints.
  pub async fn begin_reconfig_endpoints(
    &self,
    target_voters: Vec<NodeId>,
    candidate_endpoints: Vec<(NodeId, NodeEndpointSet)>,
  ) -> DriverResult<()> {
    if self.inner.closed.get() {
      return Err(DriverErr::Closed);
    }
    {
      let comm_peers = self.inner.replica.borrow().comm_peer_li();
      let refs: Vec<(NodeId, &NodeEndpointSet)> = candidate_endpoints
        .iter()
        .map(|(id, ep)| (*id, ep))
        .collect();
      validate_candidate_endpoints(self.inner.self_id, &target_voters, &comm_peers, &refs)?;
    }
    let permit = self.inner.acquire_persist_permit().await?;
    let waiter = {
      let acts = self
        .inner
        .replica
        .borrow_mut()
        .begin_reconfig(target_voters)?;
      self.inner.sync_peers();
      for (id, ep_set) in candidate_endpoints {
        self.inner.set_peer_endpoints_checked(id, ep_set)?;
      }
      self.inner.wake_tick();
      self.inner.apply_actions(acts, vec![permit])
    };
    if let Some(w) = waiter {
      w.wait().await?;
    }
    Ok(())
  }

  /// Initiates a catch-up-gated reconfiguration to `target_voters` with automatic finalization.
  pub async fn begin_reconfig(
    &self,
    target_voters: Vec<NodeId>,
    candidate_addrs: Vec<(NodeId, SocketAddr)>,
  ) -> DriverResult<()> {
    let candidate_endpoints = candidate_addrs
      .into_iter()
      .map(|(id, addr)| control_endpoint_set(addr).map(|ep| (id, ep)))
      .collect::<DriverResult<Vec<_>>>()?;
    self
      .begin_reconfig_endpoints(target_voters, candidate_endpoints)
      .await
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
      self.inner.wake_tick();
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
      self.inner.wake_tick();
      self.inner.apply_actions(acts, vec![permit])
    };
    if let Some(w) = waiter {
      w.wait().await?;
    }
    Ok(())
  }

  /// Test-only hook that blocks or unblocks traffic to/from `peer` to model network partitions.
  #[cfg(feature = "test-hooks")]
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
      self.inner.wake_tick();
    }
  }

  /// Test-only hook that delivers a synthetic snapshot need through the normal action gate.
  #[cfg(feature = "test-hooks")]
  pub fn trigger_snap_need(&self, peer: NodeId, through: Slot) {
    if self.inner.closed.get() {
      return;
    }
    let _ = self
      .inner
      .apply_actions(vec![Action::NeedSnapshot { peer, through }], Vec::new());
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
      let (key, acts) = match rep.propose(payload) {
        Ok(value) => value,
        Err(err) => {
          drop(rep);
          self.inner.wake_tick();
          return Err(err.into());
        }
      };
      drop(rep);
      let waiter = self.inner.apply_actions(acts, vec![permit]);
      (slot_hint, key, waiter)
    };
    self.inner.wake_tick();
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
    if let Some(err) = self.inner.persist_queue.borrow().failed.clone() {
      return Err(err);
    }
    self.inner.replica.borrow().validate_compact_slot(slot)?;
    let barrier = self.inner.enter_persist_barrier();
    let Some(permit) = self
      .inner
      .acquire_drained_persist_permit_at(deadline, || {
        self
          .inner
          .replica
          .borrow()
          .validate_compact_slot(slot)
          .map_err(DriverErr::from)
      })
      .await?
    else {
      return Ok(None);
    };
    let (snap, action) = self
      .inner
      .replica
      .borrow_mut()
      .compact_through(slot, state_byte)?;
    let waiter = self.inner.apply_actions(vec![action], vec![permit]);
    drop(barrier);
    self.inner.wake_tick();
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
    self.inner.step_tick_once()
  }

  async fn ensure_read_incarnation_persisted(
    &self,
    deadline: Deadline,
    stop_tok: &AbortToken,
  ) -> DriverResult<()> {
    if !self
      .inner
      .replica
      .borrow()
      .needs_startup_incarnation_persist()
    {
      return Ok(());
    }
    let acquire = async {
      let mut acq = pin!(self.inner.acquire_persist_permit());
      let mut stop = pin!(stop_tok.aborted());
      match select(acq.as_mut(), stop.as_mut()).await {
        Either::Left(res) => res,
        Either::Right(()) => Err(DriverErr::Consensus(ConsensusErr::Fenced)),
      }
    };
    let permit = match timeout_at(deadline, acquire).await {
      Ok(res) => res?,
      Err(_) => return Err(DriverErr::NoQuorum),
    };
    let actions = self
      .inner
      .replica
      .borrow_mut()
      .startup_incarnation_actions();
    if actions.is_empty() {
      return Ok(());
    }
    let waiter = self.inner.apply_actions(actions, vec![permit]);
    if let Some(w) = waiter {
      let wait = async {
        let mut stop = pin!(stop_tok.aborted());
        match select(stop.as_mut(), w.wait()).await {
          Either::Left(()) => Err(DriverErr::Consensus(ConsensusErr::Fenced)),
          Either::Right(res) => res,
        }
      };
      match timeout_at(deadline, wait).await {
        Ok(res) => res?,
        Err(_) => return Err(DriverErr::NoQuorum),
      }
    }
    Ok(())
  }

  /// Executes a slotless quorum linearizable read barrier without allocating a WAL slot.
  ///
  /// Probes every active voter peer with [`quepaxa_io::ReadReq`] and waits until both a
  /// quorum has replied and the local durable frontier caught up to the observed high-water
  /// mark. Fails with [`DriverErr::NoQuorum`] on deadline expiry and with a fenced consensus
  /// error when `stop_tok` aborts or the replica is fenced.
  pub async fn read_barrier(
    &self,
    deadline: Deadline,
    stop_tok: &AbortToken,
  ) -> DriverResult<Slot> {
    if self.inner.closed.get() {
      return Err(DriverErr::Closed);
    }
    self
      .ensure_read_incarnation_persisted(deadline, stop_tok)
      .await?;
    let (read_id, actions) = {
      let mut rep = self.inner.replica.borrow_mut();
      let (read_id, act_li) = rep.begin_read_barrier()?;
      let mut actions = Vec::new();
      for act in act_li {
        if let Some(env) = rep.read_action_envelope(act) {
          actions.push(Action::Send(env));
        }
      }
      (read_id, actions)
    };
    self.inner.apply_actions(actions, Vec::new());
    self.inner.wake_tick();
    let mut guard = ReadBarrierGuard {
      inner: &self.inner,
      read_id,
      armed: true,
    };
    let immediate = self
      .inner
      .replica
      .borrow_mut()
      .take_read_barrier_result(read_id);
    if let Some(res) = immediate {
      if res.is_ok() {
        guard.disarm();
      }
      return Ok(res?);
    }
    let wait = async {
      loop {
        if stop_tok.is_aborted() {
          return Err(DriverErr::Consensus(ConsensusErr::Fenced));
        }
        if self.inner.closed.get() {
          return Err(DriverErr::Closed);
        }
        let (pending, fenced) = {
          let mut rep = self.inner.replica.borrow_mut();
          let pending = rep.take_read_barrier_result(read_id);
          let fenced = pending.is_none() && rep.is_fenced();
          (pending, fenced)
        };
        if let Some(res) = pending {
          if res.is_ok() {
            guard.disarm();
          }
          return Ok(res?);
        }
        if fenced {
          return Err(DriverErr::Consensus(ConsensusErr::Fenced));
        }
        let mut fut = pin!(self.inner.read_barrier_wake.notified());
        fut.as_mut().enable();
        let enabled = self
          .inner
          .replica
          .borrow_mut()
          .take_read_barrier_result(read_id);
        if let Some(res) = enabled {
          if res.is_ok() {
            guard.disarm();
          }
          return Ok(res?);
        }
        match select(stop_tok.aborted(), fut).await {
          Either::Left(()) => return Err(DriverErr::Consensus(ConsensusErr::Fenced)),
          Either::Right(()) => {}
        }
      }
    };
    let outcome = timeout_at(deadline, wait).await;
    match outcome {
      Ok(res) => {
        if res.is_ok() {
          guard.disarm();
        }
        res
      }
      Err(_) => Err(DriverErr::NoQuorum),
    }
  }

  /// Returns the count of pending slotless read barriers on this witness replica.
  #[must_use]
  pub fn pending_read_barrier_count(&self) -> usize {
    self.inner.replica.borrow().pending_read_barrier_count()
  }

  /// Permanently fences this witness node, clears superseded queued events, emits
  /// `ProposalDropped` for unfinished proposals, and wakes all waiters.
  pub fn fence(&self) {
    self
      .inner
      .fence_and_notify(DriverErr::Consensus(ConsensusErr::Fenced));
  }
}

fn validate_candidate_endpoints(
  self_id: NodeId,
  target_voters: &[NodeId],
  comm_peers: &[NodeId],
  candidate_endpoints: &[(NodeId, &NodeEndpointSet)],
) -> DriverResult<()> {
  let mut seen = HashSet::with_capacity(candidate_endpoints.len());
  for &(id, ep_set) in candidate_endpoints {
    ensure_control_endpoint(ep_set)?;
    if id == self_id || (!target_voters.contains(&id) && !comm_peers.contains(&id)) {
      return Err(DriverErr::Consensus(ConsensusErr::NotMember(id)));
    }
    if !seen.insert(id) {
      return Err(DriverErr::InvalidState(
        "duplicate candidate endpoint entry".into(),
      ));
    }
  }
  Ok(())
}

fn ensure_control_endpoint(set: &NodeEndpointSet) -> DriverResult<()> {
  set
    .validate()
    .map_err(|err| DriverErr::InvalidState(err.to_string().into()))?;
  if set.for_plane(PlaneMask::CONTROL).next().is_none() {
    return Err(DriverErr::InvalidState(
      "peer endpoint set contains no CONTROL endpoint".into(),
    ));
  }
  Ok(())
}

fn control_endpoint_set(addr: SocketAddr) -> DriverResult<NodeEndpointSet> {
  NodeEndpointSet::from_addr(addr, NetClass::Private, PlaneMask::CONTROL)
    .map_err(|err| DriverErr::InvalidState(err.to_string().into()))
}
