//! Authoritative core-0 lease/topo event host and `SVC_LEASE` executor over [`WitnessNode`].

use core::{cell::RefCell, task::Waker, time::Duration};
use std::{collections::VecDeque, rc::Rc};

use anydb_spi_cluster::{
  ConsensusEvent, DriverErr as SpiDriverErr, DriverResult as SpiDriverResult, DropReason,
  LeaseGrant, Slot as SpiSlot, ValueKey as SpiValueKey,
};
use anydb_spi_type::{Epoch, NodeId as SpiNodeId, ShardId};
use hio_exec::{Either, select, spawn_local, timeout, try_now_ns, yield_now};
use hio_quic_plain::PlainConn;
use hio_rpc::{RpcConn, RpcResult, decode_msg};
use hio_sync::{AbortToken, Notify};
use hio_trait::UdpDriver;
use ihash::{HashMap, HashMapExt};
use quepaxa_io::Slot;

use super::{
  LeaseCmd, LeaseStateMachine, decode_cmd,
  propose::{BarrierState, DrainStatus, acquire_read_barrier, grant_or_err, propose_cmd_and_wait},
  rpc::{
    LeaseBeginHandoffReq, LeasePublishReq, LeaseRenewReq, LeaseRevokeReq, LeaseRpcResp,
    LeaseVerifyReq, LeaseViewReq, M_LEASE_BEGIN_HANDOFF, M_LEASE_PUBLISH, M_LEASE_RENEW,
    M_LEASE_REVOKE, M_LEASE_VERIFY, M_LEASE_VIEW, WireLeaseErr,
  },
};
use crate::{net::WitnessNode, store::DurableLog};

/// Multiplexed consensus proposal tag for lease commands.
pub const TAG_LEASE: u8 = 0x01;
/// Multiplexed consensus proposal tag for topology commands.
pub const TAG_TOPO: u8 = 0x02;

pub(super) const LEASE_PROPOSE_TIMEOUT: Duration = Duration::from_secs(3);
pub(super) const MAX_IN_FLIGHT_PROPOSE: usize = 4096;
const MAX_EARLY_OUTCOMES: usize = 256;
const COMPACT_SLOT_STRIDE: u64 = 64;
const COMPACT_TIMEOUT: Duration = Duration::from_secs(3);

/// Typed `icode` joint snapshot container unifying lease and topology state machines.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireJointSnapshot<B = Vec<u8>> {
  /// Encoded lease state machine snapshot payload.
  pub lease_bytes: B,
  /// Encoded witness topology snapshot payload.
  pub topo_bytes: B,
}

/// Lease operations routed from `SVC_LEASE` RPC or local cores to core 0's [`LeaseStateMachine`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WitnessLeaseOp {
  /// Begins fencing handoff for `(shard, owner)`.
  BeginHandoff {
    /// Target shard identifier.
    shard: u64,
    /// Candidate owner node identifier.
    owner: u64,
  },
  /// Publishes a previously fenced handoff.
  Publish {
    /// Target shard identifier.
    shard: u64,
    /// Owner node identifier.
    owner: u64,
    /// Reserved epoch.
    epoch: u64,
    /// Lease duration in milliseconds.
    ttl_ms: u64,
  },
  /// Renews an active lease.
  Renew {
    /// Target shard identifier.
    shard: u64,
    /// Owner node identifier.
    owner: u64,
    /// Active epoch.
    epoch: u64,
    /// Prior sequence number.
    prev_gen: u64,
    /// Lease duration in milliseconds.
    ttl_ms: u64,
  },
  /// Revokes an active lease.
  Revoke {
    /// Target shard identifier.
    shard: u64,
    /// Owner node identifier.
    owner: u64,
    /// Active epoch.
    epoch: u64,
    /// Expected sequence number.
    seq: u64,
  },
  /// Verifies exact serviceable state after a consensus barrier.
  Verify {
    /// Target shard identifier.
    shard: u64,
    /// Expected owner node identifier.
    owner: u64,
    /// Expected epoch.
    epoch: u64,
    /// Expected sequence number.
    expected_gen: u64,
  },
  /// Reads the authoritative shard view (optionally with a consensus barrier).
  View {
    /// Target shard identifier.
    shard: u64,
    /// Whether to execute a consensus barrier first.
    sync: bool,
  },
}

impl WitnessLeaseOp {
  fn into_cmd(self, sm: &LeaseStateMachine, now: u64) -> LeaseCmd {
    use LeaseCmd as C;
    match self {
      Self::BeginHandoff { shard, owner } => {
        let (expected_epoch, expected_gen, elapsed_ms) =
          sm.begin_handoff_args(ShardId(shard), SpiNodeId(owner), now);
        C::BeginHandoff {
          shard,
          owner,
          expected_epoch,
          expected_gen,
          elapsed_ms,
        }
      }
      Self::Publish {
        shard,
        owner,
        epoch,
        ttl_ms,
      } => C::Publish {
        shard,
        owner,
        epoch,
        ttl_ms,
      },
      Self::Renew {
        shard,
        owner,
        epoch,
        prev_gen,
        ttl_ms,
      } => C::Renew {
        shard,
        owner,
        epoch,
        prev_gen,
        ttl_ms,
      },
      Self::Revoke {
        shard,
        owner,
        epoch,
        seq,
      } => C::Revoke {
        shard,
        owner,
        epoch,
        seq,
      },
      Self::View { .. } | Self::Verify { .. } => C::Barrier,
    }
  }
}

/// Decodes a [`WitnessLeaseOp`] from an `SVC_LEASE` method and payload.
pub fn decode_lease_op(method_id: u32, payload: &[u8]) -> RpcResult<Option<WitnessLeaseOp>> {
  use WitnessLeaseOp as O;
  let op = match method_id {
    M_LEASE_BEGIN_HANDOFF => {
      let r: LeaseBeginHandoffReq = decode_msg(payload)?;
      O::BeginHandoff {
        shard: r.shard,
        owner: r.owner,
      }
    }
    M_LEASE_PUBLISH => {
      let r: LeasePublishReq = decode_msg(payload)?;
      O::Publish {
        shard: r.shard,
        owner: r.owner,
        epoch: r.epoch,
        ttl_ms: r.ttl_ms,
      }
    }
    M_LEASE_RENEW => {
      let r: LeaseRenewReq = decode_msg(payload)?;
      O::Renew {
        shard: r.shard,
        owner: r.owner,
        epoch: r.epoch,
        prev_gen: r.prev_gen,
        ttl_ms: r.ttl_ms,
      }
    }
    M_LEASE_REVOKE => {
      let r: LeaseRevokeReq = decode_msg(payload)?;
      O::Revoke {
        shard: r.shard,
        owner: r.owner,
        epoch: r.epoch,
        seq: r.seq,
      }
    }
    M_LEASE_VERIFY => {
      let r: LeaseVerifyReq = decode_msg(payload)?;
      O::Verify {
        shard: r.shard,
        owner: r.owner,
        epoch: r.epoch,
        expected_gen: r.expected_gen,
      }
    }
    M_LEASE_VIEW => {
      let r: LeaseViewReq = decode_msg(payload)?;
      O::View {
        shard: r.shard,
        sync: r.sync,
      }
    }
    _ => return Ok(None),
  };
  Ok(Some(op))
}

/// Sink receiving topology-tagged consensus events stripped of the multiplexing header.
pub trait WitnessTopoSink {
  /// Delivers a topology snapshot image extracted from the joint snapshot container.
  fn on_snapshot(&self, through: SpiSlot, state_byte: Vec<u8>) -> SpiDriverResult<()>;
  /// Delivers a committed configuration change slot.
  fn on_config_changed(&self, slot: SpiSlot);
  /// Delivers a stripped topology command with the lease state at exactly this slot.
  fn on_commit(
    &self,
    slot: SpiSlot,
    payload: &[u8],
    leases: &LeaseStateMachine,
  ) -> SpiDriverResult<()>;
  /// Delivers latest witness committed frontier and fencing state.
  fn on_state(&self, committed_slot: Option<SpiSlot>, fenced: bool);
  /// Delivers a dropped `TAG_TOPO` proposal key and reason for immediate rejection.
  fn on_proposal_dropped(&self, key: SpiValueKey, reason: DropReason);
  /// Returns deterministic node identifiers currently marked `Down` in committed topology.
  fn down_member_ids(&self) -> Vec<u64> {
    Vec::new()
  }
  /// Returns deterministic `(shard, owner, max_retired_epoch)` entries rejected on renewal.
  fn retired_lease_grants(&self) -> Vec<(u64, u64, u64)> {
    Vec::new()
  }
}

/// Outcome stored for a completed local lease proposal ticket.
pub type TicketOutcome = Result<SpiDriverResult<Option<LeaseGrant>>, DropReason>;
pub(super) type HostRef<D, L, S, C = PlainConn<D>> = Rc<RefCell<WitnessLeaseHost<D, L, S, C>>>;

pub(super) struct TicketSlot {
  pub(super) outcome: Option<TicketOutcome>,
  pub(super) waker: Option<Waker>,
}

/// Bounded O(1)-lookup FIFO ring caching committed ticket outcomes that arrive
/// before the local proposer inserts its wait slot.
#[derive(Default)]
pub struct EarlyOutcomeRing {
  map: HashMap<SpiValueKey, (TicketOutcome, u64)>,
  order: VecDeque<(SpiValueKey, u64)>,
  next_seq: u64,
}

impl EarlyOutcomeRing {
  pub(super) fn clear(&mut self) {
    self.map.clear();
    self.order.clear();
    self.next_seq = 0;
  }

  /// Removes and returns the outcome cached for `key`, if any.
  pub fn take(&mut self, key: SpiValueKey) -> Option<TicketOutcome> {
    self.map.remove(&key).map(|(outcome, _)| outcome)
  }

  /// Inserts `outcome` for `key` while keeping the ring bounded by `cap`.
  pub fn insert(&mut self, key: SpiValueKey, outcome: TicketOutcome, cap: usize) {
    if let Some((prev, _)) = self.map.get_mut(&key) {
      *prev = outcome;
      return;
    }
    if cap == 0 {
      return;
    }
    while self.map.len() >= cap {
      let Some((oldest, seq)) = self.order.pop_front() else {
        break;
      };
      if self
        .map
        .get(&oldest)
        .is_some_and(|(_, current_seq)| *current_seq == seq)
      {
        self.map.remove(&oldest);
      }
    }
    if self.order.len() >= cap.saturating_mul(2) {
      self.order.retain(|(key, seq)| {
        self
          .map
          .get(key)
          .is_some_and(|(_, current_seq)| current_seq == seq)
      });
    }
    let seq = self.next_seq;
    self.next_seq = self.next_seq.wrapping_add(1);
    self.map.insert(key, (outcome, seq));
    self.order.push_back((key, seq));
  }

  /// Returns the number of cached outcomes currently retained.
  #[must_use]
  pub fn len(&self) -> usize {
    self.map.len()
  }

  /// Returns `true` when no outcomes are cached.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.map.is_empty()
  }

  /// Returns the number of queued insertion-order entries.
  #[must_use]
  pub fn order_len(&self) -> usize {
    self.order.len()
  }
}

/// Single-core authoritative lease host driving [`LeaseStateMachine`] from [`WitnessNode`] events.
pub struct WitnessLeaseHost<
  D: UdpDriver + 'static,
  L: DurableLog + 'static,
  S: WitnessTopoSink,
  C: RpcConn + 'static = PlainConn<D>,
> {
  self_id: SpiNodeId,
  pub(super) witness: Rc<WitnessNode<D, L, C>>,
  pub(super) lease_sm: LeaseStateMachine,
  origin_ns: Option<u64>,
  pub(super) ticket_li: HashMap<SpiValueKey, TicketSlot>,
  pub(super) early_outcomes: EarlyOutcomeRing,
  pub(super) in_flight_propose: usize,
  pub(super) corrupt_err: Option<SpiDriverErr>,
  topo_sink: S,
  last_compacted_slot: Option<u64>,
  compacting: bool,
  seen_topo_commit: bool,
  pub(super) draining_async: bool,
  pub(super) drain_done: Rc<Notify>,
  pub(super) barrier: BarrierState,
}

impl<
  D: UdpDriver + 'static,
  L: DurableLog + 'static,
  S: WitnessTopoSink + 'static,
  C: RpcConn + 'static,
> WitnessLeaseHost<D, L, S, C>
{
  /// Creates a host wrapping `witness` and delivering topology events to `topo_sink`.
  pub fn new(witness: Rc<WitnessNode<D, L, C>>, topo_sink: S) -> Self {
    Self {
      self_id: SpiNodeId(witness.self_id().0),
      witness,
      lease_sm: LeaseStateMachine::new(),
      origin_ns: None,
      ticket_li: HashMap::new(),
      early_outcomes: EarlyOutcomeRing::default(),
      in_flight_propose: 0,
      corrupt_err: None,
      topo_sink,
      last_compacted_slot: None,
      compacting: false,
      seen_topo_commit: false,
      draining_async: false,
      drain_done: Rc::new(Notify::new()),
      barrier: BarrierState::default(),
    }
  }

  /// Returns `(slotless_barriers, wal_slot_barriers)` recorded by this host.
  #[must_use]
  pub const fn read_barrier_stats(&self) -> (u64, u64) {
    (self.barrier.slotless_cnt, self.barrier.slot_cnt)
  }

  pub(super) fn take_early_outcome(&mut self, key: SpiValueKey) -> Option<TicketOutcome> {
    self.early_outcomes.take(key)
  }

  pub(super) fn now_ms(&mut self) -> SpiDriverResult<u64> {
    let ns = try_now_ns()
      .map_err(|_| SpiDriverErr::Internal("active hio executor clock required".into()))?;
    let origin = *self.origin_ns.get_or_insert(ns);
    Ok(ns.saturating_sub(origin) / 1_000_000)
  }

  fn record_outcome(
    &mut self,
    key: SpiValueKey,
    outcome: TicketOutcome,
    wake_li: &mut Vec<Waker>,
  ) -> bool {
    if let Some(slot) = self.ticket_li.get_mut(&key) {
      slot.outcome = Some(outcome);
      if let Some(w) = slot.waker.take() {
        wake_li.push(w);
      }
      return true;
    }
    if key.origin == self.self_id && self.in_flight_propose > 0 {
      let cap = self.in_flight_propose.saturating_add(MAX_EARLY_OUTCOMES);
      self.early_outcomes.insert(key, outcome, cap);
    }
    false
  }

  fn sync_member_liveness(&mut self, reset_retired: bool) {
    let down = self.topo_sink.down_member_ids();
    let retired = self.topo_sink.retired_lease_grants();
    self
      .lease_sm
      .sync_member_liveness(down, retired, reset_retired);
  }

  fn apply_lease_bytes(
    &mut self,
    slot: SpiSlot,
    key: SpiValueKey,
    raw: &[u8],
    now_ms: u64,
    wake_li: &mut Vec<Waker>,
  ) -> Result<(), SpiDriverErr> {
    let cmd = decode_cmd(raw)?;
    let biz_res = self.lease_sm.apply_cmd(slot, cmd, now_ms)?;
    self.record_outcome(key, Ok(biz_res), wake_li);
    Ok(())
  }

  pub(super) fn apply_drained_events(&mut self, event_li: Vec<ConsensusEvent>, now: u64) {
    if self.corrupt_err.is_some() || self.witness.is_fenced() || event_li.is_empty() {
      return;
    }
    let mut wake_li: Vec<Waker> = Vec::new();
    let mut fatal_err: Option<SpiDriverErr> = None;
    for ev in event_li {
      match ev {
        ConsensusEvent::Snapshot {
          through,
          state_byte,
        } => {
          let joint: WireJointSnapshot = match icode::decode(&state_byte) {
            Ok(j) => j,
            Err(_) => {
              fatal_err = Some(SpiDriverErr::TornLog { offset: 0 });
              break;
            }
          };
          if let Err(err) = self
            .lease_sm
            .apply_snapshot(through, &joint.lease_bytes, now)
          {
            fatal_err = Some(err);
            break;
          }
          if let Err(err) = self.topo_sink.on_snapshot(through, joint.topo_bytes) {
            fatal_err = Some(err);
            break;
          }
          self.sync_member_liveness(true);
          self.last_compacted_slot = Some(
            self
              .last_compacted_slot
              .map_or(through.0, |p| p.max(through.0)),
          );
        }
        ConsensusEvent::ConfigChanged { slot } => {
          if let Err(err) = self.lease_sm.apply_config_slot(slot) {
            fatal_err = Some(err);
            break;
          }
          self.topo_sink.on_config_changed(slot);
        }
        ConsensusEvent::Skip { slot } => {
          if let Err(err) = self.lease_sm.apply_skip_slot(slot) {
            fatal_err = Some(err);
            break;
          }
        }
        ConsensusEvent::Commit(entry) => {
          let key = SpiValueKey {
            origin: entry.key.origin,
            incarnation: entry.key.incarnation,
            seq: entry.key.seq,
          };
          match entry.payload.first().copied() {
            Some(TAG_LEASE) => {
              if let Err(err) =
                self.apply_lease_bytes(entry.slot, key, &entry.payload[1..], now, &mut wake_li)
              {
                fatal_err = Some(err);
                break;
              }
            }
            Some(TAG_TOPO) => {
              if let Err(err) = self.lease_sm.apply_skip_slot(entry.slot) {
                fatal_err = Some(err);
                break;
              }
              if let Err(err) =
                self
                  .topo_sink
                  .on_commit(entry.slot, &entry.payload[1..], &self.lease_sm)
              {
                fatal_err = Some(err);
                break;
              }
              self.sync_member_liveness(false);
              self.seen_topo_commit = true;
            }
            _ => {
              fatal_err = Some(SpiDriverErr::TornLog { offset: 0 });
              break;
            }
          }
        }
        ConsensusEvent::ProposalDropped { key, reason, .. } => {
          if !self.record_outcome(key, Err(reason), &mut wake_li) {
            self.topo_sink.on_proposal_dropped(key, reason);
          }
        }
      }
    }
    if let Some(err) = fatal_err {
      self.latch_drain_error(err);
      for w in wake_li {
        w.wake();
      }
      return;
    }
    let fenced = self.witness.is_fenced();
    let committed_slot = if fenced {
      None
    } else {
      self.witness.committed_slot().map(|s| SpiSlot(s.0))
    };
    self.topo_sink.on_state(committed_slot, fenced);
    for w in wake_li {
      w.wake();
    }
  }

  pub(super) fn latch_drain_error(&mut self, err: SpiDriverErr) {
    if self.corrupt_err.is_none() {
      self.corrupt_err = Some(err);
    }
    // Fence the underlying witness immediately so it stops voting and clears queued payloads.
    self.witness.fence();
    self.topo_sink.on_state(None, true);
    let mut wake_li = Vec::new();
    for slot in self.ticket_li.values_mut() {
      if let Some(w) = slot.waker.take() {
        wake_li.push(w);
      }
    }
    for w in wake_li {
      w.wake();
    }
  }

  /// Drains queued consensus events synchronously, latching an explicit error if
  /// an external snapshot requires asynchronous streaming drain.
  pub fn drain_events(&mut self) {
    if self.corrupt_err.is_some() || self.witness.is_fenced() || self.witness.is_drain_in_flight() {
      return;
    }
    let Ok(now) = self.now_ms() else {
      // Check clock before dequeuing so transient failures never drop committed events.
      return;
    };
    match self.witness.try_drain_events() {
      Ok(event_li) => self.apply_drained_events(event_li, now),
      Err(err) => self.latch_drain_error(SpiDriverErr::from(err)),
    }
  }

  /// Builds a [`LeaseRpcResp::View`] response from current local state.
  pub fn view_resp(&self, shard: ShardId) -> LeaseRpcResp {
    if let Some(err) = &self.corrupt_err {
      return LeaseRpcResp::Err(WireLeaseErr::from(err));
    }
    if self.witness.is_fenced() {
      return LeaseRpcResp::Err(WireLeaseErr::from(&SpiDriverErr::Fenced));
    }
    LeaseRpcResp::View(self.lease_sm.wire_view(shard))
  }

  fn compact_target_slot(&self, has_topo_snap: bool) -> Option<SpiSlot> {
    if self.corrupt_err.is_some()
      || self.witness.is_fenced()
      || (self.seen_topo_commit && !has_topo_snap)
    {
      return None;
    }
    let cur_slot = self.lease_sm.last_slot?;
    let uncompacted = self
      .last_compacted_slot
      .map_or(cur_slot.0.saturating_add(1), |prev| {
        cur_slot.0.saturating_sub(prev)
      });
    (uncompacted >= COMPACT_SLOT_STRIDE).then_some(cur_slot)
  }

  /// Spawns log compaction when enough uncompacted slots have accumulated.
  pub fn maybe_compact<F>(
    host: &Rc<RefCell<Self>>,
    stop_tok: &AbortToken,
    has_topo_snap: bool,
    get_topo_snap: F,
  ) where
    F: Fn() -> Vec<u8> + 'static,
  {
    let witness = {
      let mut h = host.borrow_mut();
      if h.compacting || h.compact_target_slot(has_topo_snap).is_none() {
        return;
      }
      h.compacting = true;
      Rc::clone(&h.witness)
    };
    let h_ref = Rc::clone(host);
    let stop = stop_tok.clone();
    drop(spawn_local(async move {
      struct CompactGuard<
        D: UdpDriver + 'static,
        L: DurableLog + 'static,
        S: WitnessTopoSink + 'static,
        C: RpcConn + 'static,
      >(HostRef<D, L, S, C>);
      impl<
        D: UdpDriver + 'static,
        L: DurableLog + 'static,
        S: WitnessTopoSink + 'static,
        C: RpcConn + 'static,
      > Drop for CompactGuard<D, L, S, C>
      {
        fn drop(&mut self) {
          self.0.borrow_mut().compacting = false;
        }
      }
      let _guard = CompactGuard(Rc::clone(&h_ref));
      yield_now().await;
      Self::drain_events_async(&h_ref).await;
      let (through, joint_snap) = {
        let mut h = h_ref.borrow_mut();
        let Some(through) = h.compact_target_slot(has_topo_snap) else {
          return;
        };
        if h.last_compacted_slot.is_some_and(|prev| through.0 <= prev) {
          return;
        }
        let lease_bytes = match h.lease_sm.try_export_snapshot() {
          Ok(b) => b,
          Err(err) => {
            h.latch_drain_error(err);
            return;
          }
        };
        let topo_bytes = get_topo_snap();
        let packed = icode::encode(&WireJointSnapshot {
          lease_bytes: lease_bytes.as_slice(),
          topo_bytes: topo_bytes.as_slice(),
        });
        (through, packed)
      };
      let comp_fut = timeout(
        COMPACT_TIMEOUT,
        witness.compact_through(Slot(through.0), joint_snap),
      );
      if matches!(
        select(stop.aborted(), comp_fut).await,
        Either::Right(Ok(Ok(_)))
      ) {
        let mut h = h_ref.borrow_mut();
        h.last_compacted_slot = Some(
          h.last_compacted_slot
            .map_or(through.0, |p| p.max(through.0)),
        );
      }
    }));
  }

  /// Executes one [`WitnessLeaseOp`] against `host`.
  pub async fn execute_op(
    host: &Rc<RefCell<Self>>,
    op: WitnessLeaseOp,
    stop_tok: &AbortToken,
  ) -> LeaseRpcResp {
    match op {
      WitnessLeaseOp::View { shard, sync } => {
        if sync && let Err(err) = acquire_read_barrier(host, stop_tok).await {
          return LeaseRpcResp::Err(err);
        }
        match Self::drain_events_async_checked(host).await {
          DrainStatus::Ready => {}
          DrainStatus::Transient(err) | DrainStatus::Latched(err) => {
            return LeaseRpcResp::Err(err);
          }
        }
        host.borrow().view_resp(ShardId(shard))
      }
      WitnessLeaseOp::Verify {
        shard,
        owner,
        epoch,
        expected_gen,
      } => {
        if let Err(err) = acquire_read_barrier(host, stop_tok).await {
          return LeaseRpcResp::Err(err);
        }
        match Self::drain_events_async_checked(host).await {
          DrainStatus::Ready => {}
          DrainStatus::Transient(err) | DrainStatus::Latched(err) => {
            return LeaseRpcResp::Err(err);
          }
        }
        let h = host.borrow();
        if let Some(err) = &h.corrupt_err {
          return LeaseRpcResp::Err(WireLeaseErr::from(err));
        }
        if h.witness.is_fenced() {
          return LeaseRpcResp::Err(WireLeaseErr::Fenced);
        }
        h.lease_sm
          .validate_serviceable_exact(ShardId(shard), SpiNodeId(owner), Epoch(epoch), expected_gen)
          .map_or_else(
            |e| LeaseRpcResp::Err(WireLeaseErr::from(&e)),
            |()| LeaseRpcResp::Unit,
          )
      }
      other => {
        let renew = match other {
          WitnessLeaseOp::Renew {
            shard,
            owner,
            epoch,
            ..
          } => Some((ShardId(shard), SpiNodeId(owner), Epoch(epoch))),
          _ => None,
        };
        let res = propose_cmd_and_wait(
          host,
          move |sm, now| other.into_cmd(sm, now),
          renew,
          stop_tok,
        )
        .await;
        match other {
          WitnessLeaseOp::BeginHandoff { .. } => grant_or_err(res, 0, 0),
          WitnessLeaseOp::Publish { ttl_ms, .. } => grant_or_err(res, 1, ttl_ms),
          WitnessLeaseOp::Renew {
            prev_gen, ttl_ms, ..
          } => grant_or_err(res, prev_gen + 1, ttl_ms),
          WitnessLeaseOp::Revoke { .. } => res.map_or_else(
            |e| LeaseRpcResp::Err(WireLeaseErr::from(&e)),
            |_| LeaseRpcResp::Unit,
          ),
          WitnessLeaseOp::View { .. } | WitnessLeaseOp::Verify { .. } => LeaseRpcResp::Unit,
        }
      }
    }
  }
}
