//! Authoritative core-0 lease/topo event host and `SVC_LEASE` executor over [`WitnessNode`].

use core::{cell::RefCell, task::Waker, time::Duration};
use std::rc::Rc;

use anydb_spi_cluster::{
  ConsensusEvent, DriverErr as SpiDriverErr, DriverResult as SpiDriverResult, DropReason,
  Slot as SpiSlot, ValueKey as SpiValueKey,
};
use anydb_spi_type::{Epoch, NodeId as SpiNodeId, ShardId};
use hio_exec::try_now_ns;
use hio_quic_plain::PlainConn;
use hio_rpc::{RpcConn, RpcErr, RpcResult, decode_msg};
use hio_sync::{AbortToken, Notify};
use hio_trait::UdpDriver;
use ihash::{HashMap, HashMapExt};

pub use super::early_ring::{EarlyOutcomeRing, TicketOutcome};
use super::{
  LeaseCmd, LeaseStateMachine,
  barrier::{BarrierState, acquire_read_barrier},
  decode_cmd,
  propose::{DrainStatus, grant_or_err, propose_cmd_and_wait},
  rpc::{
    LeaseBeginHandoffReq, LeasePublishReq, LeaseRenewReq, LeaseRevokeReq, LeaseRpcResp,
    LeaseVerifyReq, LeaseViewReq, M_LEASE_BEGIN_HANDOFF, M_LEASE_PUBLISH, M_LEASE_RENEW,
    M_LEASE_REVOKE, M_LEASE_VERIFY, M_LEASE_VIEW, WireLeaseErr,
  },
};
use crate::{net::WitnessNode, proto::ERR_BAD_REQUEST, store::DurableLog};

/// Multiplexed consensus proposal tag for lease commands.
pub const TAG_LEASE: u8 = 0x01;
/// Multiplexed consensus proposal tag for topology commands.
pub const TAG_TOPO: u8 = 0x02;

pub(super) const LEASE_PROPOSE_TIMEOUT: Duration = Duration::from_secs(3);
pub(super) const MAX_IN_FLIGHT_PROPOSE: usize = 4096;
const MAX_EARLY_OUTCOMES: usize = 256;
pub(super) const COMPACT_SLOT_STRIDE: u64 = 64;
pub(super) const COMPACT_TIMEOUT: Duration = Duration::from_secs(3);

/// Typed `icode` joint snapshot container unifying lease and topology state machines.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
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
      if r.ttl_ms == 0 {
        return Err(RpcErr::Status {
          code: ERR_BAD_REQUEST,
          msg: "lease ttl_ms must be > 0".into(),
        });
      }
      O::Publish {
        shard: r.shard,
        owner: r.owner,
        epoch: r.epoch,
        ttl_ms: r.ttl_ms,
      }
    }
    M_LEASE_RENEW => {
      let r: LeaseRenewReq = decode_msg(payload)?;
      if r.prev_gen == 0 || r.ttl_ms == 0 {
        return Err(RpcErr::Status {
          code: ERR_BAD_REQUEST,
          msg: "lease renew requires prev_gen > 0 and ttl_ms > 0".into(),
        });
      }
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

pub(super) type HostRef<D, L, S, C = PlainConn<D>> = Rc<RefCell<WitnessLeaseHost<D, L, S, C>>>;

pub(super) struct TicketSlot {
  pub(super) outcome: Option<TicketOutcome>,
  pub(super) seq: Option<u64>,
  pub(super) waker: Option<Waker>,
}

/// Diagnostic error counters observed by [`WitnessLeaseHost`] background drain and compaction tasks.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LeaseHostStats {
  /// Number of transient event-drain failures (for example transient snapshot read I/O errors).
  pub transient_drain_errs: u64,
  /// Number of background compaction failures reported by `compact_through`.
  pub compact_errs: u64,
  /// Number of background compaction timeouts (`COMPACT_TIMEOUT`).
  pub compact_timeouts: u64,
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
  pub(super) early_grant_seqs: HashMap<SpiValueKey, u64>,
  pub(super) in_flight_propose: usize,
  pub(super) corrupt_err: Option<SpiDriverErr>,
  pub(super) topo_sink: S,
  pub(super) last_compacted_slot: Option<u64>,
  pub(super) compacting: bool,
  pub(super) compact_done: Rc<Notify>,
  seen_topo_commit: bool,
  pub(super) draining_async: bool,
  pub(super) drain_done: Rc<Notify>,
  pub(super) barrier: BarrierState,
  pub(super) host_stats: LeaseHostStats,
  pub(super) last_transient_drain_err: Option<WireLeaseErr>,
  pub(super) last_compact_err: Option<WireLeaseErr>,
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
      early_grant_seqs: HashMap::new(),
      in_flight_propose: 0,
      corrupt_err: None,
      topo_sink,
      last_compacted_slot: None,
      compacting: false,
      compact_done: Rc::new(Notify::new()),
      seen_topo_commit: false,
      draining_async: false,
      drain_done: Rc::new(Notify::new()),
      barrier: BarrierState::default(),
      host_stats: LeaseHostStats::default(),
      last_transient_drain_err: None,
      last_compact_err: None,
    }
  }

  /// Returns the number of slotless read barriers executed by this host.
  #[must_use]
  pub const fn read_barrier_stats(&self) -> u64 {
    self.barrier.slotless_cnt
  }

  /// Returns diagnostic drain/compaction error counters recorded by this host.
  #[must_use]
  pub const fn host_stats(&self) -> LeaseHostStats {
    self.host_stats
  }

  /// Returns the most recent transient drain error observed by this host, if any.
  #[must_use]
  pub fn last_transient_drain_err(&self) -> Option<&WireLeaseErr> {
    self.last_transient_drain_err.as_ref()
  }

  /// Returns the most recent background compaction failure or timeout error, if any.
  #[must_use]
  pub fn last_compact_err(&self) -> Option<&WireLeaseErr> {
    self.last_compact_err.as_ref()
  }

  pub(super) fn record_transient_drain_err(&mut self, err: WireLeaseErr) {
    self.host_stats.transient_drain_errs = self.host_stats.transient_drain_errs.saturating_add(1);
    self.last_transient_drain_err = Some(err);
  }

  pub(super) fn record_compact_err(&mut self, err: WireLeaseErr) {
    self.host_stats.compact_errs = self.host_stats.compact_errs.saturating_add(1);
    self.last_compact_err = Some(err);
  }

  pub(super) fn record_compact_timeout(&mut self) {
    self.host_stats.compact_timeouts = self.host_stats.compact_timeouts.saturating_add(1);
    self.record_compact_err(WireLeaseErr::NoQuorum);
  }

  pub(super) fn take_early_outcome(
    &mut self,
    key: SpiValueKey,
  ) -> Option<(TicketOutcome, Option<u64>)> {
    let outcome = self.early_outcomes.take(key)?;
    let seq = self.early_grant_seqs.remove(&key);
    Some((outcome, seq))
  }

  pub(super) fn abandon_key(&mut self, key: SpiValueKey) {
    self.early_outcomes.abandon(key);
    self.early_grant_seqs.remove(&key);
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
    seq: Option<u64>,
    wake_li: &mut Vec<Waker>,
  ) -> bool {
    if let Some(slot) = self.ticket_li.get_mut(&key) {
      slot.outcome = Some(outcome);
      slot.seq = seq;
      if let Some(w) = slot.waker.take() {
        wake_li.push(w);
      }
      return true;
    }
    if key.origin == self.self_id && self.in_flight_propose > 0 {
      let cap = self.in_flight_propose.saturating_add(MAX_EARLY_OUTCOMES);
      self.early_outcomes.insert(key, outcome, cap);
      if !self.early_outcomes.is_empty() {
        if let Some(s) = seq {
          self.early_grant_seqs.insert(key, s);
        } else {
          self.early_grant_seqs.remove(&key);
        }
        if self.early_grant_seqs.len() > cap.saturating_mul(2) {
          self.early_grant_seqs.clear();
        }
      }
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
    let (biz_res, seq) = match self.lease_sm.apply_cmd_with_seq(slot, cmd, now_ms)? {
      Ok(Some((grant, seq))) => (Ok(Some(grant)), Some(seq)),
      Ok(None) => (Ok(None), None),
      Err(err) => (Err(err), None),
    };
    self.record_outcome(key, Ok(biz_res), seq, wake_li);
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
          let joint: WireJointSnapshot = match icode::decode_exact(&state_byte) {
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
          if !self.record_outcome(key, Err(reason), None, &mut wake_li) {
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

  pub(super) fn compact_target_slot(&self, has_topo_snap: bool) -> Option<SpiSlot> {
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

  /// Executes one [`WitnessLeaseOp`] against `host`.
  pub async fn execute_op(
    host: &Rc<RefCell<Self>>,
    op: WitnessLeaseOp,
    stop_tok: &AbortToken,
  ) -> LeaseRpcResp {
    match op {
      WitnessLeaseOp::View { shard, sync } => {
        if sync {
          if let Err(err) = acquire_read_barrier(host, stop_tok).await {
            return LeaseRpcResp::Err(err);
          }
        } else {
          match Self::drain_events_async_checked(host).await {
            DrainStatus::Ready => {}
            DrainStatus::Transient(err) | DrainStatus::Latched(err) => {
              return LeaseRpcResp::Err(err);
            }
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
          WitnessLeaseOp::BeginHandoff { .. } => grant_or_err(res, 0),
          WitnessLeaseOp::Publish { ttl_ms, .. } | WitnessLeaseOp::Renew { ttl_ms, .. } => {
            grant_or_err(res, ttl_ms)
          }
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
