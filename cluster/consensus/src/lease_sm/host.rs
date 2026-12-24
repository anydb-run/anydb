//! Authoritative core-0 lease/topo event host and `SVC_LEASE` executor over [`WitnessNode`].

use core::{
  cell::RefCell,
  future::poll_fn,
  task::{Poll, Waker},
  time::Duration,
};
use std::rc::Rc;

use anydb_spi_cluster::{
  ConsensusEvent, DriverErr as SpiDriverErr, DriverResult as SpiDriverResult, DropReason,
  LeaseGrant, Slot as SpiSlot, ValueKey as SpiValueKey,
};
use anydb_spi_type::{Epoch, NodeId as SpiNodeId, ShardId};
use hio::{
  Either, select, spawn_local,
  time::{Deadline, timeout, timeout_at, try_now_ns},
};
use hio_rpc::{RpcResult, decode_msg};
use hio_sync::AbortToken;
use hio_trait::UdpDriver;
use ihash::{HashMap, HashMapExt};
use quepaxa_io::Slot;

use super::{
  LeaseCmd, LeaseStateMachine, decode_cmd, encode_cmd, not_found,
  rpc::{
    LeaseBeginHandoffReq, LeasePublishReq, LeaseRenewReq, LeaseRevokeReq, LeaseRpcResp,
    LeaseVerifyReq, LeaseViewReq, M_LEASE_BEGIN_HANDOFF, M_LEASE_PUBLISH, M_LEASE_RENEW,
    M_LEASE_REVOKE, M_LEASE_VERIFY, M_LEASE_VIEW, WireLeaseErr, WireLeaseView,
  },
};
use crate::{net::WitnessNode, store::DurableLog};

/// Multiplexed consensus proposal tag for lease commands.
pub const TAG_LEASE: u8 = 0x01;
/// Multiplexed consensus proposal tag for topology commands.
pub const TAG_TOPO: u8 = 0x02;

const JOINT_SNAP_MAGIC: [u8; 2] = *b"WS";
const LEASE_PROPOSE_TIMEOUT: Duration = Duration::from_secs(3);
const MAX_IN_FLIGHT_PROPOSE: usize = 4096;
const COMPACT_SLOT_STRIDE: u64 = 64;
const COMPACT_TIMEOUT: Duration = Duration::from_secs(3);

/// Packs lease and topology snapshots into `[b'W', b'S', lease_len_u32_le, lease_bytes, topo_bytes]`.
pub fn pack_joint_snapshot(lease_bytes: &[u8], topo_bytes: &[u8]) -> Vec<u8> {
  let lease_len = u32::try_from(lease_bytes.len()).unwrap_or(u32::MAX);
  let mut out = Vec::with_capacity(6 + lease_bytes.len() + topo_bytes.len());
  out.extend_from_slice(&JOINT_SNAP_MAGIC);
  out.extend_from_slice(&lease_len.to_le_bytes());
  out.extend_from_slice(lease_bytes);
  out.extend_from_slice(topo_bytes);
  out
}

/// Borrowed `(lease_bytes, topo_bytes)` slices unpacked from a joint snapshot container.
pub type JointSnapPair<'a> = (&'a [u8], &'a [u8]);

/// Unpacks `[b'W', b'S', lease_len_u32_le, lease_bytes, topo_bytes]` into `(lease_bytes, topo_bytes)`.
pub fn unpack_joint_snapshot(raw: &[u8]) -> SpiDriverResult<JointSnapPair<'_>> {
  if raw.len() < 6 || raw[..2] != JOINT_SNAP_MAGIC {
    return Err(SpiDriverErr::TornLog { offset: 0 });
  }
  let lease_len = u32::from_le_bytes([raw[2], raw[3], raw[4], raw[5]]) as usize;
  let split_at = 6_usize
    .checked_add(lease_len)
    .ok_or(SpiDriverErr::TornLog { offset: 0 })?;
  if split_at > raw.len() {
    return Err(SpiDriverErr::TornLog { offset: 0 });
  }
  Ok((&raw[6..split_at], &raw[split_at..]))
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

/// Decodes a [`WitnessLeaseOp`] from an `SVC_LEASE` method and payload.
pub fn decode_lease_op(method_id: u32, payload: &[u8]) -> RpcResult<Option<WitnessLeaseOp>> {
  let op = match method_id {
    M_LEASE_BEGIN_HANDOFF => {
      let r: LeaseBeginHandoffReq = decode_msg(payload)?;
      WitnessLeaseOp::BeginHandoff {
        shard: r.shard,
        owner: r.owner,
      }
    }
    M_LEASE_PUBLISH => {
      let r: LeasePublishReq = decode_msg(payload)?;
      WitnessLeaseOp::Publish {
        shard: r.shard,
        owner: r.owner,
        epoch: r.epoch,
        ttl_ms: r.ttl_ms,
      }
    }
    M_LEASE_RENEW => {
      let r: LeaseRenewReq = decode_msg(payload)?;
      WitnessLeaseOp::Renew {
        shard: r.shard,
        owner: r.owner,
        epoch: r.epoch,
        prev_gen: r.prev_gen,
        ttl_ms: r.ttl_ms,
      }
    }
    M_LEASE_REVOKE => {
      let r: LeaseRevokeReq = decode_msg(payload)?;
      WitnessLeaseOp::Revoke {
        shard: r.shard,
        owner: r.owner,
        epoch: r.epoch,
        seq: r.seq,
      }
    }
    M_LEASE_VERIFY => {
      let r: LeaseVerifyReq = decode_msg(payload)?;
      WitnessLeaseOp::Verify {
        shard: r.shard,
        owner: r.owner,
        epoch: r.epoch,
        expected_gen: r.expected_gen,
      }
    }
    M_LEASE_VIEW => {
      let r: LeaseViewReq = decode_msg(payload)?;
      WitnessLeaseOp::View {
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
  fn on_snapshot(&self, through: SpiSlot, state_byte: Vec<u8>);
  /// Delivers a committed configuration change slot.
  fn on_config_changed(&self, slot: SpiSlot);
  /// Delivers a `TAG_TOPO` committed payload (with `TAG_TOPO` stripped).
  fn on_commit(&self, slot: SpiSlot, payload: Vec<u8>);
  /// Delivers latest witness committed frontier and fencing state.
  fn on_state(&self, committed_slot: Option<SpiSlot>, fenced: bool);
  /// Delivers a dropped `TAG_TOPO` proposal key and reason for immediate rejection.
  fn on_proposal_dropped(&self, key: SpiValueKey, reason: DropReason);
}

type TicketOutcome = Result<SpiDriverResult<Option<LeaseGrant>>, DropReason>;
type HostRef<D, L, S> = Rc<RefCell<WitnessLeaseHost<D, L, S>>>;

struct TicketSlot {
  awaited: bool,
  outcome: Option<TicketOutcome>,
  waker: Option<Waker>,
}

/// Single-core authoritative lease host driving [`LeaseStateMachine`] from [`WitnessNode`] events.
pub struct WitnessLeaseHost<D: UdpDriver + 'static, L: DurableLog + 'static, S: WitnessTopoSink> {
  self_id: SpiNodeId,
  witness: Rc<WitnessNode<D, L>>,
  lease_sm: LeaseStateMachine,
  origin_ns: Option<u64>,
  ticket_li: HashMap<SpiValueKey, TicketSlot>,
  in_flight_propose: usize,
  corrupt_err: Option<SpiDriverErr>,
  topo_sink: S,
  last_compacted_slot: Option<u64>,
  compacting: bool,
  seen_topo_commit: bool,
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, S: WitnessTopoSink + 'static>
  WitnessLeaseHost<D, L, S>
{
  /// Creates a host wrapping `witness` and delivering topology events to `topo_sink`.
  pub fn new(witness: Rc<WitnessNode<D, L>>, topo_sink: S) -> Self {
    Self {
      self_id: SpiNodeId(witness.self_id().0),
      witness,
      lease_sm: LeaseStateMachine::new(),
      origin_ns: try_now_ns().ok(),
      ticket_li: HashMap::new(),
      in_flight_propose: 0,
      corrupt_err: None,
      topo_sink,
      last_compacted_slot: None,
      compacting: false,
      seen_topo_commit: false,
    }
  }

  fn now_ms(&mut self) -> SpiDriverResult<u64> {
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
      slot.awaited
    } else if key.origin == self.self_id && self.in_flight_propose > 0 {
      self.ticket_li.insert(
        key,
        TicketSlot {
          awaited: false,
          outcome: Some(outcome),
          waker: None,
        },
      );
      false
    } else {
      false
    }
  }

  fn apply_lease_bytes(
    &mut self,
    slot: SpiSlot,
    key: SpiValueKey,
    raw: &[u8],
    now_ms: u64,
    wake_li: &mut Vec<Waker>,
  ) -> bool {
    let cmd = match decode_cmd(raw) {
      Ok(c) => c,
      Err(err) => {
        self.corrupt_err = Some(err);
        return false;
      }
    };
    match self.lease_sm.apply_cmd(slot, cmd, now_ms) {
      Ok(biz_res) => {
        self.record_outcome(key, Ok(biz_res), wake_li);
        true
      }
      Err(err) => {
        self.corrupt_err = Some(err);
        false
      }
    }
  }

  /// Drains all queued consensus events into [`LeaseStateMachine`] and `topo_sink`.
  pub fn drain_events(&mut self) {
    if self.corrupt_err.is_some() {
      return;
    }
    let event_li = self.witness.drain_events();
    if event_li.is_empty() {
      return;
    }
    let now = match self.now_ms() {
      Ok(ms) => ms,
      Err(err) => {
        self.corrupt_err = Some(err);
        return;
      }
    };
    let mut wake_li: Vec<Waker> = Vec::new();
    for ev in event_li {
      match ev {
        ConsensusEvent::Snapshot {
          through,
          state_byte,
        } => {
          let (lease_bytes, topo_bytes) = match unpack_joint_snapshot(&state_byte) {
            Ok(p) => p,
            Err(err) => {
              self.corrupt_err = Some(err);
              break;
            }
          };
          if !lease_bytes.is_empty()
            && let Err(err) = self.lease_sm.apply_snapshot(through, lease_bytes, now)
          {
            self.corrupt_err = Some(err);
            break;
          }
          if lease_bytes.is_empty() && self.lease_sm.last_slot.is_none_or(|p| p < through) {
            self.lease_sm.last_slot = Some(through);
          }
          self.last_compacted_slot = Some(
            self
              .last_compacted_slot
              .map_or(through.0, |p| p.max(through.0)),
          );
          self.topo_sink.on_snapshot(through, topo_bytes.to_vec());
        }
        ConsensusEvent::ConfigChanged { slot } => {
          if let Err(err) = self.lease_sm.apply_config_slot(slot) {
            self.corrupt_err = Some(err);
            break;
          }
          self.topo_sink.on_config_changed(slot);
        }
        ConsensusEvent::Commit(entry) => {
          let key = SpiValueKey {
            origin: entry.key.origin,
            seq: entry.key.seq,
          };
          match entry.payload.first().copied() {
            Some(TAG_LEASE) => {
              if !self.apply_lease_bytes(entry.slot, key, &entry.payload[1..], now, &mut wake_li) {
                break;
              }
            }
            Some(TAG_TOPO) => {
              if let Err(err) = self.lease_sm.apply_skip_slot(entry.slot) {
                self.corrupt_err = Some(err);
                break;
              }
              self.seen_topo_commit = true;
              self
                .topo_sink
                .on_commit(entry.slot, entry.payload[1..].to_vec());
            }
            _ => {
              self.corrupt_err = Some(SpiDriverErr::TornLog { offset: 0 });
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
    self.topo_sink.on_state(
      self.witness.committed_slot().map(|s| SpiSlot(s.0)),
      self.witness.is_fenced(),
    );
    for w in wake_li {
      w.wake();
    }
  }

  /// Builds a [`LeaseRpcResp::View`] response from current local state.
  pub fn view_resp(&self, shard: ShardId) -> LeaseRpcResp {
    if let Some(err) = &self.corrupt_err {
      return LeaseRpcResp::Err(WireLeaseErr::from(err));
    }
    let view = self.lease_sm.view(shard).map(|v| {
      let svc = self.lease_sm.serviceable_entry(shard);
      WireLeaseView {
        fenced_epoch: v.fenced_epoch.0,
        owner: v.serviceable.map(|s| s.owner.0),
        epoch: v.serviceable.map_or(0, |s| s.epoch.0),
        seq: svc.map_or(0, |s| s.seq),
        ttl_ms: svc.map_or(0, |s| s.ttl_ms),
      }
    });
    LeaseRpcResp::View(view)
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
      if h.compacting {
        return;
      }
      let Some(cur_slot) = h.lease_sm.last_slot else {
        return;
      };
      let uncompacted = h
        .last_compacted_slot
        .map_or(cur_slot.0.saturating_add(1), |prev| {
          cur_slot.0.saturating_sub(prev)
        });
      if uncompacted < COMPACT_SLOT_STRIDE || (h.seen_topo_commit && !has_topo_snap) {
        return;
      }
      h.compacting = true;
      Rc::clone(&h.witness)
    };
    let h_ref = Rc::clone(host);
    let stop = stop_tok.clone();
    drop(spawn_local(async move {
      struct CompactGuard<D: UdpDriver + 'static, L: DurableLog + 'static, S: WitnessTopoSink + 'static>(
        HostRef<D, L, S>,
      );
      impl<D: UdpDriver + 'static, L: DurableLog + 'static, S: WitnessTopoSink + 'static> Drop
        for CompactGuard<D, L, S>
      {
        fn drop(&mut self) {
          self.0.borrow_mut().compacting = false;
        }
      }
      let _guard = CompactGuard(Rc::clone(&h_ref));
      hio::yield_now().await;
      let (through, joint_snap) = {
        let mut h = h_ref.borrow_mut();
        h.drain_events();
        let Some(through) = h.lease_sm.last_slot else {
          return;
        };
        if h.last_compacted_slot.is_some_and(|prev| through.0 <= prev) {
          return;
        }
        let lease_bytes = h.lease_sm.export_snapshot();
        let topo_bytes = get_topo_snap();
        (through, pack_joint_snapshot(&lease_bytes, &topo_bytes))
      };
      let comp_fut = timeout(
        COMPACT_TIMEOUT,
        witness.compact_through(Slot(through.0), joint_snap),
      );
      if matches!(select(stop.aborted(), comp_fut).await, Either::Right(Ok(Ok(_)))) {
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
      WitnessLeaseOp::View { shard, sync: false } => {
        let mut h = host.borrow_mut();
        h.drain_events();
        h.view_resp(ShardId(shard))
      }
      WitnessLeaseOp::View { shard, sync: true } => {
        match propose_cmd_and_wait(host, |_, _| LeaseCmd::Barrier, None, stop_tok).await {
          Ok(_) => {
            let mut h = host.borrow_mut();
            h.drain_events();
            h.view_resp(ShardId(shard))
          }
          Err(err) => LeaseRpcResp::Err(WireLeaseErr::from(&err)),
        }
      }
      WitnessLeaseOp::Verify {
        shard,
        owner,
        epoch,
        expected_gen,
      } => match propose_cmd_and_wait(host, |_, _| LeaseCmd::Barrier, None, stop_tok).await {
        Ok(_) => {
          let mut h = host.borrow_mut();
          h.drain_events();
          if let Some(err) = &h.corrupt_err {
            return LeaseRpcResp::Err(WireLeaseErr::from(err));
          }
          match h.lease_sm.validate_serviceable_exact(
            ShardId(shard),
            SpiNodeId(owner),
            Epoch(epoch),
            expected_gen,
          ) {
            Ok(()) => LeaseRpcResp::Unit,
            Err(err) => LeaseRpcResp::Err(WireLeaseErr::from(&err)),
          }
        }
        Err(err) => LeaseRpcResp::Err(WireLeaseErr::from(&err)),
      },
      WitnessLeaseOp::BeginHandoff { shard, owner } => {
        let res = propose_cmd_and_wait(
          host,
          |sm, now| {
            let (expected_epoch, expected_gen, elapsed_ms) =
              sm.begin_handoff_args(ShardId(shard), SpiNodeId(owner), now);
            LeaseCmd::BeginHandoff {
              shard,
              owner,
              expected_epoch,
              expected_gen,
              elapsed_ms,
            }
          },
          None,
          stop_tok,
        )
        .await;
        grant_or_err(res, 0, 0)
      }
      WitnessLeaseOp::Publish {
        shard,
        owner,
        epoch,
        ttl_ms,
      } => {
        let res = propose_cmd_and_wait(
          host,
          |_, _| LeaseCmd::Publish {
            shard,
            owner,
            epoch,
            ttl_ms,
          },
          None,
          stop_tok,
        )
        .await;
        grant_or_err(res, 1, ttl_ms)
      }
      WitnessLeaseOp::Renew {
        shard,
        owner,
        epoch,
        prev_gen,
        ttl_ms,
      } => {
        let res = propose_cmd_and_wait(
          host,
          |_, _| LeaseCmd::Renew {
            shard,
            owner,
            epoch,
            prev_gen,
            ttl_ms,
          },
          Some((ShardId(shard), SpiNodeId(owner), Epoch(epoch))),
          stop_tok,
        )
        .await;
        grant_or_err(res, prev_gen.saturating_add(1), ttl_ms)
      }
      WitnessLeaseOp::Revoke {
        shard,
        owner,
        epoch,
        seq,
      } => {
        let res = propose_cmd_and_wait(
          host,
          |_, _| LeaseCmd::Revoke {
            shard,
            owner,
            epoch,
            seq,
          },
          None,
          stop_tok,
        )
        .await;
        match res {
          Ok(_) => LeaseRpcResp::Unit,
          Err(err) => LeaseRpcResp::Err(WireLeaseErr::from(&err)),
        }
      }
    }
  }
}

struct ProposeInFlightGuard<'a, D: UdpDriver + 'static, L: DurableLog + 'static, S: WitnessTopoSink>(
  &'a HostRef<D, L, S>,
);

impl<D: UdpDriver + 'static, L: DurableLog + 'static, S: WitnessTopoSink> Drop
  for ProposeInFlightGuard<'_, D, L, S>
{
  fn drop(&mut self) {
    let mut h = self.0.borrow_mut();
    h.in_flight_propose = h.in_flight_propose.saturating_sub(1);
    if h.in_flight_propose == 0 {
      h.ticket_li.retain(|_, s| s.awaited);
    }
  }
}

struct TicketPendingGuard<'a, D: UdpDriver + 'static, L: DurableLog + 'static, S: WitnessTopoSink> {
  host: &'a HostRef<D, L, S>,
  key: SpiValueKey,
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, S: WitnessTopoSink> Drop
  for TicketPendingGuard<'_, D, L, S>
{
  fn drop(&mut self) {
    self.host.borrow_mut().ticket_li.remove(&self.key);
  }
}

fn tag_lease_cmd(cmd: LeaseCmd) -> Vec<u8> {
  let raw = encode_cmd(cmd);
  let mut out = Vec::with_capacity(1 + raw.len());
  out.push(TAG_LEASE);
  out.extend_from_slice(&raw);
  out
}

fn grant_or_err(res: SpiDriverResult<Option<LeaseGrant>>, seq: u64, ttl_ms: u64) -> LeaseRpcResp {
  match res {
    Ok(Some(g)) => LeaseRpcResp::Grant {
      owner: g.owner.0,
      epoch: g.epoch.0,
      seq,
      ttl_ms,
    },
    Ok(None) => LeaseRpcResp::Err(WireLeaseErr::Internal("missing lease grant".into())),
    Err(err) => LeaseRpcResp::Err(WireLeaseErr::from(&err)),
  }
}

async fn propose_cmd_and_wait<
  D: UdpDriver + 'static,
  L: DurableLog + 'static,
  S: WitnessTopoSink + 'static,
>(
  host: &HostRef<D, L, S>,
  make_cmd: impl Fn(&LeaseStateMachine, u64) -> LeaseCmd,
  check_preempt: Option<(ShardId, SpiNodeId, Epoch)>,
  stop_tok: &AbortToken,
) -> SpiDriverResult<Option<LeaseGrant>> {
  let dur_ns = u64::try_from(LEASE_PROPOSE_TIMEOUT.as_nanos()).unwrap_or(u64::MAX);
  let now_ns = try_now_ns()
    .map_err(|_| SpiDriverErr::Internal("active hio executor clock required".into()))?;
  let deadline_ns = now_ns.saturating_add(dur_ns);
  let deadline = Deadline::Ns(deadline_ns);
  loop {
    let (witness, tagged) = {
      let mut h = host.borrow_mut();
      h.drain_events();
      if let Some(err) = h.corrupt_err.clone() {
        return Err(err);
      }
      if h.witness.is_fenced() {
        return Err(SpiDriverErr::Fenced);
      }
      if h.in_flight_propose >= MAX_IN_FLIGHT_PROPOSE {
        return Err(SpiDriverErr::NoQuorum);
      }
      let now = h.now_ms()?;
      let cmd = make_cmd(&h.lease_sm, now);
      (Rc::clone(&h.witness), tag_lease_cmd(cmd))
    };

    let _propose_guard = {
      host.borrow_mut().in_flight_propose += 1;
      ProposeInFlightGuard(host)
    };
    let key = match select(
      stop_tok.aborted(),
      witness.propose_with_deadline(tagged, deadline),
    )
    .await
    {
      Either::Left(()) => return Err(SpiDriverErr::Fenced),
      Either::Right(Ok(crate::ProposeOutcome::Persisted { key, .. })) => SpiValueKey {
        origin: SpiNodeId(key.origin.0),
        seq: key.seq,
      },
      Either::Right(Ok(
        crate::ProposeOutcome::AdmissionTimedOut | crate::ProposeOutcome::PersistTimedOut { .. },
      )) => return Err(SpiDriverErr::NoQuorum),
      Either::Right(Err(err)) => return Err(SpiDriverErr::from(err)),
    };

    let immediate = {
      let mut h = host.borrow_mut();
      h.drain_events();
      if let Some(err) = h.corrupt_err.clone() {
        return Err(err);
      }
      h.ticket_li.remove(&key).and_then(|s| s.outcome)
    };
    let outcome = if let Some(out) = immediate {
      drop(_propose_guard);
      out
    } else {
      let cur_ns = try_now_ns()
        .map_err(|_| SpiDriverErr::Internal("active hio executor clock required".into()))?;
      if cur_ns >= deadline_ns {
        return Err(SpiDriverErr::NoQuorum);
      }
      host.borrow_mut().ticket_li.insert(
        key,
        TicketSlot {
          awaited: true,
          outcome: None,
          waker: None,
        },
      );
      drop(_propose_guard);
      let _pending_guard = TicketPendingGuard { host, key };
      let wait_fut = poll_fn(|cx| {
        let mut h = host.borrow_mut();
        h.drain_events();
        if let Some(err) = h.corrupt_err.clone() {
          return Poll::Ready(Err(err));
        }
        let Some(slot) = h.ticket_li.get_mut(&key) else {
          return Poll::Ready(Err(SpiDriverErr::Internal("missing ticket slot".into())));
        };
        if let Some(out) = slot.outcome.take() {
          return Poll::Ready(Ok(out));
        }
        slot.waker = Some(cx.waker().clone());
        Poll::Pending
      });
      match select(stop_tok.aborted(), timeout_at(deadline, wait_fut)).await {
        Either::Left(()) => return Err(SpiDriverErr::Fenced),
        Either::Right(Ok(res)) => res?,
        Either::Right(Err(_)) => return Err(SpiDriverErr::NoQuorum),
      }
    };

    match outcome {
      Ok(res) => return res,
      Err(DropReason::Preempted | DropReason::SnapshotCovered) => {
        if let Some((shard, owner, epoch)) = check_preempt
          && let Some(v) = host.borrow().lease_sm.view(shard)
        {
          if v.fenced_epoch != epoch {
            return Err(SpiDriverErr::StaleEpoch { expected: v.fenced_epoch, actual: epoch });
          }
          match v.serviceable {
            Some(s) if s.owner != owner => return Err(SpiDriverErr::NotLeader { hint: Some(s.owner) }),
            None => return Err(not_found(shard)),
            Some(_) => {}
          }
        }
        let cur_ns = try_now_ns()
          .map_err(|_| SpiDriverErr::Internal("active hio executor clock required".into()))?;
        if cur_ns >= deadline_ns {
          return Err(SpiDriverErr::NoQuorum);
        }
      }
      Err(DropReason::Fenced) => return Err(SpiDriverErr::Fenced),
    }
  }
}
