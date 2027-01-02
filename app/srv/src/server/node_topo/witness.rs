//! Consensus-backed witness topology state host and heartbeat monitor.

#[path = "witness/hb.rs"]
mod hb;

use core::{cell::RefCell, future::Future, pin::Pin, time::Duration};
use std::{rc::Rc, time::Instant};

use anydb_cluster_consensus::{
  WitnessStreamExtHandler,
  lease_sm::{LeaseStateMachine, ShardLeaseState, decode_snapshot, host::EarlyOutcomeRing},
};
use anydb_cluster_topo::{WireEndpoint, WireLocality, from_wire_endpoint_li};
use anydb_spi_cluster::{
  DriverErr as SpiDriverErr, DriverResult as SpiDriverResult, MemberState, NodeRoleMask,
  Slot as SpiSlot, ValueKey as SpiValueKey,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, TopoVer};
pub(super) use hb::{boot_witness_topo_impl, propose_topo_cmd, propose_topo_cmd_with_cancel};
use hio::PlatDriver;
use hio_quic_plain::PlainStream;
use hio_rpc::{CallCtx, RpcFrame, RpcResult, RpcStream};
use hio_sync::Notify;
use ihash::{HashMap, HashSet};

pub use super::format::{WireIncarnationHwm, WireTopoSnapshotBlob};
use super::{
  MemberUpdate, WireHeartbeatReject, WireHeartbeatResp, WireShardGrant,
  drain_batch::{
    DrainBatchMachine, WireDrainCmd, apply_drain_cmd_for_witness, encode_witness_snapshot,
    install_witness_snapshot, notify_drain_on_member_change,
  },
  format::{FormatGuard, init_format_mut},
  state::{MutReply, TopoMut, TopoMutOut, TopoState},
  wire_net_to_domain,
  witness_rpc::WitnessTopoRpcHandler,
};
use crate::{
  error::{Error, Result},
  server::node_witness::{WitnessRelayMesh, WitnessTopoSync},
};

#[derive(Clone, Default, icode::Encode, icode::Decode)]
pub(super) struct WireTopoLog {
  pub(super) req_id: u64,
  pub(super) cmd: WireTopoCmd,
  pub(super) req_incarnation: u64,
}

#[derive(Clone, icode::Encode, icode::Decode)]
pub(super) enum WireTopoCmd {
  SetShardCount {
    shard_count: u32,
  },
  AllocInc {
    id: u64,
    locality: WireLocality,
    endpoint_li: Vec<WireEndpoint>,
    roles: u16,
    ready_roles: u16,
    active: bool,
    now_ms: u64,
  },
  Announce {
    id: u64,
    incarnation: u64,
    locality: WireLocality,
    endpoint_li: Vec<WireEndpoint>,
    roles: u16,
    ready_roles: u16,
    active: bool,
    now_ms: u64,
    grant_li: Vec<WireShardGrant>,
  },
  UpdateEndpoints {
    id: u64,
    incarnation: u64,
    endpoint_li: Vec<WireEndpoint>,
    expected_ver: u64,
    now_ms: u64,
  },
  UpsertGrant {
    shard: u64,
    owner: u64,
    epoch: u64,
  },
  BeginDrain {
    id: u64,
    incarnation: u64,
    now_ms: u64,
  },
  MarkDown {
    id: u64,
    incarnation: u64,
    now_ms: u64,
  },
  // Append only: old command tags are persisted in the consensus log.
  RemoveGrantAtEpoch {
    shard: u64,
    owner: u64,
    epoch: u64,
  },
  InitFormat {
    shard_count: u32,
    route_alg_ver: u16,
  },
  DrainBatch(WireDrainCmd),
  RedirectGrant {
    shard: u64,
    owner: u64,
    epoch: u64,
    target_owner: u64,
  },
  CompactTombstones {
    up_to_ver: u64,
  },
}

impl WireTopoCmd {
  fn member_id(&self) -> Option<NodeId> {
    match *self {
      Self::AllocInc { id, .. }
      | Self::Announce { id, .. }
      | Self::BeginDrain { id, .. }
      | Self::MarkDown { id, .. } => Some(NodeId(id)),
      _ => None,
    }
  }
}

impl Default for WireTopoCmd {
  #[inline]
  fn default() -> Self {
    Self::SetShardCount { shard_count: 0 }
  }
}

#[inline]
pub(super) fn elapsed_ms_sat(started: Instant) -> u64 {
  let Ok(ms) = u64::try_from(started.elapsed().as_millis()) else {
    return u64::MAX;
  };
  ms
}

fn send_mut_reply(tx: MutReply, res: Result<TopoMutOut>) {
  if tx.try_send(res).is_err() {
    log::debug!("witness topo reply channel closed before completion");
  }
}

type WitnessRpcFuture<'a> = Pin<Box<dyn Future<Output = RpcResult<()>> + 'a>>;

/// Concrete callbacks connecting core-0 [`WitnessNode`] to [`WitnessTopoHost`].
#[derive(Clone)]
pub(in crate::server) struct WitnessTopoHooks {
  rpc: Rc<WitnessTopoRpcHandler>,
  host: Rc<RefCell<WitnessTopoHost>>,
}

impl WitnessTopoHooks {
  pub(in crate::server) fn encode_snapshot(&self) -> Vec<u8> {
    self.host.borrow().encode_snapshot()
  }

  pub(in crate::server) fn apply_sync_event(&self, ev: WitnessTopoSync<'_>) -> SpiDriverResult<()> {
    self.host.borrow_mut().apply_sync_event(ev)
  }

  pub(in crate::server) fn down_member_ids(&self) -> Vec<u64> {
    self.host.borrow().down_member_ids()
  }

  pub(in crate::server) fn retired_lease_grants(&self) -> Vec<(u64, u64, u64)> {
    self.host.borrow().retired_lease_grants()
  }

  pub(in crate::server) fn handles_service(&self, service_id: u32) -> bool {
    <WitnessTopoRpcHandler as WitnessStreamExtHandler<PlainStream<PlatDriver>>>::handles(
      &self.rpc, service_id,
    )
  }

  pub(in crate::server) fn handle_rpc<'a, St: RpcStream + 'static>(
    &'a self,
    ctx: CallCtx,
    first: RpcFrame,
    stream: St,
  ) -> WitnessRpcFuture<'a> {
    <WitnessTopoRpcHandler as WitnessStreamExtHandler<St>>::handle(&self.rpc, ctx, first, stream)
  }
}

pub(super) struct HbEntry {
  pub(super) incarnation: u64,
  pub(super) state: MemberState,
  pub(super) last_at: Instant,
  pub(super) seen_hb: bool,
  pub(super) retry_backoff: hio_ctrl::BackoffState,
  pub(super) next_retry_at: Option<Instant>,
}

pub(super) type ReqKey = (u64, u64);

#[derive(Clone, Copy)]
pub(super) struct PendingRevoke {
  pub(super) owner: NodeId,
  pub(super) epoch: Epoch,
  pub(super) ready_at: Instant,
}

pub(super) struct WitnessTopoHost {
  pub(super) node_id: u32,
  pub(super) incarnation: u64,
  pub(super) state: TopoState,
  pub(super) format: FormatGuard,
  pub(super) relay: WitnessRelayMesh,
  pub(super) next_req_seq: u64,
  pub(super) pending_map: HashMap<ReqKey, MutReply>,
  pub(super) key_req_map: HashMap<SpiValueKey, ReqKey>,
  pub(super) early_drop_ring: EarlyOutcomeRing,
  pub(super) fenced: bool,
  pub(super) committed_slot: Option<SpiSlot>,
  pub(super) hb_map: HashMap<NodeId, HbEntry>,
  pub(super) inflight_down_map: HashMap<NodeId, u64>,
  pub(super) pending_revoke_map: HashMap<ShardId, PendingRevoke>,
  pub(super) inflight_revoke_set: HashSet<ShardId>,
  pub(super) hb_wake: Rc<Notify>,
  pub(super) drain_batch: DrainBatchMachine,
  pub(super) drain_wake: Rc<Notify>,
}

pub(super) struct DropGuard<F: FnOnce()> {
  pub(super) on_drop: Option<F>,
}

impl<F: FnOnce()> Drop for DropGuard<F> {
  fn drop(&mut self) {
    if let Some(f) = self.on_drop.take() {
      f();
    }
  }
}

impl WitnessTopoHost {
  fn apply_wire_cmd(&mut self, log: WireTopoLog, leases: &LeaseStateMachine) -> Result<TopoMutOut> {
    let lease_sm = leases;
    // Only replicated fields participate. Local observation times differ across witnesses.
    let published = |shard, owner, epoch| {
      matches!(
        lease_sm.lease_state(ShardId(shard)),
        ShardLeaseState::Serviceable { owner: o, epoch: e, .. } if o == owner && e == epoch
      )
    };
    let watch = log.cmd.member_id().and_then(|nid| {
      self
        .state
        .view
        .member(nid)
        .map(|m| (nid, m.incarnation, m.state))
    });
    let mut_cmd = match log.cmd {
      WireTopoCmd::SetShardCount { shard_count } => TopoMut::SetShardCount(shard_count),
      WireTopoCmd::AllocInc {
        id,
        locality,
        endpoint_li,
        roles,
        ready_roles,
        active,
        now_ms,
      } => {
        let (locality, endpoint_li) = wire_net_to_domain(locality, endpoint_li)?;
        TopoMut::AllocInc {
          id: NodeId(id),
          locality,
          endpoint_li,
          roles: NodeRoleMask::from_raw(roles),
          ready_roles: NodeRoleMask::from_raw(ready_roles),
          active,
          now: now_ms,
        }
      }
      WireTopoCmd::Announce {
        id,
        incarnation,
        locality,
        endpoint_li,
        roles,
        ready_roles,
        active,
        now_ms,
        grant_li,
      } => {
        let (locality, endpoint_li) = wire_net_to_domain(locality, endpoint_li)?;
        if !grant_li.is_empty() {
          if grant_li
            .iter()
            .any(|g| !published(g.shard_id, g.owner, g.epoch))
          {
            return Err(Error::Invalid(
              "announcement contains an unpublished lease".into(),
            ));
          }
          if watch.is_some_and(|(_, prev_inc, _)| incarnation > prev_inc) {
            return Err(Error::Invalid(
              "announcement contains stale grant from prior incarnation".into(),
            ));
          }
        }
        let update = MemberUpdate {
          id: NodeId(id),
          incarnation,
          locality,
          endpoint_li,
          roles: NodeRoleMask::from_raw(roles),
          ready_roles: NodeRoleMask::from_raw(ready_roles),
          active,
        };
        TopoMut::Announce {
          update,
          grant_li,
          shard_count: 0,
          now: now_ms,
        }
      }
      WireTopoCmd::UpdateEndpoints {
        id,
        incarnation,
        endpoint_li,
        expected_ver,
        now_ms,
      } => {
        let endpoint_li =
          from_wire_endpoint_li(endpoint_li).map_err(|e| Error::Invalid(e.to_string()))?;
        TopoMut::UpdateEndpoints {
          id: NodeId(id),
          incarnation,
          endpoint_li,
          expected_ver: TopoVer(expected_ver),
          now: now_ms,
        }
      }
      WireTopoCmd::UpsertGrant {
        shard,
        owner,
        epoch,
      } => {
        if !published(shard, owner, epoch) {
          return Ok(TopoMutOut::Changed(false));
        }
        return self
          .state
          .upsert_grant(ShardId(shard), NodeId(owner), Epoch(epoch));
      }
      WireTopoCmd::RemoveGrantAtEpoch {
        shard,
        owner,
        epoch,
      } => TopoMut::RemoveGrant {
        shard: ShardId(shard),
        owner: NodeId(owner),
        epoch: Some(Epoch(epoch)),
      },
      WireTopoCmd::BeginDrain {
        id,
        incarnation,
        now_ms,
      } => TopoMut::BeginDrain {
        id: NodeId(id),
        incarnation,
        now: now_ms,
      },
      WireTopoCmd::MarkDown {
        id,
        incarnation,
        now_ms,
      } => TopoMut::MarkDown {
        id: NodeId(id),
        incarnation,
        now: now_ms,
      },
      WireTopoCmd::InitFormat {
        shard_count,
        route_alg_ver,
      } => init_format_mut(shard_count, route_alg_ver),
      WireTopoCmd::DrainBatch(cmd) => {
        return apply_drain_cmd_for_witness(
          &mut self.drain_batch,
          &self.state,
          &self.drain_wake,
          cmd,
        );
      }
      WireTopoCmd::RedirectGrant {
        shard,
        owner,
        epoch,
        target_owner,
      } => TopoMut::RedirectGrant {
        shard: ShardId(shard),
        owner: NodeId(owner),
        epoch: Epoch(epoch),
        target_owner: (target_owner != 0).then_some(NodeId(target_owner)),
      },
      WireTopoCmd::CompactTombstones { up_to_ver } => {
        let compacted = self.state.compact_tombstones(TopoVer(up_to_ver));
        return Ok(TopoMutOut::Changed(compacted > 0));
      }
    };
    let out = self.state.exec(mut_cmd)?;
    if let Some((nid, prev_inc, prev_state)) = watch {
      notify_drain_on_member_change(
        &mut self.drain_batch,
        &self.state,
        &self.drain_wake,
        nid,
        prev_inc,
        prev_state,
      );
      if self.state.view.member(nid).is_some_and(|m| {
        m.incarnation > prev_inc
          || (m.state == MemberState::Down && prev_state != MemberState::Down)
          || (m.state == MemberState::Draining
            && !matches!(prev_state, MemberState::Draining | MemberState::Down))
      }) {
        let raw = lease_sm
          .try_export_snapshot()
          .map_err(|e| Error::Server(e.to_string()))?;
        let queue_revoke = self
          .state
          .view
          .member(nid)
          .is_some_and(|m| m.state == MemberState::Down || m.incarnation > prev_inc);
        let take_over_at = Instant::now() + Duration::from_millis(150);
        for (shard, entry) in decode_snapshot(&raw).map_err(|e| Error::Server(e.to_string()))? {
          if let ShardLeaseState::Serviceable { owner, epoch, .. }
          | ShardLeaseState::Pending { owner, epoch } = entry.state
            && owner == nid.0
          {
            let sid = ShardId(shard);
            let ep = Epoch(epoch);
            self.state.retire_grant(sid, nid, ep);
            if queue_revoke
              && self
                .pending_revoke_map
                .get(&sid)
                .is_none_or(|prev| prev.owner != nid || ep > prev.epoch)
            {
              self.pending_revoke_map.insert(
                sid,
                PendingRevoke {
                  owner: nid,
                  epoch: ep,
                  ready_at: take_over_at,
                },
              );
            }
          }
        }
      }
    }
    self.prune_pending_revokes();
    Ok(out)
  }

  fn prune_pending_revokes(&mut self) {
    self.pending_revoke_map.retain(|&sid, entry| {
      self
        .state
        .view
        .shard_max_epoch(sid)
        .is_none_or(|cur| cur <= entry.epoch)
        && self
          .state
          .view
          .match_shard_override(sid, DeadlineMs(0))
          .is_none_or(|(o, ep)| o == entry.owner && ep <= entry.epoch)
    });
  }

  fn seed_pending_revokes_after_snapshot(&mut self) {
    let now = Instant::now();
    for (shard, owner, epoch) in self.state.retired_grant_entries() {
      let sid = ShardId(shard);
      let nid = NodeId(owner);
      let ep = Epoch(epoch);
      if self
        .state
        .view
        .member(nid)
        .is_some_and(|m| m.state == MemberState::Draining)
      {
        continue;
      }
      if self
        .pending_revoke_map
        .get(&sid)
        .is_none_or(|prev| prev.owner != nid || ep > prev.epoch)
      {
        self.pending_revoke_map.insert(
          sid,
          PendingRevoke {
            owner: nid,
            epoch: ep,
            ready_at: now,
          },
        );
      }
    }
    self.prune_pending_revokes();
  }

  fn encode_snapshot(&self) -> Vec<u8> {
    encode_witness_snapshot(&self.state, &self.drain_batch)
  }

  fn install_snapshot_blob(&mut self, bytes: &[u8]) -> Result<()> {
    install_witness_snapshot(
      &mut self.state,
      &mut self.drain_batch,
      &self.drain_wake,
      bytes,
    )?;
    self.seed_pending_revokes_after_snapshot();
    Ok(())
  }

  fn shutdown_pending(&mut self, reason: &str) {
    self.key_req_map.clear();
    self.early_drop_ring = EarlyOutcomeRing::default();
    self.hb_map.clear();
    self.inflight_down_map.clear();
    self.pending_revoke_map.clear();
    self.inflight_revoke_set.clear();
    for (_, tx) in self.pending_map.drain() {
      send_mut_reply(tx, Err(Error::Server(reason.to_owned())));
    }
    self.state.clear_waiters(reason);
    self.drain_wake.notify_waiter_li();
  }

  fn fail_closed(&mut self, reason: &str) {
    self.fenced = true;
    self.shutdown_pending(reason);
  }

  /// Fails closed when replayed topology state contradicts the configured shard format.
  fn check_recovered_format(&mut self) -> SpiDriverResult<()> {
    if let Some(msg) = self.format.note_recovered(self.state.shard_count) {
      log::error!("anydbd: {msg}");
      self.fail_closed(&msg);
      return Err(SpiDriverErr::InvalidInput(msg.into()));
    }
    Ok(())
  }

  fn apply_sync_event(&mut self, ev: WitnessTopoSync<'_>) -> SpiDriverResult<()> {
    if self.fenced {
      return match ev {
        WitnessTopoSync::Commit { .. } | WitnessTopoSync::Snapshot { .. } => {
          Err(SpiDriverErr::Fenced)
        }
        _ => Ok(()),
      };
    }
    match ev {
      WitnessTopoSync::Commit {
        slot,
        payload,
        leases,
      } => {
        let Ok(log) = icode::decode::<WireTopoLog>(payload) else {
          self.fail_closed(&format!("corrupt witness topo log at slot {}", slot.0));
          return Err(SpiDriverErr::TornLog { offset: slot.0 });
        };
        let req_key = (log.req_id, log.req_incarnation);
        let out = self.apply_wire_cmd(log, leases);
        self.committed_slot = Some(slot);
        self.key_req_map.retain(|_, v| *v != req_key);
        if let Some(tx) = self.pending_map.remove(&req_key) {
          send_mut_reply(tx, out);
        }
        self.hb_wake.notify_one();
        self.check_recovered_format()?;
      }
      WitnessTopoSync::Snapshot {
        through,
        state_byte,
      } => {
        if let Err(err) = self.install_snapshot_blob(&state_byte) {
          self.fail_closed(&format!(
            "corrupt witness topo snapshot at slot {}: {err}",
            through.0
          ));
          return Err(SpiDriverErr::TornLog { offset: through.0 });
        }
        self.committed_slot = Some(through);
        self.hb_wake.notify_one();
        self.check_recovered_format()?;
      }
      WitnessTopoSync::ConfigChanged { slot } => self.committed_slot = Some(slot),
      WitnessTopoSync::State {
        committed_slot,
        fenced,
      } => {
        if fenced {
          self.fail_closed("witness fenced");
        } else if let Some(slot) = committed_slot {
          self.committed_slot = Some(slot);
        }
      }
      WitnessTopoSync::ProposalDropped { key, reason } => {
        if let Some(req_key) = self.key_req_map.remove(&key) {
          if let Some(tx) = self.pending_map.remove(&req_key) {
            let msg = format!("witness topo proposal dropped: {reason:?}");
            send_mut_reply(tx, Err(Error::Server(msg)));
          }
        } else if !self.pending_map.is_empty() {
          self.early_drop_ring.insert(key, Err(reason), 256);
        }
      }
    }
    Ok(())
  }

  fn down_member_ids(&self) -> Vec<u64> {
    self
      .state
      .view
      .cluster_topo()
      .member_li
      .iter()
      .filter(|m| m.state == MemberState::Down)
      .map(|m| m.id.0)
      .collect()
  }

  fn retired_lease_grants(&self) -> Vec<(u64, u64, u64)> {
    self.state.retired_grant_entries()
  }

  pub(super) fn record_heartbeat(&mut self, nid: u64, inc: u64) -> WireHeartbeatResp {
    if self.fenced {
      return WireHeartbeatResp {
        ok: false,
        reason: WireHeartbeatReject::WitnessFenced,
      };
    }
    let nid = NodeId(nid);
    let Some(state) = self
      .state
      .view
      .member(nid)
      .filter(|m| m.incarnation == inc && m.state != MemberState::Down)
      .map(|m| m.state)
    else {
      return WireHeartbeatResp {
        ok: false,
        reason: WireHeartbeatReject::StaleOrDownMember,
      };
    };
    if self.hb_map.is_empty() {
      self.hb_wake.notify_one();
    }
    self.hb_map.insert(
      nid,
      HbEntry {
        incarnation: inc,
        state,
        last_at: Instant::now(),
        seen_hb: true,
        retry_backoff: hb::new_down_retry_backoff(),
        next_retry_at: None,
      },
    );
    WireHeartbeatResp {
      ok: true,
      reason: WireHeartbeatReject::None,
    }
  }
}
