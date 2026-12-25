//! Consensus-backed witness topology state host and heartbeat monitor.

use core::{cell::RefCell, future::Future, pin::Pin, time::Duration};
use std::{rc::Rc, time::Instant};

use anydb_cluster_consensus::{
  WitnessExtHandler,
  lease_sm::{host::WitnessLeaseOp, rpc::LeaseRpcResp},
};
use anydb_cluster_topo::{TopoSnapshot, decode_endpoint_set};
use anydb_net::Shutdown;
use anydb_spi_cluster::{
  DropReason, MemberState, NodeRoleMask, Slot as SpiSlot, ValueKey as SpiValueKey,
};
use anydb_spi_type::{Epoch, NodeId, ShardId, TopoVer};
use hio::{Either, PlatDriver, select, time::sleep, try_spawn_local_in};
use hio_chan::mpmc;
use hio_quic_plain::PlainStream;
use hio_rpc::{CallCtx, RpcFrame, RpcResult};
use hio_sync::Notify;
use ihash::{HashMap, HashMapExt};

use super::{
  DEFAULT_VIRTUAL_SHARD_CNT, MemberUpdate, WireHeartbeatResp, WireLoc, WireShardGrant,
  decode_wire_net,
  state::{MutReply, TopoMut, TopoMutOut, TopoState},
  witness_rpc::WitnessTopoRpcHandler,
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::ResolvedRoles,
  server::{
    bootstrap::ListenerHandle,
    node::now_ms,
    node_witness::{WitnessRelayMesh, WitnessTopoSync},
    sched::BACKGROUND_GROUP,
  },
};

const CONSENSUS_PROPOSE_TIMEOUT: Duration = Duration::from_secs(5);
const HEARTBEAT_TIMEOUT: Duration = Duration::from_millis(4_000);
const HEARTBEAT_SWEEP_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Clone, icode::Encode, icode::Decode)]
pub(super) struct WireTopoLog {
  req_id: u64,
  cmd: WireTopoCmd,
}

#[derive(Clone, icode::Encode, icode::Decode)]
pub(super) enum WireTopoCmd {
  SetShardCount {
    shard_count: u32,
  },
  AllocInc {
    id: u64,
    loc: WireLoc,
    ep_bytes: Vec<u8>,
    roles: u16,
    ready_roles: u16,
    active: bool,
    now_ms: u64,
  },
  Announce {
    id: u64,
    incarnation: u64,
    loc: WireLoc,
    ep_bytes: Vec<u8>,
    roles: u16,
    ready_roles: u16,
    active: bool,
    now_ms: u64,
    grant_li: Vec<(u64, u64, u64)>,
  },
  UpdateEndpoints {
    id: u64,
    incarnation: u64,
    ep_bytes: Vec<u8>,
    expected_ver: u64,
    now_ms: u64,
  },
  UpsertGrant {
    shard: u64,
    owner: u64,
    epoch: u64,
  },
  RemoveGrant {
    shard: u64,
    owner: u64,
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
}

#[derive(Clone, icode::Encode, icode::Decode)]
struct WireTopoSnapshotBlob {
  shard_count: u32,
  snap_bytes: Vec<u8>,
  hwm_li: Vec<(u64, u64)>,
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

  pub(in crate::server) fn apply_sync_event(&self, ev: WitnessTopoSync) {
    self.host.borrow_mut().apply_sync_event(ev);
  }

  pub(in crate::server) fn handles_service(&self, service_id: u32) -> bool {
    self.rpc.handles(service_id)
  }

  pub(in crate::server) fn handle_rpc<'a>(
    &'a self,
    ctx: CallCtx,
    first: RpcFrame,
    stream: PlainStream<PlatDriver>,
  ) -> WitnessRpcFuture<'a> {
    self.rpc.handle(ctx, first, stream)
  }
}

pub(super) struct WitnessTopoHost {
  node_id: u32,
  pub(super) state: TopoState,
  relay: WitnessRelayMesh,
  next_req_seq: u64,
  pending_map: HashMap<u64, MutReply>,
  key_req_map: HashMap<SpiValueKey, u64>,
  early_drop_map: HashMap<SpiValueKey, DropReason>,
  pub(super) fenced: bool,
  committed_slot: Option<SpiSlot>,
  hb_map: HashMap<NodeId, (u64, Instant)>,
  inflight_down_map: HashMap<NodeId, u64>,
  hb_wake: Rc<Notify>,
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
  fn apply_wire_cmd(&mut self, cmd: WireTopoCmd) -> Result<TopoMutOut> {
    let mut_cmd = match cmd {
      WireTopoCmd::SetShardCount { shard_count } => TopoMut::SetShardCount(shard_count),
      WireTopoCmd::AllocInc {
        id,
        loc,
        ep_bytes,
        roles,
        ready_roles,
        active,
        now_ms,
      } => {
        let (locality, endpoint_li) = decode_wire_net(loc, &ep_bytes)?;
        TopoMut::AllocInc {
          id: NodeId::new(id),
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
        loc,
        ep_bytes,
        roles,
        ready_roles,
        active,
        now_ms,
        grant_li,
      } => {
        let (locality, endpoint_li) = decode_wire_net(loc, &ep_bytes)?;
        let update = MemberUpdate {
          id: NodeId::new(id),
          incarnation,
          locality,
          endpoint_li,
          roles: NodeRoleMask::from_raw(roles),
          ready_roles: NodeRoleMask::from_raw(ready_roles),
          active,
        };
        TopoMut::Announce {
          update,
          grant_li: grant_li
            .into_iter()
            .map(|(shard_id, owner, epoch)| WireShardGrant {
              shard_id,
              owner,
              epoch,
            })
            .collect(),
          shard_count: 0,
          now: now_ms,
        }
      }
      WireTopoCmd::UpdateEndpoints {
        id,
        incarnation,
        ep_bytes,
        expected_ver,
        now_ms,
      } => TopoMut::UpdateEndpoints {
        id: NodeId::new(id),
        incarnation,
        endpoint_li: decode_endpoint_set(&ep_bytes).map_err(|e| Error::Invalid(e.to_string()))?,
        expected_ver: TopoVer(expected_ver),
        now: now_ms,
      },
      WireTopoCmd::UpsertGrant {
        shard,
        owner,
        epoch,
      } => TopoMut::UpsertGrant {
        shard: ShardId::new(shard),
        owner: NodeId::new(owner),
        epoch: Epoch::new(epoch),
      },
      WireTopoCmd::RemoveGrant { shard, owner } => TopoMut::RemoveGrant {
        shard: ShardId::new(shard),
        owner: NodeId::new(owner),
      },
      WireTopoCmd::BeginDrain {
        id,
        incarnation,
        now_ms,
      } => TopoMut::BeginDrain {
        id: NodeId::new(id),
        incarnation,
        now: now_ms,
      },
      WireTopoCmd::MarkDown {
        id,
        incarnation,
        now_ms,
      } => TopoMut::MarkDown {
        id: NodeId::new(id),
        incarnation,
        now: now_ms,
      },
    };
    self.state.exec(mut_cmd)
  }

  fn encode_snapshot(&self) -> Vec<u8> {
    let (_, sc, snap) = self.state.snapshot();
    let hwm_li = self
      .state
      .incarnation_hwm_map
      .iter()
      .map(|(k, v)| (k.0, *v))
      .collect();
    icode::encode(&WireTopoSnapshotBlob {
      shard_count: sc,
      snap_bytes: snap.encode(),
      hwm_li,
    })
  }

  fn install_snapshot_blob(&mut self, bytes: &[u8]) {
    if !bytes.is_empty()
      && let Ok(blob) = icode::decode::<WireTopoSnapshotBlob>(bytes)
      && let Ok(snap) = TopoSnapshot::decode(&blob.snap_bytes)
    {
      let _ = self.state.exec(TopoMut::MergeSnapshot {
        shard_count: blob.shard_count,
        snap: Box::new(snap),
      });
      for (nid, hwm) in blob.hwm_li {
        let id = NodeId::new(nid);
        if hwm
          > self
            .state
            .incarnation_hwm_map
            .get(&id)
            .copied()
            .unwrap_or(0)
        {
          self.state.incarnation_hwm_map.insert(id, hwm);
        }
      }
    }
  }

  fn apply_sync_event(&mut self, ev: WitnessTopoSync) {
    match ev {
      WitnessTopoSync::Commit { slot, payload } => {
        self.committed_slot = Some(slot);
        if let Ok(log) = icode::decode::<WireTopoLog>(&payload) {
          let out = self.apply_wire_cmd(log.cmd);
          self.key_req_map.retain(|_, v| *v != log.req_id);
          if let Some(tx) = self.pending_map.remove(&log.req_id) {
            send_mut_reply(tx, out);
          }
        }
      }
      WitnessTopoSync::Snapshot {
        through,
        state_byte,
      } => {
        self.committed_slot = Some(through);
        self.install_snapshot_blob(&state_byte);
      }
      WitnessTopoSync::ConfigChanged { slot } => {
        self.committed_slot = Some(slot);
      }
      WitnessTopoSync::State {
        committed_slot,
        fenced,
      } => {
        if let Some(slot) = committed_slot {
          self.committed_slot = Some(slot);
        }
        if fenced && !self.fenced {
          self.fenced = true;
          self.key_req_map.clear();
          self.early_drop_map.clear();
          self.hb_map.clear();
          self.inflight_down_map.clear();
          for (_, tx) in self.pending_map.drain() {
            send_mut_reply(tx, Err(Error::Server(String::from("witness fenced"))));
          }
          self.state.clear_waiters("witness fenced");
        }
      }
      WitnessTopoSync::ProposalDropped { key, reason } => {
        if let Some(req_id) = self.key_req_map.remove(&key) {
          if let Some(tx) = self.pending_map.remove(&req_id) {
            send_mut_reply(
              tx,
              Err(Error::Server(format!(
                "witness topo proposal dropped: {reason:?}"
              ))),
            );
          }
        } else if !self.pending_map.is_empty() {
          if self.early_drop_map.len() >= 256 {
            self.early_drop_map.clear();
          }
          self.early_drop_map.insert(key, reason);
        }
      }
    }
  }

  pub(super) fn record_heartbeat(&mut self, nid: u64, inc: u64) -> WireHeartbeatResp {
    if self.fenced {
      return (false, String::from("witness fenced"));
    }
    match self.state.view.member(NodeId::new(nid)) {
      Some(m) if m.incarnation == inc && m.state != MemberState::Down => {
        let was_empty = self.hb_map.is_empty();
        self.hb_map.insert(NodeId::new(nid), (inc, Instant::now()));
        if was_empty {
          self.hb_wake.notify_one();
        }
        (true, String::new())
      }
      _ => (false, String::from("stale or down member heartbeat")),
    }
  }
}

fn collect_expired_heartbeats(host: &Rc<RefCell<WitnessTopoHost>>) -> Vec<(NodeId, u64)> {
  let now = Instant::now();
  let mut h = host.borrow_mut();
  if h.fenced {
    h.hb_map.clear();
    h.inflight_down_map.clear();
    return Vec::new();
  }
  let self_nid = NodeId::new(u64::from(h.node_id));
  let (mut expired, mut stale_ids) = (Vec::new(), Vec::new());
  for (&nid, &(inc, last_at)) in &h.hb_map {
    if nid == self_nid {
      stale_ids.push(nid);
      continue;
    }
    match h.state.view.member(nid) {
      Some(m) if m.incarnation == inc && m.state != MemberState::Down => {
        if now.duration_since(last_at) >= HEARTBEAT_TIMEOUT
          && h.inflight_down_map.get(&nid).copied() != Some(inc)
        {
          expired.push((nid, inc));
        }
      }
      _ => stale_ids.push(nid),
    }
  }
  for nid in stale_ids {
    h.hb_map.remove(&nid);
  }
  for &(nid, inc) in &expired {
    h.inflight_down_map.insert(nid, inc);
  }
  expired
}

pub(super) async fn propose_topo_cmd(
  host: &Rc<RefCell<WitnessTopoHost>>,
  cmd: WireTopoCmd,
  stop: &Shutdown,
) -> Result<TopoMutOut> {
  let (relay, req_id, payload, reply_rx) = {
    let mut h = host.borrow_mut();
    if h.fenced {
      return Err(Error::Server(String::from("witness node is fenced")));
    }
    let seq = h.next_req_seq;
    h.next_req_seq = seq.saturating_add(1).max(1);
    let req_id = (u64::from(h.node_id) << 32) | (seq & 0xFFFF_FFFF);
    let (tx, rx) = mpmc::one_async();
    h.pending_map.insert(req_id, tx);
    (
      h.relay.clone(),
      req_id,
      icode::encode(&WireTopoLog { req_id, cmd }),
      rx,
    )
  };
  let h_drop = Rc::clone(host);
  let mut guard = DropGuard {
    on_drop: Some(move || {
      let mut h = h_drop.borrow_mut();
      h.pending_map.remove(&req_id);
      h.key_req_map.retain(|_, v| *v != req_id);
    }),
  };
  let ticket = relay
    .propose_topo(payload)
    .await
    .map_err(|e| Error::Server(format!("witness propose_topo failed: {e}")))?;
  let early_drop = {
    let mut h = host.borrow_mut();
    if let Some(reason) = h.early_drop_map.remove(&ticket.key) {
      Some(reason)
    } else {
      if h.pending_map.contains_key(&req_id) {
        h.key_req_map.insert(ticket.key, req_id);
      }
      None
    }
  };
  if let Some(reason) = early_drop {
    return Err(Error::Server(format!(
      "witness topo proposal dropped: {reason:?}"
    )));
  }
  match select(
    stop.wait(),
    select(sleep(CONSENSUS_PROPOSE_TIMEOUT), reply_rx.recv()),
  )
  .await
  {
    Either::Left(()) => Err(Error::Server(String::from("witness topology stopped"))),
    Either::Right(Either::Left(())) => {
      Err(Error::Server(String::from("witness topo commit timed out")))
    }
    Either::Right(Either::Right(Ok(res))) => {
      guard.on_drop = None;
      res
    }
    Either::Right(Either::Right(Err(_))) => {
      guard.on_drop = None;
      Err(Error::Server(String::from("witness commit reply dropped")))
    }
  }
}

async fn revoke_down_leases(
  host: &Rc<RefCell<WitnessTopoHost>>,
  nid: NodeId,
  shards: Vec<(u64, u64)>,
  stop: &Shutdown,
) {
  if shards.is_empty() {
    return;
  }
  let relay = host.borrow().relay.clone();
  let mut max_ttl_ms = 0_u64;
  for &(sid, old_ep) in &shards {
    if let LeaseRpcResp::View(Some(lv)) = relay
      .call_lease(WitnessLeaseOp::View {
        shard: sid,
        sync: true,
      })
      .await
      && lv.owner == Some(nid.0)
      && lv.epoch <= old_ep
    {
      max_ttl_ms = max_ttl_ms.max(lv.ttl_ms);
    }
  }
  if max_ttl_ms == 0
    || matches!(
      select(stop.wait(), sleep(Duration::from_millis(max_ttl_ms))).await,
      Either::Left(())
    )
  {
    return;
  }
  for (sid, old_ep) in shards {
    if let LeaseRpcResp::View(Some(lv)) = relay
      .call_lease(WitnessLeaseOp::View {
        shard: sid,
        sync: true,
      })
      .await
      && lv.owner == Some(nid.0)
      && lv.epoch <= old_ep
    {
      let _ = relay
        .call_lease(WitnessLeaseOp::Revoke {
          shard: sid,
          owner: nid.0,
          epoch: lv.epoch,
          seq: lv.seq,
        })
        .await;
    }
  }
}

pub(super) fn boot_witness_topo_impl(
  cfg: &DaemonCfg,
  _roles: ResolvedRoles,
  node_id: u32,
  relay: &WitnessRelayMesh,
  stop: &Shutdown,
) -> Result<(WitnessTopoHooks, ListenerHandle)> {
  let hb_wake = Rc::new(Notify::new());
  let host = Rc::new(RefCell::new(WitnessTopoHost {
    node_id,
    state: TopoState::new(
      cfg
        .node
        .shard_count
        .unwrap_or(DEFAULT_VIRTUAL_SHARD_CNT)
        .max(1),
    ),
    relay: relay.clone(),
    next_req_seq: 1,
    pending_map: HashMap::new(),
    key_req_map: HashMap::new(),
    early_drop_map: HashMap::new(),
    fenced: false,
    committed_slot: None,
    hb_map: HashMap::new(),
    inflight_down_map: HashMap::new(),
    hb_wake: Rc::clone(&hb_wake),
  }));
  let hooks = WitnessTopoHooks {
    rpc: Rc::new(WitnessTopoRpcHandler {
      host: Rc::clone(&host),
      stop: stop.clone(),
    }),
    host: Rc::clone(&host),
  };
  let (sweep_host, sweep_stop, sweep_wake) = (Rc::clone(&host), stop.clone(), Rc::clone(&hb_wake));
  let sweep_h = try_spawn_local_in(BACKGROUND_GROUP, async move {
    loop {
      let hit = if sweep_host.borrow().hb_map.is_empty() {
        select(sweep_stop.wait(), sweep_wake.notified()).await
      } else {
        select(sweep_stop.wait(), sleep(HEARTBEAT_SWEEP_INTERVAL)).await
      };
      if matches!(hit, Either::Left(())) {
        break;
      }
      for (nid, inc) in collect_expired_heartbeats(&sweep_host) {
        let (h_ref, s_ref) = (Rc::clone(&sweep_host), sweep_stop.clone());
        if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
          let shards: Vec<(u64, u64)> = h_ref
            .borrow()
            .state
            .view
            .snapshot()
            .shard_override_li
            .iter()
            .filter(|(_, ov, _)| ov.owner == nid)
            .map(|(sid, ov, _)| (sid.0, ov.epoch.0))
            .collect();
          let res = propose_topo_cmd(
            &h_ref,
            WireTopoCmd::MarkDown {
              id: nid.0,
              incarnation: inc,
              now_ms: now_ms(),
            },
            &s_ref,
          )
          .await;
          {
            let mut h = h_ref.borrow_mut();
            if h.inflight_down_map.get(&nid).copied() == Some(inc) {
              h.inflight_down_map.remove(&nid);
            }
            if res.is_ok()
              || h
                .state
                .view
                .member(nid)
                .is_none_or(|m| m.incarnation != inc || m.state == MemberState::Down)
            {
              h.hb_map.remove(&nid);
            }
          }
          if res.is_ok() {
            revoke_down_leases(&h_ref, nid, shards, &s_ref).await;
          }
        }) {
          log::warn!(
            "failed to spawn witness hb mark_down for node {}: {err}",
            nid.0
          );
          let mut h = sweep_host.borrow_mut();
          if h.inflight_down_map.get(&nid).copied() == Some(inc) {
            h.inflight_down_map.remove(&nid);
          }
        }
      }
    }
    Ok::<(), Error>(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn witness hb sweep: {err}")))?;
  let loop_stop = stop.clone();
  let topo_handle = try_spawn_local_in(BACKGROUND_GROUP, async move {
    loop_stop.wait().await;
    hb_wake.notify_one();
    if let Err(err) = sweep_h.await {
      log::warn!("witness hb sweep task exited abnormally: {err}");
    }
    let mut h = host.borrow_mut();
    h.key_req_map.clear();
    h.early_drop_map.clear();
    h.hb_map.clear();
    h.inflight_down_map.clear();
    for (_, tx) in h.pending_map.drain() {
      send_mut_reply(
        tx,
        Err(Error::Server(String::from("witness topology stopped"))),
      );
    }
    h.state.clear_waiters("witness topology stopped");
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn witness topo cleanup: {err}")))?;
  Ok((hooks, topo_handle))
}
