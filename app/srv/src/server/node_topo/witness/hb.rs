//! Heartbeat monitoring, lease revocation on failure, and witness topo proposal helpers.

use core::{cell::RefCell, time::Duration};
use std::{rc::Rc, time::Instant};

use anydb_cluster_consensus::lease_sm::{host::WitnessLeaseOp, rpc::LeaseRpcResp};
use anydb_net::Shutdown;
use anydb_spi_cluster::MemberState;
use anydb_spi_type::NodeId;
use hio_chan::mpmc;
use hio_exec::{Either, select, sleep, try_spawn_local_in};
use hio_sync::Notify;
use ihash::{HashMap, HashMapExt};

use super::{
  super::{
    DEFAULT_VIRTUAL_SHARD_CNT,
    drain_batch::DrainBatchMachine,
    format::FormatGuard,
    state::{TopoMutOut, TopoState},
    witness_rpc::WitnessTopoRpcHandler,
  },
  DropGuard, WireTopoCmd, WireTopoLog, WitnessTopoHooks, WitnessTopoHost,
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::ResolvedRoles,
  server::{
    bootstrap::ListenerHandle, node::now_ms, node_witness::WitnessRelayMesh,
    sched::BACKGROUND_GROUP,
  },
};

const CONSENSUS_PROPOSE_TIMEOUT: Duration = Duration::from_secs(5);
const HEARTBEAT_TIMEOUT: Duration = Duration::from_millis(4_000);
const HEARTBEAT_SWEEP_INTERVAL: Duration = Duration::from_millis(250);

fn collect_expired_heartbeats(host: &Rc<RefCell<WitnessTopoHost>>) -> Vec<(NodeId, u64)> {
  let now = Instant::now();
  let mut guard = host.borrow_mut();
  let h = &mut *guard;
  if h.fenced {
    h.hb_map.clear();
    h.inflight_down_map.clear();
    return Vec::new();
  }
  let self_nid = NodeId(u64::from(h.node_id));
  let mut expired = Vec::new();
  let view = &h.state.view;
  // Seed any live remote member that has never heartbeated to this witness (e.g. crashed
  // right after joining or before witness restart) so timeout detection covers it.
  for member in view.cluster_topo().member_li.iter() {
    if member.id == self_nid || member.state == MemberState::Down {
      continue;
    }
    h.hb_map
      .entry(member.id)
      .and_modify(|entry| {
        if entry.0 != member.incarnation {
          *entry = (member.incarnation, now);
        }
      })
      .or_insert((member.incarnation, now));
  }
  let inflight = &mut h.inflight_down_map;
  h.hb_map.retain(|&nid, &mut (inc, last_at)| {
    if nid == self_nid
      || !view
        .member(nid)
        .is_some_and(|m| m.incarnation == inc && m.state != MemberState::Down)
    {
      return false;
    }
    if now.duration_since(last_at) >= HEARTBEAT_TIMEOUT && inflight.get(&nid).copied() != Some(inc)
    {
      inflight.insert(nid, inc);
      expired.push((nid, inc));
    }
    true
  });
  expired
}

pub(in super::super) async fn propose_topo_cmd(
  host: &Rc<RefCell<WitnessTopoHost>>,
  cmd: WireTopoCmd,
  stop: &Shutdown,
) -> Result<TopoMutOut> {
  let (relay, req_id, payload, reply_rx) = {
    let mut h = host.borrow_mut();
    if h.fenced {
      return Err(Error::Server("witness node is fenced".into()));
    }
    let seq = h.next_req_seq;
    h.next_req_seq = seq.saturating_add(1).max(1);
    let req_id = (u64::from(h.node_id) << 32) | (seq & 0xFFFF_FFFF);
    let (tx, rx) = mpmc::one_async();
    h.pending_map.insert(req_id, tx);
    let payload = icode::encode(&WireTopoLog {
      req_id,
      cmd,
      check_lease: true,
      check_member: true,
    });
    (h.relay.clone(), req_id, payload, rx)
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
  {
    let mut h = host.borrow_mut();
    if let Some(reason) = h.early_drop_map.remove(&ticket.key) {
      return Err(Error::Server(format!(
        "witness topo proposal dropped: {reason:?}"
      )));
    }
    if h.pending_map.contains_key(&req_id) {
      h.key_req_map.insert(ticket.key, req_id);
    }
  }
  let wait = select(sleep(CONSENSUS_PROPOSE_TIMEOUT), reply_rx.recv());
  match select(stop.wait(), wait).await {
    Either::Left(()) => Err(Error::Stopped),
    Either::Right(Either::Left(())) => Err(Error::Server("witness topo commit timed out".into())),
    Either::Right(Either::Right(r)) => {
      guard.on_drop = None;
      r.map_err(|_| Error::Server("witness commit reply dropped".into()))?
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
  for &(shard, old_ep) in &shards {
    let op = WitnessLeaseOp::View { shard, sync: true };
    if let LeaseRpcResp::View(Some(lv)) = relay.call_lease(op).await
      && lv.owner == Some(nid.0)
      && lv.epoch <= old_ep
    {
      max_ttl_ms = max_ttl_ms.max(lv.ttl_ms);
    }
  }
  let wait = sleep(Duration::from_millis(max_ttl_ms));
  if max_ttl_ms == 0 || matches!(select(stop.wait(), wait).await, Either::Left(())) {
    return;
  }
  for (shard, old_ep) in shards {
    let op = WitnessLeaseOp::View { shard, sync: true };
    if let LeaseRpcResp::View(Some(lv)) = relay.call_lease(op).await
      && lv.owner == Some(nid.0)
      && lv.epoch <= old_ep
    {
      let rev = WitnessLeaseOp::Revoke {
        shard,
        owner: nid.0,
        epoch: lv.epoch,
        seq: lv.seq,
      };
      let _ = relay.call_lease(rev).await;
    }
  }
}

async fn handle_expired_hb(
  host: Rc<RefCell<WitnessTopoHost>>,
  nid: NodeId,
  inc: u64,
  stop: Shutdown,
) -> Result<()> {
  let shards: Vec<(u64, u64)> = host
    .borrow()
    .state
    .view
    .snapshot()
    .shard_override_li
    .iter()
    .filter(|(_, ov, _)| ov.owner == nid)
    .map(|(sid, ov, _)| (sid.0, ov.epoch.0))
    .collect();
  let cmd = WireTopoCmd::MarkDown {
    id: nid.0,
    incarnation: inc,
    now_ms: now_ms(),
  };
  let res = propose_topo_cmd(&host, cmd, &stop).await;
  {
    let mut h = host.borrow_mut();
    if h.inflight_down_map.get(&nid).copied() == Some(inc) {
      h.inflight_down_map.remove(&nid);
    }
    let gone = h
      .state
      .view
      .member(nid)
      .is_none_or(|m| m.incarnation != inc || m.state == MemberState::Down);
    if res.is_ok() || gone {
      h.hb_map.remove(&nid);
    }
  }
  if res.is_ok() {
    revoke_down_leases(&host, nid, shards, &stop).await;
  }
  Ok(())
}

pub(in super::super) fn boot_witness_topo_impl(
  cfg: &DaemonCfg,
  _roles: ResolvedRoles,
  node_id: u32,
  relay: &WitnessRelayMesh,
  stop: &Shutdown,
) -> Result<(WitnessTopoHooks, ListenerHandle)> {
  let hb_wake = Rc::new(Notify::new());
  let host = Rc::new(RefCell::new(WitnessTopoHost {
    node_id,
    state: TopoState::new(cfg.node.shard_count.unwrap_or(DEFAULT_VIRTUAL_SHARD_CNT)),
    format: FormatGuard::new(cfg.node.shard_count),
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
    drain_batch: DrainBatchMachine::new(),
    drain_wake: Rc::new(Notify::new()),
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
    while !matches!(
      if sweep_host.borrow().hb_map.is_empty() {
        select(sweep_stop.wait(), sweep_wake.notified()).await
      } else {
        select(sweep_stop.wait(), sleep(HEARTBEAT_SWEEP_INTERVAL)).await
      },
      Either::Left(())
    ) {
      for (nid, inc) in collect_expired_heartbeats(&sweep_host) {
        let task = handle_expired_hb(Rc::clone(&sweep_host), nid, inc, sweep_stop.clone());
        if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, task) {
          log::warn!("witness hb mark_down spawn failed {}: {err}", nid.0);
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
    host
      .borrow_mut()
      .shutdown_pending("witness topology stopped");
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn witness topo cleanup: {err}")))?;
  Ok((hooks, topo_handle))
}
