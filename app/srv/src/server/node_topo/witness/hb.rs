//! Heartbeat monitoring, lease revocation on failure, and witness topo proposal helpers.

use core::{
  cell::{Cell, RefCell},
  future::{Future, pending},
  pin::pin,
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use anydb_cluster_consensus::lease_sm::{host::WitnessLeaseOp, rpc::LeaseRpcResp};
use anydb_net::Shutdown;
use anydb_spi_cluster::MemberState;
use anydb_spi_type::{NodeId, TopoVer};
use hio_chan::mpmc;
use hio_exec::{Either, cold_pin, select, sleep, try_spawn_local_in};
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
  DropGuard, HbEntry, WireTopoCmd, WireTopoLog, WitnessTopoHooks, WitnessTopoHost,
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
// Allow cold-start cache/lease/mTLS initialization before the first heartbeat loop starts.
const JOINING_HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(60);
const HEARTBEAT_SWEEP_INTERVAL: Duration = Duration::from_millis(250);
const TOPO_GC_INTERVAL: Duration = Duration::from_secs(60);
// Trigger earlier consensus compaction when tombstone backlog grows large.
const TOMBSTONE_COMPACT_THRESHOLD: usize = 256;
const TOMBSTONE_PRESSURE_COOLDOWN: Duration = Duration::from_secs(1);

struct CompactGcState {
  prev_gc_ver: TopoVer,
  last_gc_at: Instant,
  last_pressure_at: Instant,
  inflight: Rc<Cell<bool>>,
}

fn next_compact_target(host: &WitnessTopoHost, gc: &mut CompactGcState) -> Option<u64> {
  if host.fenced || gc.inflight.get() {
    return None;
  }
  let cur_ver = host.state.view.ver();
  let gc_ver = host.state.view.tombstone_gc_ver();
  let tomb_cnt = host
    .state
    .view
    .shard_tombstone_len()
    .saturating_add(host.state.view.prefix_tombstone_len());
  let now = Instant::now();
  let elapsed = now.duration_since(gc.last_gc_at) >= TOPO_GC_INTERVAL;
  let pressure = tomb_cnt >= TOMBSTONE_COMPACT_THRESHOLD
    && now.duration_since(gc.last_pressure_at) >= TOMBSTONE_PRESSURE_COOLDOWN;
  if !elapsed && !pressure {
    return None;
  }
  let target = if pressure {
    gc.last_pressure_at = now;
    cur_ver
  } else {
    gc.prev_gc_ver
  };
  if elapsed {
    gc.last_gc_at = now;
    gc.prev_gc_ver = cur_ver;
  }
  if tomb_cnt == 0 || target <= gc_ver {
    return None;
  }
  Some(target.0)
}

fn next_sweep_wait(host: &WitnessTopoHost, now: Instant) -> Option<Duration> {
  let tomb_cnt = host
    .state
    .view
    .shard_tombstone_len()
    .saturating_add(host.state.view.prefix_tombstone_len());
  let best: Option<Duration> = (tomb_cnt > 0).then_some(TOPO_GC_INTERVAL);
  if host.fenced || host.hb_map.is_empty() {
    return best;
  }
  let mut hb_due = HEARTBEAT_TIMEOUT;
  for entry in host.hb_map.values() {
    let rem = if entry.state == MemberState::Joining || !entry.seen_hb {
      // Cold-starting or unseen members switch to `HEARTBEAT_TIMEOUT` upon their
      // first heartbeat without waking `hb_wake`, so cap wait at `HEARTBEAT_TIMEOUT`.
      HEARTBEAT_TIMEOUT
    } else {
      entry
        .last_at
        .checked_add(HEARTBEAT_TIMEOUT)
        .map_or(HEARTBEAT_TIMEOUT, |dl| dl.saturating_duration_since(now))
    };
    hb_due = hb_due.min(rem);
  }
  let capped_hb = hb_due.max(HEARTBEAT_SWEEP_INTERVAL);
  Some(best.map_or(capped_hb, |gc| gc.min(capped_hb)))
}

async fn wait_sweep_tick(wait_dur: Option<Duration>, wake: &Notify) {
  match wait_dur {
    Some(dur) => {
      let _ = select(wake.notified(), sleep(dur)).await;
    }
    None => wake.notified().await,
  }
}

async fn propose_compact_tombstones(
  host: Rc<RefCell<WitnessTopoHost>>,
  up_to_ver: u64,
  inflight: Rc<Cell<bool>>,
  stop: Shutdown,
) -> Result<()> {
  let _reset = DropGuard {
    on_drop: Some(move || inflight.set(false)),
  };
  let cmd = WireTopoCmd::CompactTombstones { up_to_ver };
  if let Err(err) = propose_topo_cmd(&host, cmd, &stop).await {
    log::debug!("witness topo tombstone compact skipped up_to={up_to_ver}: {err}");
  }
  Ok(())
}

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
  // Seed any live remote member not yet tracked in hb_map with seen_hb = false so a
  // cold-started or newly added witness waits JOINING_HEARTBEAT_TIMEOUT before timing it out.
  for member in view.cluster_topo().member_li.iter() {
    if member.id == self_nid || member.state == MemberState::Down {
      continue;
    }
    h.hb_map
      .entry(member.id)
      .and_modify(|entry| {
        if entry.incarnation != member.incarnation {
          *entry = HbEntry {
            incarnation: member.incarnation,
            state: member.state,
            last_at: now,
            seen_hb: false,
          };
        } else {
          if entry.state == MemberState::Joining && member.state != MemberState::Joining {
            entry.last_at = now;
          }
          entry.state = member.state;
        }
      })
      .or_insert(HbEntry {
        incarnation: member.incarnation,
        state: member.state,
        last_at: now,
        seen_hb: false,
      });
  }
  let inflight = &mut h.inflight_down_map;
  h.hb_map.retain(|&nid, entry| {
    let Some(member) = view.member(nid).filter(|m| {
      nid != self_nid && m.incarnation == entry.incarnation && m.state != MemberState::Down
    }) else {
      return false;
    };
    let timeout = if member.state == MemberState::Joining || !entry.seen_hb {
      JOINING_HEARTBEAT_TIMEOUT
    } else {
      HEARTBEAT_TIMEOUT
    };
    if now.duration_since(entry.last_at) >= timeout
      && inflight.get(&nid).copied() != Some(entry.incarnation)
    {
      inflight.insert(nid, entry.incarnation);
      expired.push((nid, entry.incarnation));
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
  propose_topo_cmd_inner(host, cmd, stop, pending()).await
}

pub(in super::super) async fn propose_topo_cmd_with_cancel(
  host: &Rc<RefCell<WitnessTopoHost>>,
  cmd: WireTopoCmd,
  stop: &Shutdown,
  cancel: impl Future<Output = ()>,
) -> Result<TopoMutOut> {
  propose_topo_cmd_inner(host, cmd, stop, cancel).await
}

async fn propose_topo_cmd_inner(
  host: &Rc<RefCell<WitnessTopoHost>>,
  cmd: WireTopoCmd,
  stop: &Shutdown,
  cancel: impl Future<Output = ()>,
) -> Result<TopoMutOut> {
  let mut cancel = pin!(cancel);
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
  let ticket = match select(cancel.as_mut(), relay.propose_topo(payload)).await {
    Either::Left(()) => return Err(Error::Stopped),
    Either::Right(res) => {
      res.map_err(|e| Error::Server(format!("witness propose_topo failed: {e}")))?
    }
  };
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
  match select(select(stop.wait(), cancel.as_mut()), wait).await {
    Either::Left(Either::Left(())) | Either::Left(Either::Right(())) => Err(Error::Stopped),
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
  let sweep_h = try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      let now = Instant::now();
      let mut gc_state = CompactGcState {
        prev_gc_ver: TopoVer(0),
        last_gc_at: now,
        last_pressure_at: now.checked_sub(TOMBSTONE_PRESSURE_COOLDOWN).unwrap_or(now),
        inflight: Rc::new(Cell::new(false)),
      };
      loop {
        let sweep_wait = next_sweep_wait(&sweep_host.borrow(), Instant::now());
        if matches!(
          select(sweep_stop.wait(), wait_sweep_tick(sweep_wait, &sweep_wake)).await,
          Either::Left(())
        ) {
          break;
        }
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
        let compact_target = next_compact_target(&sweep_host.borrow(), &mut gc_state);
        if let Some(up_to_ver) = compact_target {
          gc_state.inflight.set(true);
          let task = propose_compact_tombstones(
            Rc::clone(&sweep_host),
            up_to_ver,
            Rc::clone(&gc_state.inflight),
            sweep_stop.clone(),
          );
          if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, task) {
            log::warn!("witness topo compact spawn failed up_to={up_to_ver}: {err}");
            gc_state.inflight.set(false);
          }
        }
      }
      Ok::<(), Error>(())
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn witness hb sweep: {err}")))?;
  let loop_stop = stop.clone();
  let topo_handle = try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      loop_stop.wait().await;
      hb_wake.notify_one();
      if let Err(err) = sweep_h.await {
        log::warn!("witness hb sweep task exited abnormally: {err}");
      }
      host
        .borrow_mut()
        .shutdown_pending("witness topology stopped");
      Ok(())
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn witness topo cleanup: {err}")))?;
  Ok((hooks, topo_handle))
}

#[cfg(test)]
mod tests {
  use core::time::Duration;
  use std::{rc::Rc, time::Instant};

  use anydb_spi_cluster::MemberState;
  use anydb_spi_type::NodeId;
  use hio_sync::Notify;
  use ihash::{HashMap, HashMapExt};

  use super::{
    super::{
      DEFAULT_VIRTUAL_SHARD_CNT, HbEntry, WitnessTopoHost, drain_batch::DrainBatchMachine,
      format::FormatGuard, state::TopoState,
    },
    HEARTBEAT_SWEEP_INTERVAL, HEARTBEAT_TIMEOUT, next_sweep_wait,
  };
  use crate::server::node_witness::WitnessRelayMesh;

  fn dummy_host() -> WitnessTopoHost {
    WitnessTopoHost {
      node_id: 1,
      state: TopoState::new(DEFAULT_VIRTUAL_SHARD_CNT),
      format: FormatGuard::new(None),
      relay: WitnessRelayMesh::new(1),
      next_req_seq: 1,
      pending_map: HashMap::new(),
      key_req_map: HashMap::new(),
      early_drop_map: HashMap::new(),
      fenced: false,
      committed_slot: None,
      hb_map: HashMap::new(),
      inflight_down_map: HashMap::new(),
      hb_wake: Rc::new(Notify::new()),
      drain_batch: DrainBatchMachine::new(),
      drain_wake: Rc::new(Notify::new()),
    }
  }

  #[test]
  fn sweep_wait_scales_to_earliest_heartbeat_deadline() {
    let mut host = dummy_host();
    let now = Instant::now();
    assert_eq!(next_sweep_wait(&host, now), None);

    host.hb_map.insert(
      NodeId(2),
      HbEntry {
        incarnation: 1,
        state: MemberState::Active,
        last_at: now - Duration::from_millis(100),
        seen_hb: true,
      },
    );
    assert_eq!(
      next_sweep_wait(&host, now),
      Some(HEARTBEAT_TIMEOUT - Duration::from_millis(100))
    );

    host.hb_map.insert(
      NodeId(3),
      HbEntry {
        incarnation: 1,
        state: MemberState::Active,
        last_at: now - Duration::from_millis(3_950),
        seen_hb: true,
      },
    );
    assert_eq!(next_sweep_wait(&host, now), Some(HEARTBEAT_SWEEP_INTERVAL));

    host.hb_map.clear();
    host.hb_map.insert(
      NodeId(4),
      HbEntry {
        incarnation: 1,
        state: MemberState::Joining,
        last_at: now,
        seen_hb: false,
      },
    );
    assert_eq!(next_sweep_wait(&host, now), Some(HEARTBEAT_TIMEOUT));
  }
}
