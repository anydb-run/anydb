//! Heartbeat monitoring, lease revocation on failure, and witness topo proposal helpers.

use core::{
  cell::{Cell, RefCell},
  future::{Future, pending},
  pin::pin,
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use anydb_cluster_consensus::lease_sm::{
  host::{EarlyOutcomeRing, WitnessLeaseOp},
  rpc::LeaseRpcResp,
};
use anydb_net::Shutdown;
use anydb_spi_cluster::MemberState;
use anydb_spi_type::{NodeId, TopoVer};
use hio_chan::mpmc;
use hio_ctrl::{BackoffState, ExpBackoff};
use hio_exec::{Either, cold_pin, join_wave, select, sleep, try_spawn_local_in};
use hio_sync::{AbortSource, AbortToken, Gate, Notify, Semaphore};
use ihash::{HashMap, HashMapExt};

use super::{
  super::{
    DEFAULT_VIRTUAL_SHARD_CNT, ROUTE_ALG_MEMENTO_V1,
    drain_batch::DrainBatchMachine,
    format::{FormatGuard, validate_shard_format},
    state::{TopoMutOut, TopoState},
    witness_rpc::WitnessTopoRpcHandler,
  },
  DropGuard, HbEntry, WireTopoCmd, WireTopoLog, WitnessTopoHooks, WitnessTopoHost, elapsed_ms_sat,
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
const DOWN_RETRY_INIT: Duration = Duration::from_millis(250);
const DOWN_RETRY_MAX: Duration = Duration::from_secs(10);
const MAX_HB_INFLIGHT_TASKS: usize = 128;
const REVOKE_WAVE_WIDTH: usize = 16;

pub(super) fn new_down_retry_backoff() -> BackoffState {
  ExpBackoff::from_duration(DOWN_RETRY_INIT, DOWN_RETRY_MAX).state()
}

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
    let rem = if let Some(retry_at) = entry.next_retry_at {
      retry_at.saturating_duration_since(now)
    } else if entry.state == MemberState::Joining || !entry.seen_hb {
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
            retry_backoff: new_down_retry_backoff(),
            next_retry_at: None,
          };
        } else {
          if entry.state == MemberState::Joining && member.state != MemberState::Joining {
            entry.last_at = now;
            entry.next_retry_at = None;
          }
          entry.state = member.state;
        }
      })
      .or_insert_with(|| HbEntry {
        incarnation: member.incarnation,
        state: member.state,
        last_at: now,
        seen_hb: false,
        retry_backoff: new_down_retry_backoff(),
        next_retry_at: None,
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
    let retry_ready = entry.next_retry_at.is_none_or(|at| now >= at);
    if retry_ready
      && now.duration_since(entry.last_at) >= timeout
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
  let (relay, req_key, payload, reply_rx) = {
    let mut h = host.borrow_mut();
    if h.fenced {
      return Err(Error::Server("witness node is fenced".into()));
    }
    let req_inc = h.incarnation;
    let mut seq = h.next_req_seq;
    let req_id = loop {
      let candidate = (u64::from(h.node_id) << 32) | (seq & 0xFFFF_FFFF);
      seq = seq.wrapping_add(1);
      if seq == 0 {
        seq = 1;
      }
      if !h.pending_map.contains_key(&(candidate, req_inc)) {
        h.next_req_seq = seq;
        break candidate;
      }
    };
    let req_key = (req_id, req_inc);
    let (tx, rx) = mpmc::one_async();
    h.pending_map.insert(req_key, tx);
    let payload = icode::encode(&WireTopoLog {
      req_id,
      cmd,
      req_incarnation: req_inc,
    });
    (h.relay.clone(), req_key, payload, rx)
  };
  let h_drop = Rc::clone(host);
  let mut guard = DropGuard {
    on_drop: Some(move || {
      let mut h = h_drop.borrow_mut();
      h.pending_map.remove(&req_key);
      h.key_req_map.retain(|_, v| *v != req_key);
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
    if let Some(Err(reason)) = h.early_drop_ring.take(ticket.key) {
      return Err(Error::Server(format!(
        "witness topo proposal dropped: {reason:?}"
      )));
    }
    if h.pending_map.contains_key(&req_key) {
      h.key_req_map.insert(ticket.key, req_key);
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
  abort_tok: &AbortToken,
) {
  if shards.is_empty() || stop.hit() || abort_tok.is_aborted() {
    return;
  }
  let relay = host.borrow().relay.clone();
  let view_futs = shards.into_iter().map(|(shard, old_ep)| {
    let relay = relay.clone();
    let stop = stop.clone();
    let abort_tok = abort_tok.clone();
    async move {
      let op = WitnessLeaseOp::View { shard, sync: true };
      let resp = match select(
        select(stop.wait(), abort_tok.aborted()),
        relay.call_lease(op),
      )
      .await
      {
        Either::Left(_) => return None,
        Either::Right(resp) => resp,
      };
      if let LeaseRpcResp::View(Some(lv)) = resp
        && lv.owner == Some(nid.0)
        && lv.epoch <= old_ep
      {
        Some((shard, old_ep, lv.ttl_ms))
      } else {
        None
      }
    }
  });
  let mut pending: Vec<(u64, u64, u64)> = match select(
    select(stop.wait(), abort_tok.aborted()),
    join_wave(view_futs, REVOKE_WAVE_WIDTH),
  )
  .await
  {
    Either::Left(_) => return,
    Either::Right(list) => list.into_iter().flatten().collect(),
  };
  if pending.is_empty() {
    return;
  }
  pending.sort_unstable_by_key(|&(_, _, ttl_ms)| ttl_ms);
  let started = Instant::now();
  let mut idx = 0_usize;
  while idx < pending.len() {
    let target_ttl = pending[idx].2;
    let rem = Duration::from_millis(target_ttl).saturating_sub(started.elapsed());
    if !rem.is_zero()
      && matches!(
        select(select(stop.wait(), abort_tok.aborted()), sleep(rem)).await,
        Either::Left(_)
      )
    {
      return;
    }
    let elapsed_ms = elapsed_ms_sat(started).max(target_ttl);
    let batch_start = idx;
    while idx < pending.len() && pending[idx].2 <= elapsed_ms {
      idx += 1;
    }
    let revoke_futs = pending[batch_start..idx].iter().map(|&(shard, old_ep, _)| {
      let relay = relay.clone();
      let stop = stop.clone();
      let abort_tok = abort_tok.clone();
      async move {
        let op = WitnessLeaseOp::View { shard, sync: true };
        let resp = match select(
          select(stop.wait(), abort_tok.aborted()),
          relay.call_lease(op),
        )
        .await
        {
          Either::Left(_) => return,
          Either::Right(resp) => resp,
        };
        if let LeaseRpcResp::View(Some(lv)) = resp
          && lv.owner == Some(nid.0)
          && lv.epoch <= old_ep
        {
          let rev = WitnessLeaseOp::Revoke {
            shard,
            owner: nid.0,
            epoch: lv.epoch,
            seq: lv.seq,
          };
          if let Either::Right(LeaseRpcResp::Err(err)) = select(
            select(stop.wait(), abort_tok.aborted()),
            relay.call_lease(rev),
          )
          .await
          {
            log::debug!("witness revoke failed for {}: {err:?}", nid.0);
          }
        }
      }
    });
    if matches!(
      select(
        select(stop.wait(), abort_tok.aborted()),
        join_wave(revoke_futs, REVOKE_WAVE_WIDTH),
      )
      .await,
      Either::Left(_)
    ) {
      return;
    }
  }
}

async fn handle_expired_hb(
  host: Rc<RefCell<WitnessTopoHost>>,
  nid: NodeId,
  inc: u64,
  stop: Shutdown,
  abort_tok: AbortToken,
) -> Result<()> {
  // Snapshot announced overrides before `MarkDown` clears them, then merge any unannounced leases.
  let mut by_shard: HashMap<u64, u64> = host
    .borrow()
    .state
    .owned_grants_for(nid)
    .into_iter()
    .collect();
  let cmd = WireTopoCmd::MarkDown {
    id: nid.0,
    incarnation: inc,
    now_ms: now_ms().max(1),
  };
  let res = propose_topo_cmd_with_cancel(&host, cmd, &stop, abort_tok.aborted()).await;
  let shards = {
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
    } else if let Some(entry) = h.hb_map.get_mut(&nid)
      && entry.incarnation == inc
    {
      let delay = entry.retry_backoff.next_equal_jitter();
      entry.next_retry_at = Some(Instant::now() + delay);
      h.hb_wake.notify_one();
    }
    if res.is_ok() {
      for (sid, ep) in h.state.retired_grants_for(nid) {
        by_shard
          .entry(sid)
          .and_modify(|cur| *cur = (*cur).max(ep))
          .or_insert(ep);
      }
      by_shard.into_iter().collect()
    } else {
      Vec::new()
    }
  };
  if !shards.is_empty() {
    revoke_down_leases(&host, nid, shards, &stop, &abort_tok).await;
  }
  Ok(())
}

pub(in super::super) fn boot_witness_topo_impl(
  cfg: &DaemonCfg,
  _roles: ResolvedRoles,
  node_id: u32,
  incarnation: u64,
  relay: &WitnessRelayMesh,
  stop: &Shutdown,
) -> Result<(WitnessTopoHooks, ListenerHandle)> {
  if let Some(sc) = cfg.node.shard_count {
    validate_shard_format(sc, ROUTE_ALG_MEMENTO_V1)?;
  }
  let hb_wake = Rc::new(Notify::new());
  let host = Rc::new(RefCell::new(WitnessTopoHost {
    node_id,
    incarnation,
    state: TopoState::new(cfg.node.shard_count.unwrap_or(DEFAULT_VIRTUAL_SHARD_CNT)),
    format: FormatGuard::new(cfg.node.shard_count),
    relay: relay.clone(),
    next_req_seq: 1,
    pending_map: HashMap::new(),
    key_req_map: HashMap::new(),
    early_drop_ring: EarlyOutcomeRing::default(),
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
  let hb_gate = Rc::new(Gate::new());
  let hb_sem = Rc::new(Semaphore::new(MAX_HB_INFLIGHT_TASKS));
  let hb_abort = AbortSource::new();
  let (sweep_host, sweep_stop, sweep_wake, sweep_gate, sweep_sem, sweep_tok) = (
    Rc::clone(&host),
    stop.clone(),
    Rc::clone(&hb_wake),
    Rc::clone(&hb_gate),
    Rc::clone(&hb_sem),
    hb_abort.token(),
  );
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
          let Ok(permit) = sweep_sem.try_acquire_owned(1) else {
            log::warn!("witness hb inflight limit reached for {}", nid.0);
            let mut h = sweep_host.borrow_mut();
            if h.inflight_down_map.get(&nid).copied() == Some(inc) {
              h.inflight_down_map.remove(&nid);
            }
            continue;
          };
          let Ok(guard) = sweep_gate.enter_owned() else {
            break;
          };
          let task = handle_expired_hb(
            Rc::clone(&sweep_host),
            nid,
            inc,
            sweep_stop.clone(),
            sweep_tok.clone(),
          );
          if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
            let _permit = permit;
            let _guard = guard;
            task.await
          }) {
            log::warn!("witness hb mark_down spawn failed {}: {err}", nid.0);
            let mut h = sweep_host.borrow_mut();
            if h.inflight_down_map.get(&nid).copied() == Some(inc) {
              h.inflight_down_map.remove(&nid);
            }
          }
        }
        let compact_target = next_compact_target(&sweep_host.borrow(), &mut gc_state);
        if let Some(up_to_ver) = compact_target
          && let (Ok(permit), Ok(guard)) =
            (sweep_sem.try_acquire_owned(1), sweep_gate.enter_owned())
        {
          gc_state.inflight.set(true);
          let task = propose_compact_tombstones(
            Rc::clone(&sweep_host),
            up_to_ver,
            Rc::clone(&gc_state.inflight),
            sweep_stop.clone(),
          );
          if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
            let _permit = permit;
            let _guard = guard;
            task.await
          }) {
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
      hb_abort.abort();
      hb_gate.close().await;
      host
        .borrow_mut()
        .shutdown_pending("witness topology stopped");
      Ok(())
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn witness topo cleanup: {err}")))?;
  Ok((hooks, topo_handle))
}
