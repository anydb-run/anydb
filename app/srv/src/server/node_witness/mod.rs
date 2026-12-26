//! Embedded consensus witness host, authoritative core-0 lease/topo state machine, and `SVC_LEASE` RPC (`P03` + `IF51` + `IF145`).

mod relay;

#[cfg(feature = "role-consensus")]
use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
#[cfg(feature = "role-consensus")]
use std::{
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
  rc::Rc,
  time::Instant,
};

#[cfg(all(feature = "role-consensus", feature = "role-kv"))]
pub(in crate::server) use relay::WitnessLeaseOp;
pub use relay::{
  WitnessCtrlCmd, WitnessCtrlRx, WitnessCtrlTx, WitnessRelayMesh, WitnessStatus,
  cluster_spi_node_id, witness_ctrl_channel,
};
#[cfg(feature = "role-consensus")]
pub(in crate::server) use relay::{WitnessTopoSync, cluster_memento_node_id};
#[cfg(feature = "role-consensus")]
use {
  anydb_cluster_consensus::{
    DriverErr as ConsensusDriverErr, HioFsDurableLog, WitnessDriver, WitnessExtHandler,
    WitnessNetCfg, WitnessNode,
    lease_sm::{
      host::{TAG_TOPO, WitnessLeaseHost},
      rpc::{LeaseRpcResp, WireLeaseErr},
    },
  },
  anydb_net::Shutdown,
  anydb_spi_cluster::{
    DriverErr as SpiDriverErr, DriverResult as SpiDriverResult, ProposalTicket, Slot as SpiSlot,
    ValueKey as SpiValueKey,
  },
  anydb_spi_type::NodeId as SpiNodeId,
  hio::{
    Either, PlatDriver, current_net_core, select,
    time::{sleep, timeout},
    try_spawn_local_in,
  },
  hio_chan::{MAsyncTx, mpmc},
  hio_quic_plain::PlainEndpoint,
  hio_sync::AbortSource,
  quepaxa_io::{ConsensusCfg, ConsensusErr},
};

#[cfg(feature = "role-consensus")]
use self::relay::{RelayTopoSink, WitnessCoreExtHandler};
#[cfg(feature = "role-consensus")]
use super::{
  bootstrap::ListenerHandle,
  node::{now_ms, plain_cfg, service_peer_addr},
  node_topo::WitnessTopoHooks,
  sched::BACKGROUND_GROUP,
};
#[cfg(feature = "role-consensus")]
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::ResolvedRoles,
};

#[cfg(feature = "role-consensus")]
fn send_ctrl_reply<T: Send>(op: &str, reply: MAsyncTx<mpmc::One<T>>, val: T) {
  if reply.try_send(val).is_err() {
    log::debug!("witness ctrl `{op}` caller dropped reply channel");
  }
}

#[cfg(feature = "role-consensus")]
fn send_dispatch_reply<T: Send>(op: &str, reply: MAsyncTx<mpmc::One<T>>, val: T) {
  if reply.try_send(val).is_err() {
    log::warn!("witness `{op}` reply channel closed before completion");
  }
}

#[cfg(feature = "role-consensus")]
async fn exec_witness_ctrl(
  witness: &WitnessNode<PlatDriver, HioFsDurableLog<PlatDriver>>,
  cmd: WitnessCtrlCmd,
) {
  match cmd {
    WitnessCtrlCmd::Status { reply } => {
      let st = WitnessStatus {
        self_id: witness.self_id().0,
        local_addr: witness.local_addr().to_string(),
        member_li: witness.member_li().into_iter().map(|n| n.0).collect(),
        comm_peer_li: witness.comm_peer_li().into_iter().map(|n| n.0).collect(),
        fenced: witness.is_fenced(),
        committed_slot: witness.committed_slot().map(|s| s.0),
      };
      send_ctrl_reply("status", reply, Ok(st));
    }
    WitnessCtrlCmd::AddCandidate {
      peer_id,
      addr,
      reply,
    } => {
      let res = cluster_memento_node_id(peer_id).and_then(|mid| {
        witness
          .add_candidate(mid, addr)
          .map_err(|err| Error::Server(format!("witness add_candidate `{peer_id}` failed: {err}")))
      });
      send_ctrl_reply("add_candidate", reply, res);
    }
    WitnessCtrlCmd::TrySetPeerAddr {
      peer_id,
      addr,
      reply,
    } => {
      let res = cluster_memento_node_id(peer_id).and_then(|mid| {
        witness.try_set_peer_addr(mid, addr).map_err(|err| {
          Error::Server(format!(
            "witness try_set_peer_addr `{peer_id}` failed: {err}"
          ))
        })
      });
      send_ctrl_reply("try_set_peer_addr", reply, res);
    }
    WitnessCtrlCmd::BeginReconfig {
      target_voters,
      candidate_addrs,
      reply,
    } => {
      let res = (|| -> Result<_> {
        let voters = target_voters
          .into_iter()
          .map(cluster_memento_node_id)
          .collect::<Result<Vec<_>>>()?;
        let cands = candidate_addrs
          .into_iter()
          .map(|(id, addr)| cluster_memento_node_id(id).map(|mid| (mid, addr)))
          .collect::<Result<Vec<_>>>()?;
        Ok((voters, cands))
      })();
      let outcome = match res {
        Ok((voters, cands)) => witness
          .begin_reconfig(voters, cands)
          .await
          .map_err(|err| Error::Server(format!("witness begin_reconfig failed: {err}"))),
        Err(err) => Err(err),
      };
      send_ctrl_reply("begin_reconfig", reply, outcome);
    }
    WitnessCtrlCmd::RemoveCandidate { peer_id, reply } => {
      let res = cluster_memento_node_id(peer_id).and_then(|mid| {
        witness.remove_candidate(mid).map_err(|err| {
          Error::Server(format!(
            "witness remove_candidate `{peer_id}` failed: {err}"
          ))
        })
      });
      send_ctrl_reply("remove_candidate", reply, res);
    }
  }
}

#[cfg(feature = "role-consensus")]
fn ephemeral_client_addr(listen_addr: SocketAddr) -> SocketAddr {
  if listen_addr.is_ipv6() {
    SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0)
  } else {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)
  }
}

#[cfg(feature = "role-consensus")]
async fn start_witness_node(
  cfg: &DaemonCfg,
  node_id: u32,
  core_idx: usize,
  listen_addr: SocketAddr,
  learner_mode: bool,
  peer_li: &[(u32, SocketAddr)],
) -> Result<Rc<WitnessNode<PlatDriver, HioFsDurableLog<PlatDriver>>>> {
  let base_dir = cfg
    .engine
    .data_dir
    .as_ref()
    .ok_or_else(|| Error::Invalid(String::from("role-consensus requires data_dir")))?;
  let witness_dir = base_dir.join(format!("witness-node-{node_id}"));
  let log = HioFsDurableLog::open(hio::current_driver().clone(), witness_dir)
    .await
    .map_err(|err| Error::Server(format!("witness log open failed: {err}")))?;
  let self_id = cluster_memento_node_id(node_id)?;
  let mut member_li = if learner_mode {
    Vec::new()
  } else {
    vec![self_id]
  };
  for &(peer_id, _) in peer_li {
    let mid = cluster_memento_node_id(peer_id)?;
    if (!learner_mode || mid != self_id) && !member_li.contains(&mid) {
      member_li.push(mid);
    }
  }
  if learner_mode && member_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "consensus_learner requires at least one initial voter in consensus_peer_li",
    )));
  }
  if cfg.dir_services.election_timeout_ms.is_some() {
    return Err(Error::Invalid(String::from(
      "consensus.election_timeout_ms is not supported by leaderless witness consensus",
    )));
  }
  let mut net_cfg = WitnessNetCfg::default();
  let (heartbeat_tick, retransmit_tick) = match cfg.dir_services.heartbeat_ms {
    Some(0) => {
      return Err(Error::Invalid(String::from(
        "consensus.heartbeat_ms must be greater than zero",
      )));
    }
    Some(hb_ms) => {
      let tick_ms = (hb_ms / 2).clamp(1, 50);
      net_cfg.tick_interval = Duration::from_millis(tick_ms);
      let hb_ticks = (hb_ms / tick_ms).max(1);
      (hb_ticks, hb_ticks.saturating_mul(2))
    }
    None => (2_u64, 4_u64),
  };
  let cons_cfg = ConsensusCfg {
    self_id,
    member_li,
    retransmit_tick,
    heartbeat_tick,
    max_payload_byte: 64 * 1024,
  };
  let driver = if learner_mode {
    WitnessDriver::open_learner(cons_cfg, log, now_ms()).await
  } else {
    WitnessDriver::open(cons_cfg, log, now_ms()).await
  }
  .map_err(|err| Error::Server(format!("witness driver open failed: {err}")))?;
  let server_ep = PlainEndpoint::bind(current_net_core(), listen_addr, plain_cfg(core_idx))
    .map_err(|err| Error::Server(format!("witness bind `{listen_addr}` failed: {err}")))?;
  let client_ep = PlainEndpoint::bind(
    current_net_core(),
    ephemeral_client_addr(listen_addr),
    plain_cfg(core_idx),
  )
  .map_err(|err| Error::Server(format!("witness client ep bind failed: {err}")))?;
  let witness = Rc::new(
    WitnessNode::start(driver, server_ep, client_ep, net_cfg)
      .map_err(|err| Error::Server(format!("witness node start failed: {err}")))?,
  );
  let comm_peers = witness.comm_peer_li();
  for &(peer_id, addr) in peer_li {
    if peer_id != node_id {
      let mid = cluster_memento_node_id(peer_id)?;
      if comm_peers.contains(&mid) {
        witness.try_set_peer_addr(mid, addr).map_err(|err| {
          Error::Server(format!(
            "witness try_set_peer_addr `{peer_id}` failed: {err}"
          ))
        })?;
      }
    }
  }
  Ok(witness)
}

#[cfg(feature = "role-consensus")]
async fn propose_topo_with_retry(
  witness: &WitnessNode<PlatDriver, HioFsDurableLog<PlatDriver>>,
  stop: &Shutdown,
  payload: Vec<u8>,
) -> SpiDriverResult<ProposalTicket> {
  const RETRY_BUDGET: Duration = Duration::from_secs(5);
  let dl = Instant::now() + RETRY_BUDGET;
  let mut backoff_ms = 2_u64;
  loop {
    match select(stop.wait(), witness.propose(payload.clone())).await {
      Either::Left(()) => return Err(SpiDriverErr::Fenced),
      Either::Right(Ok((key, slot))) => {
        return Ok(ProposalTicket {
          key: SpiValueKey {
            origin: SpiNodeId(key.origin.0),
            incarnation: key.incarnation,
            seq: key.seq,
          },
          slot: SpiSlot(slot.0),
        });
      }
      Either::Right(Err(ConsensusDriverErr::Consensus(ConsensusErr::ReconfigInProgress))) => {
        let rem = dl.saturating_duration_since(Instant::now());
        if rem.is_zero() {
          return Err(SpiDriverErr::NoQuorum);
        }
        let step = Duration::from_millis(backoff_ms).min(rem);
        backoff_ms = backoff_ms.saturating_mul(2).min(128);
        if matches!(select(stop.wait(), sleep(step)).await, Either::Left(())) {
          return Err(SpiDriverErr::Fenced);
        }
      }
      Either::Right(Err(err)) => return Err(SpiDriverErr::from(err)),
    }
  }
}

#[cfg(feature = "role-consensus")]
fn spawn_witness_loops(
  witness: Rc<WitnessNode<PlatDriver, HioFsDurableLog<PlatDriver>>>,
  relay_mesh: WitnessRelayMesh,
  ext_handler: Rc<WitnessCoreExtHandler>,
  topo_hooks: WitnessTopoHooks,
  topo_handle: ListenerHandle,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  type Host = WitnessLeaseHost<PlatDriver, HioFsDurableLog<PlatDriver>, RelayTopoSink>;
  let sink = RelayTopoSink {
    hooks: topo_hooks.clone(),
  };
  let host = Rc::new(RefCell::new(Host::new(Rc::clone(&witness), sink)));
  host.borrow_mut().drain_events();

  let event_notify = witness.event_notify();
  let relay_stop = Shutdown::new();
  let (event_stop, propose_stop, host_loop) = (relay_stop.clone(), stop.clone(), Rc::clone(&host));
  let stopped_tx = relay_mesh.stopped_tx_slot.try_recv().ok();
  let (ext_clear, loop_witness) = (Rc::clone(&ext_handler), Rc::clone(&witness));
  let event_relay = relay_mesh.clone();

  let event_handle = try_spawn_local_in(BACKGROUND_GROUP, async move {
    let _stop_guard = stopped_tx;
    let abort_src = AbortSource::new();
    let stop_tok = abort_src.token();
    loop {
      let next = select(
        event_stop.wait(),
        select(
          event_notify.notified(),
          select(
            event_relay.topo_req_rx.recv(),
            event_relay.lease_req_rx.recv(),
          ),
        ),
      )
      .await;
      match next {
        Either::Left(()) => break,
        Either::Right(Either::Left(())) => {
          host_loop.borrow_mut().drain_events();
          let sf = topo_hooks.clone();
          Host::maybe_compact(&host_loop, &stop_tok, true, move || sf.encode_snapshot());
        }
        Either::Right(Either::Right(Either::Left(Ok((topo_payload, reply))))) => {
          let (w, h, s, hooks) = (
            Rc::clone(&loop_witness),
            Rc::clone(&host_loop),
            propose_stop.clone(),
            topo_hooks.clone(),
          );
          let sr = stop_tok.clone();
          let reply_slot = Rc::new(Cell::new(Some(reply)));
          let task_reply = Rc::clone(&reply_slot);
          if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
            let reply = task_reply.take();
            let mut tagged = Vec::with_capacity(1 + topo_payload.len());
            tagged.push(TAG_TOPO);
            tagged.extend_from_slice(&topo_payload);
            let res = propose_topo_with_retry(&w, &s, tagged).await;
            h.borrow_mut().drain_events();
            Host::maybe_compact(&h, &sr, true, move || hooks.encode_snapshot());
            if let Some(tx) = reply {
              send_dispatch_reply("topo_propose", tx, res);
            }
          }) {
            log::warn!("failed to spawn witness topo propose task: {err}");
            if let Some(tx) = reply_slot.take() {
              send_dispatch_reply("topo_propose_rejected", tx, Err(SpiDriverErr::Fenced));
            }
          }
        }
        Either::Right(Either::Right(Either::Right(Ok((op, reply))))) => {
          let (h, hooks, sr) = (Rc::clone(&host_loop), topo_hooks.clone(), stop_tok.clone());
          let reply_slot = Rc::new(Cell::new(Some(reply)));
          let task_reply = Rc::clone(&reply_slot);
          if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
            let reply = task_reply.take();
            let resp = Host::execute_op(&h, op, &sr).await;
            h.borrow_mut().drain_events();
            Host::maybe_compact(&h, &sr, true, move || hooks.encode_snapshot());
            if let Some(tx) = reply {
              send_dispatch_reply("lease_op", tx, resp);
            }
          }) {
            log::warn!("failed to spawn witness lease op task: {err}");
            if let Some(tx) = reply_slot.take() {
              send_dispatch_reply(
                "lease_op_rejected",
                tx,
                LeaseRpcResp::Err(WireLeaseErr::NoQuorum),
              );
            }
          }
        }
        Either::Right(Either::Right(_)) => break,
      }
    }
    abort_src.abort();
    drop(_stop_guard);
    while let Ok((_payload, reply)) = event_relay.topo_req_rx.try_recv() {
      send_dispatch_reply("topo_propose_drain", reply, Err(SpiDriverErr::Fenced));
    }
    while let Ok((_op, reply)) = event_relay.lease_req_rx.try_recv() {
      send_dispatch_reply(
        "lease_op_drain",
        reply,
        LeaseRpcResp::Err(WireLeaseErr::NoQuorum),
      );
    }
    *ext_clear.topo_hooks.borrow_mut() = None;
    Ok::<(), Error>(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn witness relay loop: {err}")))?;

  let (ctrl_stop, ctrl_witness, ctrl_rx) = (
    stop.clone(),
    Rc::clone(&witness),
    relay_mesh.ctrl_rx.clone(),
  );
  let ctrl_handle = try_spawn_local_in(BACKGROUND_GROUP, async move {
    loop {
      match select(ctrl_stop.wait(), ctrl_rx.recv()).await {
        Either::Left(()) | Either::Right(Err(_)) => break,
        Either::Right(Ok(cmd)) => exec_witness_ctrl(&ctrl_witness, cmd).await,
      }
    }
    while let Ok(cmd) = ctrl_rx.try_recv() {
      drop(cmd);
    }
    Ok::<(), Error>(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn witness control loop: {err}")))?;

  let task_stop = stop.clone();
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    const KV_LEASE_SHUTDOWN_BUDGET: Duration = Duration::from_millis(1_200);
    task_stop.wait().await;
    let mut kv_waiters = Vec::new();
    while let Ok(rx) = relay_mesh.kv_reg_rx.try_recv() {
      kv_waiters.push(rx);
    }
    if !kv_waiters.is_empty() {
      let dl = Instant::now() + KV_LEASE_SHUTDOWN_BUDGET;
      for rx in kv_waiters {
        let rem = dl.saturating_duration_since(Instant::now());
        if rem.is_zero() {
          break;
        }
        let _ = timeout(rem, rx.recv()).await;
      }
    }
    relay_stop.trigger();
    witness.shutdown().await;
    let _ = event_handle.await;
    let _ = ctrl_handle.await;
    let _ = topo_handle.await;
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn witness lifecycle loop: {err}")))
}

/// Returns `true` when this node hosts a local co-located or dedicated witness replica.
#[cfg(feature = "role-consensus")]
pub(super) fn uses_local_witness(cfg: &DaemonCfg, roles: ResolvedRoles) -> bool {
  if roles.consensus {
    return cfg!(feature = "role-consensus");
  }
  roles.kv
    && roles.obj
    && cfg.node.consensus_peer_li.is_empty()
    && cfg.node.kv_peer_li.is_empty()
    && cfg.node.obj_peer_li.is_empty()
    && !cfg.node.consensus_learner
    && cfg!(feature = "role-consensus")
}

/// Starts embedded witness consensus (`quepaxa_io::Replica` via `WitnessNode`) on `core_idx == 0`.
#[cfg(feature = "role-consensus")]
pub async fn boot_node_witness(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  node_id: u32,
  core_idx: usize,
  stop: &Shutdown,
) -> Result<Option<ListenerHandle>> {
  boot_node_witness_with_relay(cfg, roles, node_id, core_idx, None, stop).await
}

/// Starts embedded witness consensus wired to `relay` (`IF51` + `IF143` + `IF145`) on `core_idx == 0`.
#[cfg(feature = "role-consensus")]
pub async fn boot_node_witness_with_relay(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  node_id: u32,
  core_idx: usize,
  relay: Option<WitnessRelayMesh>,
  stop: &Shutdown,
) -> Result<Option<ListenerHandle>> {
  if core_idx != 0 {
    return Ok(None);
  }
  let listen_addr = if roles.consensus {
    let peer_base = cfg
      .node
      .peer_listen
      .ok_or_else(|| Error::Invalid(String::from("role-consensus requires peer_listen")))?;
    service_peer_addr(peer_base, 2)
  } else if roles.kv {
    if !cfg.node.consensus_peer_li.is_empty() {
      return Ok(None);
    }
    if !uses_local_witness(cfg, roles) {
      return Err(Error::Invalid(String::from(
        "role-kv requires non-empty consensus_peer_li or explicit role-consensus",
      )));
    }
    "127.0.0.1:0"
      .parse()
      .map_err(|_| Error::Invalid(String::from("invalid local witness addr")))?
  } else {
    return Ok(None);
  };

  let relay_mesh = match relay {
    Some(mesh) => mesh,
    None => WitnessRelayMesh::new(1),
  };
  let peer_li: &[(u32, SocketAddr)] = if roles.consensus {
    &cfg.node.consensus_peer_li
  } else {
    &[]
  };
  let learner = roles.consensus && cfg.node.consensus_learner;
  let witness = start_witness_node(cfg, node_id, core_idx, listen_addr, learner, peer_li).await?;
  let ext_handler = Rc::new(WitnessCoreExtHandler {
    lease_req_tx: relay_mesh.lease_req_tx.clone(),
    stopped_rx: relay_mesh.stopped_rx.clone(),
    topo_hooks: RefCell::new(None),
  });
  witness.set_ext_handler(Some(
    Rc::clone(&ext_handler) as Rc<dyn WitnessExtHandler<PlatDriver>>
  ));

  let (topo_hooks, topo_handle) =
    super::node_topo::boot_witness_topo(cfg, roles, node_id, &relay_mesh, stop)?;
  *ext_handler.topo_hooks.borrow_mut() = Some(topo_hooks.clone());

  Ok(Some(spawn_witness_loops(
    witness,
    relay_mesh,
    ext_handler,
    topo_hooks,
    topo_handle,
    stop,
  )?))
}
