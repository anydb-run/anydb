//! Embedded consensus witness host, authoritative core-0 lease/topo state machine, and `SVC_LEASE` RPC (`P03` + `IF51` + `IF145`).

mod relay;
#[cfg(feature = "role-consensus")]
mod transport;

#[cfg(feature = "role-consensus")]
use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
#[cfg(all(feature = "role-consensus", unix))]
use std::{fs::File, os::fd::AsRawFd};
#[cfg(feature = "role-consensus")]
use std::{net::SocketAddr, path::Path, rc::Rc, time::Instant};

#[cfg(all(feature = "role-consensus", not(feature = "quic-mtls")))]
use hio::current_net_core;
#[cfg(feature = "role-consensus")]
use hio::fs::create_dir_all;
#[cfg(all(feature = "role-consensus", unix))]
use hio::fs::{open_opt, try_set_nocow_fd};
#[cfg(all(feature = "role-consensus", feature = "role-kv"))]
pub(in crate::server) use relay::WitnessLeaseOp;
#[cfg(feature = "role-consensus")]
pub(in crate::server) use relay::WitnessTopoSync;
pub use relay::{
  WitnessCtrlCmd, WitnessCtrlRx, WitnessCtrlTx, WitnessRelayMesh, WitnessStatus,
  cluster_spi_node_id, witness_ctrl_channel,
};
#[cfg(feature = "role-consensus")]
pub use relay::{cluster_memento_node_id, witness_peer_endpoint_sets};
#[cfg(feature = "role-consensus")]
use {
  anydb_cluster_consensus::{
    DriverErr as ConsensusDriverErr, HioFsDurableLog, WalIdentity, WitnessDriver, WitnessNetCfg,
    WitnessNode, WitnessStreamExtHandler,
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
  hio::PlatDriver,
  hio_chan::{MAsyncTx, mpmc},
  hio_ctrl::ExpBackoff,
  hio_exec::{Either, cold_pin, select, sleep, timeout, try_spawn_local_in},
  hio_sync::AbortSource,
  ihash::hash64,
  quepaxa_io::{ConsensusCfg, ConsensusErr},
};
#[cfg(all(feature = "role-consensus", not(feature = "quic-mtls")))]
use {
  hio_quic_plain::{PlainConn, PlainEndpointSet},
  transport::{bind_client_eps, ensure_plain_witness_allowed},
};
#[cfg(all(feature = "role-consensus", feature = "quic-mtls"))]
use {hio_rpc::PeerRpcConn, transport::PeerWitnessTransport};

#[cfg(feature = "role-consensus")]
use self::relay::{
  RelayTopoSink, WitnessCoreExtHandler, build_control_endpoint_set,
  witness_peer_endpoint_sets_with_endpoints,
};
#[cfg(all(feature = "role-consensus", not(feature = "quic-mtls")))]
use super::node::plain_cfg;
#[cfg(feature = "role-consensus")]
use super::{
  bootstrap::ListenerHandle,
  node::{now_ms, service_peer_addr},
  node_topo::{WitnessTopoHooks, boot_witness_topo},
  sched::BACKGROUND_GROUP,
};
#[cfg(feature = "role-consensus")]
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::ResolvedRoles,
};

#[cfg(all(feature = "role-consensus", feature = "quic-mtls"))]
type WitnessPeerConn = PeerRpcConn<PlatDriver>;
#[cfg(all(feature = "role-consensus", not(feature = "quic-mtls")))]
type WitnessPeerConn = PlainConn<PlatDriver>;
#[cfg(feature = "role-consensus")]
type ActiveWitnessNode = WitnessNode<PlatDriver, HioFsDurableLog<PlatDriver>, WitnessPeerConn>;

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
async fn exec_witness_ctrl(witness: &ActiveWitnessNode, cmd: WitnessCtrlCmd) {
  match cmd {
    WitnessCtrlCmd::Status { reply } => {
      let st = WitnessStatus {
        self_id: witness.self_id().0,
        local_addr: witness.local_addr().to_string(),
        member_li: witness.member_li().into_iter().map(|n| n.0).collect(),
        comm_peer_li: witness.comm_peer_li().into_iter().map(|n| n.0).collect(),
        fenced: witness.is_fenced(),
        committed_slot: witness.committed_slot().map(|s| s.0),
        term: witness.incarnation(),
        member_epoch: witness.cfg_epoch(),
        local_addr_li: witness
          .local_addr_li()
          .iter()
          .map(ToString::to_string)
          .collect(),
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
    WitnessCtrlCmd::AddCandidateEndpoints {
      peer_id,
      addr_li,
      reply,
    } => {
      let res = (|| -> Result<()> {
        let mid = cluster_memento_node_id(peer_id)?;
        let ep_set = build_control_endpoint_set(addr_li, None)?;
        witness.add_candidate_endpoints(mid, ep_set).map_err(|err| {
          Error::Server(format!(
            "witness add_candidate_endpoints `{peer_id}` failed: {err}"
          ))
        })
      })();
      send_ctrl_reply("add_candidate_endpoints", reply, res);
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
    WitnessCtrlCmd::TrySetPeerEndpoints {
      peer_id,
      addr_li,
      reply,
    } => {
      let res = (|| -> Result<()> {
        let mid = cluster_memento_node_id(peer_id)?;
        let ep_set = build_control_endpoint_set(addr_li, None)?;
        witness.try_set_peer_endpoints(mid, ep_set).map_err(|err| {
          Error::Server(format!(
            "witness try_set_peer_endpoints `{peer_id}` failed: {err}"
          ))
        })
      })();
      send_ctrl_reply("try_set_peer_endpoints", reply, res);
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
    WitnessCtrlCmd::BeginReconfigEndpoints {
      target_voter_li,
      candidate_li,
      reply,
    } => {
      let res = (|| -> Result<_> {
        let voters = target_voter_li
          .into_iter()
          .map(cluster_memento_node_id)
          .collect::<Result<Vec<_>>>()?;
        let cands = candidate_li
          .into_iter()
          .map(|(id, addr_li)| {
            Ok((
              cluster_memento_node_id(id)?,
              build_control_endpoint_set(addr_li, None)?,
            ))
          })
          .collect::<Result<Vec<_>>>()?;
        Ok((voters, cands))
      })();
      let outcome = match res {
        Ok((voters, cands)) => witness
          .begin_reconfig_endpoints(voters, cands)
          .await
          .map_err(|err| Error::Server(format!("witness begin_reconfig_endpoints failed: {err}"))),
        Err(err) => Err(err),
      };
      send_ctrl_reply("begin_reconfig_endpoints", reply, outcome);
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

/// Returns the effective witness listener addresses with the witness service port offset applied.
#[cfg(feature = "role-consensus")]
pub fn witness_listen_addrs(cfg: &DaemonCfg) -> Vec<SocketAddr> {
  let mut out = Vec::new();
  for base in cfg
    .dir_services
    .effective_peer_listen_li(cfg.node.peer_listen)
  {
    let addr = service_peer_addr(base, 2);
    if !out.contains(&addr) {
      out.push(addr);
    }
  }
  out
}

#[cfg(feature = "role-consensus")]
fn local_witness_cluster_id(cluster_identity: Option<[u8; 16]>) -> Result<u64> {
  let bytes = cluster_identity
    .filter(|id| *id != [0; 16])
    .ok_or_else(|| {
      Error::Server(String::from(
        "local witness requires a non-zero object store cluster identity",
      ))
    })?;
  let id = hash64(&bytes);
  if id == 0 {
    return Err(Error::Server(String::from(
      "local witness derived zero cluster_id from object store identity",
    )));
  }
  Ok(id)
}

#[cfg(feature = "role-consensus")]
struct WitnessNodeSpec<'a> {
  cluster_id: u64,
  node_id: u32,
  core_idx: usize,
  listen_addrs: &'a [SocketAddr],
  learner_mode: bool,
}

#[cfg(feature = "role-consensus")]
const DEFAULT_WITNESS_TICK_MS: u64 = 100;
#[cfg(feature = "role-consensus")]
const DEFAULT_WITNESS_HEARTBEAT_TICKS: u64 = 20;
#[cfg(feature = "role-consensus")]
const DEFAULT_WITNESS_RETRANSMIT_TICKS: u64 = 10;

#[cfg(feature = "role-consensus")]
fn resolve_witness_timing(
  heartbeat_ms: Option<u64>,
  net_cfg: &mut WitnessNetCfg,
) -> Result<(u64, u64)> {
  match heartbeat_ms {
    Some(0) => Err(Error::Invalid(String::from(
      "consensus.heartbeat_ms must be greater than zero",
    ))),
    Some(hb_ms) => {
      let tick_ms = (hb_ms / 2).clamp(1, 50);
      net_cfg.tick_interval = Duration::from_millis(tick_ms);
      let hb_ticks = (hb_ms / tick_ms).max(1);
      Ok((hb_ticks, hb_ticks.saturating_mul(2)))
    }
    None => {
      // Quiet default: 100 ms ticks, 2000 ms heartbeats (0 within the 1.6s quiesce
      // window), and 1000 ms retransmit while active.
      net_cfg.tick_interval = Duration::from_millis(DEFAULT_WITNESS_TICK_MS);
      Ok((
        DEFAULT_WITNESS_HEARTBEAT_TICKS,
        DEFAULT_WITNESS_RETRANSMIT_TICKS,
      ))
    }
  }
}

#[cfg(feature = "role-consensus")]
fn try_set_dir_nocow(dir: &Path) {
  #[cfg(unix)]
  if let Ok(dir_file) = File::open(dir) {
    let _ = try_set_nocow_fd(dir_file.as_raw_fd());
  }
  #[cfg(not(unix))]
  let _ = dir;
}

#[cfg(feature = "role-consensus")]
async fn try_set_empty_wal_nocow(wal_path: &Path) {
  #[cfg(unix)]
  if let Ok(wal_file) = open_opt().read(true).open(wal_path).await {
    if let Ok(st) = wal_file.stat().await
      && st.size == 0
    {
      let _ = try_set_nocow_fd(wal_file.as_raw_fd());
    }
    let _ = wal_file.close().await;
  }
  #[cfg(not(unix))]
  let _ = wal_path;
}

#[cfg(feature = "role-consensus")]
async fn start_witness_node(
  cfg: &DaemonCfg,
  spec: WitnessNodeSpec<'_>,
  peer_li: &[(u32, SocketAddr)],
) -> Result<Rc<ActiveWitnessNode>> {
  let Some(&primary_listen) = spec.listen_addrs.first() else {
    return Err(Error::Invalid(String::from(
      "witness node requires at least one listen address",
    )));
  };
  let identity = WalIdentity::new(spec.cluster_id, u64::from(spec.node_id)).ok_or_else(|| {
    Error::Invalid(String::from(
      "witness node requires non-zero cluster_id and node_id",
    ))
  })?;
  let base_dir = cfg
    .engine
    .shared
    .data_dir
    .as_ref()
    .ok_or_else(|| Error::Invalid(String::from("role-consensus requires data_dir")))?;
  let witness_dir = base_dir.join(format!("witness-node-{}", spec.node_id));
  let _ = create_dir_all(&witness_dir).await;
  try_set_dir_nocow(&witness_dir);
  let log = HioFsDurableLog::open_bound(hio::current_driver().clone(), witness_dir, identity)
    .await
    .map_err(|err| Error::Server(format!("witness log open failed: {err}")))?;
  try_set_empty_wal_nocow(&log.wal_path()).await;
  let self_id = cluster_memento_node_id(spec.node_id)?;
  let mut member_li = if spec.learner_mode {
    Vec::new()
  } else {
    vec![self_id]
  };
  for &(peer_id, _) in peer_li {
    let mid = cluster_memento_node_id(peer_id)?;
    if (!spec.learner_mode || mid != self_id) && !member_li.contains(&mid) {
      member_li.push(mid);
    }
  }
  if spec.learner_mode && member_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "consensus_learner requires at least one initial voter in consensus_peer_li",
    )));
  }
  let mut net_cfg = WitnessNetCfg::default();
  let (heartbeat_tick, retransmit_tick) =
    resolve_witness_timing(cfg.dir_services.heartbeat_ms, &mut net_cfg)?;
  let endpoints = cfg.dir_services.advertise_endpoint_li.as_ref();
  let peer_mtls = cfg.dir_services.peer_mtls.as_ref();
  let endpoint_sets = witness_peer_endpoint_sets_with_endpoints(spec.node_id, peer_li, endpoints)?;
  #[cfg(not(feature = "quic-mtls"))]
  ensure_plain_witness_allowed(peer_mtls, spec.listen_addrs, &endpoint_sets, endpoints)?;
  let cons_cfg = ConsensusCfg {
    self_id,
    member_li,
    retransmit_tick,
    heartbeat_tick,
    max_payload_byte: 64 * 1024,
  };
  let driver = if spec.learner_mode {
    WitnessDriver::open_learner_bound(cons_cfg, log, now_ms()).await
  } else {
    WitnessDriver::open_bound(cons_cfg, log, now_ms()).await
  }
  .map_err(|err| Error::Server(format!("witness driver open failed: {err}")))?;
  #[cfg(feature = "quic-mtls")]
  let witness = {
    let _ = primary_listen;
    let transport = PeerWitnessTransport::bind(
      spec.core_idx,
      spec.listen_addrs,
      peer_mtls,
      endpoints,
      &net_cfg,
    )?;
    Rc::new(
      WitnessNode::start_with_transport(driver, transport, net_cfg)
        .map_err(|err| Error::Server(format!("witness node start failed: {err}")))?,
    )
  };
  #[cfg(not(feature = "quic-mtls"))]
  let witness = {
    let net = current_net_core();
    let server_set = PlainEndpointSet::bind_all(net, spec.listen_addrs, plain_cfg(spec.core_idx))
      .map_err(|err| Error::Server(format!("witness bind failed: {err}")))?;
    let (client_ep, alt_client_ep) = bind_client_eps(
      primary_listen,
      spec.listen_addrs,
      spec.node_id,
      spec.core_idx,
      peer_li,
    )?;
    Rc::new(
      WitnessNode::start_multipath(driver, server_set, client_ep, alt_client_ep, net_cfg)
        .map_err(|err| Error::Server(format!("witness node start failed: {err}")))?,
    )
  };
  let comm_peers = witness.comm_peer_li();
  for (peer_id, ep_set) in endpoint_sets {
    let mid = cluster_memento_node_id(peer_id)?;
    if comm_peers.contains(&mid) {
      witness.try_set_peer_endpoints(mid, ep_set).map_err(|err| {
        Error::Server(format!(
          "witness try_set_peer_endpoints `{peer_id}` failed: {err}"
        ))
      })?;
    }
  }
  Ok(witness)
}

#[cfg(feature = "role-consensus")]
async fn propose_topo_with_retry(
  witness: &ActiveWitnessNode,
  stop: &Shutdown,
  payload: Vec<u8>,
) -> SpiDriverResult<ProposalTicket> {
  const RETRY_BUDGET: Duration = Duration::from_secs(5);
  const TOPO_RETRY_BACKOFF: ExpBackoff = ExpBackoff::new(2_000, 128_000, 6);
  let dl = Instant::now() + RETRY_BUDGET;
  let mut backoff = TOPO_RETRY_BACKOFF.state();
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
      Either::Right(Err(ConsensusDriverErr::Consensus(
        ConsensusErr::ReconfigInProgress | ConsensusErr::PipelineFull { .. },
      ))) => {
        let rem = dl.saturating_duration_since(Instant::now());
        if rem.is_zero() {
          return Err(SpiDriverErr::NoQuorum);
        }
        let step = backoff.next_equal_jitter().min(rem);
        if matches!(select(stop.wait(), sleep(step)).await, Either::Left(())) {
          return Err(SpiDriverErr::Fenced);
        }
      }
      Either::Right(Err(err)) => return Err(SpiDriverErr::from(err)),
    }
  }
}

#[cfg(feature = "role-consensus")]
async fn spawn_witness_loops(
  witness: Rc<ActiveWitnessNode>,
  relay_mesh: WitnessRelayMesh,
  ext_handler: Rc<WitnessCoreExtHandler>,
  topo_hooks: WitnessTopoHooks,
  topo_handle: ListenerHandle,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  type Host =
    WitnessLeaseHost<PlatDriver, HioFsDurableLog<PlatDriver>, RelayTopoSink, WitnessPeerConn>;
  let sink = RelayTopoSink {
    hooks: topo_hooks.clone(),
  };
  let host = Rc::new(RefCell::new(Host::new(Rc::clone(&witness), sink)));
  Host::drain_events_async(&host).await;

  let event_notify = witness.event_notify();
  let relay_stop = Shutdown::new();
  let (event_stop, propose_stop, host_loop) = (relay_stop.clone(), stop.clone(), Rc::clone(&host));
  let stopped_tx = relay_mesh.stopped_tx_slot.try_recv().ok();
  let (ext_clear, loop_witness) = (Rc::clone(&ext_handler), Rc::clone(&witness));
  let event_relay = relay_mesh.clone();

  let event_handle = try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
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
            Host::drain_events_async(&host_loop).await;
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
              Host::drain_events_async(&h).await;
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
          Either::Right(Either::Right(Either::Right(Ok((op, reply, cancel_rx))))) => {
            if cancel_rx.is_closed() {
              log::debug!("witness `lease_op` canceled before dispatch");
              continue;
            }
            let (h, hooks, sr) = (Rc::clone(&host_loop), topo_hooks.clone(), stop_tok.clone());
            let reply_slot = Rc::new(Cell::new(Some(reply)));
            let (task_reply, task_cancel) = (Rc::clone(&reply_slot), cancel_rx.clone());
            if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
              let reply = task_reply.take();
              let req_abort = sr.child();
              let req_tok = req_abort.token();
              let resp =
                relay::race_cancel(&req_abort, &task_cancel, Host::execute_op(&h, op, &req_tok))
                  .await;
              Host::drain_events_async(&h).await;
              Host::maybe_compact(&h, &sr, true, move || hooks.encode_snapshot());
              if let Some(tx) = reply {
                if let Some(resp) = resp {
                  relay::send_lease_reply(tx, resp, task_cancel.is_closed());
                } else {
                  log::debug!("witness `lease_op` canceled by client");
                }
              }
            }) {
              log::warn!("failed to spawn witness lease op task: {err}");
              if let Some(tx) = reply_slot.take() {
                relay::send_lease_reply(
                  tx,
                  LeaseRpcResp::Err(WireLeaseErr::NoQuorum),
                  cancel_rx.is_closed(),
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
      while let Ok((_op, reply, cancel_rx)) = event_relay.lease_req_rx.try_recv() {
        relay::send_lease_reply(
          reply,
          LeaseRpcResp::Err(WireLeaseErr::NoQuorum),
          cancel_rx.is_closed(),
        );
      }
      *ext_clear.topo_hooks.borrow_mut() = None;
      Ok::<(), Error>(())
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn witness relay loop: {err}")))?;

  let (ctrl_stop, ctrl_witness, ctrl_rx) = (
    stop.clone(),
    Rc::clone(&witness),
    relay_mesh.ctrl_rx.clone(),
  );
  let ctrl_handle = try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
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
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn witness control loop: {err}")))?;

  let task_stop = stop.clone();
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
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
      drop(witness);
      hio_exec::yield_now().await;
      Ok(())
    }),
  )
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
  let opts = WitnessBootOpts {
    node_id,
    core_idx,
    relay,
    cluster_identity: None,
  };
  boot_node_witness_inner(cfg, roles, opts, stop).await
}

/// Options for [`boot_node_witness_with_relay_and_cluster_identity`].
#[cfg(feature = "role-consensus")]
pub struct WitnessBootOpts {
  pub node_id: u32,
  pub core_idx: usize,
  pub relay: Option<WitnessRelayMesh>,
  pub cluster_identity: Option<[u8; 16]>,
}

/// Starts embedded witness consensus wired to `opts.relay` and binds the co-located local witness
/// to the object store's stable 128-bit cluster identity instead of any default value.
#[cfg(feature = "role-consensus")]
pub async fn boot_node_witness_with_relay_and_cluster_identity(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  opts: WitnessBootOpts,
  stop: &Shutdown,
) -> Result<Option<ListenerHandle>> {
  boot_node_witness_inner(cfg, roles, opts, stop).await
}

#[cfg(feature = "role-consensus")]
async fn boot_node_witness_inner(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  opts: WitnessBootOpts,
  stop: &Shutdown,
) -> Result<Option<ListenerHandle>> {
  if opts.core_idx != 0 {
    return Ok(None);
  }
  let peer_li: &[(u32, SocketAddr)] = if roles.consensus {
    &cfg.node.consensus_peer_li
  } else {
    &[]
  };
  let (listen_addrs, cluster_id) = if roles.consensus {
    let cluster_id =
      cfg.node.cluster_id.filter(|&id| id != 0).ok_or_else(|| {
        Error::Invalid(String::from("role-consensus requires non-zero cluster_id"))
      })?;
    let listen_addrs = witness_listen_addrs(cfg);
    if listen_addrs.is_empty() {
      return Err(Error::Invalid(String::from(
        "role-consensus requires peer_listen or peer_listen_li",
      )));
    }
    (listen_addrs, cluster_id)
  } else if roles.kv {
    if !cfg.node.consensus_peer_li.is_empty() {
      return Ok(None);
    }
    if !uses_local_witness(cfg, roles) {
      return Err(Error::Invalid(String::from(
        "role-kv requires non-empty consensus_peer_li or explicit role-consensus",
      )));
    }
    if cfg.node.cluster_id == Some(0) {
      return Err(Error::Invalid(String::from(
        "cluster_id must be greater than zero",
      )));
    }
    let addr: SocketAddr = "127.0.0.1:0"
      .parse()
      .map_err(|_| Error::Invalid(String::from("invalid local witness addr")))?;
    let cluster_id = match cfg.node.cluster_id.filter(|&id| id != 0) {
      Some(id) => id,
      None => local_witness_cluster_id(opts.cluster_identity)?,
    };
    (vec![addr], cluster_id)
  } else {
    return Ok(None);
  };

  let relay_mesh = match opts.relay {
    Some(mesh) => mesh,
    None => WitnessRelayMesh::new(1),
  };
  let learner = roles.consensus && cfg.node.consensus_learner;
  let spec = WitnessNodeSpec {
    cluster_id,
    node_id: opts.node_id,
    core_idx: opts.core_idx,
    listen_addrs: &listen_addrs,
    learner_mode: learner,
  };
  let witness = start_witness_node(cfg, spec, peer_li).await?;
  let ext_handler = Rc::new(WitnessCoreExtHandler {
    lease_req_tx: relay_mesh.lease_req_tx.clone(),
    stopped_rx: relay_mesh.stopped_rx.clone(),
    topo_hooks: RefCell::new(None),
  });
  witness.set_stream_ext_handler(Some(
    Rc::clone(&ext_handler) as Rc<dyn WitnessStreamExtHandler<_>>
  ));

  let (topo_hooks, topo_handle) = boot_witness_topo(cfg, roles, opts.node_id, &relay_mesh, stop)?;
  *ext_handler.topo_hooks.borrow_mut() = Some(topo_hooks.clone());

  Ok(Some(
    spawn_witness_loops(
      witness,
      relay_mesh,
      ext_handler,
      topo_hooks,
      topo_handle,
      stop,
    )
    .await?,
  ))
}

#[cfg(all(test, feature = "role-consensus"))]
mod tests {
  use core::{error::Error as CoreError, time::Duration};

  use anydb_cluster_consensus::WitnessNetCfg;

  use super::{
    DEFAULT_WITNESS_HEARTBEAT_TICKS, DEFAULT_WITNESS_RETRANSMIT_TICKS, DEFAULT_WITNESS_TICK_MS,
    resolve_witness_timing,
  };

  #[test]
  fn witness_timing_uses_quiet_defaults_and_preserves_explicit_override()
  -> Result<(), Box<dyn CoreError>> {
    let mut cfg = WitnessNetCfg::default();
    let (hb, retx) = resolve_witness_timing(None, &mut cfg)?;
    assert_eq!(
      cfg.tick_interval,
      Duration::from_millis(DEFAULT_WITNESS_TICK_MS)
    );
    assert_eq!(
      (hb, retx),
      (
        DEFAULT_WITNESS_HEARTBEAT_TICKS,
        DEFAULT_WITNESS_RETRANSMIT_TICKS
      )
    );

    let mut fast_cfg = WitnessNetCfg::default();
    let (hb_fast, retx_fast) = resolve_witness_timing(Some(35), &mut fast_cfg)?;
    assert_eq!(fast_cfg.tick_interval, Duration::from_millis(17));
    assert_eq!((hb_fast, retx_fast), (2, 4));

    assert!(resolve_witness_timing(Some(0), &mut cfg).is_err());
    Ok(())
  }
}
