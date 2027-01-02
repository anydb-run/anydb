//! Regression test for IF280: hard-stop restart must not leak prior-incarnation grants.

#![cfg(feature = "role-consensus")]

use core::time::Duration;
use std::{
  env,
  error::Error,
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket},
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cluster_consensus::lease_sm::rpc::{
  LeaseBeginHandoffReq, LeasePublishReq, LeaseRevokeReq, LeaseRpcResp, M_LEASE_BEGIN_HANDOFF,
  M_LEASE_PUBLISH, M_LEASE_REVOKE, SVC_LEASE,
};
use anydb_cluster_topo::{
  WireEndpoint, WireLocality, single_endpoint_set, to_wire_endpoint_li, to_wire_locality,
};
use anydb_net::Shutdown;
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{EngineId, Epoch, Locality, NetClass, NodeId, PlaneMask};
use anydb_srv::{
  config::{DaemonCfg, FileCfg, build_cfg, configure_cmd},
  role::{CompiledRoleMask, NodeRole, ResolvedRoles, validate_node_roles},
  server::{
    node_topo::{
      M_TOPO_ALLOC_INC, M_TOPO_ANNOUNCE, M_TOPO_SHARD_OP, SVC_TOPO, WireAllocIncReq,
      WireAllocIncResp, WireAnnounceReq, WireShardGrant, WireShardOpReq, WireSyncResp,
      fetch_snapshot_from_seeds,
    },
    node_witness::{
      WitnessBootOpts, WitnessRelayMesh, boot_node_witness_with_relay_and_cluster_identity,
    },
  },
};
use clap_args::clap::Command;
use hio::{PlatDriver, Runtime, current_net_core};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};

fn loopback_ep(core_id: u8) -> Result<PlainEndpoint<PlatDriver>, Box<dyn Error>> {
  Ok(PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    PlainCfg::new(DcidRoute::new(0, core_id)),
  )?)
}

fn ep_wire(s: &str) -> Result<Vec<WireEndpoint>, Box<dyn Error>> {
  let set = single_endpoint_set(s.parse()?, NetClass::Private, PlaneMask::ALL)?;
  Ok(to_wire_endpoint_li(&set))
}

fn loc_w() -> WireLocality {
  to_wire_locality(Locality::default())
}

fn free_peer_block_3() -> Result<SocketAddr, Box<dyn Error>> {
  for _ in 0..32 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr()?.port();
      if base < 65_000
        && let Ok(u1) = UdpSocket::bind(("127.0.0.1", base + 1))
        && let Ok(u2) = UdpSocket::bind(("127.0.0.1", base + 2))
      {
        drop((u0, u1, u2));
        return Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base));
      }
    }
  }
  Err("failed to allocate 3 consecutive UDP ports".into())
}

fn witness_test_dir(tag: &str) -> Result<PathBuf, Box<dyn Error>> {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-topo-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

fn mk_witness_cfg(
  dir: &Path,
  peer_base: SocketAddr,
) -> Result<(DaemonCfg, ResolvedRoles), Box<dyn Error>> {
  let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = build_cfg(&matches, FileCfg::default())?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Consensus];
  cfg.node.cluster_id = Some(1);
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.shard_count = Some(8);
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  Ok((cfg, roles))
}

async fn publish(
  rpc: &RpcClient<PlatDriver>,
  shard: u64,
  owner: u64,
  epoch: u64,
) -> Result<u64, Box<dyn Error>> {
  let timeout = Some(Duration::from_secs(5));
  let grant: LeaseRpcResp = rpc
    .unary(
      SVC_LEASE,
      M_LEASE_BEGIN_HANDOFF,
      &LeaseBeginHandoffReq { shard, owner },
      timeout,
    )
    .await?;
  if !matches!(grant, LeaseRpcResp::Grant { epoch: e, .. } if e == epoch) {
    return Err(format!("unexpected handoff grant: {grant:?}").into());
  }
  let published: LeaseRpcResp = rpc
    .unary(
      SVC_LEASE,
      M_LEASE_PUBLISH,
      &LeasePublishReq {
        shard,
        owner,
        epoch,
        ttl_ms: 30_000,
      },
      timeout,
    )
    .await?;
  match published {
    LeaseRpcResp::Grant { epoch: e, seq, .. } if e == epoch => Ok(seq),
    other => Err(format!("unexpected lease publish: {other:?}").into()),
  }
}

fn alloc_req(ep_li: Vec<WireEndpoint>) -> WireAllocIncReq {
  WireAllocIncReq {
    id: 11,
    locality: loc_w(),
    endpoint_li: ep_li,
    roles: NodeRoleMask::DATA.raw(),
    ready_roles: NodeRoleMask::EMPTY.raw(),
    active: false,
    now_ms: 1,
  }
}

fn announce_req(
  incarnation: u64,
  ep_li: Vec<WireEndpoint>,
  grant_li: Vec<WireShardGrant>,
) -> WireAnnounceReq {
  WireAnnounceReq {
    id: 11,
    incarnation,
    locality: loc_w(),
    endpoint_li: ep_li,
    roles: NodeRoleMask::DATA.raw(),
    ready_roles: NodeRoleMask::DATA.raw(),
    active: true,
    grant_li,
  }
}

#[test]
fn if280_hard_stop_restart_sanitizes_stale_grant_and_publishes_deferred()
-> Result<(), Box<dyn Error>> {
  let dir = witness_test_dir("hard-stop-grants")?;
  let peer_base = free_peer_block_3()?;
  let w_addr = SocketAddr::new(peer_base.ip(), peer_base.port() + 2);
  let (cfg, roles) = mk_witness_cfg(&dir, peer_base)?;
  let ep_li = ep_wire("127.0.0.1:19511")?;
  let res = Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let wh = boot_node_witness_with_relay_and_cluster_identity(
      &cfg,
      roles,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(WitnessRelayMesh::new(1)),
        cluster_identity: None,
      },
      &stop,
    )
    .await?
    .ok_or("witness boot returned no handle")?;
    let cli_ep = loopback_ep(9)?;
    let rpc = RpcClient::new(cli_ep.connect(w_addr).await?);

    let alloc1: WireAllocIncResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ALLOC_INC,
        &alloc_req(ep_li.clone()),
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await?;
    if !alloc1.ok {
      return Err(format!("alloc inc 1 failed: {}", alloc1.err).into());
    }
    let inc1 = alloc1.incarnation;
    let seq1 = publish(&rpc, 0, 11, 1).await?;
    let announce1_resp: WireSyncResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ANNOUNCE,
        &announce_req(
          inc1,
          ep_li.clone(),
          vec![WireShardGrant {
            shard_id: 0,
            owner: 11,
            epoch: 1,
          }],
        ),
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await?;
    if !matches!(announce1_resp, WireSyncResp::Snapshot { .. }) {
      return Err(format!("announce inc 1 failed: {announce1_resp:?}").into());
    }

    // Hard-stop restart announces a new incarnation while the old grant stays lease-published.
    let inc2 = inc1 + 1;
    let stale_resp: WireSyncResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ANNOUNCE,
        &announce_req(
          inc2,
          ep_li.clone(),
          vec![WireShardGrant {
            shard_id: 0,
            owner: 11,
            epoch: 1,
          }],
        ),
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await?;
    if !matches!(
      stale_resp,
      WireSyncResp::Err { ref message } if message.contains("stale grant from prior incarnation")
    ) {
      return Err(format!("stale grant must be rejected: {stale_resp:?}").into());
    }

    // Sanitized announcement carries no grants, then publishes the fresh grant after activation.
    let clean_resp: WireSyncResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ANNOUNCE,
        &announce_req(inc2, ep_li.clone(), Vec::new()),
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await?;
    if !matches!(clean_resp, WireSyncResp::Snapshot { .. }) {
      return Err(format!("clean announce failed: {clean_resp:?}").into());
    }
    // Revoke the epoch 1 lease so the fresh epoch 2 publish is deterministic.
    let revoked: LeaseRpcResp = rpc
      .unary(
        SVC_LEASE,
        M_LEASE_REVOKE,
        &LeaseRevokeReq {
          shard: 0,
          owner: 11,
          epoch: 1,
          seq: seq1,
        },
        Some(Duration::from_secs(5)),
      )
      .await?;
    if !matches!(revoked, LeaseRpcResp::Unit) {
      return Err(format!("unexpected lease revoke: {revoked:?}").into());
    }
    let _ = publish(&rpc, 0, 11, 2).await?;
    let grant_resp: WireSyncResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_SHARD_OP,
        &WireShardOpReq {
          shard_id: 0,
          owner: 11,
          epoch: 2,
          remove: false,
        },
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await?;
    if !matches!(grant_resp, WireSyncResp::Snapshot { .. }) {
      return Err(format!("deferred grant failed: {grant_resp:?}").into());
    }
    let (_, snap) = fetch_snapshot_from_seeds(&[w_addr], 0).await?;
    let member = snap
      .member_li
      .iter()
      .find(|m| m.id == NodeId(11))
      .ok_or("member 11 missing")?;
    if member.incarnation != inc2 {
      return Err(format!("member incarnation {} != {inc2}", member.incarnation).into());
    }
    let ov0 = snap
      .shard_override_li
      .iter()
      .find(|&&(shard, ..)| shard.0 == 0)
      .ok_or("shard 0 override missing")?;
    if (ov0.1.owner, ov0.1.epoch) != (NodeId(11), Epoch(2)) {
      return Err(format!("unexpected shard 0 override: {:?}", ov0.1).into());
    }

    stop.trigger();
    let _ = wh.await;
    Ok::<(), Box<dyn Error>>(())
  }));
  let _ = fs::remove_dir_all(&dir);
  res
}
