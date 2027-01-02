//! Edge-case regression tests for `CS1_31` down-member lease revocation transitions and retry wakeup.

use core::{error::Error, time::Duration};
use std::net::SocketAddr;

use anydb_net::Shutdown;
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_type::NodeId;
use anydb_srv::server::{
  ListenerHandle,
  node_topo::{
    M_TOPO_ALLOC_INC, M_TOPO_HEARTBEAT, M_TOPO_LIFECYCLE, SVC_TOPO, WireAllocIncReq,
    WireAllocIncResp, WireHeartbeatReq, WireHeartbeatResp, WireLifecycleReq, WireSyncResp,
    fetch_snapshot_from_seeds,
  },
  node_witness::{
    WitnessBootOpts, WitnessRelayMesh, boot_node_witness_with_relay_and_cluster_identity,
  },
};
use hio::{
  PlatDriver, Runtime,
  time::{sleep, timeout},
};
use hio_rpc::{CallOpts, RpcClient};

use super::{
  TIMEOUT, TempDir, free_peer_block, loopback_ep, peer_offset,
  state_and_perf::{publish_test_lease, view_lease_owner},
  wire_net, witness_cfg,
};

#[test]
fn cs1_31_draining_to_down_same_incarnation_revokes_announced_lease() -> super::TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let dir = TempDir::new("cs1_31_drain_to_down")?;
    let w_base = free_peer_block()?;
    let w_addr = peer_offset(w_base, 2);
    let (cfg, roles) = witness_cfg(dir.path(), w_base, Some(8), Some(50))?;
    let stop = Shutdown::new();
    let handle = boot_node_witness_with_relay_and_cluster_identity(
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
    .ok_or("missing witness handle")?;

    let ep = loopback_ep(25)?;
    let conn = ep.connect(w_addr).await?;
    let rpc = RpcClient::new(conn.clone());
    let (loc, ep_li) = wire_net(19_865)?;
    let alloc: WireAllocIncResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ALLOC_INC,
        &WireAllocIncReq {
          id: 9,
          locality: loc,
          endpoint_li: ep_li,
          roles: NodeRoleMask::DATA.raw(),
          ready_roles: NodeRoleMask::DATA.raw(),
          active: true,
          now_ms: 1,
        },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await?;
    assert!(alloc.ok);

    publish_test_lease(&rpc, 3, 9, 450).await?;
    let upsert: WireSyncResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_LIFECYCLE,
        &WireLifecycleReq::UpsertGrant {
          shard_id: 3,
          owner: 9,
          epoch: 1,
        },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await?;
    assert!(matches!(upsert, WireSyncResp::Snapshot { .. }));

    let hb: WireHeartbeatResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_HEARTBEAT,
        &WireHeartbeatReq {
          node_id: 9,
          incarnation: 1,
        },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await?;
    assert!(hb.ok);

    let drain: WireSyncResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_LIFECYCLE,
        &WireLifecycleReq::BeginDrain {
          node_id: 9,
          incarnation: 1,
          now_ms: 2,
        },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await?;
    assert!(matches!(drain, WireSyncResp::Snapshot { .. }));

    let (_, drain_snap) = fetch_snapshot_from_seeds(&[w_addr], 0).await?;
    let drain_member = drain_snap
      .member_li
      .iter()
      .find(|m| m.id == NodeId(9))
      .ok_or("missing draining member")?;
    assert_eq!(drain_member.incarnation, 1);
    assert_eq!(drain_member.state, MemberState::Draining);
    assert_eq!(view_lease_owner(&rpc, 3).await?, Some(9));

    timeout(Duration::from_secs(12), async {
      loop {
        let (_, snap) = fetch_snapshot_from_seeds(&[w_addr], 0).await?;
        if snap
          .member_li
          .iter()
          .any(|m| m.id == NodeId(9) && m.incarnation == 1 && m.state == MemberState::Down)
        {
          break Ok::<_, Box<dyn Error>>(());
        }
        sleep(Duration::from_millis(25)).await;
      }
    })
    .await??;

    timeout(Duration::from_secs(12), async {
      while view_lease_owner(&rpc, 3).await?.is_some() {
        sleep(Duration::from_millis(40)).await;
      }
      Ok::<_, Box<dyn Error>>(())
    })
    .await??;

    conn.close().await;
    stop.trigger();
    timeout(TIMEOUT, handle).await???;
    Ok(())
  }))
}

struct ThreeWitnessCluster {
  _dirs: [TempDir; 3],
  bases: [u16; 3],
  peers: Vec<(u32, SocketAddr)>,
  handles: Vec<ListenerHandle>,
  stops: Vec<Shutdown>,
  dir2_path: std::path::PathBuf,
}

async fn boot_three_witness_cluster(prefix: &str) -> Result<ThreeWitnessCluster, Box<dyn Error>> {
  let dir1 = TempDir::new(&format!("{prefix}_w1"))?;
  let dir2 = TempDir::new(&format!("{prefix}_w2"))?;
  let dir3 = TempDir::new(&format!("{prefix}_w3"))?;
  let dir2_path = dir2.path().to_path_buf();
  let bases = [free_peer_block()?, free_peer_block()?, free_peer_block()?];
  let peers = vec![
    (1_u32, peer_offset(bases[0], 2)),
    (2_u32, peer_offset(bases[1], 2)),
    (3_u32, peer_offset(bases[2], 2)),
  ];
  let mut handles = Vec::new();
  let mut stops = Vec::new();
  for (nid, base, dir) in [
    (1_u32, bases[0], dir1.path()),
    (2_u32, bases[1], dir2.path()),
    (3_u32, bases[2], dir3.path()),
  ] {
    let (mut cfg, roles) = witness_cfg(dir, base, Some(8), Some(50))?;
    cfg.engine.shared.node_id = Some(nid);
    cfg.node.consensus_peer_li = peers.clone();
    let stop = Shutdown::new();
    let h = boot_node_witness_with_relay_and_cluster_identity(
      &cfg,
      roles,
      WitnessBootOpts {
        node_id: nid,
        core_idx: 0,
        relay: Some(WitnessRelayMesh::new(1)),
        cluster_identity: None,
      },
      &stop,
    )
    .await?
    .ok_or("missing witness handle")?;
    stops.push(stop);
    handles.push(h);
  }
  Ok(ThreeWitnessCluster {
    _dirs: [dir1, dir2, dir3],
    bases,
    peers,
    handles,
    stops,
    dir2_path,
  })
}

async fn register_lease_and_wait_down(
  rpc1: &RpcClient<PlatDriver>,
  w1_addr: SocketAddr,
  shard_id: u32,
  node_id: u32,
) -> Result<(), Box<dyn Error>> {
  let (loc, ep_li) = wire_net(19_866)?;
  let alloc: WireAllocIncResp = rpc1
    .unary_with_opts(
      SVC_TOPO,
      M_TOPO_ALLOC_INC,
      &WireAllocIncReq {
        id: node_id,
        locality: loc,
        endpoint_li: ep_li,
        roles: NodeRoleMask::DATA.raw(),
        ready_roles: NodeRoleMask::DATA.raw(),
        active: true,
        now_ms: 1,
      },
      CallOpts::default().with_timeout(TIMEOUT),
    )
    .await?;
  assert!(alloc.ok);

  publish_test_lease(rpc1, u64::from(shard_id), u64::from(node_id), 300).await?;
  let upsert: WireSyncResp = rpc1
    .unary_with_opts(
      SVC_TOPO,
      M_TOPO_LIFECYCLE,
      &WireLifecycleReq::UpsertGrant {
        shard_id,
        owner: node_id,
        epoch: 1,
      },
      CallOpts::default().with_timeout(TIMEOUT),
    )
    .await?;
  assert!(matches!(upsert, WireSyncResp::Snapshot { .. }));

  let hb: WireHeartbeatResp = rpc1
    .unary_with_opts(
      SVC_TOPO,
      M_TOPO_HEARTBEAT,
      &WireHeartbeatReq {
        node_id,
        incarnation: 1,
      },
      CallOpts::default().with_timeout(TIMEOUT),
    )
    .await?;
  assert!(hb.ok);

  timeout(Duration::from_secs(12), async {
    loop {
      let (_, snap) = fetch_snapshot_from_seeds(&[w1_addr], 0).await?;
      if snap
        .member_li
        .iter()
        .any(|m| m.id == NodeId(node_id) && m.state == MemberState::Down)
      {
        break Ok::<_, Box<dyn Error>>(());
      }
      sleep(Duration::from_millis(20)).await;
    }
  })
  .await??;
  Ok(())
}

#[test]
fn cs1_31_pending_revoke_retries_promptly_after_quorum_recovery_without_60s_stall()
-> super::TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let mut cluster = boot_three_witness_cluster("cs1_31_retry").await?;
    let ep = loopback_ep(26)?;
    let conn1 = ep.connect(cluster.peers[0].1).await?;
    let rpc1 = RpcClient::new(conn1.clone());
    register_lease_and_wait_down(&rpc1, cluster.peers[0].1, 3, 9).await?;

    // Stop w2 and w3 while shard 3 revoke cannot commit, forcing release_inflight_revokes retries.
    cluster.stops[1].trigger();
    cluster.stops[2].trigger();
    let h3 = cluster.handles.remove(2);
    let h2 = cluster.handles.remove(1);
    timeout(TIMEOUT, h2).await???;
    timeout(TIMEOUT, h3).await???;
    sleep(Duration::from_millis(600)).await;

    // Bring w2 back so (w1, w2) recover quorum; w1 must retry without waiting for TOPO_GC_INTERVAL.
    let (mut cfg2, roles2) = witness_cfg(&cluster.dir2_path, cluster.bases[1], Some(8), Some(50))?;
    cfg2.engine.shared.node_id = Some(2);
    cfg2.node.consensus_peer_li = cluster.peers.clone();
    let stop2 = Shutdown::new();
    let h2_restarted = boot_node_witness_with_relay_and_cluster_identity(
      &cfg2,
      roles2,
      WitnessBootOpts {
        node_id: 2,
        core_idx: 0,
        relay: Some(WitnessRelayMesh::new(1)),
        cluster_identity: None,
      },
      &stop2,
    )
    .await?
    .ok_or("missing restarted w2 handle")?;

    timeout(Duration::from_secs(10), async {
      while view_lease_owner(&rpc1, 3).await?.is_some() {
        sleep(Duration::from_millis(40)).await;
      }
      Ok::<_, Box<dyn Error>>(())
    })
    .await??;

    conn1.close().await;
    cluster.stops[0].trigger();
    stop2.trigger();
    timeout(TIMEOUT, cluster.handles.remove(0)).await???;
    timeout(TIMEOUT, h2_restarted).await???;
    Ok(())
  }))
}
