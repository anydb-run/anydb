//! Edge-case regression tests for `CS1_31` down-member lease revocation transitions and retry wakeup.

use core::{error::Error, time::Duration};

use anydb_net::Shutdown;
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_type::NodeId;
use anydb_srv::server::{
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
  Runtime,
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

#[test]
fn cs1_31_pending_revoke_retries_promptly_after_quorum_recovery_without_60s_stall()
-> super::TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let dir1 = TempDir::new("cs1_31_retry_w1")?;
    let dir2 = TempDir::new("cs1_31_retry_w2")?;
    let dir3 = TempDir::new("cs1_31_retry_w3")?;
    let [b1, b2, b3] = [free_peer_block()?, free_peer_block()?, free_peer_block()?];
    let peers = vec![
      (1_u32, peer_offset(b1, 2)),
      (2_u32, peer_offset(b2, 2)),
      (3_u32, peer_offset(b3, 2)),
    ];

    let mut handles = Vec::new();
    let mut stops = Vec::new();
    for (nid, base, dir) in [
      (1_u32, b1, dir1.path()),
      (2_u32, b2, dir2.path()),
      (3_u32, b3, dir3.path()),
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

    let ep = loopback_ep(26)?;
    let conn1 = ep.connect(peers[0].1).await?;
    let rpc1 = RpcClient::new(conn1.clone());
    let (loc, ep_li) = wire_net(19_866)?;
    let alloc: WireAllocIncResp = rpc1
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

    publish_test_lease(&rpc1, 3, 9, 300).await?;
    let upsert: WireSyncResp = rpc1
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

    let hb: WireHeartbeatResp = rpc1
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

    // Wait for w1 to commit MarkDown(9) and claim shard 3 into inflight revoke, then drop quorum.
    timeout(Duration::from_secs(12), async {
      loop {
        let (_, snap) = fetch_snapshot_from_seeds(&[peers[0].1], 0).await?;
        if snap
          .member_li
          .iter()
          .any(|m| m.id == NodeId(9) && m.state == MemberState::Down)
        {
          break Ok::<_, Box<dyn Error>>(());
        }
        sleep(Duration::from_millis(20)).await;
      }
    })
    .await??;

    // Stop w2 and w3 while shard 3 revoke cannot commit, forcing release_inflight_revokes retries.
    stops[1].trigger();
    stops[2].trigger();
    let h3 = handles.remove(2);
    let h2 = handles.remove(1);
    timeout(TIMEOUT, h2).await???;
    timeout(TIMEOUT, h3).await???;
    sleep(Duration::from_millis(600)).await;

    // Bring w2 back so (w1, w2) recover quorum; w1 must retry without waiting for TOPO_GC_INTERVAL.
    let (mut cfg2, roles2) = witness_cfg(dir2.path(), b2, Some(8), Some(50))?;
    cfg2.engine.shared.node_id = Some(2);
    cfg2.node.consensus_peer_li = peers.clone();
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
    stops[0].trigger();
    stop2.trigger();
    timeout(TIMEOUT, handles.remove(0)).await???;
    timeout(TIMEOUT, h2_restarted).await???;
    Ok(())
  }))
}
