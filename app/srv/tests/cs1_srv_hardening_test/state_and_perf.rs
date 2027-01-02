//! Regression tests for `CS1_30` (req_id incarnation isolation, ApplyOps HWM poisoning, EarlyOutcomeRing)
//! and `CS1_31` (batched ClearShardOverride delta, multi-waiter dedup, TTL-ordered lease revocation).

use core::{error::Error, time::Duration};
use std::time::Instant;

use anydb_cluster_consensus::lease_sm::{
  host::{EarlyOutcomeRing, TicketOutcome},
  rpc::{
    LeaseBeginHandoffReq, LeasePublishReq, LeaseRpcResp, LeaseViewReq, M_LEASE_BEGIN_HANDOFF,
    M_LEASE_PUBLISH, M_LEASE_VIEW, SVC_LEASE,
  },
};
use anydb_cluster_topo::{TopoOp, single_endpoint_set};
use anydb_net::Shutdown;
use anydb_spi_cluster::{DropReason, MemberState, NodeRoleMask, ValueKey};
use anydb_spi_type::{Epoch, Locality, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::server::{
  node_topo::{
    M_TOPO_ALLOC_INC, M_TOPO_HEARTBEAT, M_TOPO_LIFECYCLE, M_TOPO_SHARD_OP, MemberUpdate,
    NodeTopoCoord, SVC_TOPO, WireAllocIncReq, WireAllocIncResp, WireHeartbeatReq,
    WireHeartbeatResp, WireLifecycleReq, WireShardOpReq, WireSyncResp, fetch_snapshot_from_seeds,
  },
  node_witness::{
    WitnessBootOpts, WitnessRelayMesh, boot_node_witness_with_relay_and_cluster_identity,
  },
};
use hio::{
  PlatDriver, Runtime, spawn_local,
  time::{sleep, timeout},
};
use hio_rpc::{CallOpts, RpcClient};

use super::{
  TIMEOUT, TempDir, free_peer_block, loopback_ep, peer_offset, query_witness_status, wire_net,
  witness_cfg,
};

#[test]
fn cs1_30_restart_req_id_isolation_apply_ops_hwm_guard_and_early_ring() -> super::TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    // 1. Failed ApplyOps must never poison incarnation_hwm_map.
    let coord = NodeTopoCoord::new(8);
    let stop_coord = Shutdown::new();
    let coord_h = coord.spawn_actor(&stop_coord)?;
    let ep_set = single_endpoint_set(
      "127.0.0.1:19801".parse()?,
      NetClass::Private,
      PlaneMask::ALL,
    )?;
    let invalid_ops = vec![
      TopoOp::UpsertMember {
        id: NodeId(7),
        incarnation: 999,
        locality: Locality::default(),
        endpoint_li: ep_set.clone(),
        state: MemberState::Active,
        roles: NodeRoleMask::DATA,
        ready_roles: NodeRoleMask::DATA,
        last_seen_ms: 1,
      },
      // NodeId(0) triggers TopoErr::InvalidNodeId inside preflight, failing the whole ApplyOps.
      TopoOp::UpsertMember {
        id: NodeId(0),
        incarnation: 1,
        locality: Locality::default(),
        endpoint_li: ep_set.clone(),
        state: MemberState::Active,
        roles: NodeRoleMask::DATA,
        ready_roles: NodeRoleMask::DATA,
        last_seen_ms: 1,
      },
    ];
    let err = coord
      .apply_ops(invalid_ops)
      .await
      .expect_err("invalid ApplyOps batch must fail");
    assert!(err.to_string().contains("non-zero") || err.to_string().contains("node"));
    let allocated = coord
      .allocate_incarnation(
        NodeId(7),
        (Locality::default(), ep_set),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await?;
    assert_eq!(
      allocated, 1,
      "failed ApplyOps poisoned incarnation_hwm_map (expected 1, got {allocated})"
    );
    stop_coord.trigger();
    let _ = timeout(TIMEOUT, coord_h).await?;

    // 2. EarlyOutcomeRing preserves newest entries on overflow instead of wiping all 256.
    let mut ring = EarlyOutcomeRing::default();
    for seq in 1_u64..=260 {
      let key = ValueKey {
        origin: NodeId(1),
        incarnation: 1,
        seq,
      };
      let outcome: TicketOutcome = Err(DropReason::Fenced);
      ring.insert(key, outcome, 256);
    }
    assert_eq!(ring.len(), 256);
    assert!(
      ring
        .take(ValueKey {
          origin: NodeId(1),
          incarnation: 1,
          seq: 1,
        })
        .is_none(),
      "oldest entry seq=1 should have been evicted"
    );
    assert!(
      matches!(
        ring.take(ValueKey {
          origin: NodeId(1),
          incarnation: 1,
          seq: 260,
        }),
        Some(Err(DropReason::Fenced))
      ),
      "newest entry seq=260 must be preserved"
    );

    // 3. Restarting witness advances term/incarnation and processes new seq=1 proposals cleanly.
    let dir = TempDir::new("cs1_30_restart")?;
    for boot in 1_u64..=2 {
      let w_base = free_peer_block()?;
      let w_addr = peer_offset(w_base, 2);
      let (cfg, roles) = witness_cfg(dir.path(), w_base, Some(8), None)?;
      let stop = Shutdown::new();
      let relay = WitnessRelayMesh::new(1);
      let handle = boot_node_witness_with_relay_and_cluster_identity(
        &cfg,
        roles,
        WitnessBootOpts {
          node_id: 1,
          core_idx: 0,
          relay: Some(relay.clone()),
          cluster_identity: None,
        },
        &stop,
      )
      .await?
      .ok_or("missing witness handle")?;
      let st = query_witness_status(&relay).await?;
      assert_eq!(st.term, boot);

      let ep = loopback_ep(u8::try_from(boot + 10)?)?;
      let conn = ep.connect(w_addr).await?;
      let rpc = RpcClient::new(conn.clone());
      let (loc, ep_li) = wire_net(19_810 + u16::try_from(boot)?)?;
      let alloc: WireAllocIncResp = rpc
        .unary_with_opts(
          SVC_TOPO,
          M_TOPO_ALLOC_INC,
          &WireAllocIncReq {
            id: 10,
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
      assert_eq!(alloc.incarnation, boot);

      conn.close().await;
      stop.trigger();
      let _ = timeout(TIMEOUT, handle).await?;
    }
    Ok(())
  }))
}

#[test]
fn cs1_31_markdown_clears_overrides_in_single_delta_and_wakes_multiple_waiters() -> super::TestResult
{
  Runtime::new()?.block_on(Box::pin(async {
    // 1. MarkDown clearing N shard overrides emits ONE multi-op TopoDelta (ver advances by 1, not N).
    let coord = NodeTopoCoord::new(16);
    let stop = Shutdown::new();
    let coord_h = coord.spawn_actor(&stop)?;
    let ep_set = single_endpoint_set(
      "127.0.0.1:19851".parse()?,
      NetClass::Private,
      PlaneMask::ALL,
    )?;
    let (sc, _) = coord
      .authoritative_announce(
        MemberUpdate {
          id: NodeId(5),
          incarnation: 1,
          locality: Locality::default(),
          endpoint_li: ep_set,
          roles: NodeRoleMask::DATA,
          ready_roles: NodeRoleMask::DATA,
          active: true,
        },
        Vec::new(),
        16,
      )
      .await?;
    assert_eq!(sc, 16);
    for shard in 0_u64..8 {
      coord
        .upsert_shard_grant(ShardId(shard), NodeId(5), Epoch(1))
        .await;
    }
    let (ver_before, _, snap_before) = coord.build_snapshot().await?;
    assert_eq!(snap_before.shard_override_li.len(), 8);

    // Spawn two waiters at distinct min_ver values to exercise wake_waiters caching.
    let c1 = coord.clone();
    let c2 = coord.clone();
    let w1 = spawn_local(async move {
      let t0 = Instant::now();
      c1.wait_for_update(ver_before, Duration::from_secs(3)).await;
      t0.elapsed()
    });
    let w2 = spawn_local(async move {
      let t0 = Instant::now();
      c2.wait_for_update(ver_before.saturating_sub(1), Duration::from_secs(3))
        .await;
      t0.elapsed()
    });

    coord.mark_down_member(NodeId(5), 1).await?;
    let (ver_after, _, snap_after) = coord.build_snapshot().await?;
    assert!(snap_after.shard_override_li.is_empty());
    // MarkDown (1 ver) + batched ClearShardOverride delta (1 ver) = +2 (never +9).
    assert_eq!(
      ver_after,
      ver_before + 2,
      "expected 2 versions (MarkDown + single ClearShardOverride delta), got {} -> {}",
      ver_before,
      ver_after
    );
    let dt1 = w1.await?;
    let dt2 = w2.await?;
    assert!(dt1 < Duration::from_secs(1));
    assert!(dt2 < Duration::from_secs(1));

    stop.trigger();
    let _ = timeout(TIMEOUT, coord_h).await?;

    // 2. Witness MarkDown commits cleanly without snapshot-clone overhead and updates view.
    let dir = TempDir::new("cs1_31_markdown")?;
    let w_base = free_peer_block()?;
    let w_addr = peer_offset(w_base, 2);
    let (cfg, roles) = witness_cfg(dir.path(), w_base, Some(8), None)?;
    let w_stop = Shutdown::new();
    let relay = WitnessRelayMesh::new(1);
    let w_handle = boot_node_witness_with_relay_and_cluster_identity(
      &cfg,
      roles,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(relay.clone()),
        cluster_identity: None,
      },
      &w_stop,
    )
    .await?
    .ok_or("missing witness handle")?;

    let ep = loopback_ep(21)?;
    let conn = ep.connect(w_addr).await?;
    let rpc = RpcClient::new(conn.clone());
    let (loc, ep_li) = wire_net(19_860)?;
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
    let down_resp: WireSyncResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_LIFECYCLE,
        &WireLifecycleReq::MarkDown {
          node_id: 9,
          incarnation: 1,
          now_ms: 1,
        },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await?;
    assert!(matches!(down_resp, WireSyncResp::Snapshot { .. }));
    let (_, snap) = fetch_snapshot_from_seeds(&[w_addr], 0).await?;
    assert_eq!(
      snap.member_li.iter().find(|m| m.id.0 == 9).map(|m| m.state),
      Some(MemberState::Down)
    );

    conn.close().await;
    w_stop.trigger();
    let _ = timeout(TIMEOUT, w_handle).await?;
    Ok(())
  }))
}

async fn publish_test_lease(
  rpc: &RpcClient<PlatDriver>,
  shard: u64,
  owner: u64,
  ttl_ms: u64,
) -> super::TestResult {
  let begin: LeaseRpcResp = rpc
    .unary_with_opts(
      SVC_LEASE,
      M_LEASE_BEGIN_HANDOFF,
      &LeaseBeginHandoffReq {
        shard,
        owner,
        expected_epoch: 0,
        expected_gen: 0,
        elapsed_ms: 0,
      },
      CallOpts::default().with_timeout(TIMEOUT),
    )
    .await?;
  assert!(matches!(begin, LeaseRpcResp::Ok));
  let publish: LeaseRpcResp = rpc
    .unary_with_opts(
      SVC_LEASE,
      M_LEASE_PUBLISH,
      &LeasePublishReq {
        shard,
        owner,
        epoch: 1,
        ttl_ms,
      },
      CallOpts::default().with_timeout(TIMEOUT),
    )
    .await?;
  assert!(matches!(publish, LeaseRpcResp::Ok));
  Ok(())
}

async fn view_lease_owner(
  rpc: &RpcClient<PlatDriver>,
  shard: u64,
) -> Result<Option<u64>, Box<dyn Error>> {
  let resp: LeaseRpcResp = rpc
    .unary_with_opts(
      SVC_LEASE,
      M_LEASE_VIEW,
      &LeaseViewReq { shard, sync: true },
      CallOpts::default().with_timeout(TIMEOUT),
    )
    .await?;
  match resp {
    LeaseRpcResp::View(Some(v)) => Ok(v.owner),
    LeaseRpcResp::View(None) => Ok(None),
    other => Err(format!("unexpected lease view resp: {other:?}").into()),
  }
}

#[test]
fn cs1_31_revoke_down_leases_orders_by_ttl_ms() -> super::TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let dir = TempDir::new("cs1_31_ttl_order")?;
    let w_base = free_peer_block()?;
    let w_addr = peer_offset(w_base, 2);
    let (cfg, roles) = witness_cfg(dir.path(), w_base, Some(8), None)?;
    let stop = Shutdown::new();
    let relay = WitnessRelayMesh::new(1);
    let handle = boot_node_witness_with_relay_and_cluster_identity(
      &cfg,
      roles,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(relay),
        cluster_identity: None,
      },
      &stop,
    )
    .await?
    .ok_or("missing witness handle")?;

    let ep = loopback_ep(22)?;
    let conn = ep.connect(w_addr).await?;
    let rpc = RpcClient::new(conn.clone());
    let (loc, ep_li) = wire_net(19_861)?;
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

    // Register shard overrides owned by node 9 and publish leases with distinct TTLs.
    // Heartbeat timeout is 4_000ms, so shard 1 (4_300ms) expires shortly after MarkDown
    // while shard 2 (6_500ms) remains live for ~2s longer.
    for shard_id in [1_u64, 2] {
      let op: WireSyncResp = rpc
        .unary_with_opts(
          SVC_TOPO,
          M_TOPO_SHARD_OP,
          &WireShardOpReq {
            shard_id,
            owner: 9,
            epoch: 1,
            remove: false,
          },
          CallOpts::default().with_timeout(TIMEOUT),
        )
        .await?;
      assert!(matches!(op, WireSyncResp::Snapshot { .. }));
    }
    publish_test_lease(&rpc, 1, 9, 4_300).await?;
    publish_test_lease(&rpc, 2, 9, 6_500).await?;

    // One heartbeat registers node 9 in `hb_map`; letting it lapse triggers `handle_expired_hb`
    // -> `MarkDown` -> `revoke_down_leases` sorted ascending by `ttl_ms`.
    let hb: WireHeartbeatResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_HEARTBEAT,
        &WireHeartbeatReq {
          node_id: 9,
          incarnation: 1,
          now_ms: 1,
        },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await?;
    assert!(hb.ok);

    timeout(Duration::from_secs(8), async {
      while view_lease_owner(&rpc, 1).await?.is_some() {
        sleep(Duration::from_millis(40)).await;
      }
      Ok::<_, Box<dyn Error>>(())
    })
    .await??;

    // Immediately when shard 1 (shorter TTL) is revoked, shard 2 (longer TTL) must still be held.
    assert_eq!(
      view_lease_owner(&rpc, 2).await?,
      Some(9),
      "longer-TTL shard 2 must not be revoked ahead of its remaining TTL"
    );

    timeout(Duration::from_secs(8), async {
      while view_lease_owner(&rpc, 2).await?.is_some() {
        sleep(Duration::from_millis(40)).await;
      }
      Ok::<_, Box<dyn Error>>(())
    })
    .await??;

    conn.close().await;
    stop.trigger();
    let _ = timeout(TIMEOUT, handle).await?;
    Ok(())
  }))
}
