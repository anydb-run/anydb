//! Regression tests for `CS1_28` (relay fairness, dir errors, shutdown ordering) and `CS1_29` (server clock, wakeup, unknown members).

use core::{error::Error, time::Duration};
use std::{
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_cluster_consensus::lease_sm::rpc::{
  LeaseBeginHandoffReq, LeasePublishReq, LeaseRpcResp, LeaseViewReq, M_LEASE_BEGIN_HANDOFF,
  M_LEASE_PUBLISH, M_LEASE_VIEW, SVC_LEASE,
};
use anydb_net::Shutdown;
use anydb_spi_cluster::NodeRoleMask;
use anydb_srv::{
  error::Error as SrvError,
  server::{
    node_topo::{
      M_TOPO_ALLOC_INC, M_TOPO_DRAIN_BATCH_BEGIN, M_TOPO_DRAIN_BATCH_REPORT, M_TOPO_SNAPSHOT,
      SVC_TOPO, WireAllocIncReq, WireAllocIncResp, WireSnapReq, WireSyncResp,
      drain_batch::{
        WireDrainBatchBeginReq, WireDrainBatchMemberId, WireDrainBatchPhase,
        WireDrainBatchReportReq, WireDrainBatchResp,
      },
      fetch_snapshot_from_seeds,
    },
    node_witness::{
      WitnessBootOpts, WitnessCtrlCmd, WitnessRelayMesh,
      boot_node_witness_with_relay_and_cluster_identity,
    },
  },
};
use hio::{
  Runtime, spawn_local,
  time::{sleep, timeout},
};
use hio_chan::mpmc;
use hio_rpc::{CallOpts, RpcClient};

use super::{
  TIMEOUT, TempDir, free_peer_block, loopback_ep, peer_offset, query_witness_status, wire_net,
  witness_cfg,
};

fn epoch_ms_now() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .ok()
    .and_then(|d| u64::try_from(d.as_millis()).ok())
    .map_or(1, |ms| ms.max(1))
}

#[test]
fn cs1_28_create_dir_all_propagates_err_and_shutdown_drains_inflight_ctrl_and_relay()
-> super::TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    // 1. Blocked witness directory path must propagate Err instead of swallowing create_dir_all.
    let dir_blocked = TempDir::new("cs1_28_dir_file")?;
    let blocking_file = dir_blocked.path().join("witness-node-1");
    fs::write(&blocking_file, b"not-a-directory")?;
    let (cfg_bad, roles_bad) = witness_cfg(dir_blocked.path(), free_peer_block()?, Some(8), None)?;
    let stop_bad = Shutdown::new();
    let err = boot_node_witness_with_relay_and_cluster_identity(
      &cfg_bad,
      roles_bad,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: None,
        cluster_identity: None,
      },
      &stop_bad,
    )
    .await
    .err()
    .ok_or("blocked witness_dir must fail boot")?;
    assert!(
      matches!(err, SrvError::Server(ref msg) if msg.contains("failed to create witness dir")),
      "expected create_dir_all propagation, got {err:?}"
    );

    // 2. Fair relay under concurrent lease + topo load + stalled BeginReconfig cancels cleanly on stop.
    let dir = TempDir::new("cs1_28_drain")?;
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

    let ep = loopback_ep(3)?;
    let conn = ep.connect(w_addr).await?;
    let rpc = RpcClient::new(conn.clone());
    let handoff: LeaseRpcResp = rpc
      .unary_with_opts(
        SVC_LEASE,
        M_LEASE_BEGIN_HANDOFF,
        &LeaseBeginHandoffReq { shard: 0, owner: 1 },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await?;
    let LeaseRpcResp::Grant { epoch, .. } = handoff else {
      return Err(format!("expected Grant, got {handoff:?}").into());
    };
    let pub_resp: LeaseRpcResp = rpc
      .unary_with_opts(
        SVC_LEASE,
        M_LEASE_PUBLISH,
        &LeasePublishReq {
          shard: 0,
          owner: 1,
          epoch,
          ttl_ms: 10_000,
        },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await?;
    assert!(matches!(pub_resp, LeaseRpcResp::Grant { .. }));

    // Launch a stalled BeginReconfig waiting on an unreachable voter so ctrl_loop is mid-await.
    let (reconfig_tx, reconfig_rx) = mpmc::one_async();
    let unreachable_peer = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 65_432);
    relay
      .ctrl_tx()
      .send(WitnessCtrlCmd::BeginReconfig {
        target_voters: vec![1, 9],
        candidate_addrs: vec![(9, unreachable_peer)],
        reply: reconfig_tx,
      })
      .await?;
    sleep(Duration::from_millis(30)).await;

    // Lease view RPC must still answer promptly while topo/reconfig work is active.
    let view_resp: LeaseRpcResp = rpc
      .unary_with_opts(
        SVC_LEASE,
        M_LEASE_VIEW,
        &LeaseViewReq {
          shard: 0,
          sync: false,
        },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await?;
    assert!(matches!(view_resp, LeaseRpcResp::View(Some(_))));

    let t0 = Instant::now();
    stop.trigger();
    let join_res = timeout(Duration::from_secs(3), handle).await?;
    assert!(
      matches!(join_res, Ok(Ok(()))),
      "witness shutdown returned err: {join_res:?}"
    );
    assert!(
      t0.elapsed() < Duration::from_secs(2),
      "stalled ctrl_loop or child tasks delayed shutdown: {:?}",
      t0.elapsed()
    );
    drop(reconfig_rx);
    conn.close().await;
    Ok(())
  }))
}

#[test]
fn cs1_29_server_clock_override_unknown_member_reject_and_wake_reliability() -> super::TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let dir = TempDir::new("cs1_29_rpc")?;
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

    let ep = loopback_ep(4)?;
    let conn = ep.connect(w_addr).await?;
    let rpc = RpcClient::new(conn.clone());

    // 1. Spoofed req.now_ms = u64::MAX is discarded; server samples real wall clock.
    let before_ms = epoch_ms_now();
    let (locality, endpoint_li) = wire_net(19_701)?;
    let alloc1: WireAllocIncResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ALLOC_INC,
        &WireAllocIncReq {
          id: 1,
          locality: locality.clone(),
          endpoint_li: endpoint_li.clone(),
          roles: NodeRoleMask::DATA.raw(),
          ready_roles: NodeRoleMask::DATA.raw(),
          active: false,
          now_ms: u64::MAX,
        },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await?;
    let after_ms = epoch_ms_now();
    assert!(alloc1.ok, "alloc1 failed: {}", alloc1.err);
    let (_, snap) = fetch_snapshot_from_seeds(&[w_addr], 0).await?;
    let m1 = snap
      .member_li
      .iter()
      .find(|m| m.id.0 == 1)
      .ok_or("member 1 missing")?;
    assert_ne!(m1.last_seen_ms.0, u64::MAX);
    assert!(
      m1.last_seen_ms.0 >= before_ms.saturating_sub(2_000)
        && m1.last_seen_ms.0 <= after_ms.saturating_add(2_000),
      "expected server-sampled last_seen_ms in [{before_ms}, {after_ms}], got {}",
      m1.last_seen_ms.0
    );

    // 2. Unknown member in M_TOPO_DRAIN_BATCH_BEGIN is rejected, and spoofed now_ms=1 deadline_ms=5 fails.
    let unknown_resp: WireDrainBatchResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_DRAIN_BATCH_BEGIN,
        &WireDrainBatchBeginReq {
          batch_id: 500,
          member_li: vec![WireDrainBatchMemberId {
            node_id: 99,
            incarnation: 1,
          }],
          deadline_ms: epoch_ms_now().saturating_add(10_000),
          now_ms: 1,
        },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await?;
    assert!(!unknown_resp.ok);
    assert!(
      unknown_resp.reason.contains("unknown member 99"),
      "unexpected unknown member error: {}",
      unknown_resp.reason
    );

    let expired_spoof: WireDrainBatchResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_DRAIN_BATCH_BEGIN,
        &WireDrainBatchBeginReq {
          batch_id: 501,
          member_li: vec![WireDrainBatchMemberId {
            node_id: 1,
            incarnation: 1,
          }],
          deadline_ms: 5,
          now_ms: 1,
        },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await?;
    assert!(!expired_spoof.ok);
    assert!(expired_spoof.reason.contains("future deadline"));

    // 3. Register member 2 and verify long-poll report wakes immediately on peer ack.
    let (loc2, ep2_li) = wire_net(19_702)?;
    let alloc2: WireAllocIncResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ALLOC_INC,
        &WireAllocIncReq {
          id: 2,
          locality: loc2,
          endpoint_li: ep2_li,
          roles: NodeRoleMask::DATA.raw(),
          ready_roles: NodeRoleMask::DATA.raw(),
          active: false,
          now_ms: 1,
        },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await?;
    assert!(alloc2.ok);

    let begin_ok: WireDrainBatchResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_DRAIN_BATCH_BEGIN,
        &WireDrainBatchBeginReq {
          batch_id: 502,
          member_li: vec![
            WireDrainBatchMemberId {
              node_id: 1,
              incarnation: 1,
            },
            WireDrainBatchMemberId {
              node_id: 2,
              incarnation: 1,
            },
          ],
          deadline_ms: epoch_ms_now().saturating_add(15_000),
          now_ms: 1,
        },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await?;
    assert!(begin_ok.ok);
    assert_eq!(begin_ok.phase, WireDrainBatchPhase::Pending);

    let poll_rpc = rpc.clone();
    let waiter = spawn_local(async move {
      let t0 = Instant::now();
      let resp: WireDrainBatchResp = poll_rpc
        .unary_with_opts(
          SVC_TOPO,
          M_TOPO_DRAIN_BATCH_REPORT,
          &WireDrainBatchReportReq {
            batch_id: 502,
            node_id: 1,
            incarnation: 1,
            flushed_ok: true,
            err: String::new(),
            wait_ms: 5_000,
            now_ms: 1,
          },
          CallOpts::default().with_timeout(Duration::from_secs(8)),
        )
        .await?;
      Ok::<_, Box<dyn Error>>((t0.elapsed(), resp))
    });
    sleep(Duration::from_millis(60)).await;
    let ack2: WireDrainBatchResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_DRAIN_BATCH_REPORT,
        &WireDrainBatchReportReq {
          batch_id: 502,
          node_id: 2,
          incarnation: 1,
          flushed_ok: true,
          err: String::new(),
          wait_ms: 0,
          now_ms: 1,
        },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await?;
    assert_eq!(ack2.phase, WireDrainBatchPhase::Released);
    let (wait_dt, waited_resp) = waiter.await??;
    assert_eq!(waited_resp.phase, WireDrainBatchPhase::Released);
    assert!(
      wait_dt < Duration::from_secs(1),
      "long-poll waiter missed wakeup: {wait_dt:?}"
    );
    let snap_check: WireSyncResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_SNAPSHOT,
        &WireSnapReq {
          min_ver: 0,
          wait_ms: 0,
        },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await?;
    assert!(matches!(snap_check, WireSyncResp::Snapshot { .. }));
    assert!(!query_witness_status(&relay).await?.fenced);

    conn.close().await;
    stop.trigger();
    let _ = timeout(TIMEOUT, handle).await?;
    Ok(())
  }))
}
