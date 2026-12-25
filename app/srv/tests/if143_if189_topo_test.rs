#![cfg(all(feature = "role-kv", feature = "role-consensus"))]

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{
  OverrideReason, OwnerOverride, TopoOp, TopoSnapshot, TopoView, encode_endpoint_set,
  single_endpoint_set,
};
use anydb_kv_rpc::{
  KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcClient, KvRpcErr, KvRpcHandler, KvScanItem,
  KvScanReq, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq,
  KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq,
  KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp,
  KvTxnUnlockPessReq, KvTxnUnlockReq,
};
use anydb_net::Shutdown;
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{
  DeadlineMs, EngineId, Epoch, Locality, NetClass, NodeEndpointSet, NodeId, PlaneMask, ShardId,
};
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::{CompiledRoleMask, NodeRole, ResolvedRoles, validate_node_roles},
  server::{
    kv_adapter::NodeLocalKv,
    node_topo::{
      M_TOPO_ALLOC_INC, M_TOPO_ANNOUNCE, M_TOPO_SHARD_OP, M_TOPO_SNAPSHOT, M_TOPO_WAIT_UPDATE,
      MemberUpdate, NodePeerRpcHandler, NodeTopoCoord, SVC_TOPO, TopoSyncArgs, TrackedPeers,
      WireShardGrant, bind_client_ep_for, build_remote_kv_client, fetch_snapshot_from_seeds,
      spawn_topo_sync_loops, sync_peer_pool,
    },
    node_witness::{WitnessRelayMesh, boot_node_witness_with_relay},
  },
};
use clap_args::clap::Command;
use hio::{PlatDriver, current_net_core, select, spawn_local, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient, RpcServer};

#[derive(Clone, Default)]
struct MockKvStore {
  hits: Rc<Cell<u64>>,
}

impl KvLocalStore for MockKvStore {
  async fn get(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    self.hits.set(self.hits.get() + 1);
    Ok(Some(b"ok".to_vec()))
  }
  async fn put(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: Vec<u8>,
    _val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    Ok(())
  }
  async fn delete(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    Ok(())
  }
  async fn scan(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    Ok(Vec::new())
  }
  async fn txn_prepare(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_commit(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_abort(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnAbortReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_status(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_unlock(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnUnlockReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_get(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_single_commit(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnPrepareReq,
    _ts: hlc_clock::HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_scan(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_lock(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnLockReq,
    _d: Option<DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_unlock_pess(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnUnlockPessReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_delete_range(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnDeleteRangeReq,
  ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn poll_cdc(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvPollCdcReq,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
}

fn test_plain_cfg(core_id: u8) -> PlainCfg {
  PlainCfg::new(DcidRoute::new(0, core_id))
}

fn loopback_ep(core_id: u8) -> PlainEndpoint<PlatDriver> {
  PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    test_plain_cfg(core_id),
  )
  .expect("bind loopback endpoint")
}

type WireAllocResp = (bool, u64, u64, u32, Vec<u8>, String);
type WireSyncResp = (u8, u64, u32, Vec<Vec<u8>>, Vec<u8>, String);

fn ep_sock(addr: SocketAddr) -> NodeEndpointSet {
  single_endpoint_set(addr, NetClass::Private, PlaneMask::ALL).expect("valid ep")
}
fn ep_str(s: &str) -> NodeEndpointSet {
  ep_sock(s.parse().expect("parse sock"))
}
fn ep_wire(s: &str) -> Vec<u8> {
  encode_endpoint_set(&ep_str(s))
}
fn loc_w() -> (u16, u16, u16, u8, u8) {
  Locality::default().to_raw_parts()
}
fn net_str(s: &str) -> (Locality, NodeEndpointSet) {
  (Locality::default(), ep_str(s))
}
fn net_sock(addr: SocketAddr) -> (Locality, NodeEndpointSet) {
  (Locality::default(), ep_sock(addr))
}

#[test]
fn if143_ordered_topo_history_prefix_tombstone_and_atomic_announce() {
  let rt = hio::Runtime::new().expect("rt");
  rt.block_on(async {
    let stop = Shutdown::new();
    let coord_a = NodeTopoCoord::new(16);
    let coord_b = NodeTopoCoord::new(16);
    let _ha = coord_a.spawn_actor(&stop).expect("spawn a");
    let _hb = coord_b.spawn_actor(&stop).expect("spawn b");

    let ep1 = ep_str("127.0.0.1:19101");
    let ep2 = ep_str("127.0.0.1:19102");

    // Step 1: deterministic ordered history across two coordinators.
    for coord in [&coord_a, &coord_b] {
      let inc1 = coord
        .allocate_incarnation(
          NodeId(1),
          (Locality::default(), ep1.clone()),
          NodeRoleMask::DATA | NodeRoleMask::QUERY,
          NodeRoleMask::EMPTY,
          false,
        )
        .await
        .expect("alloc inc1");
      assert_eq!(inc1, 1);
      coord
        .authoritative_announce(
          MemberUpdate {
            id: NodeId(1),
            incarnation: inc1,
            locality: Locality::default(),
            endpoint_li: ep1.clone(),
            roles: NodeRoleMask::DATA | NodeRoleMask::QUERY,
            ready_roles: NodeRoleMask::DATA,
            active: true,
          },
          Vec::new(),
          16,
        )
        .await
        .expect("activate data");
      let inc2 = coord
        .allocate_incarnation(
          NodeId(2),
          (Locality::default(), ep2.clone()),
          NodeRoleMask::DATA,
          NodeRoleMask::DATA,
          true,
        )
        .await
        .expect("alloc inc2");
      assert_eq!(inc2, 1);
      // Prefix override + shard grant + revoke (creates tombstone) + member drain/down.
      coord
        .apply_ops(vec![TopoOp::SetPrefixOverride {
          prefix: b"tenant:hot/".to_vec(),
          target_shard: ShardId(3),
          entry: OwnerOverride {
            owner: NodeId(2),
            epoch: Epoch::new(5),
            expire_ms: None,
            reason: OverrideReason::HotSplit,
          },
        }])
        .await
        .expect("prefix override");
      coord
        .upsert_shard_grant(ShardId(2), NodeId(1), Epoch::new(4))
        .await;
    }

    let (_, snap_before_revoke) = coord_a.snapshot().await.expect("snap before revoke");
    for coord in [&coord_a, &coord_b] {
      coord.remove_shard_grant(ShardId(2), NodeId(1)).await;
      coord
        .begin_drain_member(NodeId(2), 1)
        .await
        .expect("begin drain");
      coord
        .mark_down_member(NodeId(2), 1)
        .await
        .expect("mark down");
    }

    let (sc_a, snap_a) = coord_a.snapshot().await.expect("snap a");
    let (sc_b, snap_b) = coord_b.snapshot().await.expect("snap b");
    assert_eq!(sc_a, sc_b);
    assert_eq!(snap_a.ver, snap_b.ver);
    assert_eq!(snap_a.tombstone_gc_ver, snap_b.tombstone_gc_ver);
    assert_eq!(snap_a.ring, snap_b.ring);
    assert_eq!(snap_a.member_li.len(), snap_b.member_li.len());
    assert_eq!(snap_a.prefix_override_li, snap_b.prefix_override_li);
    assert_eq!(snap_a.shard_max_epoch_li, snap_b.shard_max_epoch_li);

    // Replay old snapshot prior to revoke: revoked shard 2 override must NOT resurrect.
    coord_a.merge_snapshot(16, snap_before_revoke).await;
    let (_, snap_after_stale) = coord_a.snapshot().await.expect("snap after stale");
    assert_eq!(snap_after_stale.ver, snap_a.ver);
    assert!(
      snap_after_stale.shard_override_li.is_empty(),
      "revoked grant must not resurrect"
    );

    // Restarted coordinator C installs snapshot from A and matches byte-for-byte.
    let coord_c = NodeTopoCoord::new(16);
    let _hc = coord_c.spawn_actor(&stop).expect("spawn c");
    coord_c.merge_snapshot(16, snap_a.clone()).await;
    let (_, snap_c) = coord_c.snapshot().await.expect("snap c");
    assert_eq!(snap_a.encode(), snap_c.encode());

    // Authoritative shard ownership matches ClusterRouter.
    let mut router = ClusterRouter::new(NodeId(1), 16, TopoView::default()).expect("router");
    assert!(router.install_snapshot(&snap_a).expect("install"));
    let (_, owned_1) = coord_a.owned_shards_for(NodeId(1)).await.expect("owned 1");
    for sid in 0..16_u64 {
      let (owner, _) = coord_a
        .shard_owner(ShardId(sid))
        .await
        .expect("owner")
        .expect("some owner");
      assert_eq!(owner == NodeId(1), owned_1.contains(&sid));
    }

    // IF149: Advance node 1 to incarnation 7, then reject incarnation 6 + invalid/conflicting grants atomically.
    let inc7 = loop {
      let inc = coord_a
        .allocate_incarnation(
          NodeId(1),
          net_str("127.0.0.1:19107"),
          NodeRoleMask::DATA,
          NodeRoleMask::DATA,
          true,
        )
        .await
        .expect("advance to 7");
      if inc == 7 {
        break inc;
      }
    };
    assert_eq!(inc7, 7);
    coord_a
      .upsert_shard_grant(ShardId(5), NodeId(1), Epoch::new(10))
      .await;
    let (ver_before, _, snap_before_bad) = coord_a.build_snapshot().await.expect("ver before bad");

    // Stale incarnation 6 announce carrying old addr, unseen shard 9 grant, and same-epoch shard 5 conflict.
    let stale_res = coord_a
      .authoritative_announce(
        MemberUpdate {
          id: NodeId(1),
          incarnation: 6,
          locality: Locality::default(),
          endpoint_li: ep_str("127.0.0.1:19106"),
          roles: NodeRoleMask::DATA,
          ready_roles: NodeRoleMask::DATA,
          active: true,
        },
        vec![
          WireShardGrant {
            shard_id: 9,
            owner: 1,
            epoch: 1,
          },
          WireShardGrant {
            shard_id: 5,
            owner: 1,
            epoch: 10,
          },
        ],
        16,
      )
      .await;
    assert!(
      stale_res.is_err(),
      "stale incarnation 6 announce must be rejected"
    );

    // Half-commit guard: valid incarnation 7 announce paired with cross-owner grant must reject whole batch.
    let half_res = coord_a
      .authoritative_announce(
        MemberUpdate {
          id: NodeId(1),
          incarnation: 7,
          locality: Locality::default(),
          endpoint_li: ep_str("127.0.0.1:19107"),
          roles: NodeRoleMask::DATA,
          ready_roles: NodeRoleMask::DATA,
          active: true,
        },
        vec![
          WireShardGrant {
            shard_id: 11,
            owner: 1,
            epoch: 1,
          },
          WireShardGrant {
            shard_id: 12,
            owner: 2,
            epoch: 1,
          },
        ],
        16,
      )
      .await;
    assert!(
      half_res.is_err(),
      "cross-owner grant must reject entire announce atomically"
    );

    let (ver_after, _, snap_after_bad) = coord_a.build_snapshot().await.expect("ver after bad");
    assert_eq!(ver_before, ver_after);
    assert_eq!(snap_before_bad.encode(), snap_after_bad.encode());

    stop.trigger();
  });
}

#[test]
fn if189_monotonic_incarnation_independent_of_wall_clock_and_concurrent_admission() {
  let rt = hio::Runtime::new().expect("rt");
  rt.block_on(async {
    let stop = Shutdown::new();
    let coord = NodeTopoCoord::new(8);
    let _actor = coord.spawn_actor(&stop).expect("spawn topo");

    let srv_ep = loopback_ep(1);
    let srv_addr = srv_ep.local_addr().expect("srv addr");
    let handler = NodePeerRpcHandler::new(
      KvRpcHandler::new(MockKvStore::default()),
      coord.clone(),
      None,
    );
    let srv = RpcServer::new(srv_ep);
    let srv_stop = stop.clone();
    let srv_task = spawn_local(async move {
      let mut fut = core::pin::pin!(srv.serve(handler));
      let _ = select(srv_stop.wait(), &mut fut).await;
    });

    let cli_ep = loopback_ep(2);
    let conn = cli_ep.connect(srv_addr).await.expect("connect");
    let rpc = RpcClient::new(conn);

    // 1. Sequential allocations strictly increase even without wall-clock progress (mocked req_ms = 1).
    let mut prev = 0_u64;
    for idx in 0..4_u64 {
      let req = (
        1_u64,
        loc_w(),
        ep_wire(&format!("127.0.0.1:{}", 19200 + idx)),
        NodeRoleMask::DATA.raw(),
        NodeRoleMask::DATA.raw(),
        true,
        1_u64,
      );
      let (ok, inc, _ver, _sc, _snap, err): WireAllocResp = rpc
        .unary_with_opts(
          SVC_TOPO,
          M_TOPO_ALLOC_INC,
          &req,
          CallOpts::default().with_timeout(Duration::from_secs(3)),
        )
        .await
        .expect("alloc inc rpc");
      assert!(ok, "{err}");
      assert!(
        inc > prev,
        "incarnation must strictly increase: {inc} vs {prev}"
      );
      prev = inc;
    }

    // 2. Concurrent admission for NodeId(2): at most 1 retains current membership.
    let f1 = coord.allocate_incarnation(
      NodeId(2),
      net_str("127.0.0.1:19301"),
      NodeRoleMask::DATA,
      NodeRoleMask::DATA,
      true,
    );
    let f2 = coord.allocate_incarnation(
      NodeId(2),
      net_str("127.0.0.1:19302"),
      NodeRoleMask::DATA,
      NodeRoleMask::DATA,
      true,
    );
    let (r1, r2) = hio::join(f1, f2).await;
    let inc_a = r1.expect("r1");
    let inc_b = r2.expect("r2");
    assert_ne!(inc_a, inc_b);
    let stale_inc = inc_a.min(inc_b);
    let win_inc = inc_a.max(inc_b);
    let stale_announce = coord
      .authoritative_announce(
        MemberUpdate {
          id: NodeId(2),
          incarnation: stale_inc,
          locality: Locality::default(),
          endpoint_li: ep_str("127.0.0.1:19301"),
          roles: NodeRoleMask::DATA,
          ready_roles: NodeRoleMask::DATA,
          active: true,
        },
        Vec::new(),
        8,
      )
      .await;
    assert!(
      stale_announce.is_err(),
      "losing concurrent admission {stale_inc} must be rejected"
    );
    let (_, snap) = coord.snapshot().await.expect("snap");
    let m2 = snap
      .member_li
      .iter()
      .find(|m| m.id == NodeId(2))
      .expect("member 2");
    assert_eq!(m2.incarnation, win_inc);

    // 3. Restarted authority restored from snapshot rejects stale incarnation and increments beyond win_inc.
    let restarted = NodeTopoCoord::new(8);
    let _r_actor = restarted.spawn_actor(&stop).expect("spawn restarted");
    restarted.merge_snapshot(8, snap).await;
    let (ver_before, ..) = restarted.build_snapshot().await.expect("ver");
    let replay_req = (
      2_u64,
      stale_inc,
      loc_w(),
      ep_wire("127.0.0.1:19301"),
      NodeRoleMask::DATA.raw(),
      NodeRoleMask::DATA.raw(),
      true,
      Vec::<(u64, u64, u64)>::new(),
    );
    let (_, _, _, _, _, err_msg): WireSyncResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ANNOUNCE,
        &replay_req,
        CallOpts::default().with_timeout(Duration::from_secs(3)),
      )
      .await
      .expect("replay rpc");
    assert!(!err_msg.is_empty(), "stale replay must fail");
    let (ver_after, ..) = restarted.build_snapshot().await.expect("ver after");
    assert_eq!(ver_before, ver_after);
    let next_inc = restarted
      .allocate_incarnation(
        NodeId(2),
        net_str("127.0.0.1:19303"),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await
      .expect("rejoin after restart");
    assert!(next_inc > win_inc);

    stop.trigger();
    let _ = srv_task.await;
  });
}

#[test]
fn if144_waiter_cleanup_after_timeouts_cancellations_and_cap() {
  let rt = hio::Runtime::new().expect("rt");
  rt.block_on(async {
    let stop = Shutdown::new();
    let coord = NodeTopoCoord::new(4);
    let _actor = coord.spawn_actor(&stop).expect("spawn");
    coord
      .allocate_incarnation(
        NodeId(1),
        net_str("127.0.0.1:19401"),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await
      .expect("init member");
    let (ver, ..) = coord.build_snapshot().await.expect("ver");

    // 1. 10,000 timeouts + 10,000 mid-flight future cancellations leave 0 pending waiters.
    for _ in 0..10_000 {
      coord.wait_for_update(ver, Duration::ZERO).await;
    }
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    for _ in 0..10_000 {
      let mut fut = core::pin::pin!(coord.wait_for_update(ver, Duration::from_secs(30)));
      let _ = Pin::as_mut(&mut fut).poll(&mut cx);
    }
    hio::yield_now().await;
    assert_eq!(coord.pending_waiter_count().await.expect("cnt"), 0);

    // 2. Concurrent waiter cap (MAX_TOPO_WAITERS = 256) bounds pending waiters and rejects overflow.
    let mut held_li = Vec::with_capacity(256);
    for _ in 0..256 {
      let mut fut = Box::pin(coord.wait_for_update(ver, Duration::from_secs(30)));
      assert!(matches!(Pin::as_mut(&mut fut).poll(&mut cx), Poll::Pending));
      held_li.push(fut);
    }
    // Poll once more inside runtime so actor drains channel before counting.
    sleep(Duration::from_millis(2)).await;
    assert_eq!(coord.pending_waiter_count().await.expect("cap cnt"), 256);

    // Overflow waiter returns immediately instead of growing unboundedly.
    let srv_ep = loopback_ep(3);
    let srv_addr = srv_ep.local_addr().expect("addr");
    let handler = NodePeerRpcHandler::new(
      KvRpcHandler::new(MockKvStore::default()),
      coord.clone(),
      None,
    );
    let srv = RpcServer::new(srv_ep);
    let srv_stop = stop.clone();
    let srv_task = spawn_local(async move {
      let mut f = core::pin::pin!(srv.serve(handler));
      let _ = select(srv_stop.wait(), &mut f).await;
    });
    let cli_ep = loopback_ep(4);
    let conn = cli_ep.connect(srv_addr).await.expect("conn");
    let rpc = RpcClient::new(conn);
    let overflow_res: Result<WireSyncResp, _> = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_WAIT_UPDATE,
        &(ver, 5_000_u64),
        CallOpts::default().with_timeout(Duration::from_secs(2)),
      )
      .await;
    assert!(
      overflow_res.is_err(),
      "waiter past 256 cap must be rejected with backpressure"
    );

    drop(held_li);
    sleep(Duration::from_millis(5)).await;
    assert_eq!(coord.pending_waiter_count().await.expect("cleaned cnt"), 0);

    // 3. Update racing with timeout is immediately observed on subsequent wait.
    coord.wait_for_update(ver, Duration::from_millis(1)).await;
    let _ = coord
      .allocate_incarnation(
        NodeId(2),
        net_str("127.0.0.1:19402"),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await
      .expect("bump ver");
    let (new_ver, ..) = coord.build_snapshot().await.expect("new ver");
    assert!(new_ver > ver);
    let resp: WireSyncResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_WAIT_UPDATE,
        &(ver, 5_000_u64),
        CallOpts::default().with_timeout(Duration::from_secs(2)),
      )
      .await
      .expect("immediate delta");
    assert_eq!(resp.0, 2, "must return Deltas immediately without waiting");
    assert_eq!(resp.1, new_ver);

    stop.trigger();
    let _ = srv_task.await;
  });
}

#[test]
fn if186_long_poll_reuses_conn_skips_redundant_snapshots_and_bounds_backoff() {
  let rt = hio::Runtime::new().expect("rt");
  rt.block_on(async {
    let stop = Shutdown::new();
    let coord = NodeTopoCoord::new(8);
    let _actor = coord.spawn_actor(&stop).expect("spawn");

    let srv_ep = loopback_ep(5);
    let srv_addr = srv_ep.local_addr().expect("srv addr");
    coord
      .allocate_incarnation(
        NodeId(1),
        net_sock(srv_addr),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await
      .expect("add member 1");
    let (v1, ..) = coord.build_snapshot().await.expect("v1");

    let handler = NodePeerRpcHandler::new(
      KvRpcHandler::new(MockKvStore::default()),
      coord.clone(),
      None,
    );
    let srv = RpcServer::new(srv_ep);
    let srv_stop = stop.clone();
    let srv_task = spawn_local(async move {
      let mut f = core::pin::pin!(srv.serve(handler));
      let _ = select(srv_stop.wait(), &mut f).await;
    });

    // 1. 100 wait timeouts on reused connection return Unchanged with 0 snapshot bytes.
    let cli_ep = loopback_ep(6);
    let conn = cli_ep.connect(srv_addr).await.expect("conn");
    let rpc = RpcClient::new(conn);
    let (status0, ver0, _, _, snap0, _): WireSyncResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_SNAPSHOT,
        &(0_u64, 0_u64),
        CallOpts::default().with_timeout(Duration::from_secs(2)),
      )
      .await
      .expect("init snap");
    assert_eq!(status0, 3);
    assert_eq!(ver0, v1);
    assert!(!snap0.is_empty());

    for _ in 0..100 {
      let (st, ver, _, deltas, snap, _): WireSyncResp = rpc
        .unary_with_opts(
          SVC_TOPO,
          M_TOPO_WAIT_UPDATE,
          &(v1, 10_u64),
          CallOpts::default().with_timeout(Duration::from_secs(2)),
        )
        .await
        .expect("unchanged wait");
      assert_eq!(st, 1, "timeout must return Unchanged");
      assert_eq!(ver, v1);
      assert!(
        deltas.is_empty() && snap.is_empty(),
        "unchanged must carry 0 bytes"
      );
    }

    // 2. Subscriber loop converges on real update and stops cleanly when seeds refuse.
    let (client, ep, tracked) = build_remote_kv_client(99, &[srv_addr], 0)
      .await
      .expect("build client");
    let sync_hs = spawn_topo_sync_loops(
      TopoSyncArgs {
        client: Rc::clone(&client),
        ep,
        self_node: NodeId(99),
        seed_addrs: vec![srv_addr],
        tracked,
        local_topo: None,
      },
      &stop,
    )
    .expect("spawn sync");
    assert_eq!(client.topo_ver(), v1);
    coord
      .allocate_incarnation(
        NodeId(2),
        net_sock(srv_addr),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await
      .expect("add member 2");
    for _ in 0..40 {
      if client.topo_ver() > v1 {
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }
    assert!(client.topo_ver() > v1, "subscriber must converge on update");

    // 3. Unreachable seed backoff + clean shutdown.
    let dead_ep = loopback_ep(7);
    let dead_addr = dead_ep.local_addr().expect("dead addr");
    drop(dead_ep);
    let dead_stop = Shutdown::new();
    let mut dead_router =
      ClusterRouter::new(NodeId(98), 8, TopoView::default()).expect("dead router");
    let _ = dead_router.install_snapshot(&TopoSnapshot::decode(&snap0).expect("dec"));
    let dead_client = Rc::new(
      KvRpcClient::new(
        dead_router,
        NodeLocalKv::default(),
        Duration::from_secs(2),
        1,
      )
      .with_topo_refresh_queue(),
    );
    let dead_cli_ep = bind_client_ep_for(0, dead_addr).expect("bind dead cli ep");
    let dead_tracked = Rc::new(RefCell::new(TrackedPeers::default()));
    let _ = sync_peer_pool(
      &dead_client,
      &dead_cli_ep,
      NodeId(98),
      &dead_tracked,
      &dead_client.topo_snapshot(),
    )
    .await;
    let dead_hs = spawn_topo_sync_loops(
      TopoSyncArgs {
        client: dead_client,
        ep: dead_cli_ep,
        self_node: NodeId(98),
        seed_addrs: vec![dead_addr],
        tracked: dead_tracked,
        local_topo: None,
      },
      &dead_stop,
    )
    .expect("spawn dead sync");
    sleep(Duration::from_millis(250)).await;
    dead_stop.trigger();
    for h in dead_hs {
      let _ = h.await;
    }

    stop.trigger();
    for h in sync_hs {
      let _ = h.await;
    }
    let _ = srv_task.await;
  });
}

fn free_peer_block_3() -> SocketAddr {
  for _ in 0..32 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr().expect("u0").port();
      if base < 65000
        && let Ok(u1) = UdpSocket::bind(("127.0.0.1", base + 1))
        && let Ok(u2) = UdpSocket::bind(("127.0.0.1", base + 2))
      {
        drop((u0, u1, u2));
        return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
      }
    }
  }
  panic!("failed to allocate 3 consecutive UDP ports");
}

fn witness_test_dir(tag: &str) -> PathBuf {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-topo-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("mkdir");
  dir
}

fn mk_witness_cfg(dir: &Path, peer_base: SocketAddr) -> (DaemonCfg, ResolvedRoles) {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("cfg");
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.data_dir = Some(dir.to_path_buf());
  cfg.engine.worker_core_cnt = 1;
  cfg.engine.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Consensus];
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.shard_count = Some(8);
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  (cfg, roles)
}

#[test]
fn if143_witness_topo_persists_across_restart_and_rejects_stale() {
  let dir = witness_test_dir("restart");
  let peer_base = free_peer_block_3();
  let w_addr = SocketAddr::new(peer_base.ip(), peer_base.port() + 2);
  let (cfg, roles) = mk_witness_cfg(&dir, peer_base);

  let inc1 = hio::Runtime::new().expect("rt1").block_on(async {
    let stop = Shutdown::new();
    let wh = boot_node_witness_with_relay(&cfg, roles, 1, 0, Some(WitnessRelayMesh::new(1)), &stop)
      .await
      .expect("boot witness 1")
      .expect("witness handle 1");
    let cli_ep = loopback_ep(8);
    let rpc = RpcClient::new(cli_ep.connect(w_addr).await.expect("connect witness 1"));
    let alloc_req = (
      11_u64,
      loc_w(),
      ep_wire("127.0.0.1:19511"),
      NodeRoleMask::DATA.raw(),
      NodeRoleMask::EMPTY.raw(),
      false,
      1_u64,
    );
    let (ok, inc1, _, _, _, err): WireAllocResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ALLOC_INC,
        &alloc_req,
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await
      .expect("alloc inc 1");
    assert!(ok, "{err}");
    let ann_req = (
      11_u64,
      inc1,
      loc_w(),
      ep_wire("127.0.0.1:19511"),
      NodeRoleMask::DATA.raw(),
      NodeRoleMask::DATA.raw(),
      true,
      vec![(0_u64, 11_u64, 2_u64)],
    );
    let (st, _, sc, _, snap_bytes, ann_err): WireSyncResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ANNOUNCE,
        &ann_req,
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await
      .expect("announce 1");
    assert!(st == 3 && sc == 8 && !snap_bytes.is_empty(), "{ann_err}");
    stop.trigger();
    let _ = wh.await;
    inc1
  });

  hio::Runtime::new().expect("rt2").block_on(async {
    let stop = Shutdown::new();
    let wh = boot_node_witness_with_relay(&cfg, roles, 1, 0, Some(WitnessRelayMesh::new(1)), &stop)
      .await
      .expect("boot witness 2")
      .expect("witness handle 2");
    let (sc, snap) = fetch_snapshot_from_seeds(&[w_addr], 0)
      .await
      .expect("fetch persisted topo");
    assert_eq!(sc, 8);
    assert_eq!(
      snap
        .member_li
        .iter()
        .find(|m| m.id == NodeId(11))
        .expect("persisted member 11")
        .incarnation,
      inc1
    );
    let ov0 = snap
      .shard_override_li
      .iter()
      .find(|&(s, ..)| s.0 == 0)
      .expect("persisted override");
    assert_eq!((ov0.1.owner, ov0.1.epoch), (NodeId(11), Epoch(2)));

    let cli_ep = loopback_ep(9);
    let rpc = RpcClient::new(cli_ep.connect(w_addr).await.expect("connect witness 2"));
    let alloc_req = (
      11_u64,
      loc_w(),
      ep_wire("127.0.0.1:19512"),
      NodeRoleMask::DATA.raw(),
      NodeRoleMask::EMPTY.raw(),
      false,
      1_u64,
    );
    let (ok, inc2, _, _, _, err): WireAllocResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ALLOC_INC,
        &alloc_req,
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await
      .expect("alloc inc 2");
    assert!(
      ok && inc2 > inc1,
      "monotonic inc2={inc2} vs inc1={inc1}: {err}"
    );

    let stale_req = (
      11_u64,
      inc1,
      loc_w(),
      ep_wire("127.0.0.1:19511"),
      NodeRoleMask::DATA.raw(),
      NodeRoleMask::DATA.raw(),
      true,
      Vec::<(u64, u64, u64)>::new(),
    );
    let (st, _, _, _, _, err_msg): WireSyncResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ANNOUNCE,
        &stale_req,
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await
      .expect("stale announce rpc");
    assert!(
      st == 0 && !err_msg.is_empty(),
      "stale incarnation after restart must fail"
    );

    stop.trigger();
    let _ = wh.await;
  });
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if186_local_topo_concurrently_long_polls_remote_seeds() {
  let rt = hio::Runtime::new().expect("rt");
  rt.block_on(async {
    let stop = Shutdown::new();
    let remote_coord = NodeTopoCoord::new(8);
    let _ra = remote_coord.spawn_actor(&stop).expect("spawn remote");
    let srv_ep = loopback_ep(10);
    let srv_addr = srv_ep.local_addr().expect("srv addr");
    remote_coord
      .allocate_incarnation(
        NodeId(1),
        net_sock(srv_addr),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await
      .expect("add node 1");
    let (_, _, init_snap) = remote_coord.build_snapshot().await.expect("init snap");

    let srv_b_ep = loopback_ep(11);
    let srv_b_addr = srv_b_ep.local_addr().expect("srv b addr");
    let srv_b = RpcServer::new(srv_b_ep);
    let hb = NodePeerRpcHandler::new(
      KvRpcHandler::new(MockKvStore::default()),
      NodeTopoCoord::new(8),
      None,
    );
    let srv = RpcServer::new(srv_ep);
    let ha = NodePeerRpcHandler::new(
      KvRpcHandler::new(MockKvStore::default()),
      remote_coord.clone(),
      None,
    );
    let s1 = stop.clone();
    let t1 = spawn_local(async move {
      let mut f = core::pin::pin!(srv.serve(ha));
      let _ = select(s1.wait(), &mut f).await;
    });
    let s2 = stop.clone();
    let t2 = spawn_local(async move {
      let mut f = core::pin::pin!(srv_b.serve(hb));
      let _ = select(s2.wait(), &mut f).await;
    });

    // Simulate DATA node with both idle `local_topo` AND remote witness `seed_addrs`
    // (including a lagging seed first in list, live updated seed second).
    let local_coord = NodeTopoCoord::new(8);
    let _la = local_coord.spawn_actor(&stop).expect("spawn local");
    local_coord.merge_snapshot(8, init_snap.clone()).await;

    let mut router = ClusterRouter::new(NodeId(1), 8, TopoView::default()).expect("router");
    let _ = router.install_snapshot(&init_snap).expect("install init");
    let client = Rc::new(
      KvRpcClient::new(router, NodeLocalKv::default(), Duration::from_secs(2), 1)
        .with_topo_refresh_queue(),
    );
    let ep = bind_client_ep_for(0, srv_addr).expect("bind cli");
    let tracked = Rc::new(RefCell::new(TrackedPeers::default()));
    let hs = spawn_topo_sync_loops(
      TopoSyncArgs {
        client: Rc::clone(&client),
        ep,
        self_node: NodeId(1),
        seed_addrs: vec![srv_addr, srv_b_addr],
        tracked,
        local_topo: Some(local_coord.clone()),
      },
      &stop,
    )
    .expect("spawn sync");

    sleep(Duration::from_millis(20)).await;
    remote_coord
      .allocate_incarnation(
        NodeId(2),
        net_sock(srv_b_addr),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await
      .expect("add node 2 remotely");

    for _ in 0..40 {
      if client.has_peer(NodeId(2)) {
        break;
      }
      sleep(Duration::from_millis(15)).await;
    }
    assert!(
      client.has_peer(NodeId(2)),
      "DATA node with local_topo must promptly connect to remote node 2"
    );
    let (_, local_snap) = local_coord.snapshot().await.expect("local snap");
    assert!(
      local_snap.member_li.iter().any(|m| m.id == NodeId(2)),
      "remote update must propagate to local_topo"
    );

    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
    let _ = (t1.await, t2.await);
  });
}

#[test]
fn if143_local_topo_update_no_echo_loop() {
  let rt = hio::Runtime::new().expect("rt");
  rt.block_on(async {
    let stop = Shutdown::new();
    let local_coord = NodeTopoCoord::new(8);
    let _la = local_coord.spawn_actor(&stop).expect("spawn local");
    let srv_ep = loopback_ep(12);
    let srv_addr = srv_ep.local_addr().expect("srv addr");
    local_coord
      .allocate_incarnation(
        NodeId(1),
        net_sock(srv_addr),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await
      .expect("m1");
    local_coord
      .allocate_incarnation(
        NodeId(2),
        net_str("127.0.0.1:19602"),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await
      .expect("m2");
    local_coord
      .upsert_shard_grant(ShardId(0), NodeId(1), Epoch(1))
      .await;
    let (_, _, init_snap) = local_coord.build_snapshot().await.expect("init snap");

    let mut router = ClusterRouter::new(NodeId(1), 8, TopoView::default()).expect("router");
    let _ = router.install_snapshot(&init_snap).expect("install init");
    let client = Rc::new(
      KvRpcClient::new(router, NodeLocalKv::default(), Duration::from_secs(2), 1)
        .with_topo_refresh_queue(),
    );
    let ep = bind_client_ep_for(0, srv_addr).expect("bind cli");
    let tracked = Rc::new(RefCell::new(TrackedPeers::default()));
    let hs = spawn_topo_sync_loops(
      TopoSyncArgs {
        client: Rc::clone(&client),
        ep,
        self_node: NodeId(1),
        seed_addrs: Vec::new(),
        tracked,
        local_topo: Some(local_coord.clone()),
      },
      &stop,
    )
    .expect("spawn sync");

    local_coord.remove_shard_grant(ShardId(0), NodeId(1)).await;
    local_coord
      .upsert_shard_grant(ShardId(0), NodeId(2), Epoch(2))
      .await;
    let (ver_after_ops, ..) = local_coord.build_snapshot().await.expect("ver after ops");

    sleep(Duration::from_millis(80)).await;
    let (ver_settled, _, settled_snap) = local_coord.build_snapshot().await.expect("ver settled");
    assert_eq!(
      ver_settled, ver_after_ops,
      "local_topo must not self-echo and bump version"
    );
    let ov0 = settled_snap
      .shard_override_li
      .iter()
      .find(|&(s, ..)| s.0 == 0)
      .expect("ov0");
    assert_eq!((ov0.1.owner, ov0.1.epoch), (NodeId(2), Epoch(2)));
    assert_eq!(client.topo_ver(), ver_settled);

    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
  });
}

#[test]
fn if143_witness_joint_compact_64_slots_restart_and_commit_order() {
  let (dir_ab, dir_ba) = (witness_test_dir("ab"), witness_test_dir("ba"));
  let (pb_ab, pb_ba) = (free_peer_block_3(), free_peer_block_3());
  let (wa, wb) = (
    SocketAddr::new(pb_ab.ip(), pb_ab.port() + 2),
    SocketAddr::new(pb_ba.ip(), pb_ba.port() + 2),
  );
  let (cfg_ab, roles) = mk_witness_cfg(&dir_ab, pb_ab);
  let (cfg_ba, _) = mk_witness_cfg(&dir_ba, pb_ba);

  // Opposite commit orders ([A, B] vs [B, A]) across two real Witness instances + >=64 slot joint compaction.
  let snap_before_bytes = hio::Runtime::new().expect("rt_cmp").block_on(async {
    let stop = Shutdown::new();
    let h_ab =
      boot_node_witness_with_relay(&cfg_ab, roles, 1, 0, Some(WitnessRelayMesh::new(1)), &stop)
        .await
        .expect("wab")
        .expect("wab");
    let h_ba =
      boot_node_witness_with_relay(&cfg_ba, roles, 1, 0, Some(WitnessRelayMesh::new(1)), &stop)
        .await
        .expect("wba")
        .expect("wba");
    let (ep_a, ep_b) = (loopback_ep(13), loopback_ep(14));
    let (rpc_a, rpc_b) = (
      RpcClient::new(ep_a.connect(wa).await.expect("ca")),
      RpcClient::new(ep_b.connect(wb).await.expect("cb")),
    );
    let req_a = (
      1_u64,
      loc_w(),
      ep_wire("127.0.0.1:19701"),
      NodeRoleMask::DATA.raw(),
      NodeRoleMask::DATA.raw(),
      true,
      1_u64,
    );
    let req_b = (
      2_u64,
      loc_w(),
      ep_wire("127.0.0.1:19702"),
      NodeRoleMask::DATA.raw(),
      NodeRoleMask::DATA.raw(),
      true,
      1_u64,
    );
    let _: WireAllocResp = rpc_a
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ALLOC_INC,
        &req_a,
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await
      .expect("a1");
    let _: WireAllocResp = rpc_a
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ALLOC_INC,
        &req_b,
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await
      .expect("a2");
    let _: WireAllocResp = rpc_b
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ALLOC_INC,
        &req_b,
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await
      .expect("b2");
    let _: WireAllocResp = rpc_b
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_ALLOC_INC,
        &req_a,
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await
      .expect("b1");
    let (_, s_ab) = fetch_snapshot_from_seeds(&[wa], 0).await.expect("sab");
    let (_, s_ba) = fetch_snapshot_from_seeds(&[wb], 0).await.expect("sba");
    assert_ne!(
      s_ab.encode(),
      s_ba.encode(),
      "opposite witness commit orders must remain distinguishable"
    );

    // Drive >= 64 committed TAG_TOPO slots to trigger synchronous joint snapshot compaction (`COMPACT_SLOT_STRIDE = 64`).
    for ep_n in 1..=66_u64 {
      let req = (0_u64, (ep_n % 2) + 1, ep_n, false);
      let (st, _, _, _, _, err): WireSyncResp = rpc_a
        .unary_with_opts(
          SVC_TOPO,
          M_TOPO_SHARD_OP,
          &req,
          CallOpts::default().with_timeout(Duration::from_secs(5)),
        )
        .await
        .expect("shard op");
      assert_eq!(st, 3, "{err}");
    }
    let (_, snap_before) = fetch_snapshot_from_seeds(&[wa], 0)
      .await
      .expect("snap before restart");
    stop.trigger();
    let _ = (h_ab.await, h_ba.await);
    snap_before.encode()
  });

  hio::Runtime::new().expect("rt_reopen").block_on(async {
    let stop = Shutdown::new();
    let h_ab2 =
      boot_node_witness_with_relay(&cfg_ab, roles, 1, 0, Some(WitnessRelayMesh::new(1)), &stop)
        .await
        .expect("wab2")
        .expect("wab2");
    let (_, snap_after) = fetch_snapshot_from_seeds(&[wa], 0)
      .await
      .expect("snap after compacted restart");
    assert_eq!(
      snap_after.encode(),
      snap_before_bytes,
      "compacted joint snapshot must restore byte-identical TopoSnapshot"
    );
    stop.trigger();
    let _ = h_ab2.await;
  });
  let _ = (fs::remove_dir_all(&dir_ab), fs::remove_dir_all(&dir_ba));
}
