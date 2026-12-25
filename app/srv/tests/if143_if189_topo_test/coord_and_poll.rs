use core::{
  cell::RefCell,
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::rc::Rc;

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoOp, TopoSnapshot, TopoView};
use anydb_kv_rpc::{KvRpcClient, KvRpcHandler};
use anydb_net::Shutdown;
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{Epoch, Locality, NodeId, ShardId};
use anydb_srv::{
  error::Error as SrvError,
  server::{
    kv_adapter::NodeLocalKv,
    node_topo::{
      M_TOPO_ALLOC_INC, M_TOPO_ANNOUNCE, M_TOPO_SNAPSHOT, M_TOPO_WAIT_UPDATE, MemberUpdate,
      NodePeerRpcHandler, NodeTopoCoord, SVC_TOPO, TopoSyncArgs, TrackedPeers, WireShardGrant,
      bind_client_ep_for, build_remote_kv_client, spawn_topo_sync_loops, sync_peer_pool,
    },
  },
};
use hio::{select, spawn_local, time::sleep};
use hio_rpc::{CallOpts, RpcClient, RpcErr, RpcServer};

use super::support::{
  MockKvStore, WireAllocResp, WireSyncResp, ep_str, ep_wire, loc_w, loopback_ep, net_sock, net_str,
};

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
            ready_roles: NodeRoleMask::DATA | NodeRoleMask::QUERY,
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

    coord_a.merge_snapshot(16, snap_before_revoke).await;
    let (_, snap_after_stale) = coord_a.snapshot().await.expect("snap after stale");
    assert_eq!(snap_after_stale.ver, snap_a.ver);
    assert!(
      snap_after_stale.shard_override_li.is_empty(),
      "revoked grant must not resurrect"
    );

    let coord_c = NodeTopoCoord::new(16);
    let _hc = coord_c.spawn_actor(&stop).expect("spawn c");
    coord_c.merge_snapshot(16, snap_a.clone()).await;
    let (_, snap_c) = coord_c.snapshot().await.expect("snap c");
    assert_eq!(snap_a.encode(), snap_c.encode());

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
      matches!(
        &stale_res,
        Err(SrvError::Invalid(msg))
          if msg.contains("stale member incarnation") && msg.contains("for node 1")
      ),
      "stale incarnation 6 announce must be rejected: {stale_res:?}"
    );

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
      matches!(
        &half_res,
        Err(SrvError::Invalid(msg))
          if msg.contains("announce shard 12") && msg.contains("owner 2 != member 1")
      ),
      "cross-owner grant must reject entire announce atomically: {half_res:?}"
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
      let mut fut = pin!(srv.serve(handler));
      let _ = select(srv_stop.wait(), &mut fut).await;
    });

    let cli_ep = loopback_ep(2);
    let conn = cli_ep.connect(srv_addr).await.expect("connect");
    let rpc = RpcClient::new(conn);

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
      matches!(
        &stale_announce,
        Err(SrvError::Invalid(msg))
          if msg.contains("stale member incarnation") && msg.contains("for node 2")
      ),
      "losing concurrent admission {stale_inc} must be rejected: {stale_announce:?}"
    );
    let (_, snap) = coord.snapshot().await.expect("snap");
    let m2 = snap
      .member_li
      .iter()
      .find(|m| m.id == NodeId(2))
      .expect("member 2");
    assert_eq!(m2.incarnation, win_inc);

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

    for _ in 0..10_000 {
      coord.wait_for_update(ver, Duration::ZERO).await;
    }
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    for _ in 0..10_000 {
      let mut fut = pin!(coord.wait_for_update(ver, Duration::from_secs(30)));
      let _ = Pin::as_mut(&mut fut).poll(&mut cx);
    }
    hio::yield_now().await;
    assert_eq!(coord.pending_waiter_count().await.expect("cnt"), 0);

    let mut held_li = Vec::with_capacity(256);
    for _ in 0..256 {
      let mut fut = Box::pin(coord.wait_for_update(ver, Duration::from_secs(30)));
      assert!(matches!(Pin::as_mut(&mut fut).poll(&mut cx), Poll::Pending));
      held_li.push(fut);
    }
    sleep(Duration::from_millis(2)).await;
    assert_eq!(coord.pending_waiter_count().await.expect("cap cnt"), 256);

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
      let mut f = pin!(srv.serve(handler));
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
      matches!(&overflow_res, Err(RpcErr::Overloaded)),
      "waiter past 256 cap must be rejected with backpressure: {overflow_res:?}"
    );

    drop(held_li);
    sleep(Duration::from_millis(5)).await;
    assert_eq!(coord.pending_waiter_count().await.expect("cleaned cnt"), 0);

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
      let mut f = pin!(srv.serve(handler));
      let _ = select(srv_stop.wait(), &mut f).await;
    });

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
