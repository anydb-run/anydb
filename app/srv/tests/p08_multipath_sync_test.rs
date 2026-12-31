#![recursion_limit = "256"]
//! `G11` multi-endpoint peer sync tests split from `p08_multipath_config_test`.

#[cfg(feature = "role-kv")]
mod multipath_sync {
  use core::{
    cell::RefCell,
    future::Future,
    pin::{Pin, pin},
    time::Duration,
  };
  use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket},
    rc::Rc,
  };

  use anydb_cluster_route::ClusterRouter;
  use anydb_cluster_topo::{TopoDelta, TopoOp, TopoSnapshot, TopoView};
  use anydb_kv_rpc::{KvRpcClient, KvRpcHandler};
  use anydb_net::Shutdown;
  use anydb_spi_cluster::{MemberState, NodeRoleMask};
  use anydb_spi_type::{
    DeadlineMs, Locality, NetClass, NodeEndpoint, NodeEndpointSet, NodeId, PlaneMask, TopoVer,
  };
  use anydb_srv::server::{
    kv_adapter::NodeLocalKv,
    node_topo::{TrackedPeers, bind_client_ep_for, sync_peer_pool, sync_peer_pool_on_refresh},
  };
  use hio::{Runtime, current_net_core, select, spawn_local};
  use hio_exec::{sleep, timeout};
  use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
  use hio_rpc::RpcServer;

  /// Boxed local future used to keep async test type depth shallow for rustc.
  type BoxFut<T = ()> = Pin<Box<dyn Future<Output = T>>>;

  /// Reserves an unused UDP port in the family of `is_v6`.
  fn free_udp_port(is_v6: bool) -> SocketAddr {
    for _ in 0..32 {
      let bind_addr = if is_v6 {
        SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0)
      } else {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
      };
      if let Ok(sock) = UdpSocket::bind(bind_addr) {
        let addr = sock.local_addr().expect("reserved addr");
        drop(sock);
        return addr;
      }
    }
    panic!("failed to reserve a free UDP port");
  }

  /// Builds a single-member snapshot advertising `set` for node 1.
  fn mk_snap(ver: u64, inc: u64, set: NodeEndpointSet) -> TopoSnapshot {
    let mut view = TopoView::default();
    view
      .apply_ordered(TopoDelta {
        ver: TopoVer(1),
        op_li: vec![TopoOp::UpsertMember {
          id: NodeId(1),
          incarnation: inc,
          locality: Locality::default(),
          endpoint_li: set,
          state: MemberState::Active,
          roles: NodeRoleMask::DATA,
          ready_roles: NodeRoleMask::DATA,
          last_seen_ms: DeadlineMs(1),
        }],
      })
      .expect("apply member");
    let mut snap = view.snapshot();
    snap.ver = TopoVer(ver);
    snap
  }

  /// Builds a snapshot advertising one DATA endpoint for each of two members.
  fn mk_pair_snap(
    ver: u64,
    inc: u64,
    first: (NodeId, SocketAddr),
    second: (NodeId, SocketAddr),
  ) -> TopoSnapshot {
    let endpoint = |addr: SocketAddr| {
      NodeEndpointSet::new([
        NodeEndpoint::new(addr, NetClass::Private, PlaneMask::DATA, 0, 100).expect("endpoint"),
      ])
      .expect("endpoint set")
    };
    let mut view = TopoView::default();
    view
      .apply_ordered(TopoDelta {
        ver: TopoVer(1),
        op_li: vec![
          TopoOp::UpsertMember {
            id: first.0,
            incarnation: inc,
            locality: Locality::default(),
            endpoint_li: endpoint(first.1),
            state: MemberState::Active,
            roles: NodeRoleMask::DATA,
            ready_roles: NodeRoleMask::DATA,
            last_seen_ms: DeadlineMs(1),
          },
          TopoOp::UpsertMember {
            id: second.0,
            incarnation: inc,
            locality: Locality::default(),
            endpoint_li: endpoint(second.1),
            state: MemberState::Active,
            roles: NodeRoleMask::DATA,
            ready_roles: NodeRoleMask::DATA,
            last_seen_ms: DeadlineMs(1),
          },
        ],
      })
      .expect("apply members");
    let mut snap = view.snapshot();
    snap.ver = TopoVer(ver);
    snap
  }

  /// Binds a live KV RPC responder and returns its socket address plus a boxed wait future.
  fn bind_responder(cid: u8, addr: SocketAddr, stop: &Shutdown) -> (SocketAddr, BoxFut) {
    let ep = PlainEndpoint::bind(
      current_net_core(),
      addr,
      PlainCfg::new(DcidRoute::new(0, cid)),
    )
    .expect("bind responder");
    let local = ep.local_addr().expect("responder addr");
    let srv = RpcServer::new(ep);
    let handler = KvRpcHandler::new(NodeLocalKv::default());
    let st = stop.clone();
    let task = spawn_local(async move {
      let mut fut = pin!(srv.serve(handler));
      let _ = select(st.wait(), &mut fut).await;
    });
    (
      local,
      Box::pin(async move {
        let _ = task.await;
      }),
    )
  }

  /// Reconciles node 1 endpoints and verifies the connected candidate matches `expected_addr`.
  fn verify_peer_sync(
    set: NodeEndpointSet,
    cli_target: SocketAddr,
    expected_addr: SocketAddr,
    connect_msg: &'static str,
  ) -> BoxFut<Rc<RefCell<TrackedPeers>>> {
    Box::pin(async move {
      let snap = mk_snap(1, 1, set);
      let mut router = ClusterRouter::new(NodeId(99), 1, TopoView::default()).expect("router");
      assert!(router.install_snapshot(&snap).expect("install snapshot"));
      let cli = Rc::new(KvRpcClient::new(
        router,
        NodeLocalKv::default(),
        Duration::from_secs(1),
        1,
      ));
      let cli_ep = bind_client_ep_for(0, cli_target).expect("client endpoint");
      assert_eq!(
        cli_ep.local_addr().expect("local addr").is_ipv6(),
        cli_target.is_ipv6()
      );
      let tracked = Rc::new(RefCell::new(TrackedPeers::default()));
      Box::pin(sync_peer_pool(&cli, &cli_ep, NodeId(99), &tracked, &snap)).await;
      assert!(cli.has_peer(NodeId(1)), "{connect_msg}");
      assert_eq!(
        tracked.borrow().connected_addr(NodeId(1)),
        Some(expected_addr)
      );
      tracked
    })
  }

  #[test]
  fn sync_peer_pool_fails_over_to_secondary_endpoint() {
    Runtime::new().expect("rt").block_on(Box::pin(async {
      let stop = Shutdown::new();
      let live_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
      let (live_addr, task) = bind_responder(1, live_addr, &stop);
      let dead_addr = free_udp_port(false);
      // The unreachable endpoint carries the higher weight and is dialled first.
      let set = NodeEndpointSet::new([
        NodeEndpoint::new(dead_addr, NetClass::Private, PlaneMask::DATA, 0, 200)
          .expect("primary endpoint"),
        NodeEndpoint::new(live_addr, NetClass::Private, PlaneMask::DATA, 1, 100)
          .expect("secondary endpoint"),
      ])
      .expect("dual endpoint set");
      let tracked = verify_peer_sync(
        set.clone(),
        live_addr,
        live_addr,
        "secondary endpoint must connect",
      )
      .await;
      assert_eq!(tracked.borrow().desired_endpoints(NodeId(1)), Some(&set));
      stop.trigger();
      task.await;
    }));
  }

  #[test]
  fn sync_peer_pool_dials_cross_family_endpoint() {
    Runtime::new().expect("rt").block_on(Box::pin(async {
      let stop = Shutdown::new();
      let v6_live = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0);
      let (v6_live, task) = bind_responder(2, v6_live, &stop);
      let v6_dead = free_udp_port(true);
      let v4_live = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
      let (v4_live, v4_task) = bind_responder(3, v4_live, &stop);
      let set = NodeEndpointSet::new([
        NodeEndpoint::new(v6_dead, NetClass::Private, PlaneMask::DATA, 0, 300)
          .expect("dead v6 endpoint"),
        NodeEndpoint::new(v6_live, NetClass::Private, PlaneMask::DATA, 1, 200)
          .expect("live v6 endpoint"),
        NodeEndpoint::new(v4_live, NetClass::Private, PlaneMask::DATA, 2, 100)
          .expect("live v4 endpoint"),
      ])
      .expect("dual-stack set");
      // The primary client endpoint is IPv4, so the IPv6 candidates need a lazy sibling.
      verify_peer_sync(set, v4_live, v6_live, "IPv6 candidate must connect").await;
      stop.trigger();
      task.await;
      v4_task.await;
    }));
  }

  #[test]
  fn refresh_reconnect_clears_connect_cooldown() {
    Runtime::new().expect("rt").block_on(Box::pin(async {
      let stop = Shutdown::new();
      let dead_addr = free_udp_port(false);
      let snap = mk_snap(
        1,
        1,
        NodeEndpointSet::new([NodeEndpoint::new(
          dead_addr,
          NetClass::Private,
          PlaneMask::DATA,
          0,
          100,
        )
        .expect("endpoint")])
        .expect("endpoint set"),
      );
      let mut router = ClusterRouter::new(NodeId(99), 1, TopoView::default()).expect("router");
      assert!(router.install_snapshot(&snap).expect("install snapshot"));
      let cli = Rc::new(KvRpcClient::new(
        router,
        NodeLocalKv::default(),
        Duration::from_secs(1),
        1,
      ));
      let cli_ep = bind_client_ep_for(0, dead_addr).expect("client endpoint");
      let tracked = Rc::new(RefCell::new(TrackedPeers::default()));
      Box::pin(sync_peer_pool(&cli, &cli_ep, NodeId(99), &tracked, &snap)).await;
      assert!(!cli.has_peer(NodeId(1)), "dead dial must arm the cooldown");
      let (live_addr, task) = bind_responder(4, dead_addr, &stop);
      Box::pin(sync_peer_pool(&cli, &cli_ep, NodeId(99), &tracked, &snap)).await;
      assert!(
        !cli.has_peer(NodeId(1)),
        "cooldown must block a plain peer sync"
      );
      Box::pin(sync_peer_pool_on_refresh(
        &cli,
        &cli_ep,
        NodeId(99),
        &tracked,
        &snap,
      ))
      .await;
      assert_eq!(tracked.borrow().connected_addr(NodeId(1)), Some(live_addr));
      assert!(
        cli.has_peer(NodeId(1)),
        "refresh sync must clear the cooldown and reconnect"
      );
      stop.trigger();
      task.await;
    }));
  }

  #[test]
  fn sync_peer_pool_dials_slow_and_healthy_peers_concurrently() {
    Runtime::new().expect("rt").block_on(Box::pin(async {
      let stop = Shutdown::new();
      let blackhole = UdpSocket::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
        .expect("blackhole socket");
      let blackhole_addr = blackhole.local_addr().expect("blackhole addr");
      let live_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
      let (live_addr, task) = bind_responder(5, live_addr, &stop);
      let snap = mk_pair_snap(1, 1, (NodeId(1), blackhole_addr), (NodeId(2), live_addr));
      let mut router = ClusterRouter::new(NodeId(99), 1, TopoView::default()).expect("router");
      assert!(router.install_snapshot(&snap).expect("install snapshot"));
      let cli = Rc::new(KvRpcClient::new(
        router,
        NodeLocalKv::default(),
        Duration::from_secs(1),
        2,
      ));
      let cli_ep = bind_client_ep_for(0, live_addr).expect("client endpoint");
      let tracked = Rc::new(RefCell::new(TrackedPeers::default()));
      let sync_task = spawn_local({
        let cli = Rc::clone(&cli);
        let cli_ep = Rc::clone(&cli_ep);
        let tracked = Rc::clone(&tracked);
        async move {
          sync_peer_pool(&cli, &cli_ep, NodeId(99), &tracked, &snap).await;
        }
      });
      let healthy = timeout(Duration::from_millis(1_200), async {
        loop {
          if cli.has_live_peer(NodeId(2)) {
            return true;
          }
          sleep(Duration::from_millis(10)).await;
        }
      })
      .await;
      assert_eq!(
        healthy,
        Ok(true),
        "healthy peer must connect while the slow peer is still dialing"
      );
      let _ = sync_task.await;
      assert!(cli.has_live_peer(NodeId(2)), "healthy peer must stay live");
      stop.trigger();
      task.await;
      drop(blackhole);
    }));
  }

  #[test]
  fn refresh_reconnects_idle_closed_peer_with_same_topo_ver() {
    Runtime::new().expect("rt").block_on(Box::pin(async {
      let stop = Shutdown::new();
      let live_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
      let (live_addr, task) = bind_responder(6, live_addr, &stop);
      let snap = mk_snap(
        1,
        1,
        NodeEndpointSet::new([NodeEndpoint::new(
          live_addr,
          NetClass::Private,
          PlaneMask::DATA,
          0,
          100,
        )
        .expect("endpoint")])
        .expect("endpoint set"),
      );
      let mut router = ClusterRouter::new(NodeId(99), 1, TopoView::default()).expect("router");
      assert!(router.install_snapshot(&snap).expect("install snapshot"));
      let cli = Rc::new(KvRpcClient::new(
        router,
        NodeLocalKv::default(),
        Duration::from_secs(1),
        1,
      ));
      let cli_ep = Rc::new(
        PlainEndpoint::bind(
          current_net_core(),
          SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
          PlainCfg::new(DcidRoute::new(0, 6)).with_idle_timeout(Duration::from_millis(80)),
        )
        .expect("client endpoint"),
      );
      let tracked = Rc::new(RefCell::new(TrackedPeers::default()));
      Box::pin(sync_peer_pool(&cli, &cli_ep, NodeId(99), &tracked, &snap)).await;
      assert!(cli.has_live_peer(NodeId(1)), "initial sync must connect");
      let closed = timeout(Duration::from_millis(1_000), async {
        loop {
          if !cli.has_live_peer(NodeId(1)) {
            return true;
          }
          sleep(Duration::from_millis(10)).await;
        }
      })
      .await;
      assert_eq!(closed, Ok(true), "idle timeout must mark peer not live");
      assert!(
        cli.has_peer(NodeId(1)),
        "closed peer must remain registered until refresh"
      );
      Box::pin(sync_peer_pool_on_refresh(
        &cli,
        &cli_ep,
        NodeId(99),
        &tracked,
        &snap,
      ))
      .await;
      assert!(
        cli.has_live_peer(NodeId(1)),
        "refresh must reconnect idle-closed peer at the same topo ver"
      );
      stop.trigger();
      task.await;
    }));
  }
}
