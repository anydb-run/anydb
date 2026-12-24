use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::TopoView;
use anydb_mock_cluster::topo_conformance::{
  TopoRouteCase, verify_heartbeat_preserves_snapshot, verify_local_remote_route_parity,
  verify_member_lifecycle, verify_role_filtering, verify_route_non_routable,
  verify_route_precedence_and_colocation, verify_topo_snapshot, verify_update_endpoints,
};
use anydb_spi_cluster::{
  DriverErr, NodeRoleMask, OverrideLease, OverrideTarget, RouteOverrideSpi, RouteSpi, TopoSpi,
};
use anydb_spi_type::{
  DeadlineMs, Epoch, NetClass, NodeEndpointSet, NodeId, PlaneMask, ShardId,
};

fn ep(id: NodeId) -> NodeEndpointSet {
  let oct = u8::try_from(id.0).unwrap_or(1);
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, oct)), 9000);
  NodeEndpointSet::from_addr(addr, NetClass::Private, PlaneMask::ALL).unwrap()
}

fn make_topo() -> TopoView {
  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2), NodeId(3)] {
    topo
      .join_member(id, 1, ep(id), NodeRoleMask::DATA, DeadlineMs(id.0))
      .unwrap();
    topo
      .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))
      .unwrap();
  }
  topo
}

#[test]
fn cluster_router_passes_shared_topo_and_route_conformance() {
  let mut router = ClusterRouter::new(NodeId(1), 64, make_topo()).unwrap();
  verify_topo_snapshot(&mut router, NodeId(77), NodeId(99)).unwrap();
  verify_member_lifecycle(&mut router, NodeId(88)).unwrap();
  verify_role_filtering(
    &mut router,
    NodeId(101),
    NodeId(102),
    NodeId(103),
    NodeId(104),
  )
  .unwrap();

  let case = TopoRouteCase {
    key: b"hot/tenant/42",
    prefix: b"hot/tenant/",
    prefix_target_shard: ShardId(500),
    local_node: NodeId(1),
    peer_a: NodeId(2),
    peer_b: NodeId(3),
    aux_node: NodeId(105),
  };
  verify_route_precedence_and_colocation(&mut router, case).unwrap();
  verify_route_non_routable(
    &mut router,
    b"nonroutable/key",
    NodeId(999),
    NodeId(201),
    NodeId(202),
  )
  .unwrap();

  let mut local_r = ClusterRouter::new(NodeId(2), 64, make_topo()).unwrap();
  let mut remote_r = ClusterRouter::new(NodeId(1), 64, make_topo()).unwrap();
  verify_local_remote_route_parity(
    &mut local_r,
    &mut remote_r,
    b"parity:key:1",
    b"parity:",
    ShardId(700),
    NodeId(2),
  )
  .unwrap();

  let mut hb_router = ClusterRouter::new(NodeId(1), 64, TopoView::default()).unwrap();
  verify_heartbeat_preserves_snapshot(&mut hb_router, 1).unwrap();

  let mut ep_router = ClusterRouter::new(NodeId(1), 64, make_topo()).unwrap();
  verify_update_endpoints(&mut ep_router, NodeId(7)).unwrap();
}

#[test]
fn route_spi_error_translation_and_empty_ring() {
  let empty_router = ClusterRouter::new(NodeId(1), 16, TopoView::default()).unwrap();
  assert!(matches!(
    empty_router.route_key(b"k", DeadlineMs(10)),
    Err(DriverErr::NotFound(_))
  ));

  let mut router = ClusterRouter::new(NodeId(1), 64, make_topo()).unwrap();
  let key = b"acct/99";
  let shard = router.shard_for_key(key).unwrap();

  router
    .set_shard_override(
      shard,
      OverrideLease::new(NodeId(2), Epoch(10), None),
      router.topo_ver(),
    )
    .unwrap();
  assert_eq!(
    router.set_shard_override(
      shard,
      OverrideLease::new(NodeId(3), Epoch(9), None),
      router.topo_ver(),
    ),
    Err(DriverErr::StaleEpoch {
      expected: Epoch(10),
      actual: Epoch(9),
    })
  );
  assert!(matches!(
    router.set_prefix_override(
      b"",
      ShardId(5),
      OverrideLease::new(NodeId(3), Epoch(20), None),
      router.topo_ver(),
    ),
    Err(DriverErr::InvalidInput(_))
  ));
  router
    .clear_override(OverrideTarget::Shard(shard), router.topo_ver())
    .unwrap();

  // IF198 item 6: StaleVer from RouteOverrideSpi translates cleanly via anydb_cluster_topo::map_topo_err.
  assert_eq!(
    router.set_shard_override(
      shard,
      OverrideLease::new(NodeId(3), Epoch(20), None),
      anydb_spi_type::TopoVer(999),
    ),
    Err(DriverErr::StaleVer {
      expected: router.topo_ver(),
      actual: anydb_spi_type::TopoVer(999),
    })
  );
}
