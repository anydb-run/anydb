use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{NodeRoleMask, TopoView};
use anydb_mock_cluster::topo_conformance::{
  TopoRouteCase, verify_heartbeat_preserves_snapshot, verify_local_remote_route_parity,
  verify_member_lifecycle, verify_role_filtering, verify_route_non_routable,
  verify_route_precedence_and_colocation, verify_topo_snapshot,
};
use anydb_spi_cluster::{DriverErr, OverrideLease, OverrideTarget, RouteOverrideSpi, RouteSpi, TopoSpi};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};

fn poll_ready<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  match pinned.as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("ClusterRouter future unexpectedly returned Pending"),
  }
}

fn make_topo() -> TopoView {
  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2), NodeId(3)] {
    topo
      .join_member(
        id,
        1,
        &format!("10.0.0.{}:9000", id.0),
        NodeRoleMask::DATA,
        DeadlineMs(id.0),
      )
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
  poll_ready(verify_topo_snapshot(
    &mut router,
    NodeId(77),
    NodeId(99),
  ))
  .unwrap();
  poll_ready(verify_member_lifecycle(&mut router, NodeId(88))).unwrap();
  poll_ready(verify_role_filtering(
    &mut router,
    NodeId(101),
    NodeId(102),
    NodeId(103),
    NodeId(104),
  ))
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
  poll_ready(verify_route_precedence_and_colocation(&mut router, case)).unwrap();
  poll_ready(verify_route_non_routable(
    &mut router,
    b"nonroutable/key",
    NodeId(999),
    NodeId(201),
    NodeId(202),
  ))
  .unwrap();

  let mut local_r = ClusterRouter::new(NodeId(2), 64, make_topo()).unwrap();
  let mut remote_r = ClusterRouter::new(NodeId(1), 64, make_topo()).unwrap();
  poll_ready(verify_local_remote_route_parity(
    &mut local_r,
    &mut remote_r,
    b"parity:key:1",
    b"parity:",
    ShardId(700),
    NodeId(2),
  ))
  .unwrap();

  let mut hb_router = ClusterRouter::new(NodeId(1), 64, TopoView::default()).unwrap();
  poll_ready(verify_heartbeat_preserves_snapshot(&mut hb_router, 1)).unwrap();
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

  poll_ready(router.set_shard_override(
    shard,
    OverrideLease::new(NodeId(2), Epoch(10), None),
    router.topo_ver(),
  ))
  .unwrap();
  assert_eq!(
    poll_ready(router.set_shard_override(
      shard,
      OverrideLease::new(NodeId(3), Epoch(9), None),
      router.topo_ver(),
    )),
    Err(DriverErr::StaleEpoch {
      expected: Epoch(10),
      actual: Epoch(9),
    })
  );
  assert!(matches!(
    poll_ready(router.set_prefix_override(
      b"",
      ShardId(5),
      OverrideLease::new(NodeId(3), Epoch(20), None),
      router.topo_ver(),
    )),
    Err(DriverErr::InvalidInput(_))
  ));
  poll_ready(router.clear_override(OverrideTarget::Shard(shard), router.topo_ver())).unwrap();
}
