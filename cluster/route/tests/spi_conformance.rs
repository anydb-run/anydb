use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{MemberState, TopoView};
use anydb_mock_cluster::conformance::{RouteCase, verify_route_spi};
use anydb_spi_cluster::{DriverErr, RouteDecision, RoutePriority, RouteSpi};
use anydb_spi_type::{Epoch as SpiEpoch, NodeId as SpiNodeId, ShardId as SpiShardId};
use memento_hash::NodeId;

fn poll_ready<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  match pinned.as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("RouteSpi future unexpectedly returned Pending"),
  }
}

fn make_topo() -> TopoView {
  let mut topo = TopoView::default();
  topo
    .upsert_member(NodeId(1), "10.0.0.1:9000", MemberState::Active, 1)
    .unwrap();
  topo
    .upsert_member(NodeId(2), "10.0.0.2:9000", MemberState::Active, 2)
    .unwrap();
  topo
    .upsert_member(NodeId(3), "10.0.0.3:9000", MemberState::Active, 3)
    .unwrap();
  topo
}

#[test]
fn cluster_router_passes_spi_conformance() {
  let mut router = ClusterRouter::new(NodeId(1), 64, make_topo()).unwrap();
  let key = b"hot/tenant/42";
  let shard = router.shard_for_key(key).unwrap();
  let case = RouteCase {
    key,
    prefix: b"hot/tenant/",
    shard: SpiShardId(shard.0),
    leader_a: SpiNodeId(2),
    leader_b: SpiNodeId(1),
    epoch: SpiEpoch(10),
  };

  poll_ready(verify_route_spi(&mut router, case)).unwrap();
}

#[test]
fn route_spi_decision_mapping_and_error_translation() {
  let empty_router = ClusterRouter::new(NodeId(1), 16, TopoView::default()).unwrap();
  assert!(matches!(
    poll_ready(empty_router.route_key(b"k")),
    Err(DriverErr::NotFound(_))
  ));

  let mut router = ClusterRouter::new(NodeId(1), 64, make_topo()).unwrap();
  let key = b"acct/99";
  let shard = SpiShardId(router.shard_for_key(key).unwrap().0);

  // Remote shard override preserves caller epoch and leader.
  poll_ready(router.set_shard_override(shard, SpiNodeId(2), SpiEpoch(10))).unwrap();
  let (shard_dec, shard_prio) = poll_ready(router.route_key(key)).unwrap();
  assert_eq!(shard_prio, RoutePriority::ShardOverride);
  assert_eq!(
    shard_dec,
    RouteDecision::Remote {
      shard,
      leader: SpiNodeId(2),
      epoch: SpiEpoch(10),
    }
  );

  // Local prefix override wins and short-circuits to RouteDecision::Local.
  poll_ready(router.set_prefix_override(b"acct/", SpiNodeId(1), SpiEpoch(10))).unwrap();
  let (pref_dec, pref_prio) = poll_ready(router.route_key(key)).unwrap();
  assert_eq!(pref_prio, RoutePriority::PrefixOverride);
  assert_eq!(pref_dec, RouteDecision::Local(shard));

  // Stale epoch override is rejected with DriverErr::StaleEpoch.
  let stale = poll_ready(router.set_shard_override(shard, SpiNodeId(3), SpiEpoch(9)));
  assert_eq!(
    stale,
    Err(DriverErr::StaleEpoch {
      expected: SpiEpoch(10),
      actual: SpiEpoch(9),
    })
  );

  // Empty prefix override is rejected rather than corrupting PrefixIndex.
  assert!(matches!(
    poll_ready(router.set_prefix_override(b"", SpiNodeId(3), SpiEpoch(20))),
    Err(DriverErr::Internal(_))
  ));

  // Clearing both overrides restores DefaultHash.
  poll_ready(router.clear_override(Some(b"acct/"), Some(shard))).unwrap();
  let (_, base_prio) = poll_ready(router.route_key(key)).unwrap();
  assert_eq!(base_prio, RoutePriority::DefaultHash);
}
