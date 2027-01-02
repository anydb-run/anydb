//! P0/P1 regression tests for CS1_25, CS1_40, and CS1_41 in `anydb_cluster_route`.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use anydb_cluster_route::{
  ClusterRouter, RetrySelector, RetryState, RouteSource, StaleInfo, StaleStep,
};
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeEndpointSet, NodeId, PlaneMask, ShardId};

fn ep(id: u8) -> NodeEndpointSet {
  single_endpoint_set(
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7000 + u16::from(id)),
    NetClass::Private,
    PlaneMask::ALL,
  )
  .unwrap()
}

fn make_router() -> ClusterRouter {
  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2), NodeId(3)] {
    topo
      .join_member(id, 1, ep(id.0 as u8), NodeRoleMask::DATA, DeadlineMs(1))
      .unwrap();
    topo
      .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(2))
      .unwrap();
  }
  ClusterRouter::new(NodeId(1), 16, topo).unwrap()
}

#[test]
fn cs1_25_finish_stale_clears_matching_persistent_shard_hint() {
  let mut router = make_router();
  let key = b"cs1-25-stale-hint";
  let shard = router.shard_for_key(key).unwrap();
  let default_owner = router.route(key, DeadlineMs(10)).unwrap().owner;
  let stale_owner = if default_owner == NodeId(2) {
    NodeId(3)
  } else {
    NodeId(2)
  };

  // Seed a persistent shard hint without setting any round_hint.
  router
    .apply_stale_hint(shard, stale_owner, Epoch(5), None)
    .unwrap();

  let mut state = RetryState::new();
  let mut selector = RetrySelector::Key(key);
  let target1 = state
    .resolve(&router, &mut selector, DeadlineMs(10))
    .unwrap();
  assert_eq!(target1.owner, stale_owner);
  assert_eq!(target1.source, RouteSource::ShardHint);
  assert_eq!(target1.shard_epoch, Some(Epoch(5)));

  // StaleEpoch arrives with hint_owner = None and refresh yields nothing.
  let stale = StaleInfo {
    target: target1,
    shard,
    expected: Epoch(6),
    hint_owner: None,
  };
  let step = state
    .prepare_stale(&router, &mut selector, stale, DeadlineMs(10), 2)
    .unwrap();
  assert_eq!(step, StaleStep::NeedRefresh);

  state
    .finish_stale(&router, &mut selector, stale, DeadlineMs(10), false)
    .unwrap();
  assert!(
    router
      .topo()
      .match_shard_hint(shard, DeadlineMs(10))
      .is_none()
  );

  let target2 = state
    .resolve(&router, &mut selector, DeadlineMs(10))
    .unwrap();
  assert_eq!(target2.owner, default_owner);
  assert_eq!(target2.source, RouteSource::DefaultHash);
}

#[test]
fn cs1_25_finish_stale_preserves_newer_concurrent_shard_hint() {
  let mut router = make_router();
  let key = b"cs1-25-newer-hint";
  let shard = router.shard_for_key(key).unwrap();
  router
    .apply_stale_hint(shard, NodeId(2), Epoch(5), None)
    .unwrap();

  let mut state = RetryState::new();
  let mut selector = RetrySelector::Key(key);
  let target1 = state
    .resolve(&router, &mut selector, DeadlineMs(10))
    .unwrap();
  assert_eq!(target1.shard_epoch, Some(Epoch(5)));

  // Another concurrent response upgraded the persistent hint to Epoch(8).
  router
    .apply_stale_hint(shard, NodeId(3), Epoch(8), None)
    .unwrap();
  let stale = StaleInfo {
    target: target1,
    shard,
    expected: Epoch(6),
    hint_owner: None,
  };
  state
    .finish_stale(&router, &mut selector, stale, DeadlineMs(10), false)
    .unwrap();

  assert_eq!(
    router.topo().match_shard_hint(shard, DeadlineMs(10)),
    Some((NodeId(3), Epoch(8)))
  );
}

#[test]
fn cs1_41_prefix_override_evaluated_before_bucket_partitioning_and_compact_tombstones() {
  let mut router = make_router();
  let v = router.topo().ver();
  let hot_shard = ShardId(999);
  let d = router
    .topo_mut()
    .set_prefix_override_at_ver(
      b"hot/".to_vec(),
      hot_shard,
      OwnerOverride {
        owner: NodeId(3),
        epoch: Epoch(4),
        expire_ms: Some(DeadlineMs(100)),
        reason: OverrideReason::HotSplit,
      },
      v,
    )
    .unwrap();

  let target = router.route(b"hot/item", DeadlineMs(50)).unwrap();
  assert_eq!(target.shard, hot_shard);
  assert_eq!(target.owner, NodeId(3));
  assert_eq!(target.source, RouteSource::PrefixOverride);

  // Expire and compact tombstones directly through ClusterRouter.
  let cleared = router.topo_mut().gc_expired(DeadlineMs(150));
  assert_eq!(cleared, 1);
  let gc_ver = router.topo().ver();
  assert_eq!(gc_ver, d.ver);
  assert_eq!(router.compact_tombstones(gc_ver), 1);
  assert_eq!(router.topo().tombstone_gc_ver(), gc_ver);
  let after_gc = router.route(b"hot/item", DeadlineMs(150)).unwrap();
  assert_eq!(after_gc.source, RouteSource::DefaultHash);
}
