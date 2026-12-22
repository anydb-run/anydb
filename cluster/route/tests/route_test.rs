use core::{
  mem::size_of,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_cluster_route::{ClusterRouter, RouteErr, RouteSource};
use anydb_cluster_topo::{MemberState, OverrideReason, TopoView};
use anydb_spi_obj::Epoch;
use memento_hash::NodeId;

fn make_topo() -> TopoView {
  let mut topo = TopoView::default();
  topo
    .upsert_member(NodeId(1), "192.0.2.1:9000", MemberState::Active, 1)
    .unwrap();
  topo
    .upsert_member(NodeId(2), "192.0.2.2:9000", MemberState::Active, 2)
    .unwrap();
  topo
    .upsert_member(NodeId(3), "192.0.2.3:9000", MemberState::Active, 3)
    .unwrap();
  topo
}

#[test]
fn error_size_within_limit() {
  assert!(size_of::<RouteErr>() <= 96);
}

#[test]
fn default_route_and_local_short_circuit() {
  let topo = make_topo();
  let router1 = ClusterRouter::new(NodeId(1), 64, topo.clone()).unwrap();
  let target = router1.route(b"orders/1001", 100).unwrap();
  assert_eq!(target.source, RouteSource::DefaultHash);
  assert_eq!(target.is_local, target.owner == NodeId(1));

  // Same key viewed from its owning node reports is_local = true.
  let owner_router = ClusterRouter::new(target.owner, 64, topo).unwrap();
  let local_target = owner_router.route(b"orders/1001", 100).unwrap();
  assert!(local_target.is_local);
  assert_eq!(local_target.owner, target.owner);
}

#[test]
fn override_precedence_and_down_fallback() {
  let mut topo = make_topo();
  let router = ClusterRouter::new(NodeId(1), 64, topo.clone()).unwrap();
  let shard = router.shard_for_key(b"hot/acct/1").unwrap();

  let d_shard = topo
    .set_shard_override(shard, NodeId(2), Some(500), OverrideReason::Failover)
    .unwrap();
  let d_prefix = topo
    .set_prefix_override(
      b"hot/".to_vec(),
      NodeId(3),
      Some(400),
      OverrideReason::HotSplit,
    )
    .unwrap();

  let mut router = ClusterRouter::new(NodeId(3), 64, make_topo()).unwrap();
  router.apply_delta(&d_shard, 100).unwrap();
  router.apply_delta(&d_prefix, 100).unwrap();

  // Prefix override beats shard override and triggers local short-circuit on node 3.
  let t1 = router.route(b"hot/acct/1", 200).unwrap();
  assert_eq!(t1.source, RouteSource::PrefixOverride);
  assert_eq!(t1.owner, NodeId(3));
  assert!(t1.is_local);

  // When prefix expires, falls back to shard override.
  let t2 = router.route(b"hot/acct/1", 400).unwrap();
  assert_eq!(t2.source, RouteSource::ShardOverride);
  assert_eq!(t2.owner, NodeId(2));
  assert!(!t2.is_local);

  // When shard override expires, falls back to default MementoHash.
  let t3 = router.route(b"hot/acct/1", 500).unwrap();
  assert_eq!(t3.source, RouteSource::DefaultHash);

  // Marking override owner Down forces fallback immediately.
  let d_down = topo
    .transition_member(NodeId(2), MemberState::Down, 250)
    .unwrap();
  router.apply_delta(&d_down, 250).unwrap();
  let t4 = router.route(b"hot/acct/1", 450).unwrap();
  assert_eq!(t4.source, RouteSource::DefaultHash);
  assert_ne!(t4.owner, NodeId(2));
}

#[test]
fn route_with_retry_hint_and_refresh() {
  let mut router = ClusterRouter::new(NodeId(1), 64, make_topo()).unwrap();
  let shard = router.shard_for_key(b"k:1").unwrap();
  let initial_owner = router.route(b"k:1", 10).unwrap().owner;
  let new_owner = if initial_owner == NodeId(2) {
    NodeId(3)
  } else {
    NodeId(2)
  };

  let mut calls = 0u32;
  let res = router
    .route_with_retry(
      b"k:1",
      10,
      2,
      |target| {
        calls += 1;
        if target.owner != new_owner {
          return Err(RouteErr::StaleEpoch {
            shard,
            expected: Epoch(50),
            hint_owner: Some(new_owner),
          });
        }
        Ok(target.owner)
      },
      |_| None,
    )
    .unwrap();
  assert_eq!(res, new_owner);
  assert_eq!(calls, 2);

  // Now test refresh delta path when hint_owner is None.
  let target2_owner = if new_owner == NodeId(1) {
    NodeId(2)
  } else {
    NodeId(1)
  };
  let mut remote_topo = make_topo();
  let refresh_delta = remote_topo
    .set_shard_override_at_epoch(
      shard,
      anydb_cluster_topo::OwnerOverride {
        owner: target2_owner,
        epoch: Epoch(80),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
    )
    .unwrap();

  let mut refresh_calls = 0u32;
  let res2 = router
    .route_with_retry(
      b"k:1",
      20,
      2,
      |target| {
        if target.owner != target2_owner {
          return Err(RouteErr::StaleEpoch {
            shard,
            expected: Epoch(80),
            hint_owner: None,
          });
        }
        Ok(target.owner)
      },
      |_| {
        refresh_calls += 1;
        Some(refresh_delta.clone())
      },
    )
    .unwrap();
  assert_eq!(res2, target2_owner);
  assert_eq!(refresh_calls, 1);

  // Non-stale transport error aborts immediately without retry.
  let err = router
    .route_with_retry(
      b"k:1",
      20,
      3,
      |_| Err::<(), _>(RouteErr::Transport("boom".into())),
      |_| None,
    )
    .unwrap_err();
  assert_eq!(err, RouteErr::Transport("boom".into()));
}

#[test]
fn route_with_retry_async_polls_cleanly() {
  let mut router = ClusterRouter::new(NodeId(1), 64, make_topo()).unwrap();
  let shard = router.shard_for_key(b"async/key").unwrap();
  let expected_owner = NodeId(3);
  let fut = pin!(router.route_with_retry_async(
    b"async/key",
    100,
    2,
    |target| async move {
      if target.owner != expected_owner {
        return Err(RouteErr::StaleEpoch {
          shard,
          expected: Epoch(99),
          hint_owner: Some(expected_owner),
        });
      }
      Ok(target.owner)
    },
    |_| async { None },
  ));
  let mut cx = Context::from_waker(Waker::noop());
  match fut.poll(&mut cx) {
    Poll::Ready(Ok(owner)) => assert_eq!(owner, expected_owner),
    other => panic!("unexpected poll result: {other:?}"),
  }
}
