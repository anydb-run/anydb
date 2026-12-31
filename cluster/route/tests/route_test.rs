use core::{
  cell::RefCell,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use anydb_cluster_route::{ClusterRouter, RouteErr, RouteSource, TransportKind};
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeEndpointSet, NodeId, PlaneMask, ShardId};

fn make_topo() -> TopoView {
  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2), NodeId(3)] {
    let oct = u8::try_from(id.0).unwrap_or(1);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, oct)), 9000);
    let ep = NodeEndpointSet::from_addr(addr, NetClass::Private, PlaneMask::ALL).unwrap();
    topo
      .join_member(id, 1, ep, NodeRoleMask::DATA, DeadlineMs(id.0))
      .unwrap();
    topo
      .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))
      .unwrap();
  }
  topo
}

#[test]
fn default_route_and_local_short_circuit() {
  let topo = make_topo();
  let router1 = ClusterRouter::new(NodeId(1), 64, topo.clone()).unwrap();
  let target = router1.route(b"orders/1001", DeadlineMs(100)).unwrap();
  assert_eq!(target.source, RouteSource::DefaultHash);
  assert_eq!(target.shard_epoch, None);
  assert_eq!(target.route_ver, topo.ver());
  assert_eq!(target.is_local, target.owner == NodeId(1));

  // Same key viewed from its owning node reports identical metadata with is_local = true.
  let owner_router = ClusterRouter::new(target.owner, 64, topo).unwrap();
  let local_target = owner_router.route(b"orders/1001", DeadlineMs(100)).unwrap();
  assert!(local_target.is_local);
  assert_eq!(local_target.owner, target.owner);
  assert_eq!(local_target.shard, target.shard);
  assert_eq!(local_target.route_ver, target.route_ver);
  assert_eq!(local_target.shard_epoch, None);
}

#[test]
fn override_precedence_expiry_and_not_routable_rejection() {
  let mut topo = make_topo();
  let router = ClusterRouter::new(NodeId(1), 64, topo.clone()).unwrap();
  let shard = router.shard_for_key(b"hot/acct/1").unwrap();
  let prefix_target_shard = ShardId(99);

  let v = topo.ver();
  let d_shard = topo
    .set_shard_override_at_ver(
      shard,
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(10),
        expire_ms: Some(DeadlineMs(500)),
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  let v = topo.ver();
  let d_prefix = topo
    .set_prefix_override_at_ver(
      b"hot/".to_vec(),
      prefix_target_shard,
      OwnerOverride {
        owner: NodeId(3),
        epoch: Epoch(11),
        expire_ms: Some(DeadlineMs(400)),
        reason: OverrideReason::HotSplit,
      },
      v,
    )
    .unwrap();

  let mut router = ClusterRouter::new(NodeId(3), 64, make_topo()).unwrap();
  router.apply_delta(&d_shard).unwrap();
  router.apply_delta(&d_prefix).unwrap();

  // Prefix override beats shard override, routes to dedicated target_shard, and short-circuits on node 3.
  let t1 = router.route(b"hot/acct/1", DeadlineMs(200)).unwrap();
  assert_eq!(t1.source, RouteSource::PrefixOverride);
  assert_eq!(t1.shard, prefix_target_shard);
  assert_eq!(t1.owner, NodeId(3));
  assert_eq!(t1.shard_epoch, Some(Epoch(11)));
  assert!(t1.is_local);

  // When prefix expires, falls back to shard override.
  let t2 = router.route(b"hot/acct/1", DeadlineMs(400)).unwrap();
  assert_eq!(t2.source, RouteSource::ShardOverride);
  assert_eq!(t2.shard, shard);
  assert_eq!(t2.owner, NodeId(2));
  assert_eq!(t2.shard_epoch, Some(Epoch(10)));
  assert!(!t2.is_local);

  // When shard override expires, falls back to default MementoHash with shard_epoch == None.
  let t3 = router.route(b"hot/acct/1", DeadlineMs(500)).unwrap();
  assert_eq!(t3.source, RouteSource::DefaultHash);
  assert_eq!(t3.shard_epoch, None);

  // IF06: Marking authoritative override owner Down rejects with NotRoutable (never falls back to DefaultHash).
  let d_down = topo.mark_down(NodeId(2), 1, DeadlineMs(250)).unwrap();
  router.apply_delta(&d_down).unwrap();
  let err = router.route(b"hot/acct/1", DeadlineMs(450)).unwrap_err();
  assert_eq!(err, RouteErr::NotRoutable(NodeId(2)));

  // Unverified failover hint is ephemeral: excluded from snapshot and falls back when hint node is Down.
  router
    .apply_stale_hint(shard, NodeId(2), Epoch(50), None)
    .unwrap();
  assert!(
    !router
      .snapshot()
      .shard_override_li
      .iter()
      .any(|(s, entry, _)| *s == shard && entry.epoch == Epoch(50))
  );
  // Hint points to Down NodeId(2), so router ignores hint and hits authoritative override -> NotRoutable(2).
  assert_eq!(
    router.route(b"hot/acct/1", DeadlineMs(450)).unwrap_err(),
    RouteErr::NotRoutable(NodeId(2))
  );
}

#[test]
fn route_with_retry_hint_and_refresh() {
  let mut router = ClusterRouter::new(NodeId(1), 64, make_topo()).unwrap();
  let shard = router.shard_for_key(b"k:1").unwrap();
  let initial_owner = router.route(b"k:1", DeadlineMs(10)).unwrap().owner;
  let new_owner = if initial_owner == NodeId(2) {
    NodeId(3)
  } else {
    NodeId(2)
  };

  let mut calls = 0u32;
  let res = router
    .route_with_retry(
      b"k:1",
      DeadlineMs(10),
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

  // Ephemeral hint did not pollute snapshot.
  assert!(router.snapshot().shard_override_li.is_empty());

  // Now test refresh delta path when hint_owner is None.
  let target2_owner = if new_owner == NodeId(1) {
    NodeId(2)
  } else {
    NodeId(1)
  };
  let mut remote_topo = make_topo();
  let v = remote_topo.ver();
  let refresh_delta = remote_topo
    .set_shard_override_at_ver(
      shard,
      OwnerOverride {
        owner: target2_owner,
        epoch: Epoch(80),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();

  let mut refresh_calls = 0u32;
  let res2 = router
    .route_with_retry(
      b"k:1",
      DeadlineMs(20),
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
      DeadlineMs(20),
      3,
      |_| {
        Err::<(), _>(RouteErr::Transport {
          kind: TransportKind::Other,
          detail: "boom".into(),
        })
      },
      |_| None,
    )
    .unwrap_err();
  assert_eq!(
    err,
    RouteErr::Transport {
      kind: TransportKind::Other,
      detail: "boom".into(),
    }
  );
}

#[test]
fn route_with_retry_async_polls_cleanly() {
  let mut router = ClusterRouter::new(NodeId(1), 64, make_topo()).unwrap();
  let shard = router.shard_for_key(b"async/key").unwrap();
  let expected_owner = NodeId(3);
  let fut = pin!(router.route_with_retry_async(
    b"async/key",
    DeadlineMs(100),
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

#[test]
fn colocation_keys_route_strictly_by_shard_slice() {
  let router = ClusterRouter::new(NodeId(1), 64, make_topo()).unwrap();
  let expected_shard = router.shard_for_key(b"tenant_42").unwrap();
  let expected_route = router.route(b"tenant_42", DeadlineMs(10)).unwrap();

  let row_a = b"s\x09tenant_42\x01tbl_orders\x001";
  let row_b = b"s\x09tenant_42\x02idx_items\x00999";
  let other_tenant = b"s\x09tenant_43\x01tbl_orders\x001";

  assert_eq!(router.shard_for_key(row_a).unwrap(), expected_shard);
  assert_eq!(router.shard_for_key(row_b).unwrap(), expected_shard);
  assert_eq!(router.route(row_a, DeadlineMs(10)).unwrap(), expected_route);
  assert_eq!(router.route(row_b, DeadlineMs(10)).unwrap(), expected_route);
  assert_ne!(router.shard_for_key(other_tenant).unwrap(), expected_shard);

  assert_eq!(
    router.shard_for_key(b"s").unwrap_err(),
    RouteErr::InvalidColocationKey
  );
  assert_eq!(
    router.shard_for_key(b"s\x00abc").unwrap_err(),
    RouteErr::InvalidColocationKey
  );
  assert_eq!(
    router.shard_for_key(b"s\x08short").unwrap_err(),
    RouteErr::InvalidColocationKey
  );
}

fn drive_ready<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(val) => val,
    Poll::Pending => panic!("future unexpectedly suspended"),
  }
}

#[test]
fn if06_prefix_conflict_stops_without_refresh_and_hints_never_persist() {
  let mut origin = make_topo();
  let mut router = ClusterRouter::new(NodeId(1), 64, make_topo()).unwrap();
  let pref_shard = ShardId(500);
  let key = b"hot/if06/k";

  // Install authoritative prefix -> NodeId(2) @ Epoch(7).
  let v = origin.ver();
  let d_a7 = origin
    .set_prefix_override_at_ver(
      b"hot/if06/".to_vec(),
      pref_shard,
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(7),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
      v,
    )
    .unwrap();
  router.apply_delta(&d_a7).unwrap();

  // Sync path: A7 responds StaleEpoch(expected=8, hint=A) with no new view -> A7 hit once, bubbles StaleEpoch.
  let mut hits_a7 = 0u32;
  let err_sync = router
    .route_with_retry(
      key,
      DeadlineMs(100),
      5,
      |target| {
        assert_eq!(target.owner, NodeId(2));
        assert_eq!(target.shard_epoch, Some(Epoch(7)));
        hits_a7 += 1;
        Err::<(), _>(RouteErr::StaleEpoch {
          shard: pref_shard,
          expected: Epoch(8),
          hint_owner: Some(NodeId(2)),
        })
      },
      |_| None,
    )
    .unwrap_err();
  assert_eq!(hits_a7, 1);
  assert!(matches!(
    err_sync,
    RouteErr::StaleEpoch {
      shard,
      expected,
      ..
    } if shard == pref_shard && expected == Epoch(8)
  ));

  // Subsequent independent request on same shard/other key must NOT see any persisted Epoch(8) hint.
  let after_err = router.route(key, DeadlineMs(100)).unwrap();
  assert_eq!(after_err.owner, NodeId(2));
  assert_eq!(after_err.shard_epoch, Some(Epoch(7)));

  // Async path: A7 responds StaleEpoch with no new view -> A7 hit once, bubbles StaleEpoch.
  let mut async_hits_a7 = 0u32;
  let err_async = drive_ready(router.route_with_retry_async(
    key,
    DeadlineMs(100),
    5,
    |target| {
      async_hits_a7 += 1;
      async move {
        assert_eq!(target.owner, NodeId(2));
        assert_eq!(target.shard_epoch, Some(Epoch(7)));
        Err::<(), _>(RouteErr::StaleEpoch {
          shard: pref_shard,
          expected: Epoch(8),
          hint_owner: Some(NodeId(2)),
        })
      }
    },
    |_| async { None },
  ))
  .unwrap_err();
  assert_eq!(async_hits_a7, 1);
  assert!(matches!(err_async, RouteErr::StaleEpoch { .. }));

  // Update authoritative prefix to A8 -> refresh delta advances route and retries A8 once.
  let v = origin.ver();
  let d_a8 = origin
    .set_prefix_override_at_ver(
      b"hot/if06/".to_vec(),
      pref_shard,
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(8),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
      v,
    )
    .unwrap();
  let mut seq_sync = Vec::new();
  let ok_a8 = router
    .route_with_retry(
      key,
      DeadlineMs(100),
      5,
      |target| {
        seq_sync.push((target.owner, target.shard_epoch));
        if target.shard_epoch == Some(Epoch(7)) {
          return Err(RouteErr::StaleEpoch {
            shard: pref_shard,
            expected: Epoch(8),
            hint_owner: Some(NodeId(2)),
          });
        }
        Ok((target.owner, target.shard_epoch))
      },
      |_| Some(d_a8.clone()),
    )
    .unwrap();
  assert_eq!(ok_a8, (NodeId(2), Some(Epoch(8))));
  assert_eq!(
    seq_sync,
    vec![(NodeId(2), Some(Epoch(7))), (NodeId(2), Some(Epoch(8)))]
  );

  // Async path: authoritative prefix moves from A8 to B(NodeId(3))@Epoch(9) -> B receives 1 retry.
  let v = origin.ver();
  let d_b9 = origin
    .set_prefix_override_at_ver(
      b"hot/if06/".to_vec(),
      pref_shard,
      OwnerOverride {
        owner: NodeId(3),
        epoch: Epoch(9),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
      v,
    )
    .unwrap();
  let seq_async = RefCell::new(Vec::new());
  let ok_b9 = drive_ready(router.route_with_retry_async(
    key,
    DeadlineMs(100),
    5,
    |target| {
      seq_async
        .borrow_mut()
        .push((target.owner, target.shard_epoch));
      async move {
        if target.owner != NodeId(3) {
          return Err(RouteErr::StaleEpoch {
            shard: pref_shard,
            expected: Epoch(9),
            hint_owner: Some(NodeId(3)),
          });
        }
        Ok((target.owner, target.shard_epoch))
      }
    },
    |_| {
      let d = d_b9.clone();
      async move { Some(d) }
    },
  ))
  .unwrap();
  assert_eq!(ok_b9, (NodeId(3), Some(Epoch(9))));
  assert_eq!(
    *seq_async.borrow(),
    vec![(NodeId(2), Some(Epoch(8))), (NodeId(3), Some(Epoch(9)))]
  );
}

#[test]
fn if06_default_ring_progress_hint_draining_filter_and_non_persistent() {
  let mut topo = make_topo();
  // BeginDrain NodeId(3) so hints pointing to draining nodes receive 0 requests.
  topo.begin_drain(NodeId(3), 1, DeadlineMs(50)).unwrap();
  let mut router = ClusterRouter::new(NodeId(1), 64, topo).unwrap();
  let key = b"default:ring:k";
  let base = router.route(key, DeadlineMs(100)).unwrap();
  assert_eq!(base.source, RouteSource::DefaultHash);
  assert_eq!(base.shard_epoch, None);
  let same_owner = base.owner;
  let shard = base.shard;

  // Initial None -> Some(epoch) on DefaultHash (even same owner) is valid progress in-round.
  let mut seen = Vec::new();
  let got = router
    .route_with_retry(
      key,
      DeadlineMs(100),
      2,
      |target| {
        seen.push((target.owner, target.shard_epoch));
        if target.shard_epoch.is_none() {
          return Err(RouteErr::StaleEpoch {
            shard,
            expected: Epoch(12),
            hint_owner: Some(same_owner),
          });
        }
        Ok(target.shard_epoch)
      },
      |_| None,
    )
    .unwrap();
  assert_eq!(got, Some(Epoch(12)));
  assert_eq!(
    seen,
    vec![(same_owner, None), (same_owner, Some(Epoch(12)))]
  );

  // Subsequent independent request does NOT reuse the previous round's unverified hint.
  let independent = router.route(key, DeadlineMs(100)).unwrap();
  assert_eq!(independent.source, RouteSource::DefaultHash);
  assert_eq!(independent.shard_epoch, None);

  // Draining hint node (NodeId(3)) receives 0 requests and stops retrying cleanly.
  let mut drained_hits = 0u32;
  let err = router
    .route_with_retry(
      key,
      DeadlineMs(100),
      3,
      |target| {
        if target.owner == NodeId(3) {
          drained_hits += 1;
        }
        Err::<(), _>(RouteErr::StaleEpoch {
          shard,
          expected: Epoch(15),
          hint_owner: Some(NodeId(3)),
        })
      },
      |_| None,
    )
    .unwrap_err();
  assert_eq!(drained_hits, 0);
  assert!(matches!(err, RouteErr::StaleEpoch { .. }));
}
