//! Regression tests for `FD2_33` (`bucket_table`, fault-domain weighted placer, and ADSF v2 integration).

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use anydb_cluster_route::{
  ClusterRouter, DirectRouteTarget, FaultDomainPlacer, PlacementPolicy, RouteErr, RouteSource,
  RouteTarget, WeightSource, WeightedPlacementCfg,
};
use anydb_cluster_topo::{TopoErr, TopoView, VirtualBucketMap};
use anydb_spi_cluster::{NodeRoleMask, OverrideLease, OverrideTarget, RouteOverrideSpi};
use anydb_spi_type::{
  DcId, DeadlineMs, Epoch, Jurisdiction, Locality, NetClass, NodeEndpoint, NodeEndpointSet, NodeId,
  PlaneMask, RackId, RegionId, ShardId,
};
use memento_hash::ShardId as RingShardId;

fn join_with_locality_weight(
  topo: &mut TopoView,
  id: u64,
  region: u16,
  dc: u16,
  rack: u16,
  jurisdiction: Jurisdiction,
  weight: u16,
) {
  let oct = u8::try_from(id).unwrap_or(1);
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 10, 0, oct)), 9000);
  let ep = NodeEndpoint::new(addr, NetClass::Private, PlaneMask::ALL, 0, weight).unwrap();
  let ep_set = NodeEndpointSet::single(ep).unwrap();
  let loc = Locality::new(RegionId(region), DcId(dc), RackId(rack), jurisdiction);
  topo
    .join_member_in_locality(
      NodeId(id),
      1,
      (loc, ep_set),
      NodeRoleMask::DATA,
      DeadlineMs(id),
    )
    .unwrap();
  topo
    .activate_member(NodeId(id), 1, NodeRoleMask::DATA, DeadlineMs(id + 10))
    .unwrap();
}

#[test]
fn fd2_33_bucket_table_o1_lookup_matches_memento_and_tracks_updates() {
  let mut topo = TopoView::default();
  for id in 1..=3_u64 {
    join_with_locality_weight(&mut topo, id, 1, 1, id as u16, Jurisdiction::Global, 100);
  }
  let mut router = ClusterRouter::new(NodeId(1), 64, topo.clone()).unwrap();
  let table = router.bucket_table().clone();
  assert_eq!(table.len(), 64);

  let ring = router.ring().unwrap();
  for sid in 0..64_u64 {
    let want = NodeId(ring.route_shard(RingShardId(sid)).0);
    assert_eq!(table.owner_of(ShardId(sid)), Some(want));
    let routed = router.route_shard(ShardId(sid), DeadlineMs(100)).unwrap();
    assert_eq!(routed.owner, want);
    assert_eq!(routed.source, RouteSource::DefaultHash);
  }

  // Draining a member invalidates the cached bucket_table and excludes the drained node.
  let d_drain = topo.begin_drain(NodeId(2), 1, DeadlineMs(200)).unwrap();
  router.apply_ordered(d_drain).unwrap();
  assert_eq!(router.bucket_table().len(), 64);
  for sid in 0..64_u64 {
    let routed = router.route_shard(ShardId(sid), DeadlineMs(200)).unwrap();
    assert_ne!(routed.owner, NodeId(2));
  }

  // Removing all DATA-ready members empties bucket_table and returns NoActiveNode.
  let d1 = topo.mark_down(NodeId(1), 1, DeadlineMs(300)).unwrap();
  let d3 = topo.mark_down(NodeId(3), 1, DeadlineMs(301)).unwrap();
  router.apply_ordered(d1).unwrap();
  router.apply_ordered(d3).unwrap();
  assert!(router.bucket_table().is_empty());
  assert_eq!(
    router.route_shard(ShardId(0), DeadlineMs(302)).unwrap_err(),
    RouteErr::NoActiveNode
  );
}

#[test]
fn fd2_33_fault_domain_weighted_placer_ratios_spread_jurisdiction_and_minimal_churn() {
  let mut topo = TopoView::default();
  join_with_locality_weight(&mut topo, 1, 1, 1, 1, Jurisdiction::Eu, 100);
  join_with_locality_weight(&mut topo, 2, 1, 1, 2, Jurisdiction::Eu, 200);
  join_with_locality_weight(&mut topo, 3, 1, 2, 1, Jurisdiction::Eu, 300);
  // Outside EU jurisdiction: must never receive shards under EU residency policy.
  join_with_locality_weight(&mut topo, 4, 2, 1, 1, Jurisdiction::Us, 400);

  let policy = PlacementPolicy::FaultDomainWeighted(WeightedPlacementCfg {
    weight_source: WeightSource::EndpointMax,
    required_jurisdiction: Some(Jurisdiction::Eu),
    hash_seed: 0x1234_5678,
  });
  let map = VirtualBucketMap::default_folded(4096, 0x9988_7766).unwrap();
  let mut router = ClusterRouter::with_adsf_v2(NodeId(1), map, topo, policy).unwrap();

  let report1 = router.placement_report();
  assert_eq!(report1.bucket_count, 4096);
  assert_eq!(report1.routable_nodes, 3);
  assert!(!report1.per_node_counts.contains_key(&NodeId(4)));

  // Quotas for weights 100 : 200 : 300 over 4096 buckets -> 683, 1365, 2048 (within +-1).
  let c1 = report1.per_node_counts[&NodeId(1)];
  let c2 = report1.per_node_counts[&NodeId(2)];
  let c3 = report1.per_node_counts[&NodeId(3)];
  assert_eq!(c1 + c2 + c3, 4096);
  assert!(c1.abs_diff(683) <= 1, "unexpected weight-100 count {c1}");
  assert!(c2.abs_diff(1365) <= 1, "unexpected weight-200 count {c2}");
  assert!(c3.abs_diff(2048) <= 1, "unexpected weight-300 count {c3}");

  // Verify fault-domain spread across DC 1 and DC 2 in the first 16 shards.
  let mut dc1_early = 0_usize;
  let mut dc2_early = 0_usize;
  for sid in 0..16_u64 {
    let owner = router
      .route_shard(ShardId(sid), DeadlineMs(50))
      .unwrap()
      .owner;
    if owner == NodeId(3) {
      dc2_early += 1;
    } else {
      dc1_early += 1;
    }
  }
  assert!(
    dc1_early >= 6 && dc2_early >= 6,
    "poor DC spread: {dc1_early}/{dc2_early}"
  );

  // Add NodeId(5) in (Region 1, Dc 2, Rack 2, EU) with weight 200 (25% of total 800).
  // Pure-function placement must move close to 25% (~1024) buckets onto NodeId(5) without local history.
  let table1 = router.bucket_table().clone();
  assert_eq!(table1.len(), 4096);
  join_with_locality_weight(router.topo_mut(), 5, 1, 2, 2, Jurisdiction::Eu, 200);
  let table2 = router.bucket_table().clone();
  let report2 = FaultDomainPlacer::report(router.topo(), &table2, Some(&table1));
  assert_eq!(report2.routable_nodes, 4);
  let c5 = report2.per_node_counts[&NodeId(5)];
  assert_eq!(c5, 1024);
  assert!(
    report2.moved_buckets <= 1150,
    "excessive churn on node add: moved {} buckets",
    report2.moved_buckets
  );
  // ClusterRouter::placement_report has no hidden local prev_bucket_table state.
  assert_eq!(router.placement_report().moved_buckets, 4096);
}

#[test]
fn fd2_33_adsf_v2_router_with_online_split_keeps_unrelated_shards_stable() {
  let mut topo = TopoView::default();
  for id in 1..=4_u64 {
    join_with_locality_weight(
      &mut topo,
      id,
      1,
      (id % 2) as u16 + 1,
      id as u16,
      Jurisdiction::Global,
      100,
    );
  }
  let map = VirtualBucketMap::default_folded(8, 0x55AA_1122).unwrap();
  let mut router = ClusterRouter::with_adsf_v2(
    NodeId(1),
    map,
    topo.clone(),
    PlacementPolicy::FaultDomainWeighted(WeightedPlacementCfg::default()),
  )
  .unwrap();
  let table_before = router.bucket_table().clone();

  let mut stable_before = Vec::new();
  for idx in 0..300_u32 {
    let key = format!("adsf-split-key-{idx}");
    let target = router.route(key.as_bytes(), DeadlineMs(10)).unwrap();
    if target.shard != ShardId(0) {
      stable_before.push((key, target.shard));
    }
  }
  assert!(!stable_before.is_empty());

  let moved_buckets = router.split_shard(ShardId(0), ShardId(8)).unwrap();
  assert_eq!(moved_buckets, 256);
  assert_eq!(router.shard_count(), 9);

  for (key, want_shard) in stable_before {
    let target = router.route(key.as_bytes(), DeadlineMs(20)).unwrap();
    assert_eq!(target.shard, want_shard);
  }

  let cold_map = VirtualBucketMap::default_folded(9, 0x55AA_1122).unwrap();
  let cold_router = ClusterRouter::with_adsf_v2(
    NodeId(1),
    cold_map,
    topo,
    PlacementPolicy::FaultDomainWeighted(WeightedPlacementCfg::default()),
  )
  .unwrap();
  assert_eq!(router.bucket_table(), cold_router.bucket_table());

  let diff_report =
    FaultDomainPlacer::report(router.topo(), router.bucket_table(), Some(&table_before));
  assert!(
    diff_report.moved_buckets <= 2,
    "unexpected churn on 8 -> 9 split: moved {} shards",
    diff_report.moved_buckets
  );
}

#[test]
fn fd2_33_apply_delta_invalidates_bucket_table_for_join_and_down() {
  let mut origin = TopoView::default();
  for id in 1..=3_u64 {
    join_with_locality_weight(&mut origin, id, 1, 1, id as u16, Jurisdiction::Global, 100);
  }
  let mut router = ClusterRouter::new(NodeId(1), 64, origin.clone()).unwrap();
  // Warm OnceCell<BucketTable> before applying deltas.
  assert_eq!(router.bucket_table().len(), 64);

  // Join & activate NodeId(4) via apply_delta / apply_delta_owned.
  let ep4 = NodeEndpointSet::single(
    NodeEndpoint::new(
      SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 10, 0, 4)), 9000),
      NetClass::Private,
      PlaneMask::ALL,
      0,
      100,
    )
    .unwrap(),
  )
  .unwrap();
  let d_join = origin
    .join_member_in_locality(
      NodeId(4),
      1,
      (
        Locality::new(RegionId(1), DcId(1), RackId(4), Jurisdiction::Global),
        ep4,
      ),
      NodeRoleMask::DATA,
      DeadlineMs(4),
    )
    .unwrap();
  let d_act = origin
    .activate_member(NodeId(4), 1, NodeRoleMask::DATA, DeadlineMs(14))
    .unwrap();
  assert!(router.apply_delta(&d_join).unwrap());
  assert!(router.apply_delta_owned(d_act).unwrap());

  let hit_node4 = (0..64_u64).any(|sid| {
    router
      .route_shard(ShardId(sid), DeadlineMs(20))
      .unwrap()
      .owner
      == NodeId(4)
  });
  assert!(
    hit_node4,
    "apply_delta must invalidate cached bucket_table so new member NodeId(4) receives shards"
  );

  let d_down = origin.mark_down(NodeId(4), 1, DeadlineMs(30)).unwrap();
  assert!(router.apply_delta(&d_down).unwrap());
  for sid in 0..64_u64 {
    assert_ne!(
      router
        .route_shard(ShardId(sid), DeadlineMs(31))
        .unwrap()
        .owner,
      NodeId(4),
      "apply_delta mark_down must immediately remove NodeId(4) from bucket_table"
    );
  }
}

#[test]
fn fd2_33_split_shard_preserves_determinism_and_quotas_on_asymmetric_non_divisible_counts() {
  let mut topo = TopoView::default();
  join_with_locality_weight(&mut topo, 1, 1, 1, 1, Jurisdiction::Global, 100);
  join_with_locality_weight(&mut topo, 2, 1, 2, 1, Jurisdiction::Global, 200);

  let map = VirtualBucketMap::default_folded(5, 0xCAFE_1234).unwrap();
  let mut router = ClusterRouter::with_adsf_v2(
    NodeId(1),
    map,
    topo.clone(),
    PlacementPolicy::FaultDomainWeighted(WeightedPlacementCfg::default()),
  )
  .unwrap();

  let table_before = router.bucket_table().clone();
  assert_eq!(table_before.len(), 5);

  let moved_buckets = router.split_shard(ShardId(0), ShardId(5)).unwrap();
  assert!(moved_buckets > 0);
  assert_eq!(router.shard_count(), 6);
  assert_eq!(router.bucket_table().len(), 6);

  let cold_map = VirtualBucketMap::default_folded(6, 0xCAFE_1234).unwrap();
  let cold_router = ClusterRouter::with_adsf_v2(
    NodeId(1),
    cold_map,
    topo,
    PlacementPolicy::FaultDomainWeighted(WeightedPlacementCfg::default()),
  )
  .unwrap();
  assert_eq!(router.bucket_table(), cold_router.bucket_table());

  let diff_report =
    FaultDomainPlacer::report(router.topo(), router.bucket_table(), Some(&table_before));
  assert_eq!(diff_report.bucket_count, 6);
  assert_eq!(diff_report.per_node_counts[&NodeId(1)], 2);
  assert_eq!(diff_report.per_node_counts[&NodeId(2)], 4);
}

#[test]
fn fd2_33_direct_route_target_zero_memento_and_override_preserves_bucket_table() {
  let mut topo = TopoView::default();
  for id in 1..=3_u64 {
    let oct = u8::try_from(id).unwrap();
    let addr_data = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 20, 0, oct)), 9100);
    let addr_ctrl = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 21, 0, oct)), 9101);
    let ep_data = NodeEndpoint::new(
      addr_data,
      NetClass::Private,
      PlaneMask::DATA,
      0,
      (id * 100) as u16,
    )
    .unwrap();
    let ep_ctrl =
      NodeEndpoint::new(addr_ctrl, NetClass::Private, PlaneMask::CONTROL, 1, 900).unwrap();
    let ep_set = NodeEndpointSet::new([ep_data, ep_ctrl]).unwrap();
    let loc = Locality::new(
      RegionId(1),
      DcId(id as u16),
      RackId(1),
      Jurisdiction::Global,
    );
    topo
      .join_member_in_locality(
        NodeId(id),
        1,
        (loc, ep_set),
        NodeRoleMask::DATA,
        DeadlineMs(id),
      )
      .unwrap();
    topo
      .activate_member(NodeId(id), 1, NodeRoleMask::DATA, DeadlineMs(id + 10))
      .unwrap();
  }

  let map = VirtualBucketMap::default_folded(64, 0xFACE_B00C).unwrap();
  let cfg = WeightedPlacementCfg {
    weight_source: WeightSource::EndpointDataSum,
    required_jurisdiction: None,
    hash_seed: 0x4242,
  };
  let mut router = ClusterRouter::with_adsf_v2_weighted(NodeId(1), map, topo, cfg.clone()).unwrap();

  // Direct route returns non-Option Epoch(0) on default placement and preserves pointer stability
  // of BucketTable across RouteOverrideSpi mutations.
  let table_ptr = router.bucket_table().as_slice().as_ptr();
  let direct: DirectRouteTarget = router.route_direct(b"hot-key-1", DeadlineMs(50)).unwrap();
  assert_eq!(direct.source, RouteSource::DefaultHash);
  assert_eq!(direct.shard_epoch, Epoch(0));
  let legacy: RouteTarget = direct.into();
  assert_eq!(legacy.shard_epoch, None);
  assert_eq!(legacy.effective_epoch(), Epoch(0));

  let cur_ver = router.topo().ver();
  let v_ov = router
    .set_shard_override(
      direct.shard,
      OverrideLease {
        owner: NodeId(2),
        epoch: Epoch(7),
        expire_ms: None,
      },
      cur_ver,
    )
    .unwrap();
  assert_eq!(router.bucket_table().as_slice().as_ptr(), table_ptr);
  let direct_ov = router
    .route_shard_direct(direct.shard, DeadlineMs(60))
    .unwrap();
  assert_eq!(direct_ov.source, RouteSource::ShardOverride);
  assert_eq!(direct_ov.owner, NodeId(2));
  assert_eq!(direct_ov.shard_epoch, Epoch(7));
  assert_eq!(RouteTarget::from(direct_ov).shard_epoch, Some(Epoch(7)));

  // Hint fast-path activates and clears cleanly without breaking direct routing.
  router
    .apply_stale_hint(direct.shard, NodeId(3), Epoch(8), None)
    .unwrap();
  let direct_hint = router
    .route_shard_direct(direct.shard, DeadlineMs(61))
    .unwrap();
  assert_eq!(direct_hint.source, RouteSource::ShardHint);
  assert_eq!(direct_hint.owner, NodeId(3));
  assert_eq!(direct_hint.shard_epoch, Epoch(8));
  assert!(router.clear_shard_hint_if_match(direct.shard, NodeId(3), Epoch(8)));
  assert_eq!(
    router
      .route_shard_direct(direct.shard, DeadlineMs(62))
      .unwrap()
      .owner,
    NodeId(2)
  );

  router
    .clear_override(OverrideTarget::Shard(direct.shard), v_ov)
    .unwrap();
  assert_eq!(router.bucket_table().as_slice().as_ptr(), table_ptr);

  // EndpointDataSum weight ratio 100 : 200 : 300 -> Node 3 gets ~50% of buckets (not skewed by CTRL 900).
  let report = router.placement_report();
  assert_eq!(report.per_node_counts[&NodeId(3)], 32);

  // Overflow shard beyond MAX_BUCKET_TABLE_LEN routes deterministically via weighted HRW.
  let overflow_owner = FaultDomainPlacer::route_overflow(router.topo(), ShardId(70_000), &cfg);
  assert!(overflow_owner.is_some());
}

#[test]
fn gv9_01_fault_domain_placer_is_pure_function_across_histories() {
  let mut origin = TopoView::default();
  for id in 1..=3_u64 {
    join_with_locality_weight(
      &mut origin,
      id,
      1,
      (id % 2) as u16 + 1,
      id as u16,
      Jurisdiction::Global,
      100 * id as u16,
    );
  }

  let cfg = WeightedPlacementCfg {
    weight_source: WeightSource::EndpointMax,
    required_jurisdiction: None,
    hash_seed: 0xABCD_EF01_2345_6789,
  };
  let map = VirtualBucketMap::default_folded(256, 0x1122_3344).unwrap();
  let mut evolved =
    ClusterRouter::with_adsf_v2_weighted(NodeId(1), map.clone(), origin.clone(), cfg.clone())
      .unwrap();
  // Warm BucketTable at v_init before applying subsequent topology mutations.
  assert_eq!(evolved.bucket_table().len(), 256);

  // Path A (evolved): apply deltas incrementally with BucketTable warmed at every intermediate step.
  join_with_locality_weight(evolved.topo_mut(), 4, 1, 2, 4, Jurisdiction::Global, 250);
  assert_eq!(evolved.bucket_table().len(), 256);
  let snap_mid = evolved.snapshot();
  let mut mid_skip =
    ClusterRouter::with_adsf_v2_weighted(NodeId(1), map.clone(), TopoView::default(), cfg.clone())
      .unwrap();
  assert!(mid_skip.install_snapshot(&snap_mid).unwrap());
  assert_eq!(mid_skip.bucket_table().len(), 256);

  let d_drain = evolved
    .topo_mut()
    .begin_drain(NodeId(2), 1, DeadlineMs(50))
    .unwrap();
  assert_eq!(evolved.bucket_table().len(), 256);
  join_with_locality_weight(evolved.topo_mut(), 5, 1, 1, 5, Jurisdiction::Global, 350);

  // Path B (mid_skip): skips intermediate BucketTable build between drain and join.
  assert!(mid_skip.apply_delta(&d_drain).unwrap());
  join_with_locality_weight(mid_skip.topo_mut(), 5, 1, 1, 5, Jurisdiction::Global, 350);

  // Path C (cold_start): starts empty and installs only the final TopoSnapshot.
  let snap_final = evolved.snapshot();
  let mut cold_start =
    ClusterRouter::with_adsf_v2_weighted(NodeId(1), map, TopoView::default(), cfg).unwrap();
  assert!(cold_start.install_snapshot(&snap_final).unwrap());

  assert_eq!(evolved.bucket_table(), mid_skip.bucket_table());
  assert_eq!(evolved.bucket_table(), cold_start.bucket_table());
  for sid in 0..256_u64 {
    let a = evolved.route_shard(ShardId(sid), DeadlineMs(100)).unwrap();
    let b = mid_skip.route_shard(ShardId(sid), DeadlineMs(100)).unwrap();
    let c = cold_start
      .route_shard(ShardId(sid), DeadlineMs(100))
      .unwrap();
    assert_eq!(a.owner, b.owner, "mid-skip split-brain on shard {sid}");
    assert_eq!(a.owner, c.owner, "cold-start split-brain on shard {sid}");
  }
}

#[test]
fn gv9_37_non_contiguous_split_shard_rejected_and_no_bucket_table_bypass() {
  let mut topo = TopoView::default();
  for id in 1..=3_u64 {
    join_with_locality_weight(&mut topo, id, 1, 1, id as u16, Jurisdiction::Global, 100);
  }
  let map = VirtualBucketMap::default_folded(8, 0x7777_8888).unwrap();
  let mut router =
    ClusterRouter::with_adsf_v2_weighted(NodeId(1), map, topo, WeightedPlacementCfg::default())
      .unwrap();

  // Non-contiguous split (8 shards active -> target ShardId(10) != 8) must fail closed.
  let err = router.split_shard(ShardId(0), ShardId(10)).unwrap_err();
  assert!(matches!(err, RouteErr::Topo(TopoErr::InvalidOverride(_))));
  assert_eq!(router.shard_count(), 8);

  // Out-of-range shard lookup in ADSF v2 must fail closed rather than bypassing BucketTable.
  let oob = router.route_shard(ShardId(10), DeadlineMs(10)).unwrap_err();
  assert!(matches!(oob, RouteErr::Topo(TopoErr::InvalidOverride(_))));

  // Contiguous split (0 -> 8) succeeds and extends dense BucketTable to 9.
  assert_eq!(router.split_shard(ShardId(0), ShardId(8)).unwrap(), 256);
  assert_eq!(router.shard_count(), 9);
  assert_eq!(router.bucket_table().len(), 9);
  assert!(router.route_shard(ShardId(8), DeadlineMs(10)).is_ok());
}
