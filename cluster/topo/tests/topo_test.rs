use core::mem::size_of;

use anydb_cluster_topo::{
  ApplyOutcome, MemberState, NodeRoleMask, OverrideReason, OwnerOverride, TopoDelta, TopoErr,
  TopoView,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, TopoVer};

#[test]
fn error_size_within_limit() {
  assert!(size_of::<TopoErr>() <= 96);
}

#[test]
fn member_lifecycle_transitions_and_incarnation() {
  let mut view = TopoView::default();
  assert_eq!(
    view
      .join_member(NodeId(1), 1, "", NodeRoleMask::DATA, DeadlineMs(1))
      .unwrap_err(),
    TopoErr::EmptyAddr
  );

  view
    .join_member(
      NodeId(1),
      1,
      "192.0.2.1:9000",
      NodeRoleMask::DATA,
      DeadlineMs(10),
    )
    .unwrap();
  // Disallowed direct transition Joining -> Draining.
  let err = view
    .begin_drain(NodeId(1), 1, DeadlineMs(20))
    .unwrap_err();
  assert_eq!(
    err,
    TopoErr::InvalidTransition {
      from: MemberState::Joining,
      to: MemberState::Draining,
    }
  );

  view
    .activate_member(NodeId(1), 1, NodeRoleMask::DATA, DeadlineMs(30))
    .unwrap();
  assert_eq!(view.active_member_li(), vec![NodeId(1)]);

  view
    .begin_drain(NodeId(1), 1, DeadlineMs(40))
    .unwrap();
  assert!(view.active_member_li().is_empty());

  // Draining -> Active is strictly disallowed.
  let drain_act = view
    .activate_member(NodeId(1), 1, NodeRoleMask::DATA, DeadlineMs(45))
    .unwrap_err();
  assert_eq!(
    drain_act,
    TopoErr::InvalidTransition {
      from: MemberState::Draining,
      to: MemberState::Active,
    }
  );

  view.mark_down(NodeId(1), 1, DeadlineMs(50)).unwrap();
  // Down -> Active is disallowed; must rejoin with higher incarnation into Joining.
  assert_eq!(
    view
      .activate_member(NodeId(1), 1, NodeRoleMask::DATA, DeadlineMs(55))
      .unwrap_err(),
    TopoErr::InvalidTransition {
      from: MemberState::Down,
      to: MemberState::Active,
    }
  );
  assert_eq!(
    view
      .join_member(
        NodeId(1),
        1,
        "192.0.2.1:9000",
        NodeRoleMask::DATA,
        DeadlineMs(56)
      )
      .unwrap_err(),
    TopoErr::StaleIncarnation {
      current: 1,
      incoming: 1,
    }
  );

  view
    .join_member(
      NodeId(1),
      2,
      "192.0.2.1:9000",
      NodeRoleMask::DATA,
      DeadlineMs(60),
    )
    .unwrap();
  assert_eq!(
    view.heartbeat_member(NodeId(1), 1, DeadlineMs(65)).unwrap_err(),
    TopoErr::StaleIncarnation {
      current: 2,
      incoming: 1,
    }
  );
  view
    .activate_member(NodeId(1), 2, NodeRoleMask::DATA, DeadlineMs(70))
    .unwrap();
  assert_eq!(view.active_member_li(), vec![NodeId(1)]);
}

#[test]
fn stale_epoch_and_same_epoch_multi_shard_overrides() {
  let mut view = TopoView::default();
  let v = view.ver();
  let d1 = view
    .set_shard_override_at_ver(
      ShardId(7),
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(10),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  // IF04: different shard with same lease epoch (10) advances topo_ver by +1 without conflict.
  let v = view.ver();
  let d2 = view
    .set_shard_override_at_ver(
      ShardId(8),
      OwnerOverride {
        owner: NodeId(3),
        epoch: Epoch(10),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  assert_eq!(d1.ver, TopoVer(1));
  assert_eq!(d2.ver, TopoVer(2));

  let v = view.ver();
  let err = view
    .set_shard_override_at_ver(
      ShardId(7),
      OwnerOverride {
        owner: NodeId(3),
        epoch: Epoch(10),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap_err();
  assert_eq!(
    err,
    TopoErr::StaleEpoch {
      current: Epoch(10),
      incoming: Epoch(10),
    }
  );
  assert_eq!(
    view.match_shard_override(ShardId(7), DeadlineMs(100)),
    Some((NodeId(2), Epoch(10)))
  );

  // Replica replays both same-epoch shard overrides cleanly in contiguous TopoVer order.
  let mut replica = TopoView::default();
  assert!(matches!(
    replica.apply_ordered(d1).unwrap(),
    ApplyOutcome::Applied(_)
  ));
  assert!(matches!(
    replica.apply_ordered(d2).unwrap(),
    ApplyOutcome::Applied(_)
  ));
  assert_eq!(replica.ver(), TopoVer(2));
  assert_eq!(
    replica.match_shard_override(ShardId(8), DeadlineMs(100)),
    Some((NodeId(3), Epoch(10)))
  );
}

#[test]
fn out_of_order_duplicate_and_icode_delta_convergence() {
  let mut origin = TopoView::default();
  let d1 = origin
    .join_member(
      NodeId(1),
      1,
      "192.0.2.1:9000",
      NodeRoleMask::DATA,
      DeadlineMs(1),
    )
    .unwrap();
  let d2 = origin
    .activate_member(NodeId(1), 1, NodeRoleMask::DATA, DeadlineMs(2))
    .unwrap();
  let d3 = origin
    .set_shard_override_at_ver(
      ShardId(1),
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(5),
        expire_ms: Some(DeadlineMs(1_000)),
        reason: OverrideReason::Failover,
      },
      d2.ver,
    )
    .unwrap();
  let d4 = origin.clear_shard_override(ShardId(1), d3.ver).unwrap();
  let d5 = origin
    .set_prefix_override_at_ver(
      b"hot/".to_vec(),
      ShardId(9),
      OwnerOverride {
        owner: NodeId(3),
        epoch: Epoch(100),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
      d4.ver,
    )
    .unwrap();
  // Encode & decode round-trip via icode (IF16).
  let d5_roundtrip = TopoDelta::decode(&d5.encode()).unwrap();
  assert_eq!(d5_roundtrip, d5);

  let mut ordered = TopoView::default();
  for d in [&d1, &d2, &d3, &d4, &d5_roundtrip] {
    assert!(matches!(
      ordered.apply_ordered(d.clone()).unwrap(),
      ApplyOutcome::Applied(li) if li.len() == 1
    ));
  }

  let mut scrambled = TopoView::default();
  // Future deltas are buffered until missing versions arrive; ver never skips gaps.
  assert!(matches!(
    scrambled.apply_ordered(d5_roundtrip).unwrap(),
    ApplyOutcome::BufferedGap { .. }
  ));
  assert_eq!(scrambled.ver(), TopoVer(0));
  assert!(matches!(
    scrambled.apply_ordered(d4.clone()).unwrap(),
    ApplyOutcome::BufferedGap { .. }
  ));
  assert!(matches!(
    scrambled.apply_ordered(d3.clone()).unwrap(),
    ApplyOutcome::BufferedGap { .. }
  ));
  assert!(matches!(
    scrambled.apply_ordered(d1).unwrap(),
    ApplyOutcome::Applied(li) if li.len() == 1
  ));
  assert_eq!(scrambled.ver(), TopoVer(1));
  assert!(matches!(
    scrambled.apply_ordered(d2).unwrap(),
    ApplyOutcome::Applied(li) if li.len() == 4
  ));
  assert_eq!(scrambled.ver(), TopoVer(5));
  // Re-applying duplicates must be a no-op.
  assert_eq!(
    scrambled.apply_ordered(d3).unwrap(),
    ApplyOutcome::IgnoredStale
  );
  assert_eq!(
    scrambled.apply_ordered(d4).unwrap(),
    ApplyOutcome::IgnoredStale
  );

  assert_eq!(ordered.ver(), scrambled.ver());
  assert_eq!(ordered.active_member_li(), scrambled.active_member_li());
  assert_eq!(
    ordered.match_shard_override(ShardId(1), DeadlineMs(500)),
    None
  );
  assert_eq!(
    scrambled.match_shard_override(ShardId(1), DeadlineMs(500)),
    None
  );
  assert_eq!(
    ordered.match_prefix_override(b"hot/tenant/1", DeadlineMs(500)),
    scrambled.match_prefix_override(b"hot/tenant/1", DeadlineMs(500))
  );
}

#[test]
fn longest_prefix_match_and_expiry_gc() {
  let mut view = TopoView::default();
  let v = view.ver();
  view
    .set_prefix_override_at_ver(
      b"t:".to_vec(),
      ShardId(1),
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(1),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
      v,
    )
    .unwrap();
  let v = view.ver();
  view
    .set_prefix_override_at_ver(
      b"t:vip:".to_vec(),
      ShardId(2),
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(2),
        expire_ms: Some(DeadlineMs(500)),
        reason: OverrideReason::HotSplit,
      },
      v,
    )
    .unwrap();
  let v = view.ver();
  view
    .set_shard_override_at_ver(
      ShardId(3),
      OwnerOverride {
        owner: NodeId(4),
        epoch: Epoch(3),
        expire_ms: Some(DeadlineMs(400)),
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();

  // Longer prefix wins before expiry.
  assert_eq!(
    view
      .match_prefix_override(b"t:vip:99", DeadlineMs(200))
      .map(|(s, n, _)| (s, n)),
    Some((ShardId(2), NodeId(2)))
  );
  // After expiry of longer prefix, shorter prefix takes over.
  assert_eq!(
    view
      .match_prefix_override(b"t:vip:99", DeadlineMs(500))
      .map(|(s, n, _)| (s, n)),
    Some((ShardId(1), NodeId(1)))
  );
  assert_eq!(view.gc_expired(DeadlineMs(500)), 2);
  assert_eq!(
    view.match_shard_override(ShardId(3), DeadlineMs(500)),
    None
  );
}

#[test]
fn deltas_since_and_snapshot_fallback() {
  let mut view = TopoView::new(2);
  view
    .join_member(
      NodeId(1),
      1,
      "192.0.2.1:9000",
      NodeRoleMask::DATA,
      DeadlineMs(1),
    )
    .unwrap();
  view
    .activate_member(NodeId(1), 1, NodeRoleMask::DATA, DeadlineMs(2))
    .unwrap();
  view
    .join_member(
      NodeId(2),
      1,
      "192.0.2.2:9000",
      NodeRoleMask::DATA,
      DeadlineMs(3),
    )
    .unwrap();

  // Oldest retained delta is ver 2, so since=0 requires snapshot fallback.
  assert!(view.deltas_since(TopoVer(0)).is_none());
  let inc = view.deltas_since(TopoVer(1)).unwrap();
  assert_eq!(inc.len(), 2);

  let mut clone = TopoView::default();
  let snap = view.snapshot();
  assert!(clone.install_snapshot(&snap).unwrap());
  assert_eq!(clone.active_data_member_li(), vec![NodeId(1)]);
  assert_eq!(clone.ver(), TopoVer(3));
}

#[test]
fn delta_suffix_preserves_order_across_wraparound() {
  let mut view = TopoView::new(4);
  for id in 1..=11u64 {
    let v = view.ver();
    view
      .set_shard_override_at_ver(
        ShardId(id),
        OwnerOverride {
          owner: NodeId(1),
          epoch: Epoch(1),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        v,
      )
      .unwrap();
  }
  assert!(view.deltas_since(TopoVer(6)).is_none());
  for since in 7..=11u64 {
    let retained = view.deltas_since(TopoVer(since)).unwrap();
    assert!(
      retained
        .iter()
        .map(|delta| delta.ver)
        .eq((since + 1..=11).map(TopoVer))
    );
  }
}
