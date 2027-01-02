//! P0/P1 regression tests for CS1_24, CS1_26, CS1_27, CS1_40, and CS1_41 in `anydb_cluster_topo`.

#[path = "common/topo_fixture.rs"]
mod topo_fixture;

use anydb_cluster_topo::{
  ApplyOutcome, MAX_DELTA_LOG_BYTES, OverrideReason, OwnerOverride, TopoDelta, TopoErr, TopoOp,
  TopoSnapshot, TopoView, WireOverride, WirePrefixOverride, WireSnapshotMember, from_wire_locality,
  map_topo_err, to_wire_endpoint_li, to_wire_locality,
};
use anydb_spi_cluster::{DriverErr, MemberState, NodeRoleMask};
use anydb_spi_type::{DeadlineMs, Epoch, Locality, NodeId, ShardId, TopoVer};
use topo_fixture::{add_active_data, ep};

#[test]
fn cs1_24_install_snapshot_clears_same_ver_and_drops_incompatible_pending() {
  // 1. Same-ver snapshot from another fork clears pending_deltas on existing view.
  let mut fork_a = TopoView::new(8);
  add_active_data(&mut fork_a, NodeId(1), 1);
  let gap = TopoDelta {
    ver: TopoVer(fork_a.ver().0 + 2),
    op_li: vec![TopoOp::SetShardOverride {
      shard: ShardId(5),
      entry: OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(1),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
    }],
  };
  assert!(matches!(
    fork_a.apply_ordered(gap).unwrap(),
    ApplyOutcome::BufferedGap { pending: 1, .. }
  ));

  let mut fork_b = TopoView::new(8);
  add_active_data(&mut fork_b, NodeId(2), 1);
  assert_eq!(fork_a.ver(), fork_b.ver());
  assert!(fork_a.install_snapshot(&fork_b.snapshot()).unwrap());
  assert_eq!(fork_a.pending_delta_len(), 0);
  assert!(fork_a.member(NodeId(2)).is_some());
  assert!(fork_a.member(NodeId(1)).is_none());

  // 2. Higher-ver snapshot drops incompatible pending suffix instead of failing snapshot install.
  let mut lagging = TopoView::new(8);
  add_active_data(&mut lagging, NodeId(1), 1);
  let bad_tail = TopoDelta {
    ver: TopoVer(5),
    op_li: vec![TopoOp::ActivateMember {
      node_id: NodeId(99),
      incarnation: 1,
      ready_roles: NodeRoleMask::DATA,
      now_ms: DeadlineMs(99),
    }],
  };
  assert!(matches!(
    lagging.apply_ordered(bad_tail).unwrap(),
    ApplyOutcome::BufferedGap { pending: 1, .. }
  ));

  let mut leader = TopoView::new(8);
  add_active_data(&mut leader, NodeId(1), 1);
  add_active_data(&mut leader, NodeId(2), 10);
  let leader_snap = leader.snapshot();
  assert!(leader_snap.ver > lagging.ver());
  assert_eq!(leader_snap.ver, TopoVer(4));
  assert!(lagging.install_snapshot(&leader_snap).unwrap());
  assert_eq!(lagging.ver(), TopoVer(4));
  assert_eq!(lagging.pending_delta_len(), 0);
}

#[test]
fn cs1_26_delta_log_byte_budget_and_deltas_since_bounded() {
  let mut view = TopoView::new(512);
  add_active_data(&mut view, NodeId(1), 1);
  let start_ver = view.ver();

  // Record a handful of 64 KiB prefix overrides and ensure delta_log_bytes remains capped.
  for i in 0..40_u64 {
    let v = view.ver();
    let pfx = vec![b'a' + (i % 26) as u8; 64 * 1024];
    let shard = ShardId(100 + i);
    view
      .set_prefix_override_at_ver(
        pfx,
        shard,
        OwnerOverride {
          owner: NodeId(1),
          epoch: Epoch(i + 1),
          expire_ms: None,
          reason: OverrideReason::HotSplit,
        },
        v,
      )
      .unwrap();
    assert!(view.delta_log_bytes() <= MAX_DELTA_LOG_BYTES);
  }

  // Tight byte budget forces NeedCatchUp even when entries exist in delta_log.
  let err = view.deltas_since_bounded(view.ver().0.saturating_sub(2).into(), 1024);
  assert!(matches!(err, Err(TopoErr::NeedCatchUp { .. })));

  // Evicted early versions also require snapshot catch-up.
  assert!(matches!(
    view.deltas_since_bounded(start_ver, usize::MAX),
    Err(TopoErr::NeedCatchUp { .. })
  ));
}

#[test]
fn cs1_27_validates_member_state_ready_roles_empty_prefix_and_overlap() {
  let mut base = TopoView::default();
  add_active_data(&mut base, NodeId(1), 1);
  let wire = base.snapshot().to_wire();

  // 1. Down member with non-empty ready_roles must be rejected by from_wire.
  let mut bad_member_wire = wire.clone();
  bad_member_wire.member_li.push(WireSnapshotMember {
    id: 9,
    incarnation: 1,
    locality: to_wire_locality(&Locality::default()),
    endpoint_li: to_wire_endpoint_li(&ep(NodeId(9))),
    state: MemberState::Down,
    roles: NodeRoleMask::DATA,
    ready_roles: NodeRoleMask::DATA,
    last_seen_ms: 5,
  });
  let _ = from_wire_locality(&bad_member_wire.member_li[0].locality);
  assert!(matches!(
    TopoSnapshot::from_wire(bad_member_wire),
    Err(TopoErr::InvalidRole(_))
  ));

  // 2. Empty prefix in snapshot wire must be rejected.
  let mut bad_prefix_wire = wire;
  bad_prefix_wire.prefix_override_li.push(WirePrefixOverride {
    prefix: Vec::new(),
    target_shard: 1,
    entry: WireOverride {
      owner: 1,
      epoch: 1,
      expire_ms: None,
      reason: OverrideReason::HotSplit,
    },
    ver: 1,
  });
  assert!(matches!(
    TopoSnapshot::from_wire(bad_prefix_wire),
    Err(TopoErr::EmptyPrefix)
  ));

  // 3. Snapshot containing both shard override and shard tombstone for same shard is rejected.
  let mut overlap_snap = base.snapshot();
  overlap_snap.shard_override_li.push((
    ShardId(7),
    OwnerOverride {
      owner: NodeId(1),
      epoch: Epoch(2),
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
    overlap_snap.ver,
  ));
  overlap_snap
    .shard_tombstone_li
    .push((ShardId(7), Epoch(1), overlap_snap.ver));
  let mut dst = TopoView::default();
  assert!(matches!(
    dst.install_snapshot(&overlap_snap),
    Err(TopoErr::InvalidSnapshot(_))
  ));
}

#[test]
fn cs1_41_member_down_and_invalid_override_typed_errors() {
  let mut view = TopoView::default();
  add_active_data(&mut view, NodeId(1), 1);
  let d = view.mark_member_down(NodeId(1), 1, DeadlineMs(5)).unwrap();
  let err = view
    .update_endpoints(NodeId(1), 1, ep(NodeId(2)), d.ver, DeadlineMs(6))
    .unwrap_err();
  assert_eq!(err, TopoErr::MemberDown(NodeId(1)));
  assert!(matches!(map_topo_err(err), DriverErr::InvalidInput(_)));

  // Wrong expected_owner in redirect_shard_override_at_ver emits InvalidOverride.
  let mut v2 = TopoView::default();
  add_active_data(&mut v2, NodeId(1), 1);
  add_active_data(&mut v2, NodeId(2), 5);
  let cur_ver = v2.ver();
  let d_ov = v2
    .set_shard_override_at_ver(
      ShardId(11),
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(2),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      cur_ver,
    )
    .unwrap();
  let ov_err = v2
    .redirect_shard_override_at_ver(
      ShardId(11),
      NodeId(99),
      NodeId(2),
      Epoch(3),
      d_ov.ver,
      DeadlineMs(10),
    )
    .unwrap_err();
  assert!(matches!(ov_err, TopoErr::InvalidOverride(_)));
  assert!(matches!(map_topo_err(ov_err), DriverErr::InvalidInput(_)));
}
