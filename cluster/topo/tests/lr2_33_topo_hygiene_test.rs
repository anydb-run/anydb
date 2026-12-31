//! Regression tests for LR2_33: empty-prefix delta checks, future delta preflight,
//! `DrainRedirect` vs `gc_expired` convergence, and bounded tombstone compaction.

#[path = "common/topo_fixture.rs"]
mod topo_fixture;

use anydb_cluster_topo::{
  ApplyOutcome, MAX_RETIRED_SHARD_EPOCHS, OverrideReason, OwnerOverride, TopoDelta, TopoErr,
  TopoOp, TopoSnapshot, TopoView, WireOverride, WireTopoDelta, WireTopoOp,
};
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_type::{DeadlineMs, Epoch, Locality, NodeId, ShardId, TopoVer};
use topo_fixture::{add_active_data, ep};

fn sample_override(owner: NodeId, epoch: u64, expire_ms: Option<u64>) -> OwnerOverride {
  OwnerOverride {
    owner,
    epoch: Epoch(epoch),
    expire_ms: expire_ms.map(DeadlineMs),
    reason: OverrideReason::HotSplit,
  }
}

#[test]
fn lr2_33_empty_prefix_rejected_on_wire_and_apply_ordered() {
  let wire_set = WireTopoDelta {
    ver: 1,
    op_li: vec![WireTopoOp::SetPrefixOverride {
      prefix: Vec::new(),
      target_shard: 7,
      entry: WireOverride {
        owner: 1,
        epoch: 1,
        expire_ms: None,
        reason: 1,
      },
    }],
  };
  assert_eq!(
    TopoDelta::from_wire(wire_set.clone()).unwrap_err(),
    TopoErr::EmptyPrefix
  );
  assert_eq!(
    TopoDelta::decode(&icode::encode(&wire_set)).unwrap_err(),
    TopoErr::EmptyPrefix
  );

  let wire_clear = WireTopoDelta {
    ver: 1,
    op_li: vec![WireTopoOp::ClearPrefixOverride { prefix: Vec::new() }],
  };
  assert_eq!(
    TopoDelta::from_wire(wire_clear.clone()).unwrap_err(),
    TopoErr::EmptyPrefix
  );
  assert_eq!(
    TopoDelta::decode(&icode::encode(&wire_clear)).unwrap_err(),
    TopoErr::EmptyPrefix
  );

  let mut view = TopoView::default();
  add_active_data(&mut view, NodeId(1), 1);
  let snap_before = view.snapshot();
  let ver_before = view.ver();

  let bad_set = TopoDelta {
    ver: TopoVer(ver_before.0 + 1),
    op_li: vec![
      TopoOp::SetShardOverride {
        shard: ShardId(5),
        entry: sample_override(NodeId(1), 1, None),
      },
      TopoOp::SetPrefixOverride {
        prefix: Vec::new(),
        target_shard: ShardId(6),
        entry: sample_override(NodeId(1), 2, None),
      },
    ],
  };
  assert_eq!(
    view.apply_ordered(bad_set).unwrap_err(),
    TopoErr::EmptyPrefix
  );
  assert_eq!(view.ver(), ver_before);
  assert_eq!(view.snapshot(), snap_before);

  let bad_clear = TopoDelta {
    ver: TopoVer(ver_before.0 + 1),
    op_li: vec![TopoOp::ClearPrefixOverride { prefix: Vec::new() }],
  };
  assert_eq!(
    view.apply_ordered(bad_clear).unwrap_err(),
    TopoErr::EmptyPrefix
  );
  assert_eq!(view.ver(), ver_before);
  assert_eq!(view.snapshot(), snap_before);
}

#[test]
fn lr2_33_invalid_future_delta_rejected_before_buffering() {
  let mut view = TopoView::default();
  add_active_data(&mut view, NodeId(1), 1);
  let ver_before = view.ver();

  let bad_role_future = TopoDelta {
    ver: TopoVer(ver_before.0 + 2),
    op_li: vec![TopoOp::UpsertMember {
      id: NodeId(9),
      incarnation: 1,
      locality: Locality::default(),
      endpoint_li: ep(NodeId(9)),
      state: MemberState::Active,
      roles: NodeRoleMask::EMPTY,
      ready_roles: NodeRoleMask::DATA,
      last_seen_ms: DeadlineMs(10),
    }],
  };
  assert!(matches!(
    view.apply_ordered(bad_role_future),
    Err(TopoErr::InvalidRole(_))
  ));
  assert_eq!(view.pending_delta_len(), 0);
  assert_eq!(view.pending_delta_bytes(), 0);

  let bad_prefix_future = TopoDelta {
    ver: TopoVer(ver_before.0 + 2),
    op_li: vec![TopoOp::SetPrefixOverride {
      prefix: Vec::new(),
      target_shard: ShardId(3),
      entry: sample_override(NodeId(1), 1, None),
    }],
  };
  assert_eq!(
    view.apply_ordered(bad_prefix_future).unwrap_err(),
    TopoErr::EmptyPrefix
  );
  assert_eq!(view.pending_delta_len(), 0);
  assert_eq!(view.pending_delta_bytes(), 0);

  let gap_delta = TopoDelta {
    ver: TopoVer(ver_before.0 + 1),
    op_li: vec![TopoOp::SetShardOverride {
      shard: ShardId(12),
      entry: sample_override(NodeId(1), 3, None),
    }],
  };
  assert!(matches!(
    view.apply_ordered(gap_delta),
    Ok(ApplyOutcome::Applied(li)) if li.len() == 1
  ));
  assert_eq!(view.ver(), TopoVer(ver_before.0 + 1));
  assert_eq!(
    view.match_shard_override(ShardId(12), DeadlineMs(10)),
    Some((NodeId(1), Epoch(3)))
  );
}

#[test]
fn lr2_33_explicit_clear_not_resurrected_by_same_epoch_drain_redirect() {
  let make_redirect = |ver: TopoVer, shard: ShardId, owner: NodeId, epoch: u64| TopoDelta {
    ver,
    op_li: vec![TopoOp::SetShardOverride {
      shard,
      entry: OwnerOverride {
        owner,
        epoch: Epoch(epoch),
        expire_ms: None,
        reason: OverrideReason::DrainRedirect,
      },
    }],
  };

  let shard = ShardId(9);
  let mut view = TopoView::new(2);
  add_active_data(&mut view, NodeId(1), 1);
  add_active_data(&mut view, NodeId(2), 10);
  let v = view.ver();
  let set_d = view
    .set_shard_override_at_ver(
      shard,
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(4),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  let clear_d = view.clear_shard_override(shard, set_d.ver).unwrap();

  // 1. After install_snapshot (delta_log is empty), same-epoch DrainRedirect must not resurrect.
  let mut restored = TopoView::new(2);
  assert!(restored.install_snapshot(&view.snapshot()).unwrap());
  assert_eq!(restored.delta_log_len(), 0);
  assert!(matches!(
    restored.apply_ordered(make_redirect(
      TopoVer(clear_d.ver.0 + 1),
      shard,
      NodeId(2),
      4,
    )),
    Ok(ApplyOutcome::Applied(_))
  ));
  assert_eq!(restored.match_shard_override(shard, DeadlineMs(0)), None);
  assert_eq!(restored.shard_tombstone_len(), 1);

  // 2. While ClearShardOverride is still in delta_log, same-epoch DrainRedirect must not resurrect.
  let mut in_log = view.clone();
  assert!(matches!(
    in_log.apply_ordered(make_redirect(
      TopoVer(clear_d.ver.0 + 1),
      shard,
      NodeId(2),
      4,
    )),
    Ok(ApplyOutcome::Applied(_))
  ));
  assert_eq!(in_log.match_shard_override(shard, DeadlineMs(0)), None);
  assert_eq!(in_log.shard_tombstone_len(), 1);

  // 3. After delta_log eviction (> max_delta_log unrelated deltas), must still not resurrect.
  let mut evicted = view;
  let mut cur_ver = clear_d.ver;
  for i in 0..4_u64 {
    let other = ShardId(100 + i);
    cur_ver = evicted
      .set_shard_override_at_ver(other, sample_override(NodeId(1), 1, None), cur_ver)
      .unwrap()
      .ver;
  }
  assert!(matches!(
    evicted.apply_ordered(make_redirect(TopoVer(cur_ver.0 + 1), shard, NodeId(2), 4)),
    Ok(ApplyOutcome::Applied(_))
  ));
  assert_eq!(evicted.match_shard_override(shard, DeadlineMs(0)), None);
  assert_eq!(evicted.shard_tombstone_len(), 1);
}

#[test]
fn lr2_33_compact_tombstones_bounds_snapshot_and_retired_epochs() {
  let mut authority = TopoView::default();
  add_active_data(&mut authority, NodeId(1), 1);
  let mut follower = TopoView::default();
  assert!(follower.install_snapshot(&authority.snapshot()).unwrap());

  let total = (MAX_RETIRED_SHARD_EPOCHS as u64) + 256;
  let mut cur_ver = authority.ver();
  for idx in 1..=total {
    let shard = ShardId(idx);
    let set_d = authority
      .set_shard_override_at_ver(shard, sample_override(NodeId(1), idx, None), cur_ver)
      .unwrap();
    let clr_d = authority.clear_shard_override(shard, set_d.ver).unwrap();
    cur_ver = clr_d.ver;
    if idx % 128 == 0 {
      authority.compact_tombstones(cur_ver);
    }
  }
  authority.compact_tombstones(cur_ver);

  assert_eq!(authority.shard_tombstone_len(), 0);
  assert_eq!(authority.prefix_tombstone_len(), 0);
  let snap = TopoSnapshot::decode(&authority.snapshot().encode()).unwrap();
  assert!(snap.shard_tombstone_li.is_empty());
  assert!(snap.prefix_tombstone_li.is_empty());
  assert!(snap.shard_max_epoch_li.len() <= MAX_RETIRED_SHARD_EPOCHS);

  assert!(follower.install_snapshot(&snap).unwrap());
  assert_eq!(follower.tombstone_gc_ver(), authority.tombstone_gc_ver());
  assert_eq!(follower.shard_tombstone_len(), 0);
  assert!(follower.snapshot().shard_max_epoch_li.len() <= MAX_RETIRED_SHARD_EPOCHS);
}
