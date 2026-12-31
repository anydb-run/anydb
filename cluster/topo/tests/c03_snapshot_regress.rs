//! Snapshot, epoch watermark, budget, and member invariant regression tests for `TopoView`.

#[path = "common/topo_fixture.rs"]
mod topo_fixture;

use anydb_cluster_topo::{
  ApplyOutcome, MAX_PENDING_DELTA_BYTES, MAX_SHARD_HINTS, OverrideReason, OwnerOverride, TopoDelta,
  TopoErr, TopoOp, TopoResult, TopoSnapshot, TopoView, WireEndpoint, WireTopoOp,
  to_wire_endpoint_li,
};
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_type::{
  DcId, DeadlineMs, Epoch, Jurisdiction, Locality, NodeId, RackId, RegionId, ShardId, TopoVer,
};
use icode::{Encode, decode, encode};
use memento_hash::NodeRingSnapshot;
use topo_fixture::{add_active_data, ep};

#[test]
fn if07_snapshot_preserves_shard_max_epoch_across_prefix_move_and_tombstone_gc() {
  let shard_a = ShardId(10);
  let shard_b = ShardId(20);

  // 1. Prefix moves from shard A (Epoch 9) to shard B (Epoch 10), then snapshot is installed.
  let mut moved_origin = TopoView::default();
  add_active_data(&mut moved_origin, NodeId(1), 1);
  add_active_data(&mut moved_origin, NodeId(2), 10);
  let v = moved_origin.ver();
  moved_origin
    .set_prefix_override_at_ver(
      b"hot/move/".to_vec(),
      shard_a,
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(9),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
      v,
    )
    .unwrap();
  let v = moved_origin.ver();
  moved_origin
    .set_prefix_override_at_ver(
      b"hot/move/".to_vec(),
      shard_b,
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(10),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
      v,
    )
    .unwrap();
  let snap_moved = TopoSnapshot::decode(&moved_origin.snapshot().encode()).unwrap();
  let mut moved_restored = TopoView::default();
  assert!(moved_restored.install_snapshot(&snap_moved).unwrap());
  for view in [&mut moved_origin, &mut moved_restored] {
    let cur_ver = view.ver();
    let err = view
      .set_shard_override_at_ver(
        shard_a,
        OwnerOverride {
          owner: NodeId(2),
          epoch: Epoch(8),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        cur_ver,
      )
      .unwrap_err();
    assert_eq!(
      err,
      TopoErr::StaleEpoch {
        current: Epoch(9),
        incoming: Epoch(8),
      }
    );
    assert_eq!(view.ver(), cur_ver);
    let d_ok = view
      .set_shard_override_at_ver(
        shard_a,
        OwnerOverride {
          owner: NodeId(2),
          epoch: Epoch(10),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        cur_ver,
      )
      .unwrap();
    assert_eq!(d_ok.ver, TopoVer(cur_ver.0 + 1));
    assert_eq!(view.ver(), d_ok.ver);
  }

  // 2. Clear shard override on shard A (Epoch 9) + GC tombstones, then install snapshot.
  let mut gc_origin = TopoView::default();
  add_active_data(&mut gc_origin, NodeId(1), 1);
  add_active_data(&mut gc_origin, NodeId(2), 10);
  let v = gc_origin.ver();
  gc_origin
    .set_shard_override_at_ver(
      shard_a,
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(9),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  let v = gc_origin.ver();
  gc_origin.clear_shard_override(shard_a, v).unwrap();
  let cur_ver = gc_origin.ver();
  assert_eq!(gc_origin.compact_tombstones(cur_ver), 1);

  let snap_gc = TopoSnapshot::decode(&gc_origin.snapshot().encode()).unwrap();
  assert!(snap_gc.shard_override_li.is_empty());
  assert!(snap_gc.shard_tombstone_li.is_empty());
  let mut gc_restored = TopoView::default();
  assert!(gc_restored.install_snapshot(&snap_gc).unwrap());

  for view in [&mut gc_origin, &mut gc_restored] {
    let cur_ver = view.ver();
    let err = view
      .set_shard_override_at_ver(
        shard_a,
        OwnerOverride {
          owner: NodeId(2),
          epoch: Epoch(8),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        cur_ver,
      )
      .unwrap_err();
    assert_eq!(
      err,
      TopoErr::StaleEpoch {
        current: Epoch(9),
        incoming: Epoch(8),
      }
    );
    assert_eq!(view.ver(), cur_ver);

    let d_ok = view
      .set_shard_override_at_ver(
        shard_a,
        OwnerOverride {
          owner: NodeId(2),
          epoch: Epoch(10),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        cur_ver,
      )
      .unwrap();
    assert_eq!(d_ok.ver, TopoVer(cur_ver.0 + 1));
    assert_eq!(view.ver(), d_ok.ver);
  }
}

#[test]
fn if165_stale_hints_rejected_after_tombstone_gc_without_mutating_ver() {
  let shard_a = ShardId(10);
  let mut origin = TopoView::default();
  add_active_data(&mut origin, NodeId(1), 1);
  add_active_data(&mut origin, NodeId(2), 10);

  let v = origin.ver();
  origin
    .set_shard_override_at_ver(
      shard_a,
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(9),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  let clear_ver = origin.ver();
  origin.clear_shard_override(shard_a, clear_ver).unwrap();
  let cur_ver = origin.ver();
  assert_eq!(origin.compact_tombstones(cur_ver), 1);
  assert_eq!(origin.shard_max_epoch(shard_a), Some(Epoch(9)));

  let snap = TopoSnapshot::decode(&origin.snapshot().encode()).unwrap();
  let mut restored = TopoView::default();
  assert!(restored.install_snapshot(&snap).unwrap());

  for view in [&mut origin, &mut restored] {
    let ver_before = view.ver();
    for stale_ep in [Epoch(8), Epoch(9)] {
      assert!(!view.apply_override_hint(
        shard_a,
        OwnerOverride {
          owner: NodeId(2),
          epoch: stale_ep,
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
      ));
      assert_eq!(view.match_shard_hint(shard_a, DeadlineMs(50)), None);
    }
    assert!(view.apply_override_hint(
      shard_a,
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(10),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
    ));
    assert_eq!(
      view.match_shard_hint(shard_a, DeadlineMs(50)),
      Some((NodeId(2), Epoch(10)))
    );
    assert_eq!(view.ver(), ver_before);
  }
}

#[test]
fn cs3_04_pending_delta_bytes_budget_rejects_oversized_out_of_order_stream() {
  let mut view = TopoView::default();
  add_active_data(&mut view, NodeId(1), 1);
  let base_ver = view.ver().0;

  let chunk_prefix = vec![b'p'; 1_600_000];
  let mk_prefix_delta = |offset: u64, epoch: u64, prefix: Vec<u8>| TopoDelta {
    ver: TopoVer(base_ver + offset),
    op_li: vec![TopoOp::SetPrefixOverride {
      prefix,
      target_shard: ShardId(offset),
      entry: OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(epoch),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
    }],
  };

  let mut p2 = chunk_prefix.clone();
  p2[0] = b'a';
  assert!(matches!(
    view.apply_ordered(mk_prefix_delta(2, 1, p2)).unwrap(),
    ApplyOutcome::BufferedGap { .. }
  ));

  let mut p3 = chunk_prefix.clone();
  p3[0] = b'b';
  assert!(matches!(
    view.apply_ordered(mk_prefix_delta(3, 2, p3)).unwrap(),
    ApplyOutcome::BufferedGap { .. }
  ));
  assert_eq!(view.pending_delta_len(), 2);
  assert!(view.pending_delta_bytes() <= MAX_PENDING_DELTA_BYTES);

  // 3rd buffered delta pushes cumulative bytes > 4 MiB while len == 2 << 1024.
  let mut p4 = chunk_prefix;
  p4[0] = b'c';
  let overflow_err = view.apply_ordered(mk_prefix_delta(4, 3, p4)).unwrap_err();
  assert!(matches!(overflow_err, TopoErr::NeedCatchUp { .. }));
  assert_eq!(view.pending_delta_len(), 2);
  assert!(view.pending_delta_bytes() <= MAX_PENDING_DELTA_BYTES);

  // Filling missing ver=base+1 replays buffered deltas and drains byte budget to 0.
  let fill = mk_prefix_delta(1, 10, b"fill/".to_vec());
  let applied = match view.apply_ordered(fill).unwrap() {
    ApplyOutcome::Applied(li) => li,
    other => panic!("expected Applied, got {other:?}"),
  };
  assert_eq!(applied.len(), 3);
  assert_eq!(view.pending_delta_len(), 0);
  assert_eq!(view.pending_delta_bytes(), 0);
}

#[test]
fn cs3_04_install_snapshot_rejects_duplicate_and_future_ver_overrides_atomically() {
  let mut view = TopoView::default();
  add_active_data(&mut view, NodeId(1), 1);
  let base_snap = view.snapshot();

  let mut dup_shard_snap = base_snap.clone();
  dup_shard_snap.ver = TopoVer(base_snap.ver.0 + 1);
  let ov = OwnerOverride {
    owner: NodeId(1),
    epoch: Epoch(3),
    expire_ms: None,
    reason: OverrideReason::Failover,
  };
  dup_shard_snap.shard_override_li = vec![
    (ShardId(7), ov, dup_shard_snap.ver),
    (ShardId(7), ov, dup_shard_snap.ver),
  ];
  assert!(matches!(
    view.install_snapshot(&dup_shard_snap),
    Err(TopoErr::InvalidSnapshot(_))
  ));
  assert_eq!(view.snapshot(), base_snap);

  let mut future_shard_ver_snap = base_snap.clone();
  future_shard_ver_snap.ver = TopoVer(base_snap.ver.0 + 1);
  future_shard_ver_snap.shard_override_li =
    vec![(ShardId(7), ov, TopoVer(future_shard_ver_snap.ver.0 + 1))];
  assert!(matches!(
    view.install_snapshot(&future_shard_ver_snap),
    Err(TopoErr::InvalidSnapshot(_))
  ));
  assert_eq!(view.snapshot(), base_snap);

  let mut dup_prefix_snap = base_snap.clone();
  dup_prefix_snap.ver = TopoVer(base_snap.ver.0 + 1);
  dup_prefix_snap.prefix_override_li = vec![
    (b"hot/".to_vec(), ShardId(1), ov, dup_prefix_snap.ver),
    (b"hot/".to_vec(), ShardId(2), ov, dup_prefix_snap.ver),
  ];
  assert!(matches!(
    view.install_snapshot(&dup_prefix_snap),
    Err(TopoErr::InvalidSnapshot(_))
  ));
  assert_eq!(view.snapshot(), base_snap);

  let mut future_prefix_ver_snap = base_snap.clone();
  future_prefix_ver_snap.ver = TopoVer(base_snap.ver.0 + 1);
  future_prefix_ver_snap.prefix_override_li = vec![(
    b"hot/".to_vec(),
    ShardId(1),
    ov,
    TopoVer(future_prefix_ver_snap.ver.0 + 1),
  )];
  assert!(matches!(
    view.install_snapshot(&future_prefix_ver_snap),
    Err(TopoErr::InvalidSnapshot(_))
  ));
  assert_eq!(view.snapshot(), base_snap);
}

#[test]
fn cs3_04_clear_nonexistent_writes_no_garbage_tombstone_and_prefix_clear_keeps_max_epoch() {
  let mut view = TopoView::default();
  add_active_data(&mut view, NodeId(1), 1);

  let v1 = view.ver().0 + 1;
  view
    .apply_ordered(TopoDelta {
      ver: TopoVer(v1),
      op_li: vec![
        TopoOp::ClearShardOverride { shard: ShardId(88) },
        TopoOp::ClearPrefixOverride {
          prefix: b"missing/".to_vec(),
        },
      ],
    })
    .unwrap();
  let snap_after_noop_clears = view.snapshot();
  assert!(snap_after_noop_clears.shard_tombstone_li.is_empty());
  assert!(snap_after_noop_clears.prefix_tombstone_li.is_empty());
  assert_eq!(view.shard_max_epoch(ShardId(88)), None);

  let cur_ver = view.ver();
  let set_d = view
    .set_prefix_override_at_ver(
      b"hot/x/".to_vec(),
      ShardId(77),
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(9),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
      cur_ver,
    )
    .unwrap();
  assert_eq!(view.shard_max_epoch(ShardId(77)), Some(Epoch(9)));

  let clear_d = view
    .clear_prefix_override(b"hot/x/".to_vec(), set_d.ver)
    .unwrap();
  assert_eq!(view.shard_max_epoch(ShardId(77)), Some(Epoch(9)));
  view.compact_tombstones(clear_d.ver);
  assert_eq!(view.shard_max_epoch(ShardId(77)), Some(Epoch(9)));
}

#[test]
fn r2l4_06_prefix_override_rejects_cross_shard_stale_epoch_and_tombstone_watermark() {
  let shard_a = ShardId(10);
  let shard_b = ShardId(20);
  let mut view = TopoView::default();
  add_active_data(&mut view, NodeId(1), 1);
  add_active_data(&mut view, NodeId(2), 10);

  let v0 = view.ver();
  view
    .set_prefix_override_at_ver(
      b"hot/tenant/".to_vec(),
      shard_a,
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(5),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
      v0,
    )
    .unwrap();

  // Moving to another fresh shard with <= Epoch(5) must be rejected without mutating ver.
  for stale_ep in [Epoch(4), Epoch(5)] {
    let cur_ver = view.ver();
    let err = view
      .set_prefix_override_at_ver(
        b"hot/tenant/".to_vec(),
        shard_b,
        OwnerOverride {
          owner: NodeId(2),
          epoch: stale_ep,
          expire_ms: None,
          reason: OverrideReason::HotSplit,
        },
        cur_ver,
      )
      .unwrap_err();
    assert_eq!(
      err,
      TopoErr::StaleEpoch {
        current: Epoch(5),
        incoming: stale_ep,
      }
    );
    assert_eq!(view.ver(), cur_ver);

    // Delta replay of stale cross-shard SetPrefixOverride must not overwrite active Epoch(5).
    view
      .apply_ordered(TopoDelta {
        ver: TopoVer(cur_ver.0 + 1),
        op_li: vec![TopoOp::SetPrefixOverride {
          prefix: b"hot/tenant/".to_vec(),
          target_shard: shard_b,
          entry: OwnerOverride {
            owner: NodeId(2),
            epoch: stale_ep,
            expire_ms: None,
            reason: OverrideReason::HotSplit,
          },
        }],
      })
      .unwrap();
    assert_eq!(
      view.match_prefix_override(b"hot/tenant/k", DeadlineMs(100)),
      Some((shard_a, NodeId(1), Epoch(5)))
    );
  }

  // Clear writes prefix tombstone at Epoch(5); stale cross-shard write must not resurrect it.
  let clear_ver = view.ver();
  view
    .clear_prefix_override(b"hot/tenant/".to_vec(), clear_ver)
    .unwrap();
  for stale_ep in [Epoch(4), Epoch(5)] {
    let cur_ver = view.ver();
    let err = view
      .set_prefix_override_at_ver(
        b"hot/tenant/".to_vec(),
        shard_b,
        OwnerOverride {
          owner: NodeId(2),
          epoch: stale_ep,
          expire_ms: None,
          reason: OverrideReason::HotSplit,
        },
        cur_ver,
      )
      .unwrap_err();
    assert_eq!(
      err,
      TopoErr::StaleEpoch {
        current: Epoch(5),
        incoming: stale_ep,
      }
    );
    assert_eq!(view.ver(), cur_ver);

    view
      .apply_ordered(TopoDelta {
        ver: TopoVer(cur_ver.0 + 1),
        op_li: vec![TopoOp::SetPrefixOverride {
          prefix: b"hot/tenant/".to_vec(),
          target_shard: shard_b,
          entry: OwnerOverride {
            owner: NodeId(2),
            epoch: stale_ep,
            expire_ms: None,
            reason: OverrideReason::HotSplit,
          },
        }],
      })
      .unwrap();
    assert_eq!(
      view.match_prefix_override(b"hot/tenant/k", DeadlineMs(100)),
      None
    );
  }

  // Strictly advancing epoch on shard_b succeeds.
  let ok_ver = view.ver();
  view
    .set_prefix_override_at_ver(
      b"hot/tenant/".to_vec(),
      shard_b,
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(6),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
      ok_ver,
    )
    .unwrap();
  assert_eq!(
    view.match_prefix_override(b"hot/tenant/k", DeadlineMs(100)),
    Some((shard_b, NodeId(2), Epoch(6)))
  );
}

#[test]
fn r2l4_06_delta_upsert_member_rejects_invalid_invariants_atomically() {
  let mut view = TopoView::default();
  add_active_data(&mut view, NodeId(1), 1);
  let snap_before = view.snapshot();
  let ver_before = view.ver();

  // Preceding SetShardOverride in same delta must roll back when UpsertMember fails invariants.
  let bad_delta = TopoDelta {
    ver: TopoVer(ver_before.0 + 1),
    op_li: vec![
      TopoOp::SetShardOverride {
        shard: ShardId(42),
        entry: OwnerOverride {
          owner: NodeId(1),
          epoch: Epoch(7),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
      },
      TopoOp::UpsertMember {
        id: NodeId(9),
        incarnation: 1,
        locality: Locality::default(),
        endpoint_li: ep(NodeId(9)),
        state: MemberState::Active,
        roles: NodeRoleMask::EMPTY,
        ready_roles: NodeRoleMask::DATA,
        last_seen_ms: DeadlineMs(50),
      },
    ],
  };

  let err = view.apply_ordered(bad_delta).unwrap_err();
  assert!(matches!(err, TopoErr::InvalidRole(_)));
  assert_eq!(view.ver(), ver_before);
  assert_eq!(view.snapshot(), snap_before);
  assert_eq!(view.match_shard_override(ShardId(42), DeadlineMs(50)), None);
  assert!(view.member(NodeId(9)).is_none());
}

#[test]
fn r2l4_06_shard_hint_capacity_is_bounded() {
  let mut view = TopoView::default();
  for i in 0..MAX_SHARD_HINTS {
    assert!(view.apply_override_hint(
      ShardId(i as u64),
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(1),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
    ));
  }
  assert_eq!(view.shard_hint_len(), MAX_SHARD_HINTS);

  // At capacity, a same-epoch new shard hint must not grow unboundedly.
  assert!(!view.apply_override_hint(
    ShardId(MAX_SHARD_HINTS as u64 + 1),
    OwnerOverride {
      owner: NodeId(1),
      epoch: Epoch(1),
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
  ));
  assert_eq!(view.shard_hint_len(), MAX_SHARD_HINTS);

  // A strictly higher-epoch failover hint replaces the lowest-epoch entry and stays bounded.
  assert!(view.apply_override_hint(
    ShardId(MAX_SHARD_HINTS as u64 + 2),
    OwnerOverride {
      owner: NodeId(2),
      epoch: Epoch(5),
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
  ));
  assert_eq!(view.shard_hint_len(), MAX_SHARD_HINTS);
  assert_eq!(
    view.match_shard_hint(ShardId(MAX_SHARD_HINTS as u64 + 2), DeadlineMs(10)),
    Some((NodeId(2), Epoch(5)))
  );
  // Lowest shard id at Epoch(1) (ShardId(0)) was deterministically evicted.
  assert_eq!(view.match_shard_hint(ShardId(0), DeadlineMs(10)), None);
}

#[test]
fn df1_44_legacy_wire_decode_and_reinstall_preserves_known_fields() {
  #[derive(Encode)]
  struct Loc0(u16, u16, u16);
  #[derive(Encode)]
  struct Mem0(u64, u64, Loc0, Vec<WireEndpoint>, u8, u16);
  #[derive(Encode)]
  struct Mem1(u64, u64, Loc0, Vec<WireEndpoint>, u8, u16, u16);
  #[derive(Encode)]
  struct SnapM(Mem1, u64);
  #[derive(Encode)]
  struct Ov0(u64, u64);
  #[derive(Encode)]
  struct ShardOv(u64, Ov0, u64);
  #[derive(Encode)]
  struct Snap0(u64, u64);
  #[derive(Encode)]
  struct Snap1(u64, u64, Option<NodeRingSnapshot>, Vec<SnapM>, Vec<ShardOv>);
  #[derive(Encode)]
  struct DeltaMin(u64);
  #[derive(Encode)]
  enum Op0 {
    UpsertMember(Mem0),
    SetShardOverride(u64, Ov0),
  }
  #[derive(Encode)]
  struct Delta0(u64, Vec<Op0>);

  let dec_snap = |b: &[u8]| TopoSnapshot::from_wire(decode(b).unwrap()).unwrap();
  let apply_wire = |v: &mut TopoView, b: &[u8]| {
    let d = TopoDelta::from_wire(decode(b).unwrap()).unwrap();
    assert!(matches!(
      v.apply_ordered(d).unwrap(),
      ApplyOutcome::Applied(_)
    ));
  };
  let ep_li = |id| to_wire_endpoint_li(&ep(id));

  let (n1, n2) = (NodeId(1), NodeId(2));
  let (s5, s10, s20) = (ShardId(5), ShardId(10), ShardId(20));
  let (t, roles, r) = (DeadlineMs(10), NodeRoleMask::DATA, NodeRoleMask::DATA.raw());
  let ov = |e, exp, rsn| OwnerOverride {
    owner: n1,
    epoch: Epoch(e),
    expire_ms: exp,
    reason: rsn,
  };
  let loc1 = Locality::new(RegionId(7), DcId(2), RackId(9), Jurisdiction::Global);
  let mut origin = TopoView::default();
  origin
    .join_member_in_locality(n1, 4, (loc1, ep(n1)), roles, t)
    .unwrap();
  origin
    .activate_member(n1, 4, roles, DeadlineMs(11))
    .unwrap();
  let exp = Some(DeadlineMs(5000));
  let hot = OverrideReason::HotSplit;
  origin
    .set_shard_override_at_ver(s5, ov(3, exp, hot), TopoVer(2))
    .unwrap();
  origin.clear_shard_override(s5, TopoVer(3)).unwrap();
  assert_eq!(origin.compact_tombstones(TopoVer(4)), 1);
  origin
    .set_shard_override_at_ver(s10, ov(9, exp, hot), TopoVer(4))
    .unwrap();
  let full_snap = origin.snapshot();
  let wf = full_snap.to_wire();

  // 1. Minimal legacy WireTopoSnapshot omitting optional `ring` and all trailing list fields.
  let min_snap = dec_snap(&encode(&Snap0(11, 4)));
  assert_eq!(min_snap.ver, TopoVer(11));
  assert_eq!(min_snap.tombstone_gc_ver, TopoVer(4));
  assert_eq!(min_snap.ring, None);
  let mut min_view = TopoView::default();
  assert!(min_view.install_snapshot(&min_snap).unwrap());
  assert_eq!(min_view.ver(), TopoVer(11));
  assert_eq!(min_view.tombstone_gc_ver(), TopoVer(4));

  // 2. Legacy WireTopoSnapshot missing trailing #[icode(default)] and optional fields.
  let m_prev = Mem1(1, 4, Loc0(7, 2, 9), ep_li(n1), 1, r, r);
  let prev_snap = dec_snap(&encode(&Snap1(
    wf.ver,
    wf.tombstone_gc_ver,
    wf.ring,
    vec![SnapM(m_prev, 2)],
    vec![ShardOv(10, Ov0(1, 9), 5)],
  )));
  let mut exp_m1 = origin.member(n1).unwrap().clone();
  exp_m1.last_seen_ms = DeadlineMs(0);
  assert_eq!(
    prev_snap.shard_override_li,
    vec![(s10, ov(9, None, OverrideReason::Failover), TopoVer(5))]
  );
  assert_eq!(prev_snap.member_li, vec![exp_m1.clone()]);
  let mut prev_view = TopoView::default();
  assert!(prev_view.install_snapshot(&prev_snap).unwrap());
  assert_eq!(prev_view.ver(), TopoVer(5));
  assert_eq!(prev_view.tombstone_gc_ver(), TopoVer(4));
  assert_eq!(prev_view.member(n1), Some(&exp_m1));
  assert_eq!(prev_view.match_shard_override(s10, t), Some((n1, Epoch(9))));
  assert_eq!(prev_view.shard_max_epoch(s10), Some(Epoch(9)));

  // 3. Reinstall full snapshot (preserving compacted shard_max_epoch) + legacy WireTopoDelta.
  let mut view = TopoView::default();
  let round_snap = TopoSnapshot::decode(&full_snap.encode()).unwrap();
  assert!(view.install_snapshot(&round_snap).unwrap());
  apply_wire(&mut view, &encode(&DeltaMin(6)));
  assert_eq!(view.ver(), TopoVer(6));
  assert_eq!(view.tombstone_gc_ver(), TopoVer(4));
  assert_eq!(view.shard_max_epoch(s5), Some(Epoch(3)));

  let op_m2 = Op0::UpsertMember(Mem0(2, 3, Loc0(3, 4, 5), ep_li(n2), 0, r));
  apply_wire(
    &mut view,
    &encode(&Delta0(
      7,
      vec![op_m2, Op0::SetShardOverride(20, Ov0(2, 12))],
    )),
  );
  assert_eq!(view.ver(), TopoVer(7));
  assert_eq!(view.tombstone_gc_ver(), TopoVer(4));
  assert_eq!(view.member(n1), origin.member(n1));
  let m2 = view.member(n2).unwrap();
  assert_eq!(m2.incarnation, 3);
  assert_eq!(m2.state, MemberState::Joining);
  assert_eq!(m2.roles, roles);
  assert_eq!(m2.ready_roles, NodeRoleMask::EMPTY);
  assert_eq!(m2.last_seen_ms, DeadlineMs(0));
  assert_eq!(m2.endpoint_li, ep(n2));
  let loc2 = Locality::new(RegionId(3), DcId(4), RackId(5), Jurisdiction::Global);
  assert_eq!(m2.locality, loc2);
  assert_eq!(view.match_shard_override(s10, t), Some((n1, Epoch(9))));
  assert_eq!(view.match_shard_override(s20, t), Some((n2, Epoch(12))));
  assert_eq!(view.shard_max_epoch(s5), Some(Epoch(3)));
  assert_eq!(view.shard_max_epoch(s10), Some(Epoch(9)));
  assert_eq!(view.shard_max_epoch(s20), Some(Epoch(12)));
}

#[test]
fn df1_44_truncated_and_corrupted_wire_rejected_as_codec_err() {
  fn bad<T>(res: TopoResult<T>) {
    assert!(matches!(res, Err(TopoErr::Codec(_))));
  }
  fn assert_rejects<T>(raw: &[u8], dec: fn(&[u8]) -> TopoResult<T>) {
    for cut in 0..raw.len() {
      bad(dec(&raw[..cut]));
    }
    let mut extra = raw.to_vec();
    extra.push(0x5a);
    let mut tail = raw.to_vec();
    *tail.last_mut().unwrap() ^= 0xff;
    for b in [&[][..], &[0xff; 8], &[1, 2, 3, 4], &extra, &tail] {
      bad(dec(b));
    }
  }

  let mut view = TopoView::default();
  add_active_data(&mut view, NodeId(1), 1);
  let v1 = view.ver();
  let ov = OwnerOverride {
    owner: NodeId(1),
    epoch: Epoch(6),
    expire_ms: Some(DeadlineMs(800)),
    reason: OverrideReason::Failover,
  };
  let delta = view.set_shard_override_at_ver(ShardId(11), ov, v1).unwrap();
  assert_rejects(&view.snapshot().encode(), TopoSnapshot::decode);
  assert_rejects(&delta.encode(), TopoDelta::decode);

  let mut bad_snap = view.snapshot().to_wire();
  bad_snap.member_li[0].member.state = 99;
  bad(TopoSnapshot::decode(&encode(&bad_snap)));

  let mut bad_delta = delta.to_wire();
  if let WireTopoOp::SetShardOverride { entry, .. } = &mut bad_delta.op_li[0] {
    entry.reason = 99;
  }
  bad(TopoDelta::decode(&encode(&bad_delta)));
}
