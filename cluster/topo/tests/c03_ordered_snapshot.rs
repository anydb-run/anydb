//! C03 verification: fixed counterexample `{2, 3} + 1`, contiguous replay, GC watermark, and snapshot integrity.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use anydb_cluster_topo::{
  ApplyOutcome, CatchUpOutcome, MAX_DELTA_BATCH_BYTES, MAX_PENDING_DELTA_BYTES, OverrideReason,
  OwnerOverride, TopoDelta, TopoErr, TopoOp, TopoSnapshot, TopoView,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{
  DeadlineMs, Epoch, NetClass, NodeEndpointSet, NodeId, PlaneMask, ShardId, TopoVer,
};
use memento_hash::NodeRing;

fn ep(id: NodeId) -> NodeEndpointSet {
  let oct = u8::try_from(id.0).unwrap_or(1);
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, oct)), 9000);
  NodeEndpointSet::from_addr(addr, NetClass::Private, PlaneMask::ALL).unwrap()
}

fn add_active_data(view: &mut TopoView, id: NodeId, ts: u64) {
  view
    .join_member(id, 1, ep(id), NodeRoleMask::DATA, DeadlineMs(ts))
    .unwrap();
  view
    .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(ts + 1))
    .unwrap();
}

#[test]
fn counterexample_2_3_plus_1_preserves_slots_and_ownership() {
  let mut origin = TopoView::default();
  add_active_data(&mut origin, NodeId(2), 1);
  add_active_data(&mut origin, NodeId(3), 10);
  origin
    .join_member(
      NodeId(1),
      1,
      ep(NodeId(1)),
      NodeRoleMask::DATA,
      DeadlineMs(20),
    )
    .unwrap();
  let d_add_1 = origin
    .activate_member(NodeId(1), 1, NodeRoleMask::DATA, DeadlineMs(21))
    .unwrap();

  let inc_ring = origin.ring().unwrap();
  let inc_slots: Vec<Option<NodeId>> = inc_ring
    .slot_table()
    .into_iter()
    .map(|opt| opt.map(|n| NodeId(n.0)))
    .collect();
  assert_eq!(
    inc_slots,
    vec![Some(NodeId(2)), Some(NodeId(3)), Some(NodeId(1))]
  );

  let ring_ids: Vec<memento_hash::NodeId> = origin
    .active_data_member_li()
    .into_iter()
    .map(|n| memento_hash::NodeId(n.0))
    .collect();
  let rebuilt = NodeRing::new(&ring_ids).unwrap();
  assert_ne!(inc_ring.slot_table(), rebuilt.slot_table());

  // Snapshot encode/decode + install preserves exact incremental slots and routing.
  let encoded = origin.snapshot().encode();
  let decoded = TopoSnapshot::decode(&encoded).unwrap();
  let mut restored = TopoView::default();
  assert!(restored.install_snapshot(&decoded).unwrap());
  assert_eq!(restored.ring().unwrap().slot_table(), inc_ring.slot_table());
  for i in 0..10_000u64 {
    assert_eq!(
      restored
        .ring()
        .unwrap()
        .route_shard(memento_hash::ShardId(i)),
      inc_ring.route_shard(memento_hash::ShardId(i))
    );
  }

  // Replaying old add delta after snapshot is strictly rejected.
  assert_eq!(
    restored.apply_ordered(d_add_1).unwrap(),
    ApplyOutcome::IgnoredStale
  );
}

#[test]
fn deletion_restart_tombstone_gc_watermark_and_no_resurrection() {
  let mut origin = TopoView::new(3);
  let mut all_deltas = Vec::new();
  for (id, ts) in [
    (NodeId(2), 1),
    (NodeId(3), 10),
    (NodeId(1), 20),
    (NodeId(4), 30),
    (NodeId(5), 40),
  ] {
    all_deltas.push(
      origin
        .join_member(id, 1, ep(id), NodeRoleMask::DATA, DeadlineMs(ts))
        .unwrap(),
    );
    all_deltas.push(
      origin
        .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(ts + 1))
        .unwrap(),
    );
  }
  all_deltas.push(origin.mark_down(NodeId(3), 1, DeadlineMs(50)).unwrap());
  all_deltas.push(
    origin
      .join_member(
        NodeId(6),
        1,
        ep(NodeId(6)),
        NodeRoleMask::DATA,
        DeadlineMs(60),
      )
      .unwrap(),
  );
  all_deltas.push(
    origin
      .activate_member(NodeId(6), 1, NodeRoleMask::DATA, DeadlineMs(61))
      .unwrap(),
  );

  let v = origin.ver();
  let old_shard_delta = origin
    .set_shard_override_at_ver(
      ShardId(10),
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(10),
        expire_ms: Some(DeadlineMs(100)),
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  all_deltas.push(old_shard_delta.clone());
  let v = origin.ver();
  let old_prefix_delta = origin
    .set_prefix_override_at_ver(
      b"hot/".to_vec(),
      ShardId(11),
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(10),
        expire_ms: Some(DeadlineMs(100)),
        reason: OverrideReason::HotSplit,
      },
      v,
    )
    .unwrap();
  all_deltas.push(old_prefix_delta.clone());
  let pre_clear_ver = origin.ver();
  all_deltas.push(
    origin
      .clear_shard_override(ShardId(10), pre_clear_ver)
      .unwrap(),
  );

  // Expire prefix override and compact tombstones up to current ver.
  assert_eq!(origin.gc_expired(DeadlineMs(100)), 1);
  let gc_ver = origin.ver();
  let pruned = origin.compact_tombstones(gc_ver);
  assert!(pruned >= 2);
  assert_eq!(origin.tombstone_gc_ver(), gc_ver);

  let snap = TopoSnapshot::decode(&origin.snapshot().encode()).unwrap();
  let v = origin.ver();
  let d_tail = origin
    .set_shard_override_at_ver(
      ShardId(99),
      OwnerOverride {
        owner: NodeId(4),
        epoch: Epoch(20),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
      v,
    )
    .unwrap();

  let mut restarted = TopoView::new(3);
  restarted
    .apply_ordered_batch(all_deltas[..14].iter().cloned())
    .unwrap();
  assert!(matches!(
    restarted.apply_ordered(d_tail.clone()).unwrap(),
    ApplyOutcome::BufferedGap { .. }
  ));
  assert!(restarted.install_snapshot(&snap).unwrap());
  assert_eq!(restarted.ver(), origin.ver());
  assert_eq!(restarted.tombstone_gc_ver(), origin.tombstone_gc_ver());
  assert_eq!(
    restarted.ring().unwrap().slot_table(),
    origin.ring().unwrap().slot_table()
  );
  assert_eq!(
    restarted.match_shard_override(ShardId(99), DeadlineMs(120)),
    Some((NodeId(4), Epoch(20)))
  );

  // Old deltas at or below tombstone_gc_ver cannot resurrect deleted/expired entries.
  for stale in [&old_shard_delta, &old_prefix_delta] {
    assert_eq!(
      restarted.apply_ordered(stale.clone()).unwrap(),
      ApplyOutcome::IgnoredStale
    );
  }
  assert_eq!(
    restarted.match_shard_override(ShardId(10), DeadlineMs(50)),
    None
  );
  assert_eq!(
    restarted.match_prefix_override(b"hot/k", DeadlineMs(50)),
    None
  );

  // Delayed authoritative set/clear carrying pre-GC TopoVer must fail with StaleVer and 0 resurrections.
  let ver_before_delayed = restarted.ver();
  assert!(matches!(
    restarted.set_shard_override_at_ver(
      ShardId(10),
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(15),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      pre_clear_ver,
    ),
    Err(TopoErr::StaleVer { .. })
  ));
  assert!(matches!(
    restarted.set_prefix_override_at_ver(
      b"hot/".to_vec(),
      ShardId(11),
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(15),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
      pre_clear_ver,
    ),
    Err(TopoErr::StaleVer { .. })
  ));
  assert_eq!(restarted.ver(), ver_before_delayed);
  assert_eq!(
    restarted.match_shard_override(ShardId(10), DeadlineMs(50)),
    None
  );
  assert_eq!(
    restarted.match_prefix_override(b"hot/k", DeadlineMs(50)),
    None
  );
  // Ephemeral hint cannot resurrect cleared shard at stale epoch (and never enters snapshot).
  assert!(!restarted.apply_override_hint(
    ShardId(10),
    OwnerOverride {
      owner: NodeId(2),
      epoch: Epoch(10),
      expire_ms: None,
      reason: OverrideReason::Failover,
    }
  ));
  // Higher-epoch hint is kept in ephemeral cache ONLY and excluded from snapshot.
  assert!(restarted.apply_override_hint(
    ShardId(55),
    OwnerOverride {
      owner: NodeId(4),
      epoch: Epoch(99),
      expire_ms: None,
      reason: OverrideReason::Failover,
    }
  ));
  assert!(
    !restarted
      .snapshot()
      .shard_override_li
      .iter()
      .any(|(s, ..)| *s == ShardId(55))
  );

  // catch_up_from chooses snapshot fallback when far behind, then UpToDate.
  let mut lagging = TopoView::new(3);
  assert_eq!(
    lagging.catch_up_from(&origin).unwrap(),
    CatchUpOutcome::InstalledSnapshot { ver: origin.ver() }
  );
  assert_eq!(
    lagging.catch_up_from(&origin).unwrap(),
    CatchUpOutcome::UpToDate
  );
  assert_eq!(
    lagging.ring().unwrap().snapshot(),
    origin.ring().unwrap().snapshot()
  );
}

#[test]
fn vecdeque_append_wraparound_and_corrupt_snapshot_rejection() {
  let mut view = TopoView::new(1024);
  for i in 0..5_000u64 {
    let v = view.ver();
    view
      .set_shard_override_at_ver(
        ShardId(i % 64),
        OwnerOverride {
          owner: NodeId(1),
          epoch: Epoch(i / 64 + 1),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        v,
      )
      .unwrap();
  }
  assert_eq!(view.delta_log_len(), 1024);
  assert_eq!(view.ver(), TopoVer(5_000));
  assert!(view.deltas_since(TopoVer(3_975)).is_none());
  let suffix = view.deltas_since(TopoVer(4_990)).unwrap();
  assert_eq!(suffix.len(), 10);
  assert_eq!(suffix[0].ver, TopoVer(4_991));
  assert_eq!(suffix[9].ver, TopoVer(5_000));

  // Corrupt snapshots must be rejected atomically without mutating current state.
  let mut healthy = TopoView::default();
  add_active_data(&mut healthy, NodeId(2), 1);
  add_active_data(&mut healthy, NodeId(3), 10);
  let before = healthy.snapshot();

  let mut bad_gc = before.clone();
  bad_gc.ver = TopoVer(5);
  bad_gc.tombstone_gc_ver = TopoVer(6);
  assert!(matches!(
    healthy.install_snapshot(&bad_gc),
    Err(TopoErr::InvalidSnapshot(_))
  ));
  assert_eq!(healthy.snapshot(), before);

  let mut missing_ring = before.clone();
  missing_ring.ver = TopoVer(5);
  missing_ring.ring = None;
  assert!(matches!(
    healthy.install_snapshot(&missing_ring),
    Err(TopoErr::InvalidSnapshot(_))
  ));
  assert_eq!(healthy.snapshot(), before);

  let mut bad_chain = before.clone();
  bad_chain.ver = TopoVer(5);
  if let Some(ref mut r) = bad_chain.ring {
    r.engine.last_removed = 0;
  }
  assert!(matches!(
    healthy.install_snapshot(&bad_chain),
    Err(TopoErr::Hash(_))
  ));
  assert_eq!(healthy.snapshot(), before);
}

#[test]
fn if54_bounded_pending_deltas_and_need_catch_up() {
  // Build origin stream 1..=10001 with active DATA members and overrides.
  let mut origin = TopoView::new(8);
  let mut deltas = Vec::with_capacity(10_001);
  for id in [NodeId(1), NodeId(2), NodeId(3)] {
    deltas.push(
      origin
        .join_member(id, 1, ep(id), NodeRoleMask::DATA, DeadlineMs(id.0))
        .unwrap(),
    );
    deltas.push(
      origin
        .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))
        .unwrap(),
    );
  }
  for v in 7..=10_001_u64 {
    let cur_ver = origin.ver();
    deltas.push(
      origin
        .set_shard_override_at_ver(
          ShardId(v % 64),
          OwnerOverride {
            owner: NodeId((v % 3) + 1),
            epoch: Epoch(v),
            expire_ms: None,
            reason: OverrideReason::Failover,
          },
          cur_ver,
        )
        .unwrap(),
    );
  }
  assert_eq!(deltas.len(), 10_001);
  assert_eq!(origin.ver(), TopoVer(10_001));

  // Window = 8, withhold v1, inject v2..=v10001.
  let mut receiver = TopoView::new(8);
  let mut peak_pending = 0_usize;
  let mut need_catch_up_cnt = 0_usize;
  for delta in deltas.iter().skip(1) {
    match receiver.apply_ordered(delta.clone()) {
      Ok(ApplyOutcome::BufferedGap { .. }) => {}
      Err(TopoErr::NeedCatchUp {
        current,
        incoming,
        window,
      }) => {
        assert_eq!(current, TopoVer(0));
        assert_eq!(incoming, delta.ver);
        assert_eq!(window, 8);
        need_catch_up_cnt += 1;
      }
      other => panic!("unexpected apply_ordered outcome: {other:?}"),
    }
    peak_pending = peak_pending.max(receiver.pending_delta_len());
    assert!(
      receiver.pending_delta_len() <= 8,
      "pending_deltas exceeded window 8: {}",
      receiver.pending_delta_len()
    );
    assert_eq!(
      receiver.ver(),
      TopoVer(0),
      "ver must never jump over missing v1"
    );
  }
  assert!(peak_pending <= 8);
  assert!(need_catch_up_cnt > 9_900);

  // Batch entry must not swallow NeedCatchUp.
  let mut batch_receiver = TopoView::new(8);
  let batch_err = batch_receiver
    .apply_ordered_batch(deltas[1..20].iter().cloned())
    .unwrap_err();
  assert!(matches!(batch_err, TopoErr::NeedCatchUp { window: 8, .. }));

  // Oversized delta batch must be rejected at input boundary.
  let oversized = TopoDelta {
    ver: TopoVer(1),
    op_li: vec![TopoOp::SetPrefixOverride {
      prefix: vec![b'x'; MAX_DELTA_BATCH_BYTES],
      target_shard: ShardId(1),
      entry: OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(1),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
    }],
  };
  assert!(matches!(
    batch_receiver.apply_ordered(oversized),
    Err(TopoErr::BatchTooLarge { .. })
  ));

  // Installing authoritative snapshot restores full routing parity with origin.
  let snap = TopoSnapshot::decode(&origin.snapshot().encode()).unwrap();
  assert!(receiver.install_snapshot(&snap).unwrap());
  assert_eq!(receiver.ver(), origin.ver());
  assert_eq!(receiver.pending_delta_len(), 0);
  let origin_ring = origin.ring().unwrap();
  let recv_ring = receiver.ring().unwrap();
  for shard_id in 0..256_u64 {
    assert_eq!(
      recv_ring.route_shard(memento_hash::ShardId(shard_id)),
      origin_ring.route_shard(memento_hash::ShardId(shard_id))
    );
    assert_eq!(
      receiver.match_shard_override(ShardId(shard_id), DeadlineMs(100)),
      origin.match_shard_override(ShardId(shard_id), DeadlineMs(100))
    );
  }

  // Within window: arrival order 2, 3, 1 applies 1, 2, 3 exactly once in order.
  let mut in_window = TopoView::new(8);
  assert!(matches!(
    in_window.apply_ordered(deltas[1].clone()).unwrap(),
    ApplyOutcome::BufferedGap { .. }
  ));
  assert!(matches!(
    in_window.apply_ordered(deltas[2].clone()).unwrap(),
    ApplyOutcome::BufferedGap { .. }
  ));
  assert_eq!(in_window.pending_delta_len(), 2);
  let applied = match in_window.apply_ordered(deltas[0].clone()).unwrap() {
    ApplyOutcome::Applied(li) => li,
    other => panic!("expected Applied, got {other:?}"),
  };
  let applied_vers: Vec<TopoVer> = applied.into_iter().map(|d| d.ver).collect();
  assert_eq!(applied_vers, vec![TopoVer(1), TopoVer(2), TopoVer(3)]);
  assert_eq!(in_window.ver(), TopoVer(3));
  assert_eq!(in_window.pending_delta_len(), 0);
}

#[test]
fn if07_snapshot_preserves_shard_max_epoch_across_prefix_move_and_tombstone_gc() {
  let shard_a = ShardId(10);
  let shard_b = ShardId(20);

  // 1. Prefix moves from shard A (Epoch 9) to shard B (Epoch 2), then snapshot is installed.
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
        epoch: Epoch(2),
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
