//! C03 verification: fixed counterexample `{2, 3} + 1`, contiguous replay, GC watermark, and snapshot integrity.

use anydb_cluster_topo::{
  ApplyOutcome, CatchUpOutcome, MemberState, OverrideReason, OwnerOverride, TopoErr, TopoSnapshot,
  TopoView,
};
use anydb_spi_obj::Epoch;
use memento_hash::{NodeId, NodeRing, ShardId};

#[test]
fn counterexample_2_3_plus_1_preserves_slots_and_ownership() {
  let mut origin = TopoView::default();
  origin
    .upsert_member(NodeId(2), "192.0.2.2:9000", MemberState::Active, 1)
    .unwrap();
  origin
    .upsert_member(NodeId(3), "192.0.2.3:9000", MemberState::Active, 2)
    .unwrap();
  let d_add_1 = origin
    .upsert_member(NodeId(1), "192.0.2.1:9000", MemberState::Active, 3)
    .unwrap();

  let inc_ring = origin.ring().unwrap();
  assert_eq!(
    inc_ring.slot_table(),
    vec![Some(NodeId(2)), Some(NodeId(3)), Some(NodeId(1))]
  );

  // Sorted rebuild from active set yields a different slot layout and key ownership.
  let rebuilt = NodeRing::new(&origin.active_member_li()).unwrap();
  assert_eq!(
    rebuilt.slot_table(),
    vec![Some(NodeId(1)), Some(NodeId(2)), Some(NodeId(3))]
  );
  assert_ne!(inc_ring.slot_table(), rebuilt.slot_table());
  let diff_cnt = (0..10_000u64)
    .filter(|&i| inc_ring.route_shard(ShardId(i)) != rebuilt.route_shard(ShardId(i)))
    .count();
  assert!(diff_cnt > 0);

  // Snapshot encode/decode + install preserves exact incremental slots and routing.
  let encoded = origin.snapshot().encode();
  let decoded = TopoSnapshot::decode(&encoded).unwrap();
  let mut restored = TopoView::default();
  assert!(restored.install_snapshot(&decoded, 10).unwrap());
  assert_eq!(restored.ring().unwrap().slot_table(), inc_ring.slot_table());
  for i in 0..10_000u64 {
    assert_eq!(
      restored.ring().unwrap().route_shard(ShardId(i)),
      inc_ring.route_shard(ShardId(i))
    );
  }

  // Replaying old add delta after snapshot is strictly rejected.
  assert_eq!(
    restored.apply_ordered(d_add_1, 20).unwrap(),
    ApplyOutcome::IgnoredStale
  );
}

#[test]
fn deletion_restart_tombstone_gc_watermark_and_no_resurrection() {
  let mut origin = TopoView::new(3);
  let mut all_deltas = Vec::new();
  all_deltas.push(
    origin
      .upsert_member(NodeId(2), "192.0.2.2:9000", MemberState::Active, 1)
      .unwrap(),
  );
  all_deltas.push(
    origin
      .upsert_member(NodeId(3), "192.0.2.3:9000", MemberState::Active, 2)
      .unwrap(),
  );
  all_deltas.push(
    origin
      .upsert_member(NodeId(1), "192.0.2.1:9000", MemberState::Active, 3)
      .unwrap(),
  );
  let old_shard_delta = origin
    .set_shard_override(ShardId(10), NodeId(2), Some(100), OverrideReason::Failover)
    .unwrap();
  all_deltas.push(old_shard_delta.clone());
  let old_prefix_delta = origin
    .set_prefix_override(
      b"hot/".to_vec(),
      NodeId(3),
      Some(100),
      OverrideReason::HotSplit,
    )
    .unwrap();
  all_deltas.push(old_prefix_delta.clone());
  all_deltas.push(origin.clear_shard_override(ShardId(10)).unwrap());
  let d_down_3 = origin
    .transition_member(NodeId(3), MemberState::Down, 50)
    .unwrap();
  all_deltas.push(d_down_3);
  let d_add_4 = origin
    .upsert_member(NodeId(4), "192.0.2.4:9000", MemberState::Active, 60)
    .unwrap();
  all_deltas.push(d_add_4.clone());

  // Expire prefix override and compact tombstones up to epoch 6.
  assert_eq!(origin.gc_expired(100), 1);
  let gc_snap_epoch = Epoch(6);
  let pruned = origin.compact_tombstones(gc_snap_epoch);
  assert!(pruned >= 1);
  assert_eq!(origin.tombstone_gc_epoch(), gc_snap_epoch);

  // Mid-flight restart: take snapshot at epoch 6-like boundary, then append trailing deltas.
  let snap = TopoSnapshot::decode(&origin.snapshot().encode()).unwrap();
  let d_tail = origin
    .set_shard_override(ShardId(99), NodeId(4), None, OverrideReason::HotSplit)
    .unwrap();

  let mut restarted = TopoView::new(3);
  // Buffer trailing delta before snapshot arrives.
  assert!(matches!(
    restarted.apply_ordered(d_tail.clone(), 120).unwrap(),
    ApplyOutcome::BufferedGap { .. }
  ));
  assert!(restarted.install_snapshot(&snap, 120).unwrap());
  // Trailing delta buffered ahead of snapshot is drained immediately upon install!
  assert_eq!(restarted.epoch(), origin.epoch());
  assert_eq!(restarted.tombstone_gc_epoch(), origin.tombstone_gc_epoch());
  assert_eq!(
    restarted.ring().unwrap().slot_table(),
    origin.ring().unwrap().slot_table()
  );
  assert_eq!(
    restarted.match_shard_override(ShardId(99), 120),
    Some((NodeId(4), d_tail.epoch))
  );

  // Old deltas at or below tombstone_gc_epoch cannot resurrect deleted/expired entries.
  for stale in [&old_shard_delta, &old_prefix_delta] {
    assert_eq!(
      restarted.apply_ordered(stale.clone(), 200).unwrap(),
      ApplyOutcome::IgnoredStale
    );
  }
  assert!(!restarted.apply_override_hint(
    ShardId(10),
    OwnerOverride {
      owner: NodeId(2),
      epoch: old_shard_delta.epoch,
      expire_ms: None,
      reason: OverrideReason::Failover,
    }
  ));
  assert_eq!(restarted.match_shard_override(ShardId(10), 200), None);
  assert_eq!(restarted.match_prefix_override(b"hot/k", 200), None);

  // Verify catch_up_from chooses snapshot fallback when far behind, then UpToDate.
  let mut lagging = TopoView::new(3);
  assert_eq!(
    lagging.catch_up_from(&origin, 200).unwrap(),
    CatchUpOutcome::InstalledSnapshot {
      epoch: origin.epoch()
    }
  );
  assert_eq!(
    lagging.catch_up_from(&origin, 200).unwrap(),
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
  for i in 0..50_000u64 {
    view.clear_shard_override(ShardId(i % 64)).unwrap();
  }
  assert_eq!(view.delta_log_len(), 1024);
  assert_eq!(view.epoch(), Epoch(50_000));
  assert!(view.deltas_since(Epoch(48_975)).is_none());
  let suffix = view.deltas_since(Epoch(49_990)).unwrap();
  assert_eq!(suffix.len(), 10);
  assert_eq!(suffix[0].epoch, Epoch(49_991));
  assert_eq!(suffix[9].epoch, Epoch(50_000));

  // Corrupt snapshots must be rejected atomically without mutating current state.
  let mut healthy = TopoView::default();
  healthy
    .upsert_member(NodeId(2), "192.0.2.2:9000", MemberState::Active, 1)
    .unwrap();
  healthy
    .upsert_member(NodeId(3), "192.0.2.3:9000", MemberState::Active, 2)
    .unwrap();
  let before = healthy.snapshot();

  let mut bad_gc = before.clone();
  bad_gc.epoch = Epoch(5);
  bad_gc.tombstone_gc_epoch = Epoch(6);
  assert!(matches!(
    healthy.install_snapshot(&bad_gc, 10),
    Err(TopoErr::InvalidSnapshot(_))
  ));
  assert_eq!(healthy.snapshot(), before);

  let mut missing_ring = before.clone();
  missing_ring.epoch = Epoch(5);
  missing_ring.ring = None;
  assert!(matches!(
    healthy.install_snapshot(&missing_ring, 10),
    Err(TopoErr::InvalidSnapshot(_))
  ));
  assert_eq!(healthy.snapshot(), before);

  let mut bad_chain = before.clone();
  bad_chain.epoch = Epoch(5);
  if let Some(ref mut r) = bad_chain.ring {
    r.engine.last_removed = 0;
  }
  assert!(matches!(
    healthy.install_snapshot(&bad_chain, 10),
    Err(TopoErr::Hash(_))
  ));
  assert_eq!(healthy.snapshot(), before);
}
