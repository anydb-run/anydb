//! C03 verification: fixed counterexample `{2, 3} + 1`, contiguous replay, GC watermark, and snapshot integrity.

use anydb_cluster_topo::{
  ApplyOutcome, CatchUpOutcome, NodeRoleMask, OverrideReason, OwnerOverride, TopoErr, TopoSnapshot,
  TopoView,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, TopoVer};
use memento_hash::NodeRing;

fn add_active_data(view: &mut TopoView, id: NodeId, ts: u64) {
  view
    .join_member(
      id,
      1,
      &format!("192.0.2.{}:9000", id.0),
      NodeRoleMask::DATA,
      DeadlineMs(ts),
    )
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
      "192.0.2.1:9000",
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
  assert_eq!(inc_slots, vec![Some(NodeId(2)), Some(NodeId(3)), Some(NodeId(1))]);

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
      restored.ring().unwrap().route_shard(memento_hash::ShardId(i)),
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
  for (id, ts) in [(NodeId(2), 1), (NodeId(3), 10), (NodeId(1), 20), (NodeId(4), 30), (NodeId(5), 40)] {
    all_deltas.push(
      origin
        .join_member(
          id,
          1,
          &format!("192.0.2.{}:9000", id.0),
          NodeRoleMask::DATA,
          DeadlineMs(ts),
        )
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
      .join_member(NodeId(6), 1, "192.0.2.6:9000", NodeRoleMask::DATA, DeadlineMs(60))
      .unwrap(),
  );
  all_deltas.push(
    origin
      .activate_member(NodeId(6), 1, NodeRoleMask::DATA, DeadlineMs(61))
      .unwrap(),
  );

  let old_shard_delta = origin
    .set_shard_override(
      ShardId(10),
      NodeId(2),
      Epoch(10),
      Some(DeadlineMs(100)),
      OverrideReason::Failover,
    )
    .unwrap();
  all_deltas.push(old_shard_delta.clone());
  let old_prefix_delta = origin
    .set_prefix_override(
      b"hot/".to_vec(),
      ShardId(11),
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(10),
        expire_ms: Some(DeadlineMs(100)),
        reason: OverrideReason::HotSplit,
      },
    )
    .unwrap();
  all_deltas.push(old_prefix_delta.clone());
  all_deltas.push(
    origin
      .clear_shard_override(ShardId(10), Epoch(10))
      .unwrap(),
  );

  // Expire prefix override and compact tombstones up to current ver.
  assert_eq!(origin.gc_expired(DeadlineMs(100)), 1);
  let gc_ver = TopoVer(origin.ver().0.saturating_sub(1));
  let pruned = origin.compact_tombstones(gc_ver);
  assert!(pruned >= 1);
  assert_eq!(origin.tombstone_gc_ver(), gc_ver);

  let snap = TopoSnapshot::decode(&origin.snapshot().encode()).unwrap();
  let d_tail = origin
    .set_shard_override(
      ShardId(99),
      NodeId(4),
      Epoch(20),
      None,
      OverrideReason::HotSplit,
    )
    .unwrap();

  let mut restarted = TopoView::new(3);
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
      .any(|(s, _, _)| *s == ShardId(55))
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
    view
      .set_shard_override(
        ShardId(i % 64),
        NodeId(1),
        Epoch(i / 64 + 1),
        None,
        OverrideReason::Failover,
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
