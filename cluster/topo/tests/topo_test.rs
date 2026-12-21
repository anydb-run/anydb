use core::mem::size_of;

use anydb_cluster_hash::{NodeId, ShardId};
use anydb_cluster_topo::{
  MemberState, OverrideReason, OwnerOverride, TopoErr, TopoView,
};
use anydb_obj_api::Epoch;

#[test]
fn error_size_within_limit() {
  assert!(size_of::<TopoErr>() <= 96);
}

#[test]
fn member_lifecycle_transitions() {
  let mut view = TopoView::default();
  assert_eq!(
    view.upsert_member(NodeId(1), "", MemberState::Joining, 1).unwrap_err(),
    TopoErr::EmptyAddr
  );

  view.upsert_member(NodeId(1), "192.0.2.1:9000", MemberState::Joining, 10).unwrap();
  // Disallowed direct transition Joining -> Draining.
  let err = view.transition_member(NodeId(1), MemberState::Draining, 20).unwrap_err();
  assert_eq!(
    err,
    TopoErr::InvalidTransition {
      from: MemberState::Joining,
      to: MemberState::Draining,
    }
  );

  view.transition_member(NodeId(1), MemberState::Active, 30).unwrap();
  assert_eq!(view.active_member_li(), vec![NodeId(1)]);

  view.transition_member(NodeId(1), MemberState::Draining, 40).unwrap();
  assert!(view.active_member_li().is_empty());

  view.transition_member(NodeId(1), MemberState::Down, 50).unwrap();
  view.transition_member(NodeId(1), MemberState::Joining, 60).unwrap();
  view.transition_member(NodeId(1), MemberState::Active, 70).unwrap();
  assert_eq!(view.active_member_li(), vec![NodeId(1)]);
}

#[test]
fn stale_epoch_override_rejected() {
  let mut view = TopoView::default();
  view
    .set_shard_override_at_epoch(
      ShardId(7),
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(10),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
    )
    .unwrap();

  let err = view
    .set_shard_override_at_epoch(
      ShardId(7),
      OwnerOverride {
        owner: NodeId(3),
        epoch: Epoch(10),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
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
    view.match_shard_override(ShardId(7), 100),
    Some((NodeId(2), Epoch(10)))
  );
}

#[test]
fn out_of_order_and_duplicate_delta_convergence() {
  let mut origin = TopoView::default();
  let d1 = origin
    .upsert_member(NodeId(1), "192.0.2.1:9000", MemberState::Active, 1)
    .unwrap();
  let d2 = origin
    .set_shard_override(ShardId(1), NodeId(2), Some(1_000), OverrideReason::Failover)
    .unwrap();
  let d3 = origin.clear_shard_override(ShardId(1)).unwrap();
  let d4 = origin
    .set_prefix_override(b"hot/".to_vec(), NodeId(3), None, OverrideReason::HotSplit)
    .unwrap();

  let mut ordered = TopoView::default();
  for d in [&d1, &d2, &d3, &d4] {
    assert!(ordered.merge_delta(d, 100));
  }

  let mut scrambled = TopoView::default();
  // d3 carries a higher tombstone epoch for ShardId(1), so late d2 must be ignored.
  assert!(scrambled.merge_delta(&d4, 100));
  assert!(scrambled.merge_delta(&d3, 100));
  assert!(scrambled.merge_delta(&d1, 100));
  assert!(!scrambled.merge_delta(&d2, 100));
  // Re-applying duplicates must be a no-op.
  assert!(!scrambled.merge_delta(&d2, 100));
  assert!(!scrambled.merge_delta(&d3, 100));

  assert_eq!(ordered.epoch(), scrambled.epoch());
  assert_eq!(ordered.active_member_li(), scrambled.active_member_li());
  assert_eq!(ordered.match_shard_override(ShardId(1), 500), None);
  assert_eq!(scrambled.match_shard_override(ShardId(1), 500), None);
  assert_eq!(
    ordered.match_prefix_override(b"hot/tenant/1", 500),
    scrambled.match_prefix_override(b"hot/tenant/1", 500)
  );
}

#[test]
fn longest_prefix_match_and_expiry_gc() {
  let mut view = TopoView::default();
  view
    .set_prefix_override(b"t:".to_vec(), NodeId(1), None, OverrideReason::HotSplit)
    .unwrap();
  view
    .set_prefix_override(b"t:vip:".to_vec(), NodeId(2), Some(500), OverrideReason::HotSplit)
    .unwrap();
  view
    .set_shard_override(ShardId(3), NodeId(4), Some(400), OverrideReason::Failover)
    .unwrap();

  // Longer prefix wins before expiry.
  assert_eq!(
    view.match_prefix_override(b"t:vip:99", 200).map(|(n, _)| n),
    Some(NodeId(2))
  );
  // After expiry of longer prefix, shorter prefix takes over.
  assert_eq!(
    view.match_prefix_override(b"t:vip:99", 500).map(|(n, _)| n),
    Some(NodeId(1))
  );
  assert_eq!(view.gc_expired(500), 2);
  assert_eq!(view.match_shard_override(ShardId(3), 500), None);
}

#[test]
fn deltas_since_and_snapshot_fallback() {
  let mut view = TopoView::new(2);
  let _d1 = view.upsert_member(NodeId(1), "192.0.2.1:9000", MemberState::Active, 1).unwrap();
  let _d2 = view.upsert_member(NodeId(2), "192.0.2.2:9000", MemberState::Active, 2).unwrap();
  let _d3 = view.upsert_member(NodeId(3), "192.0.2.3:9000", MemberState::Active, 3).unwrap();

  // Oldest retained delta is epoch 2, so since=0 requires snapshot fallback.
  assert!(view.deltas_since(Epoch(0)).is_none());
  let inc = view.deltas_since(Epoch(1)).unwrap();
  assert_eq!(inc.len(), 2);

  let mut clone = TopoView::default();
  clone.merge_delta(&view.snapshot_delta(), 10);
  assert_eq!(clone.active_member_li(), vec![NodeId(1), NodeId(2), NodeId(3)]);
  assert_eq!(clone.epoch(), Epoch(3));
}
