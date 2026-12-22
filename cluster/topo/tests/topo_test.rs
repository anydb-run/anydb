use core::mem::size_of;

use anydb_cluster_topo::{MemberState, OverrideReason, OwnerOverride, TopoErr, TopoView};
use anydb_spi_obj::Epoch;
use memento_hash::{NodeId, ShardId};

#[test]
fn error_size_within_limit() {
  assert!(size_of::<TopoErr>() <= 96);
}

#[test]
fn member_lifecycle_transitions() {
  let mut view = TopoView::default();
  assert_eq!(
    view
      .upsert_member(NodeId(1), "", MemberState::Joining, 1)
      .unwrap_err(),
    TopoErr::EmptyAddr
  );

  view
    .upsert_member(NodeId(1), "192.0.2.1:9000", MemberState::Joining, 10)
    .unwrap();
  // Disallowed direct transition Joining -> Draining.
  let err = view
    .transition_member(NodeId(1), MemberState::Draining, 20)
    .unwrap_err();
  assert_eq!(
    err,
    TopoErr::InvalidTransition {
      from: MemberState::Joining,
      to: MemberState::Draining,
    }
  );

  view
    .transition_member(NodeId(1), MemberState::Active, 30)
    .unwrap();
  assert_eq!(view.active_member_li(), vec![NodeId(1)]);

  view
    .transition_member(NodeId(1), MemberState::Draining, 40)
    .unwrap();
  assert!(view.active_member_li().is_empty());

  view
    .transition_member(NodeId(1), MemberState::Down, 50)
    .unwrap();
  view
    .transition_member(NodeId(1), MemberState::Joining, 60)
    .unwrap();
  view
    .transition_member(NodeId(1), MemberState::Active, 70)
    .unwrap();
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
  // Future deltas are buffered until missing epochs arrive; epoch never skips gaps.
  assert!(!scrambled.merge_delta(&d4, 100));
  assert_eq!(scrambled.epoch(), Epoch(0));
  assert!(!scrambled.merge_delta(&d3, 100));
  assert_eq!(scrambled.epoch(), Epoch(0));
  assert!(scrambled.merge_delta(&d1, 100));
  assert_eq!(scrambled.epoch(), Epoch(1));
  assert!(scrambled.merge_delta(&d2, 100));
  assert_eq!(scrambled.epoch(), Epoch(4));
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
    .set_prefix_override(
      b"t:vip:".to_vec(),
      NodeId(2),
      Some(500),
      OverrideReason::HotSplit,
    )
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
  let _d1 = view
    .upsert_member(NodeId(1), "192.0.2.1:9000", MemberState::Active, 1)
    .unwrap();
  let _d2 = view
    .upsert_member(NodeId(2), "192.0.2.2:9000", MemberState::Active, 2)
    .unwrap();
  let _d3 = view
    .upsert_member(NodeId(3), "192.0.2.3:9000", MemberState::Active, 3)
    .unwrap();

  // Oldest retained delta is epoch 2, so since=0 requires snapshot fallback.
  assert!(view.deltas_since(Epoch(0)).is_none());
  let inc = view.deltas_since(Epoch(1)).unwrap();
  assert_eq!(inc.len(), 2);

  let mut clone = TopoView::default();
  let snap = view.snapshot();
  assert!(clone.install_snapshot(&snap, 10).unwrap());
  assert_eq!(
    clone.active_member_li(),
    vec![NodeId(1), NodeId(2), NodeId(3)]
  );
  assert_eq!(clone.epoch(), Epoch(3));
}

#[test]
fn prefix_index_tracks_delta_clone_clear_and_gc() {
  let mut view = TopoView::default();
  let key = b"\xff\0x";
  let prefix = key[..2].to_vec();
  let reason = OverrideReason::HotSplit;
  let first = view
    .set_prefix_override(vec![255], NodeId(1), None, reason)
    .unwrap();
  let owner = |view: &TopoView| view.match_prefix_override(key, 0).map(|v| v.0);
  assert_eq!(owner(&view), Some(NodeId(1)));
  let mut replica = view.clone();
  let set = view
    .set_prefix_override(prefix.clone(), NodeId(2), Some(5), reason)
    .unwrap();
  assert_eq!(owner(&view), Some(NodeId(2)));
  assert_eq!(owner(&replica), Some(NodeId(1)));
  assert!(replica.merge_delta(&set, 0));
  assert_eq!(owner(&replica), Some(NodeId(2)));
  assert_eq!(replica.gc_expired(5), 1);
  assert_eq!(owner(&replica), Some(NodeId(1)));
  view
    .set_prefix_override(prefix.clone(), NodeId(3), None, reason)
    .unwrap();
  assert_eq!(owner(&view), Some(NodeId(3)));
  view.clear_prefix_override(prefix).unwrap();
  assert!(!view.merge_delta(&set, 0));
  assert_eq!(owner(&view), Some(NodeId(1)));
  view.clear_prefix_override(vec![255]).unwrap();
  assert!(!view.merge_delta(&first, 0));
  assert_eq!(owner(&view), None);
}

#[test]
fn expiry_and_snapshot_reject_delayed_owner() {
  let mut view = TopoView::new(2);
  let reason = OverrideReason::HotSplit;
  let key = b"org/";
  let shard = ShardId(1);
  let old_prefix = view
    .set_prefix_override(key.to_vec(), NodeId(1), None, reason)
    .unwrap();
  let old_shard = view
    .set_shard_override(shard, NodeId(1), None, reason)
    .unwrap();
  let set_prefix = view
    .set_prefix_override(key.to_vec(), NodeId(2), Some(20), reason)
    .unwrap();
  let set_shard = view
    .set_shard_override(shard, NodeId(2), Some(20), reason)
    .unwrap();
  assert_eq!(view.match_prefix_override(key, 10).unwrap().0, NodeId(2));
  let mut replica = view.clone();
  assert_eq!(view.gc_expired(20), 2);
  let snapshot = view.snapshot();
  // An expiry tombstone shares the epoch of the entry it supersedes.
  assert!(replica.install_snapshot(&snapshot, 20).unwrap());
  let mut restored = TopoView::default();
  assert!(restored.install_snapshot(&snapshot, 30).unwrap());
  for state in [&mut view, &mut restored, &mut replica] {
    assert_eq!(state.snapshot(), snapshot);
    assert!(!state.install_snapshot(&snapshot, 30).unwrap() || state.epoch() == snapshot.epoch);
    assert!(!state.merge_delta(&set_prefix, 30));
    assert!(!state.merge_delta(&set_shard, 30));
    assert!(!state.merge_delta(&old_prefix, 30));
    assert!(!state.merge_delta(&old_shard, 30));
    assert_eq!(state.match_prefix_override(key, 30), None);
    assert_eq!(state.match_shard_override(shard, 30), None);
    state
      .set_prefix_override(key.to_vec(), NodeId(3), None, reason)
      .unwrap();
    assert!(!state.install_snapshot(&snapshot, 31).unwrap());
    assert_eq!(state.match_prefix_override(key, 31).unwrap().0, NodeId(3));
  }
}

#[test]
fn delta_suffix_preserves_order_across_wraparound() {
  let mut view = TopoView::new(4);
  for id in 1..=11 {
    view.clear_shard_override(ShardId(id)).unwrap();
  }
  assert!(view.deltas_since(Epoch(6)).is_none());
  for since in 7..=11 {
    let retained = view.deltas_since(Epoch(since)).unwrap();
    assert!(
      retained
        .iter()
        .map(|delta| delta.epoch)
        .eq((since + 1..=11).map(Epoch))
    );
  }
}
