use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};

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
  assert_eq!(view.match_shard_override(ShardId(3), DeadlineMs(500)), None);
  // Retained shorter prefix stays indexed after partial GC.
  assert_eq!(
    view
      .match_prefix_override(b"t:vip:99", DeadlineMs(600))
      .map(|(s, n, _)| (s, n)),
    Some((ShardId(1), NodeId(1)))
  );
}

#[test]
fn gv1_14_prefix_snapshot_rebuilds_after_mutation_and_filters_expiry() {
  let mut view = TopoView::default();
  let v = view.ver();
  view
    .set_prefix_override_at_ver(
      b"p:".to_vec(),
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
      b"p:hot:".to_vec(),
      ShardId(2),
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(2),
        expire_ms: Some(DeadlineMs(300)),
        reason: OverrideReason::HotSplit,
      },
      v,
    )
    .unwrap();

  // Repeated lookups reuse one cached index while expiry stays a per-call filter.
  for _ in 0..2 {
    assert_eq!(
      view.match_prefix_override(b"p:hot:1", DeadlineMs(100)),
      Some((ShardId(2), NodeId(2), Epoch(2)))
    );
    assert_eq!(
      view.match_prefix_override(b"p:hot:1", DeadlineMs(300)),
      Some((ShardId(1), NodeId(1), Epoch(1)))
    );
  }

  // No-op GC must leave the cached prefix index intact.
  assert_eq!(view.gc_expired(DeadlineMs(100)), 0);
  assert_eq!(
    view.match_prefix_override(b"p:hot:1", DeadlineMs(100)),
    Some((ShardId(2), NodeId(2), Epoch(2)))
  );

  // Clearing the longer prefix updates the cached index incrementally.
  let v = view.ver();
  view.clear_prefix_override(b"p:hot:".to_vec(), v).unwrap();
  assert_eq!(
    view.match_prefix_override(b"p:hot:1", DeadlineMs(100)),
    Some((ShardId(1), NodeId(1), Epoch(1)))
  );

  // Adding a nested prefix after querying must be visible immediately.
  let v = view.ver();
  view
    .set_prefix_override_at_ver(
      b"p:hot:n".to_vec(),
      ShardId(3),
      OwnerOverride {
        owner: NodeId(3),
        epoch: Epoch(3),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  assert_eq!(
    view.match_prefix_override(b"p:hot:n9", DeadlineMs(100)),
    Some((ShardId(3), NodeId(3), Epoch(3)))
  );
  assert_eq!(
    view.match_prefix_override(b"p:hot:other", DeadlineMs(100)),
    Some((ShardId(1), NodeId(1), Epoch(1)))
  );
}
