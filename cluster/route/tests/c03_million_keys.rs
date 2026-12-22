//! C03 acceptance test: 1,000,000-key routing identity across scrambled, expired, and cross-window nodes.

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{
  ApplyOutcome, MemberState, OverrideReason, TopoDelta, TopoSnapshot, TopoView,
};
use anydb_spi_obj::Epoch;
use memento_hash::{NodeId, ShardId};

const TOTAL_KEYS: usize = 1_000_000;
const SHARD_COUNT: u32 = 256;

#[test]
fn million_keys_zero_diff_across_scrambled_expiry_and_cross_window_reconnect() {
  let mut origin = TopoView::new(8);
  // Fixed counterexample {2, 3} -> add 1, then churn with removals & additions.
  let mut log: Vec<TopoDelta> = vec![
    origin
      .upsert_member(NodeId(2), "192.0.2.2:9000", MemberState::Active, 1)
      .unwrap(),
    origin
      .upsert_member(NodeId(3), "192.0.2.3:9000", MemberState::Active, 2)
      .unwrap(),
    origin
      .upsert_member(NodeId(1), "192.0.2.1:9000", MemberState::Active, 3)
      .unwrap(),
    origin
      .upsert_member(NodeId(4), "192.0.2.4:9000", MemberState::Active, 4)
      .unwrap(),
    origin
      .upsert_member(NodeId(5), "192.0.2.5:9000", MemberState::Active, 5)
      .unwrap(),
    origin
      .transition_member(NodeId(3), MemberState::Down, 6)
      .unwrap(),
    origin
      .upsert_member(NodeId(6), "192.0.2.6:9000", MemberState::Active, 7)
      .unwrap(),
    origin
      .transition_member(NodeId(2), MemberState::Down, 8)
      .unwrap(),
  ];

  // Add shard and prefix overrides, clears, and expiring entries.
  let d_shard_set = origin
    .set_shard_override(ShardId(17), NodeId(6), None, OverrideReason::Failover)
    .unwrap();
  log.push(d_shard_set.clone());
  let d_shard_exp = origin
    .set_shard_override(ShardId(42), NodeId(4), Some(500), OverrideReason::Failover)
    .unwrap();
  log.push(d_shard_exp.clone());
  let d_prefix_live = origin
    .set_prefix_override(b"hot/".to_vec(), NodeId(5), None, OverrideReason::HotSplit)
    .unwrap();
  log.push(d_prefix_live);
  let d_prefix_exp = origin
    .set_prefix_override(
      b"tmp/".to_vec(),
      NodeId(1),
      Some(500),
      OverrideReason::HotSplit,
    )
    .unwrap();
  log.push(d_prefix_exp.clone());
  log.push(origin.clear_shard_override(ShardId(17)).unwrap());

  // Push additional deltas so offline node falls strictly beyond max_delta_log (8).
  for i in 0..10u64 {
    log.push(
      origin
        .set_shard_override(
          ShardId(100 + i),
          NodeId(1 + (i % 3) * 3),
          None,
          OverrideReason::HotSplit,
        )
        .unwrap(),
    );
  }
  log.push(origin.clear_shard_override(ShardId(103)).unwrap());

  // Take a mid-stream snapshot before final expiry/compaction and trailing deltas.
  let mid_snap = TopoSnapshot::decode(&origin.snapshot().encode()).unwrap();

  let now_ms = 1_000_u64;
  assert_eq!(origin.gc_expired(now_ms), 2);
  let gc_epoch = Epoch(origin.epoch().0.saturating_sub(2));
  origin.compact_tombstones(gc_epoch);

  let tail_delta_1 = origin
    .set_prefix_override(b"vip/".to_vec(), NodeId(4), None, OverrideReason::HotSplit)
    .unwrap();
  let tail_delta_2 = origin
    .set_shard_override(ShardId(77), NodeId(6), None, OverrideReason::DrainRedirect)
    .unwrap();
  log.push(tail_delta_1.clone());
  log.push(tail_delta_2.clone());

  let origin_router = ClusterRouter::new(NodeId(1), SHARD_COUNT, origin.clone()).unwrap();

  // 1. Scrambled replica: deliver log in reverse + duplicated + stale replays.
  let mut scrambled_view = TopoView::new(8);
  for d in log.iter().rev() {
    let _ = scrambled_view.apply_ordered(d.clone(), now_ms).unwrap();
  }
  // Replay expired/deleted old entries to confirm zero resurrection.
  for stale in [&d_shard_set, &d_shard_exp, &d_prefix_exp] {
    assert_eq!(
      scrambled_view.apply_ordered(stale.clone(), now_ms).unwrap(),
      ApplyOutcome::IgnoredStale
    );
  }
  assert_eq!(scrambled_view.gc_expired(now_ms), 2);
  scrambled_view.compact_tombstones(gc_epoch);
  let scrambled_router = ClusterRouter::new(NodeId(1), SHARD_COUNT, scrambled_view).unwrap();

  // 2. Offline cross-window replica: fell behind > window, reconnects via encoded TopoSnapshot.
  let mut offline_router = ClusterRouter::new(NodeId(1), SHARD_COUNT, TopoView::new(8)).unwrap();
  let _ = offline_router
    .apply_ordered(log[0].clone(), now_ms)
    .unwrap();
  assert!(origin.deltas_since(offline_router.topo().epoch()).is_none());
  let full_snap = TopoSnapshot::decode(&origin.snapshot().encode()).unwrap();
  assert!(offline_router.install_snapshot(&full_snap, now_ms).unwrap());
  // Replaying pre-GC deltas must be strictly ignored.
  assert_eq!(
    offline_router
      .apply_ordered(d_shard_exp.clone(), now_ms)
      .unwrap(),
    ApplyOutcome::IgnoredStale
  );
  assert_eq!(
    offline_router
      .apply_ordered(d_prefix_exp.clone(), now_ms)
      .unwrap(),
    ApplyOutcome::IgnoredStale
  );

  // 3. Restarted replica: restores mid-stream snapshot, then applies trailing deltas & GC.
  let mut restarted_view = TopoView::new(8);
  assert!(restarted_view.install_snapshot(&mid_snap, now_ms).unwrap());
  assert_eq!(restarted_view.gc_expired(now_ms), 2);
  restarted_view.compact_tombstones(gc_epoch);
  restarted_view
    .apply_ordered_batch([tail_delta_1, tail_delta_2], now_ms)
    .unwrap();
  let restarted_router = ClusterRouter::new(NodeId(1), SHARD_COUNT, restarted_view).unwrap();

  // Metadata and ring snapshots must match identically across all 4 routers.
  let want_ring = origin_router.ring().unwrap().snapshot();
  for r in [&scrambled_router, &offline_router, &restarted_router] {
    assert_eq!(r.topo().epoch(), origin_router.topo().epoch());
    assert_eq!(
      r.topo().tombstone_gc_epoch(),
      origin_router.topo().tombstone_gc_epoch()
    );
    assert_eq!(r.ring().unwrap().snapshot(), want_ring);
  }

  // Verify 1,000,000 keys across default hash, shard overrides, and prefix overrides.
  let mut key_buf = [0u8; 16];
  for i in 0..TOTAL_KEYS {
    let prefix: &[u8; 4] = match i & 7 {
      0 => b"hot/",
      1 => b"vip/",
      2 => b"tmp/",
      _ => b"row/",
    };
    key_buf[..4].copy_from_slice(prefix);
    key_buf[4..12].copy_from_slice(&(i as u64).to_le_bytes());
    key_buf[12..16].copy_from_slice(&((i as u32).wrapping_mul(2654435761)).to_le_bytes());

    let want = origin_router.route(&key_buf, now_ms).unwrap();
    let got_s = scrambled_router.route(&key_buf, now_ms).unwrap();
    let got_o = offline_router.route(&key_buf, now_ms).unwrap();
    let got_r = restarted_router.route(&key_buf, now_ms).unwrap();

    assert_eq!(got_s, want, "scrambled mismatch at key {i}");
    assert_eq!(got_o, want, "offline mismatch at key {i}");
    assert_eq!(got_r, want, "restarted mismatch at key {i}");
  }
}
