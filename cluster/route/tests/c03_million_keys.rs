//! C03 acceptance test: 1,000,000-key routing identity across scrambled, expired, and cross-window nodes.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{
  ApplyOutcome, OverrideReason, OwnerOverride, TopoDelta, TopoSnapshot, TopoView,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{
  DeadlineMs, Epoch, NetClass, NodeEndpointSet, NodeId, PlaneMask, ShardId, TopoVer,
};

const TOTAL_KEYS: usize = 1_000_000;
const SHARD_COUNT: u32 = 256;

fn join_and_activate(view: &mut TopoView, id: NodeId, ts: u64, log: &mut Vec<TopoDelta>) {
  let oct = u8::try_from(id.0).unwrap_or(1);
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, oct)), 9000);
  let ep = NodeEndpointSet::from_addr(addr, NetClass::Private, PlaneMask::ALL).unwrap();
  log.push(
    view
      .join_member(
        id,
        1,
        ep,
        NodeRoleMask::DATA,
        DeadlineMs(ts),
      )
      .unwrap(),
  );
  log.push(
    view
      .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(ts + 1))
      .unwrap(),
  );
}

#[test]
fn million_keys_zero_diff_across_scrambled_expiry_and_cross_window_reconnect() {
  let mut origin = TopoView::new(8);
  let mut log: Vec<TopoDelta> = Vec::new();
  // Fixed counterexample {2, 3} -> add 1, then churn with removals & additions.
  join_and_activate(&mut origin, NodeId(2), 1, &mut log);
  join_and_activate(&mut origin, NodeId(3), 10, &mut log);
  join_and_activate(&mut origin, NodeId(1), 20, &mut log);
  join_and_activate(&mut origin, NodeId(4), 30, &mut log);
  join_and_activate(&mut origin, NodeId(5), 40, &mut log);
  log.push(origin.mark_down(NodeId(3), 1, DeadlineMs(50)).unwrap());
  join_and_activate(&mut origin, NodeId(6), 60, &mut log);
  log.push(origin.mark_down(NodeId(2), 1, DeadlineMs(70)).unwrap());

  // Add shard and prefix overrides, clears, and expiring entries.
  let v = origin.ver();
  let d_shard_set = origin
    .set_shard_override_at_ver(
      ShardId(17),
      OwnerOverride {
        owner: NodeId(6),
        epoch: Epoch(1),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  log.push(d_shard_set.clone());
  let v = origin.ver();
  let d_shard_exp = origin
    .set_shard_override_at_ver(
      ShardId(42),
      OwnerOverride {
        owner: NodeId(4),
        epoch: Epoch(1),
        expire_ms: Some(DeadlineMs(500)),
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  log.push(d_shard_exp.clone());
  let v = origin.ver();
  let d_prefix_live = origin
    .set_prefix_override_at_ver(
      b"hot/".to_vec(),
      ShardId(201),
      OwnerOverride {
        owner: NodeId(5),
        epoch: Epoch(1),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
      v,
    )
    .unwrap();
  log.push(d_prefix_live);
  let v = origin.ver();
  let d_prefix_exp = origin
    .set_prefix_override_at_ver(
      b"tmp/".to_vec(),
      ShardId(202),
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(1),
        expire_ms: Some(DeadlineMs(500)),
        reason: OverrideReason::HotSplit,
      },
      v,
    )
    .unwrap();
  log.push(d_prefix_exp.clone());
  let ver = origin.ver();
  log.push(origin.clear_shard_override(ShardId(17), ver).unwrap());

  // Push additional deltas so offline node falls strictly beyond max_delta_log (8).
  for i in 0..10u64 {
    let v = origin.ver();
    log.push(
      origin
        .set_shard_override_at_ver(
          ShardId(100 + i),
          OwnerOverride {
            owner: NodeId(4 + (i % 3)),
            epoch: Epoch(1),
            expire_ms: None,
            reason: OverrideReason::HotSplit,
          },
          v,
        )
        .unwrap(),
    );
  }
  let ver = origin.ver();
  log.push(origin.clear_shard_override(ShardId(103), ver).unwrap());

  // Take a mid-stream snapshot before final expiry/compaction and trailing deltas.
  let mid_snap = TopoSnapshot::decode(&origin.snapshot().encode()).unwrap();

  let now_ms = DeadlineMs(1_000);
  assert_eq!(origin.gc_expired(now_ms), 2);
  let gc_ver = TopoVer(origin.ver().0.saturating_sub(2));
  origin.compact_tombstones(gc_ver);

  let v = origin.ver();
  let tail_delta_1 = origin
    .set_prefix_override_at_ver(
      b"vip/".to_vec(),
      ShardId(203),
      OwnerOverride {
        owner: NodeId(4),
        epoch: Epoch(1),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
      v,
    )
    .unwrap();
  let v = origin.ver();
  let tail_delta_2 = origin
    .set_shard_override_at_ver(
      ShardId(77),
      OwnerOverride {
        owner: NodeId(6),
        epoch: Epoch(1),
        expire_ms: None,
        reason: OverrideReason::DrainRedirect,
      },
      v,
    )
    .unwrap();
  log.push(tail_delta_1.clone());
  log.push(tail_delta_2.clone());

  let origin_router = ClusterRouter::new(NodeId(1), SHARD_COUNT, origin.clone()).unwrap();

  // 1. Scrambled replica: deliver log in reverse + duplicated + stale replays.
  let mut scrambled_view = TopoView::new(log.len());
  for d in log.iter().rev() {
    let _ = scrambled_view.apply_ordered(d.clone()).unwrap();
  }
  // Replay expired/deleted old entries to confirm zero resurrection.
  for stale in [&d_shard_set, &d_shard_exp, &d_prefix_exp] {
    assert_eq!(
      scrambled_view.apply_ordered(stale.clone()).unwrap(),
      ApplyOutcome::IgnoredStale
    );
  }
  assert_eq!(scrambled_view.gc_expired(now_ms), 2);
  scrambled_view.compact_tombstones(gc_ver);
  let scrambled_router = ClusterRouter::new(NodeId(1), SHARD_COUNT, scrambled_view).unwrap();

  // 2. Offline cross-window replica: fell behind > window, reconnects via encoded TopoSnapshot.
  let mut offline_router = ClusterRouter::new(NodeId(1), SHARD_COUNT, TopoView::new(8)).unwrap();
  let _ = offline_router.apply_ordered(log[0].clone()).unwrap();
  assert!(origin.deltas_since(offline_router.topo().ver()).is_none());
  let full_snap = TopoSnapshot::decode(&origin.snapshot().encode()).unwrap();
  assert!(offline_router.install_snapshot(&full_snap).unwrap());
  // Replaying pre-GC deltas must be strictly ignored.
  assert_eq!(
    offline_router.apply_ordered(d_shard_exp.clone()).unwrap(),
    ApplyOutcome::IgnoredStale
  );
  assert_eq!(
    offline_router.apply_ordered(d_prefix_exp.clone()).unwrap(),
    ApplyOutcome::IgnoredStale
  );

  // 3. Restarted replica: restores mid-stream snapshot, then applies trailing deltas & GC.
  let mut restarted_view = TopoView::new(8);
  assert!(restarted_view.install_snapshot(&mid_snap).unwrap());
  assert_eq!(restarted_view.gc_expired(now_ms), 2);
  restarted_view.compact_tombstones(gc_ver);
  restarted_view
    .apply_ordered_batch([tail_delta_1, tail_delta_2])
    .unwrap();
  let restarted_router = ClusterRouter::new(NodeId(1), SHARD_COUNT, restarted_view).unwrap();

  // Metadata and ring snapshots must match identically across all 4 routers.
  let want_ring = origin_router.ring().unwrap().snapshot();
  for r in [&scrambled_router, &offline_router, &restarted_router] {
    assert_eq!(r.topo().ver(), origin_router.topo().ver());
    assert_eq!(
      r.topo().tombstone_gc_ver(),
      origin_router.topo().tombstone_gc_ver()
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
