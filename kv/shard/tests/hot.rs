use anydb_kv_shard::{HotCfg, HotTracker, ShardErr};

#[test]
fn winner_matches_rank_across_expiry_and_tie() {
  let mut tracker = HotTracker::try_new(HotCfg {
    window_ms: 10,
    op_threshold: 2,
    byte_threshold: 100,
    prefix_len: 1,
  })
  .unwrap();
  tracker.record(b"", 100, 0);
  tracker.record(b"z", 99, 0);
  assert_eq!(tracker.hottest(0), None);
  tracker.record(b"c", 100, 3);
  tracker.record(b"b0", 1, 1);
  tracker.record(b"b1", 2, 1);
  tracker.record(b"a", 1, 2);
  assert_eq!(tracker.hottest(3), Some(&b"b"[..]));
  tracker.record(b"a", 2, 2);
  tracker.record(b"d", 1, 2);
  tracker.record(b"d", 1, 2);
  for (now, expected) in [
    (3, Some(&b"a"[..])),
    (11, Some(b"a")),
    (12, Some(b"c")),
    (13, None),
  ] {
    assert_eq!(tracker.hottest(now), expected);
    assert_eq!(
      tracker
        .detect_hot_li(now)
        .first()
        .map(|p| p.prefix.as_slice()),
      expected
    );
  }
  tracker.record(b"b2", 1, 13);
  assert_eq!(tracker.hottest(13), None);
  tracker.record(b"b3", u64::MAX, 14);
  assert_eq!(tracker.detect_hot_li(14)[0].byte_cnt, u64::MAX);
}

#[test]
fn random_prefix_flood_stays_strictly_bounded() {
  let mut tracker = HotTracker::try_new(HotCfg {
    window_ms: 10_000,
    op_threshold: 20,
    byte_threshold: u64::MAX,
    prefix_len: 8,
  })
  .unwrap();
  let mut key = [0_u8; 8];
  for i in 0_u64..100_000 {
    let x = i.wrapping_mul(0x9E37_79B9_7F4A_7C15).rotate_left(17);
    key.copy_from_slice(&x.to_le_bytes());
    tracker.record(&key, 64, 1);
  }
  assert!(tracker.candidate_len() <= 256);
  // Inject a genuinely hot prefix after the flood and verify detection.
  for _ in 0..30 {
    tracker.record(b"hot:org1", 128, 2);
  }
  assert_eq!(tracker.hottest(2), Some(&b"hot:org1"[..]));
  assert!(tracker.candidate_len() <= 256);
}

#[test]
fn zero_window_or_prefix_len_is_rejected() {
  let err_win = HotTracker::try_new(HotCfg {
    window_ms: 0,
    ..HotCfg::default()
  })
  .err()
  .expect("zero window_ms must fail");
  assert!(
    matches!(err_win, ShardErr::InvalidCfg(ref msg) if msg.contains("window_ms")),
    "unexpected error for window_ms=0: {err_win:?}"
  );
  let err_prefix = HotTracker::try_new(HotCfg {
    prefix_len: 0,
    ..HotCfg::default()
  })
  .err()
  .expect("zero prefix_len must fail");
  assert!(
    matches!(err_prefix, ShardErr::InvalidCfg(ref msg) if msg.contains("prefix_len")),
    "unexpected error for prefix_len=0: {err_prefix:?}"
  );
}
