use core::mem::size_of;

use anydb_cluster_hlc::{
  DEFAULT_MAX_DRIFT_MS, HlcClock, HlcErr, HlcTs, MockWallClock,
};

#[test]
fn error_size_within_limit() {
  assert!(size_of::<HlcErr>() <= 96);
}

#[test]
fn reject_zero_max_drift() {
  let err = HlcClock::new(MockWallClock::new(100), 0).unwrap_err();
  assert_eq!(err, HlcErr::InvalidMaxDrift);
}

#[test]
fn monotonic_now_and_rewind() {
  let wall = MockWallClock::new(1_000);
  let hlc = HlcClock::new(wall, DEFAULT_MAX_DRIFT_MS).unwrap();

  let t1 = hlc.now().unwrap();
  assert_eq!(t1, HlcTs::new(1_000, 0));

  let t2 = hlc.now().unwrap();
  assert_eq!(t2, HlcTs::new(1_000, 1));
  assert!(t2 > t1);

  let wall2 = MockWallClock::new(2_000);
  let hlc2 = HlcClock::new(wall2, 500).unwrap();
  let a = hlc2.now().unwrap();
  assert_eq!(a, HlcTs::new(2_000, 0));

  // Observe a future timestamp within drift, keeping wall clock behind.
  let b = hlc2.observe(HlcTs::new(2_400, 3)).unwrap();
  assert_eq!(b, HlcTs::new(2_400, 4));
  let c = hlc2.now().unwrap();
  assert_eq!(c, HlcTs::new(2_400, 5));
  assert!(c > b && b > a);
}

#[test]
fn two_node_causal_ordering() {
  let node_a = HlcClock::new(MockWallClock::new(5_000), 500).unwrap();
  let node_b = HlcClock::new(MockWallClock::new(4_800), 500).unwrap();

  let send_ts = node_a.now().unwrap();
  let recv_ts = node_b.observe(send_ts).unwrap();
  assert!(recv_ts > send_ts);
  assert_eq!(recv_ts.physical_ms, 5_000);
  assert_eq!(recv_ts.logical, 1);

  let reply_ts = node_b.now().unwrap();
  assert!(reply_ts > recv_ts);
  let back_ts = node_a.observe(reply_ts).unwrap();
  assert!(back_ts > reply_ts);
  assert!(back_ts > send_ts);
}

#[test]
fn drift_boundary_and_no_mutation_on_reject() {
  let node = HlcClock::new(MockWallClock::new(10_000), 500).unwrap();
  let init = node.now().unwrap();
  assert_eq!(init, HlcTs::new(10_000, 0));

  // Exact boundary succeeds.
  let ok = node.observe(HlcTs::new(10_500, 2)).unwrap();
  assert_eq!(ok, HlcTs::new(10_500, 3));

  // One millisecond over boundary is rejected without mutating last.
  let err = node.observe(HlcTs::new(10_501, 0)).unwrap_err();
  assert_eq!(
    err,
    HlcErr::ClockDriftExceeded {
      remote_ms: 10_501,
      local_ms: 10_000,
      max_drift_ms: 500,
    }
  );
  assert_eq!(node.last(), ok);
}

#[test]
fn logical_overflow_rejected_without_mutation() {
  let node = HlcClock::new(MockWallClock::new(1_000), 500).unwrap();
  let at_max = node.observe(HlcTs::new(1_000, u32::MAX - 1)).unwrap();
  assert_eq!(at_max, HlcTs::new(1_000, u32::MAX));

  let err_now = node.now().unwrap_err();
  assert_eq!(err_now, HlcErr::LogicalOverflow { physical_ms: 1_000 });
  assert_eq!(node.last(), at_max);

  let err_obs = node.observe(HlcTs::new(1_000, 5)).unwrap_err();
  assert_eq!(err_obs, HlcErr::LogicalOverflow { physical_ms: 1_000 });
  assert_eq!(node.last(), at_max);
}
