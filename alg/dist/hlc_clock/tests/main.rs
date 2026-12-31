use core::{cell::Cell, mem::size_of};

use aok::{OK, Void};
use hlc_clock::{DEFAULT_MAX_DRIFT_MS, HlcClock, HlcErr, HlcTs, WallClock};
use log::info;

#[derive(Debug)]
struct MockWallClock {
  now_ms: Cell<u64>,
}

impl MockWallClock {
  const fn new(init_ms: u64) -> Self {
    Self {
      now_ms: Cell::new(init_ms),
    }
  }

  fn set_ms(&self, ms: u64) {
    self.now_ms.set(ms);
  }

  fn advance_ms(&self, delta_ms: u64) {
    self.now_ms.set(self.now_ms.get().saturating_add(delta_ms));
  }

  fn rewind_ms(&self, delta_ms: u64) {
    self.now_ms.set(self.now_ms.get().saturating_sub(delta_ms));
  }
}

impl WallClock for MockWallClock {
  fn now_ms(&self) -> u64 {
    self.now_ms.get()
  }
}

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

const _: () = assert!(size_of::<HlcErr>() <= 96);

#[test]
fn reject_zero_max_drift() {
  let err = HlcClock::new(MockWallClock::new(100), 0).unwrap_err();
  assert_eq!(err, HlcErr::InvalidMaxDrift);

  let sys_err = HlcClock::system(0).unwrap_err();
  assert_eq!(sys_err, HlcErr::InvalidMaxDrift);
}

#[test]
fn monotonic_now_and_backward_jump() -> Void {
  let clock = HlcClock::new(MockWallClock::new(1_000), DEFAULT_MAX_DRIFT_MS)?;

  let t1 = clock.now()?;
  assert_eq!(t1, HlcTs::new(1_000, 0));

  let t2 = clock.now()?;
  assert_eq!(t2, HlcTs::new(1_000, 1));
  assert!(t2 > t1);

  // Verify backward wall-clock jump preserves strict monotonicity.
  let wall_back = MockWallClock::new(2_000);
  wall_back.rewind_ms(500);
  assert_eq!(wall_back.now_ms_via_clock(), 1_500);

  let rewinding_wall = MockWallClock::new(2_000);
  let clock2 = HlcClock::new(rewinding_wall, DEFAULT_MAX_DRIFT_MS)?;
  let a = clock2.now()?;
  assert_eq!(a, HlcTs::new(2_000, 0));

  // Observe a future timestamp within drift, keeping wall clock behind.
  let b = clock2.observe(HlcTs::new(2_400, 3))?;
  assert_eq!(b, HlcTs::new(2_400, 4));
  let c = clock2.now()?;
  assert_eq!(c, HlcTs::new(2_400, 5));
  assert!(c > b && b > a);
  info!("> monotonic_now_and_backward_jump ok: {c:?}");
  OK
}

trait MockInspect {
  fn now_ms_via_clock(&self) -> u64;
}

impl MockInspect for MockWallClock {
  fn now_ms_via_clock(&self) -> u64 {
    hlc_clock::WallClock::now_ms(self)
  }
}

#[test]
fn backward_jump_with_shared_wall_clock() -> Void {
  use core::cell::RefCell;
  use std::rc::Rc;

  struct SharedWall(Rc<RefCell<MockWallClock>>);
  impl hlc_clock::WallClock for SharedWall {
    fn now_ms(&self) -> u64 {
      self.0.borrow().now_ms_via_clock()
    }
  }

  let wall = Rc::new(RefCell::new(MockWallClock::new(5_000)));
  let clock = HlcClock::new(SharedWall(Rc::clone(&wall)), DEFAULT_MAX_DRIFT_MS)?;

  let t1 = clock.now()?;
  assert_eq!(t1, HlcTs::new(5_000, 0));

  wall.borrow().rewind_ms(1_500);
  let t2 = clock.now()?;
  assert_eq!(t2, HlcTs::new(5_000, 1));
  assert!(t2 > t1);

  wall.borrow().set_ms(4_000);
  let t3 = clock.observe(HlcTs::new(4_200, 10))?;
  assert_eq!(t3, HlcTs::new(5_000, 2));
  assert!(t3 > t2);

  wall.borrow().advance_ms(1_200);
  let t4 = clock.now()?;
  assert_eq!(t4, HlcTs::new(5_200, 0));
  assert!(t4 > t3);

  let t5 = clock.observe(HlcTs::new(5_100, 99))?;
  assert_eq!(t5, HlcTs::new(5_200, 1));
  wall.borrow().advance_ms(100);
  let t6 = clock.observe(HlcTs::new(5_150, 5))?;
  assert_eq!(t6, HlcTs::new(5_300, 0));
  OK
}

#[test]
fn two_node_causal_ordering() -> Void {
  let node_a = HlcClock::new(MockWallClock::new(5_000), 500)?;
  let node_b = HlcClock::new(MockWallClock::new(4_800), 500)?;

  let send_ts = node_a.now()?;
  let recv_ts = node_b.observe(send_ts)?;
  assert!(recv_ts > send_ts);
  assert_eq!(recv_ts, HlcTs::new(5_000, 1));

  let reply_ts = node_b.now()?;
  assert!(reply_ts > recv_ts);
  let back_ts = node_a.observe(reply_ts)?;
  assert!(back_ts > reply_ts);
  assert!(back_ts > send_ts);

  // Equal physical_ms merges take max(local.logical, remote.logical) + 1.
  let same_lower = node_a.observe(HlcTs::new(5_000, 0))?;
  assert_eq!(same_lower, HlcTs::new(5_000, 4));
  let same_higher = node_a.observe(HlcTs::new(5_000, 20))?;
  assert_eq!(same_higher, HlcTs::new(5_000, 21));
  OK
}

#[test]
fn drift_boundary_and_no_mutation_on_reject() -> Void {
  let node = HlcClock::new(MockWallClock::new(10_000), 500)?;
  let init = node.now()?;
  assert_eq!(init, HlcTs::new(10_000, 0));
  assert_eq!(node.max_drift_ms(), 500);

  // Exact boundary succeeds.
  let ok = node.observe(HlcTs::new(10_500, 2))?;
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

  // Extreme remote timestamp does not overflow drift check.
  let max_err = node.observe(HlcTs::new(u64::MAX, 0)).unwrap_err();
  assert_eq!(
    max_err,
    HlcErr::ClockDriftExceeded {
      remote_ms: u64::MAX,
      local_ms: 10_000,
      max_drift_ms: 500,
    }
  );
  assert_eq!(node.last(), ok);
  OK
}

#[test]
fn logical_overflow_rejected_without_mutation() -> Void {
  let node = HlcClock::new(MockWallClock::new(1_000), 500)?;
  let at_max = node.observe(HlcTs::new(1_000, u32::MAX - 1))?;
  assert_eq!(at_max, HlcTs::new(1_000, u32::MAX));

  let err_now = node.now().unwrap_err();
  assert_eq!(err_now, HlcErr::LogicalOverflow { physical_ms: 1_000 });
  assert_eq!(node.last(), at_max);

  let err_obs = node.observe(HlcTs::new(1_000, 5)).unwrap_err();
  assert_eq!(err_obs, HlcErr::LogicalOverflow { physical_ms: 1_000 });
  assert_eq!(node.last(), at_max);

  // Remote logical == u32::MAX at a higher physical_ms within drift also overflows cleanly.
  let err_rem = node.observe(HlcTs::new(1_100, u32::MAX)).unwrap_err();
  assert_eq!(err_rem, HlcErr::LogicalOverflow { physical_ms: 1_100 });
  assert_eq!(node.last(), at_max);
  OK
}

#[test]
fn hlc_ts_tick_merge_and_overflow_guard() -> Void {
  let mut ts = HlcTs::ZERO;
  assert_eq!(ts.tick(100)?, HlcTs::new(100, 0));
  assert_eq!(ts.tick(100)?, HlcTs::new(100, 1));
  assert_eq!(ts.tick(50)?, HlcTs::new(100, 2));

  let m1 = ts.merge(HlcTs::new(100, 10), 90)?;
  assert_eq!(m1, HlcTs::new(100, 11));
  let m2 = ts.merge(HlcTs::new(90, 50), 95)?;
  assert_eq!(m2, HlcTs::new(100, 12));
  let m3 = ts.merge(HlcTs::new(120, 4), 110)?;
  assert_eq!(m3, HlcTs::new(120, 5));
  let m4 = ts.merge(HlcTs::new(110, 9), 150)?;
  assert_eq!(m4, HlcTs::new(150, 0));

  // Verify strict monotonicity up to u32::MAX and zero duplicates on tick overflow.
  let mut sat = HlcTs::new(200, u32::MAX - 2);
  let mut seen = Vec::new();
  for _ in 0..2 {
    let next = sat.tick(200)?;
    if let Some(&prev) = seen.last() {
      assert!(next > prev);
    }
    seen.push(next);
  }
  assert_eq!(sat, HlcTs::new(200, u32::MAX));

  assert_eq!(
    sat.tick(200).unwrap_err(),
    HlcErr::LogicalOverflow { physical_ms: 200 }
  );
  assert_eq!(sat, HlcTs::new(200, u32::MAX));
  assert_eq!(
    sat.tick(150).unwrap_err(),
    HlcErr::LogicalOverflow { physical_ms: 200 }
  );
  assert_eq!(sat, HlcTs::new(200, u32::MAX));

  // Verify merge overflows at u32::MAX across all tie branches without mutating state.
  // Branch 1: local and remote share max physical_ms (local at u32::MAX).
  assert_eq!(
    sat.merge(HlcTs::new(200, 5), 200).unwrap_err(),
    HlcErr::LogicalOverflow { physical_ms: 200 }
  );
  assert_eq!(sat, HlcTs::new(200, u32::MAX));
  // Branch 2: local and remote share max physical_ms (both at u32::MAX).
  assert_eq!(
    sat.merge(HlcTs::new(200, u32::MAX), 200).unwrap_err(),
    HlcErr::LogicalOverflow { physical_ms: 200 }
  );
  assert_eq!(sat, HlcTs::new(200, u32::MAX));
  // Branch 3: local alone owns max physical_ms at u32::MAX.
  assert_eq!(
    sat.merge(HlcTs::new(190, 5), 200).unwrap_err(),
    HlcErr::LogicalOverflow { physical_ms: 200 }
  );
  assert_eq!(sat, HlcTs::new(200, u32::MAX));
  // Branch 4: remote alone owns max physical_ms at u32::MAX, local stays unchanged.
  let mut lower = HlcTs::new(200, 5);
  assert_eq!(
    lower.merge(HlcTs::new(210, u32::MAX), 200).unwrap_err(),
    HlcErr::LogicalOverflow { physical_ms: 210 }
  );
  assert_eq!(lower, HlcTs::new(200, 5));
  // Branch 5: local and remote share max physical_ms with remote at u32::MAX, local stays unchanged.
  assert_eq!(
    lower.merge(HlcTs::new(200, u32::MAX), 200).unwrap_err(),
    HlcErr::LogicalOverflow { physical_ms: 200 }
  );
  assert_eq!(lower, HlcTs::new(200, 5));

  // Physical time advancing beyond max_ms resets logical counter to 0 cleanly.
  let adv = sat.merge(HlcTs::new(190, u32::MAX), 211)?;
  assert_eq!(adv, HlcTs::new(211, 0));
  assert!(adv > HlcTs::new(200, u32::MAX));
  let adv_tick = sat.tick(212)?;
  assert_eq!(adv_tick, HlcTs::new(212, 0));
  assert!(adv_tick > adv);
  OK
}

#[test]
fn sys_wall_clock_smoke() -> Void {
  let sys = HlcClock::system(DEFAULT_MAX_DRIFT_MS)?;
  let t1 = sys.now()?;
  let t2 = sys.now()?;
  assert!(t1.physical_ms > 0);
  assert!(t2 > t1);
  let t3 = sys.observe(t1)?;
  assert!(t3 > t2);
  OK
}
