//! Topology, wake handle, event loop and clock coverage of the mock backend.

use std::{io::ErrorKind, path::Path, pin::pin, thread, time::Duration};

use hio_mock::{ChaosCfg, MockClock, MockDriver, MockPlatform, MockTopo};
use hio_trait::{
  Cap, Clock, CoreId, CoreKind, CpuInfo, DriverCfg, ErrorKind as HioTraitErrorKind, FsDriver,
  IntoPathView, IoDriver, NumaId, OpenOpt, Placement, Platform, ReactorKind, RemoteWake,
  SignalDriver, SignalSet, TcpDriver, Topology,
};

use super::{
  block_on,
  common::{NS_PER_MS, ready_len},
  poll_once,
};

/// Maps a selected CPU list to its identifiers.
fn id_li(cpu_li: &[CpuInfo]) -> Vec<u16> {
  cpu_li.iter().map(|cpu| cpu.id).collect()
}

#[test]
fn topo_probe_layout() {
  let topo = MockPlatform::probe_topo().expect("probe topology");
  let cpu_li = topo.allowed_cpu_li();
  assert_eq!(cpu_li.len(), 12);

  for numa in [NumaId(0), NumaId(1)] {
    let node_li: Vec<&CpuInfo> = cpu_li.iter().filter(|cpu| cpu.numa == numa).collect();
    assert_eq!(node_li.len(), 6);
    let perf_li: Vec<&CpuInfo> = node_li
      .iter()
      .copied()
      .filter(|cpu| cpu.kind == CoreKind::Perf)
      .collect();
    let eff_li: Vec<&CpuInfo> = node_li
      .iter()
      .copied()
      .filter(|cpu| cpu.kind == CoreKind::Eff)
      .collect();
    assert_eq!(perf_li.len(), 4);
    assert_eq!(eff_li.len(), 2);

    let mut group_li: Vec<u16> = perf_li.iter().map(|cpu| cpu.smt_group).collect();
    group_li.sort_unstable();
    group_li.dedup();
    assert_eq!(group_li.len(), 2);
    for group in group_li {
      let sibling_cnt = perf_li.iter().filter(|cpu| cpu.smt_group == group).count();
      assert_eq!(sibling_cnt, 2);
    }
  }

  let mut seen_li = id_li(cpu_li);
  seen_li.sort_unstable();
  seen_li.dedup();
  assert_eq!(seen_li.len(), 12);
}

#[test]
fn topo_select_core_placement() {
  let topo = MockTopo::new();
  assert_eq!(
    id_li(&topo.select_core_li(12, Placement::PerfCoreFirst)),
    [0, 2, 6, 8, 4, 5, 10, 11, 1, 3, 7, 9]
  );
  assert_eq!(
    id_li(&topo.select_core_li(12, Placement::Auto)),
    [0, 2, 4, 5, 6, 8, 10, 11, 1, 3, 7, 9]
  );
  assert_eq!(
    id_li(&topo.select_core_li(4, Placement::PerfCoreFirst)),
    [0, 2, 6, 8]
  );

  let request = Placement::PinList(vec![5, 5, 99, 0, 1, 5]);
  assert_eq!(id_li(&topo.select_core_li(3, request.clone())), [5, 0, 1]);
  assert_eq!(id_li(&topo.select_core_li(1, request.clone())), [5]);
  assert_eq!(id_li(&topo.select_core_li(99, request)), [5, 0, 1]);

  assert!(topo.select_core_li(0, Placement::Auto).is_empty());
  let empty = MockTopo::with_cpu_li(Vec::new());
  assert!(empty.select_core_li(4, Placement::PerfCoreFirst).is_empty());
}

#[test]
fn topo_pin_roundtrip() {
  let topo = MockTopo::new();
  let first = topo.allowed_cpu_li()[0];
  let other = topo.allowed_cpu_li()[1];

  MockTopo::reset_pin();
  assert!(!MockTopo::pin_verify(first.id));
  MockTopo::pin_current(&first).expect("pin current core");
  assert!(MockTopo::pin_verify(first.id));
  assert!(!MockTopo::pin_verify(other.id));
  MockTopo::reset_pin();
  assert!(!MockTopo::pin_verify(first.id));
}

#[test]
fn wake_record_core_id() {
  let (driver, wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  wake.wake().expect("local wake");
  wake.wake_from_core(CoreId(3)).expect("core wake");
  let local = driver.local_wake();
  local.wake_from_core(CoreId(3)).expect("local core wake");

  assert_eq!(driver.take_wake_record(), (3, Some(CoreId(3))));
  assert_eq!(driver.take_wake_cnt(), 0);
}

#[test]
fn wake_park_cross_thread() {
  let (driver, wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let child_wake = wake.clone();
  thread::scope(|scope| {
    scope.spawn(move || {
      child_wake
        .wake_from_core(CoreId(7))
        .expect("cross-thread wake");
    });

    // An unpark stores a token even when it lands before the park, so the wait
    // below can never lose the wake-up.
    thread::park();
  });
  // A wake raised on another thread only unparks the owner; it records no core.
  assert_eq!(driver.take_wake_record(), (0, None));
}

#[test]
fn wake_entry_cleared_on_drop() {
  let (driver, wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  wake.wake().expect("first wake");
  assert_eq!(driver.take_wake_cnt(), 1);

  drop(driver);
  // The registry entry is gone, so a late wake must not resurrect it.
  wake.wake().expect("late wake");

  let (driver, wake) = MockDriver::new(&DriverCfg::new()).expect("second driver");
  assert_eq!(driver.take_wake_record(), (0, None));
  wake.wake().expect("second wake");
  assert_eq!(driver.take_wake_cnt(), 1);
}

#[test]
fn driver_cfg_batch_submit() {
  let cfg = DriverCfg::new().with_submit_all(false).with_sq_cap(2);
  let (driver, _wake) = MockDriver::new(&cfg).expect("new driver");
  let (first, _second) = driver.tcp_pair().expect("tcp pair");

  let fut_a = driver.tcp_send(&first, b"a".to_vec());
  let fut_b = driver.tcp_send(&first, b"bb".to_vec());
  let fut_c = driver.tcp_send(&first, b"ccc".to_vec());

  assert_eq!(driver.flush_submit().expect("first flush"), 2);
  assert_eq!(driver.flush_submit().expect("second flush"), 1);
  assert_eq!(driver.flush_submit().expect("empty flush"), 0);
  assert_eq!(driver.now_ns(), 0);

  assert_eq!(driver.tick(), 3);
  let mut fut_a = pin!(fut_a);
  let mut fut_b = pin!(fut_b);
  let mut fut_c = pin!(fut_c);
  assert_eq!(ready_len(poll_once(fut_a.as_mut())), 1);
  assert_eq!(ready_len(poll_once(fut_b.as_mut())), 2);
  assert_eq!(ready_len(poll_once(fut_c.as_mut())), 3);

  let fut = driver.tcp_send(&first, b"dddd".to_vec());
  assert_eq!(
    driver
      .submit_wait(Some(Duration::from_millis(1)))
      .expect("submit"),
    1
  );
  assert_eq!(driver.now_ns(), 2 * NS_PER_MS);
  let mut fut = pin!(fut);
  assert_eq!(ready_len(poll_once(fut.as_mut())), 4);

  driver.reclaim_idle();
  assert_eq!(driver.live_slot_cnt(), 0);
  assert_eq!(
    driver.reclaim_idle_cnt(),
    usize::try_from(driver.chaos_stat().reclaim_page_cnt).expect("counter fits")
  );
}

#[test]
fn driver_rejects_invalid_cfg() {
  let bad_li = [
    DriverCfg::new().with_sq_cap(0),
    DriverCfg::new().with_cq_mult(0),
  ];
  for cfg in bad_li {
    let res_li = [
      MockDriver::new(&cfg).map(|_| ()),
      MockDriver::with_chaos(&cfg, ChaosCfg::default()).map(|_| ()),
      MockDriver::with_cap(&cfg, Cap::new(ReactorKind::Mock)).map(|_| ()),
    ];
    for res in res_li {
      let err = res.expect_err("invalid geometry must be rejected");
      assert_eq!(err.kind(), HioTraitErrorKind::InvalidInput);
    }
  }
  // The rejected builds leave no thread-local state behind: a valid build still
  // succeeds and reports a clean fabric.
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("valid driver after rejection");
  assert_eq!(driver.live_ep_cnt(), 0);
}

#[test]
fn clock_advance_and_tick() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  assert_eq!(driver.now_ns(), 0);
  driver.advance_clock(Duration::from_millis(7));
  assert_eq!(driver.now_ns(), 7 * NS_PER_MS);

  let mut clock = MockClock::new();
  assert_eq!(clock.now_ns(), 0);
  assert_eq!(clock.tick_cnt(), 0);
  clock.advance(Duration::from_millis(2));
  assert_eq!(clock.now_ns(), 2 * NS_PER_MS);
  clock.advance_ns(500);
  assert_eq!(clock.now_ns(), 2 * NS_PER_MS + 500);
  clock.step_tick(1_000);
  assert_eq!(clock.tick_cnt(), 1);
  assert_eq!(clock.now_ns(), 2 * NS_PER_MS + 1_500);

  let before = driver.now_ns();
  driver.submit_wait(None).expect("submit wait");
  assert_eq!(driver.now_ns(), before + NS_PER_MS);
}

#[test]
fn clock_trait_reports_driver_time() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  assert_eq!(Clock::now_ns(&driver), driver.now_ns());
  driver.advance_clock(Duration::from_millis(3));
  assert_eq!(Clock::now_ns(&driver), 3 * NS_PER_MS);
  assert_eq!(Clock::now_ns(&MockClock::new()), 0);
}

#[test]
fn set_cap_drives_the_file_and_signal_gates() {
  // A capability value without any optional bit must close both real gates.
  let (driver, _wake) =
    MockDriver::with_cap(&DriverCfg::new(), Cap::new(ReactorKind::Mock)).expect("mock driver");
  let path = Path::new("/gated.bin");
  let opt = OpenOpt::new()
    .with_read(true)
    .with_write(true)
    .with_create(true)
    .with_direct(true);
  let err = block_on(&driver, driver.file_open(path.into_path_view(), opt))
    .expect_err("direct open refused while the fs gate is closed");
  assert_eq!(err.kind(), ErrorKind::Unsupported);
  let err = driver
    .signal_open(SignalSet::INTERRUPT)
    .err()
    .expect("signal watch refused while the signal gate is closed");
  assert_eq!(err.kind(), ErrorKind::Unsupported);

  // Replacing the capability must reopen the same gates, not just echo a field.
  driver.set_cap(<MockDriver as IoDriver>::CAP);
  block_on(&driver, driver.file_open(path.into_path_view(), opt))
    .expect("direct open accepted once the fs gate is reopened");
  drop(
    driver
      .signal_open(SignalSet::INTERRUPT)
      .expect("signal watch accepted once the signal gate is reopened"),
  );
  assert_eq!(driver.cap(), <MockDriver as IoDriver>::CAP);
}
