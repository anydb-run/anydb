#![cfg(target_os = "macos")]
#![expect(
  clippy::disallowed_types,
  reason = "integration tests share process-wide fixtures across threads with a lock and counters"
)]

//! Integration tests of the macOS backend.
//!
//! The suite pins the observable contracts of the platform layer: the probe
//! reports the cores the kernel reports, pinning is visible only on the thread
//! that pinned, the commpage clock is monotonic, one loop owns exactly one
//! descriptor, and a wake raised anywhere reaches a parked loop without loss.

#![expect(
  clippy::disallowed_methods,
  reason = "the test crosses a real thread boundary to exercise the cross-core wake and process path"
)]
use std::{
  ffi::CString,
  io,
  mem::size_of,
  ptr,
  rc::Rc,
  sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  },
  thread,
  time::{Duration, Instant},
};
#[cfg(feature = "net")]
use std::{
  pin::pin,
  task::{Context, Poll, Waker},
};

use hio_mac::{
  MacClock, MacDriver, MacPlatform, MacTopo, mono_now_ns, probe_page_byte, profile_env,
};
#[cfg(feature = "net")]
use hio_slab::READY_PER_SEG;
use hio_trait::{
  AuxDrain, Clock, CoreKind, DriverCfg, IoDriver, IoError, Placement, Platform, ProfilePreset,
  RemoteWake, Topology,
};
#[cfg(feature = "net")]
use hio_trait::{Domain, NetDriver, SockCfg, SockType};
use libc::{EBADF, F_GETFD, FD_CLOEXEC, fcntl, sysctlbyname};

mod support;
use support::{open_fd_cnt, process_guard};

/// Wall-clock bound of one asynchronous test step.
const TEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Time the loop is given to park before a wake burst starts.
const ARM_WAIT: Duration = Duration::from_millis(50);

/// Wake-ups one producer thread raises in the zero-loss test.
const WAKE_BURST_CNT: usize = 1_000;

/// Finite timeout used by the timeout edge test.
const SHORT_WAIT: Duration = Duration::from_millis(15);

/// Lower bound a finite timeout has to sleep.
const SHORT_WAIT_MIN: Duration = Duration::from_millis(10);

/// Upper bound a finite timeout may take.
const SHORT_WAIT_MAX: Duration = Duration::from_millis(500);

/// Sleep used by the clock advance test.
const CLOCK_SLEEP: Duration = Duration::from_millis(5);

/// Time the clock has to count across [`CLOCK_SLEEP`], with scheduling slack.
const CLOCK_SLEEP_MIN_NS: u64 = 4_000_000;

/// QoS class of interactive work, from `sys/qos.h`.
#[cfg(target_arch = "aarch64")]
const QOS_CLASS_USER_INTERACTIVE: u32 = 0x21;

/// QoS class of background work, from `sys/qos.h`.
#[cfg(target_arch = "aarch64")]
const QOS_CLASS_BACKGROUND: u32 = 0x09;

#[cfg(target_arch = "aarch64")]
unsafe extern "C" {
  /// Sets the QoS class of the calling thread.
  ///
  /// Declared here because the stable `libc` surface does not export the
  /// `sys/qos.h` entry points of libpthread.
  fn pthread_set_qos_class_self_np(class: u32, priority: i32) -> i32;
}

/// Reads a 32-bit integer sysctl by name.
fn sysctl_u32(name: &str) -> Option<u32> {
  let cname = CString::new(name).ok()?;
  let mut value: u32 = 0;
  let mut size = size_of::<u32>();
  // SAFETY: `cname` is a NUL-terminated name, `value` and `size` describe one
  // writable 32-bit slot, and no new value is written.
  let res = unsafe {
    sysctlbyname(
      cname.as_ptr(),
      (&raw mut value).cast(),
      &raw mut size,
      ptr::null_mut(),
      0,
    )
  };
  (res == 0 && size == size_of::<u32>()).then_some(value)
}

/// Auxiliary pool stand-in that drains an atomic pending counter.
struct TestAux {
  /// Items waiting to be drained.
  pending: Arc<AtomicUsize>,
}

impl TestAux {
  /// Creates an idle stand-in sharing `pending` with the test thread.
  fn new(pending: Arc<AtomicUsize>) -> Self {
    Self { pending }
  }
}

impl AuxDrain for TestAux {
  fn drain(&self) -> usize {
    self.pending.swap(0, Ordering::AcqRel)
  }
}

#[test]
fn topo_probe_perf_and_eff_core() {
  let _guard = process_guard();
  let topo = MacPlatform::probe_topo().expect("probe the macOS topology");
  let allowed_li = topo.allowed_cpu_li();
  let logical_cnt = sysctl_u32("hw.logicalcpu").expect("hw.logicalcpu") as usize;
  assert_eq!(
    allowed_li.len(),
    logical_cnt,
    "every logical cpu must be reported as allowed"
  );

  let perf_cnt = allowed_li
    .iter()
    .filter(|cpu| cpu.kind == CoreKind::Perf)
    .count();
  let eff_cnt = allowed_li
    .iter()
    .filter(|cpu| cpu.kind == CoreKind::Eff)
    .count();
  assert_eq!(
    perf_cnt + eff_cnt,
    logical_cnt,
    "every logical cpu must belong to one core class"
  );

  // A machine with two performance levels splits its cores between them.
  if sysctl_u32("hw.nperflevels").unwrap_or(1) >= 2 {
    let perf_level_cnt = sysctl_u32("hw.perflevel0.logicalcpu").expect("hw.perflevel0.logicalcpu");
    let eff_level_cnt = sysctl_u32("hw.perflevel1.logicalcpu").expect("hw.perflevel1.logicalcpu");
    assert_eq!(
      perf_cnt, perf_level_cnt as usize,
      "perflevel0 holds the performance cores"
    );
    assert_eq!(
      eff_cnt, eff_level_cnt as usize,
      "perflevel1 holds the efficiency cores"
    );
  }

  // The default placement spends every performance core before an efficiency
  // core, so a worker thread never lands on a small core while a big one is
  // still free.
  let order_li = topo.select_core_li(logical_cnt, Placement::PerfCoreFirst);
  assert!(
    !order_li.is_empty(),
    "a non-empty machine must select a core"
  );
  let mut eff_seen = false;
  for cpu in &order_li {
    match cpu.kind {
      CoreKind::Perf => assert!(!eff_seen, "a performance core follows an efficiency core"),
      CoreKind::Eff => eff_seen = true,
    }
  }
}

#[test]
fn topo_pin_and_verify() {
  let _guard = process_guard();
  let topo = MacTopo::probe().expect("probe the macOS topology");
  let allowed_li = topo.allowed_cpu_li().to_vec();
  let perf = allowed_li
    .iter()
    .find(|cpu| cpu.kind == CoreKind::Perf)
    .copied()
    .expect("a performance core");
  let eff = allowed_li
    .iter()
    .find(|cpu| cpu.kind == CoreKind::Eff)
    .copied();
  let mut target_li = vec![perf];
  target_li.extend(eff);

  for target in &target_li {
    let target = *target;
    let id_li = allowed_li.clone();
    thread::spawn(move || {
      assert!(
        !MacTopo::pin_verify(target.id),
        "a fresh thread must not verify as pinned"
      );
      let err = MacTopo::pin_current(&target).expect_err("macOS lacks hard CPU pinning");
      assert_eq!(err.kind(), io::ErrorKind::Unsupported);
      assert!(
        !MacTopo::pin_verify(target.id),
        "unsupported pin_current must never report pin_verify == true"
      );
      if let Some(other) = id_li.iter().map(|cpu| cpu.id).find(|&id| id != target.id) {
        assert!(!MacTopo::pin_verify(other));
      }
      for class in [QOS_CLASS_BACKGROUND, QOS_CLASS_USER_INTERACTIVE] {
        // SAFETY: the call only changes the scheduling class of the calling
        // thread and takes no pointer argument.
        let res = unsafe { pthread_set_qos_class_self_np(class, 0) };
        assert_eq!(res, 0, "set the qos class of the calling thread");
        assert!(
          !MacTopo::pin_verify(target.id),
          "QoS hints must never spoof CPU pin verification"
        );
      }
    })
    .join()
    .expect("pin verification thread");
  }
}

/// The profile inputs must report what the probes observed.
#[test]
fn profile_env_reports_the_probed_host() {
  let env = profile_env(ProfilePreset::Balanced);
  assert_eq!(env.page_byte, probe_page_byte());
  assert_eq!(env.preset, ProfilePreset::Balanced);
}

#[test]
fn commpage_clock_monotonic() {
  let _guard = process_guard();
  assert!(mono_now_ns() > 0, "the commpage clock must tick");
  // The qualified `Default` call keeps the type annotation in place without
  // naming a unit struct through `MacClock::default`.
  let clock: MacClock = Default::default();
  let mut prev = clock.now_ns();
  for _ in 0..100_000 {
    let now = clock.now_ns();
    assert!(now >= prev, "the clock must never go backwards");
    prev = now;
  }
  let before = clock.now_ns();
  thread::sleep(CLOCK_SLEEP);
  let after = clock.now_ns();
  assert!(after > before, "the clock must advance across a sleep");
  assert!(
    after - before >= CLOCK_SLEEP_MIN_NS,
    "the clock must count the elapsed sleep"
  );
}

#[test]
fn kqueue_zero_extra_fd_and_cloexec() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  let cfg = DriverCfg::new();
  let (driver, wake) = MacPlatform::new_driver(&cfg).expect("create the macOS driver");
  let kq_fd = driver.kq_fd();
  let added_cnt = open_fd_cnt().saturating_sub(before_cnt);
  assert!(
    added_cnt <= 1,
    "a driver and its wake handle must add at most the kqueue descriptor, added {added_cnt}"
  );
  assert!(added_cnt >= 1, "the kqueue descriptor must stay open");

  // SAFETY: `kq_fd` stays open while the driver and the wake handle are alive,
  // and `F_GETFD` only reads the descriptor flags.
  let flag = unsafe { fcntl(kq_fd, F_GETFD) };
  assert!(flag >= 0, "the kqueue descriptor must be queryable");
  assert_ne!(
    flag & FD_CLOEXEC,
    0,
    "the kqueue descriptor must be close-on-exec"
  );

  drop(driver);
  drop(wake);
  // SAFETY: probes a descriptor both owners just released; a failure is the
  // expected outcome and nothing is written.
  let closed = unsafe { fcntl(kq_fd, F_GETFD) };
  let err = IoError::from(io::Error::last_os_error());
  assert_eq!(
    closed, -1,
    "dropping the driver and the wake must close the kqueue"
  );
  assert_eq!(
    err.raw_os_error(),
    Some(EBADF),
    "the released kqueue must report EBADF"
  );
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}

#[test]
fn wake_high_freq_zero_loss() {
  let _guard = process_guard();
  let (driver, wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");

  // A parked loop reaps the wake as a kernel event. A single wake can fire
  // before the loop enters the wait under scheduler preemption, so the helper
  // keeps raising it until the loop reports the event.
  let armed = Arc::new(AtomicBool::new(false));
  let arm_armed = Arc::clone(&armed);
  let arm_wake = wake.clone();
  let helper = thread::spawn(move || {
    let deadline = Instant::now() + TEST_TIMEOUT;
    while !arm_armed.load(Ordering::Acquire) && Instant::now() < deadline {
      thread::sleep(ARM_WAIT);
      arm_wake.wake().expect("wake the parked loop");
    }
  });
  let deadline = Instant::now() + TEST_TIMEOUT;
  while driver.wake_event_cnt() < 1 {
    let remain = deadline.saturating_duration_since(Instant::now());
    assert!(!remain.is_zero(), "the loop did not reap the arming wake");
    driver
      .submit_wait(Some(remain))
      .expect("wait for the arming wake");
  }
  armed.store(true, Ordering::Release);
  helper.join().expect("arming wake");
  assert!(
    driver.wake_event_cnt() >= 1,
    "a parked loop must reap at least one wake event"
  );

  // Every wake either reaches the parked loop or is folded into the flag the
  // loop re-reads before it sleeps again, so no store of the burst is lost. The
  // wait is bounded by the remaining budget, which turns a lost wake into a
  // failed assertion instead of a hung test.
  let target = Arc::new(AtomicUsize::new(0));
  let producer_target = Arc::clone(&target);
  let producer_wake = wake.clone();
  let producer = thread::spawn(move || {
    for cnt in 1..=WAKE_BURST_CNT {
      producer_target.store(cnt, Ordering::Release);
      producer_wake.wake().expect("wake the loop");
    }
  });
  let deadline = Instant::now() + TEST_TIMEOUT;
  while target.load(Ordering::Acquire) < WAKE_BURST_CNT {
    let remain = deadline.saturating_duration_since(Instant::now());
    assert!(!remain.is_zero(), "the loop did not observe the full burst");
    driver.submit_wait(Some(remain)).expect("drive the loop");
  }
  producer.join().expect("wake producer");
  assert_eq!(target.load(Ordering::Acquire), WAKE_BURST_CNT);
  drop(driver);
  wake
    .wake()
    .expect("a wake after the loop is gone must be a no-op");
}

#[test]
fn submit_wait_timeout_edge() {
  let _guard = process_guard();
  let (driver, wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");

  // A zero timeout ends the turn instead of sleeping.
  let started = Instant::now();
  let done = driver
    .submit_wait(Some(Duration::ZERO))
    .expect("zero timeout");
  assert_eq!(done, 0, "an idle loop harvests nothing");
  assert!(
    started.elapsed() < SHORT_WAIT_MAX,
    "a zero timeout must not block"
  );

  // A short timeout bounds the sleep and the loop wakes on its own.
  let started = Instant::now();
  let done = driver.submit_wait(Some(SHORT_WAIT)).expect("short timeout");
  let elapsed = started.elapsed();
  assert_eq!(done, 0, "an idle loop harvests nothing");
  assert!(
    elapsed >= SHORT_WAIT_MIN,
    "a finite timeout must sleep, took {elapsed:?}"
  );
  assert!(
    elapsed <= SHORT_WAIT_MAX,
    "a finite timeout must return on time, took {elapsed:?}"
  );

  // A timeout beyond the seconds field of the kernel is clamped rather than
  // rejected. The producer keeps waking the loop so that a wake folded into the
  // flag by an early turn cannot leave the call waiting for the clamp.
  let stop = Arc::new(AtomicBool::new(false));
  let producer_stop = Arc::clone(&stop);
  let producer_wake = wake.clone();
  let producer = thread::spawn(move || {
    let deadline = Instant::now() + TEST_TIMEOUT;
    while !producer_stop.load(Ordering::Acquire) && Instant::now() < deadline {
      thread::sleep(ARM_WAIT);
      producer_wake.wake().expect("wake the waiting loop");
    }
  });
  driver
    .submit_wait(Some(Duration::MAX))
    .expect("a long timeout must be clamped, not rejected");
  stop.store(true, Ordering::Release);
  producer.join().expect("wake producer");
}

#[test]
fn aux_drain_hook_lifecycle() {
  let _guard = process_guard();
  let (driver, wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  let pending = Arc::new(AtomicUsize::new(0));
  let aux: Rc<dyn AuxDrain> = Rc::new(TestAux::new(Arc::clone(&pending)));
  driver.register_aux_drain(Rc::downgrade(&aux));

  // A pending item ends the turn without any wake-up. The timeout only bounds
  // the failure mode: pending work must return long before it expires.
  pending.store(1, Ordering::Release);
  let started = Instant::now();
  let done = driver
    .submit_wait(Some(TEST_TIMEOUT))
    .expect("drain the auxiliary work");
  assert!(done >= 1, "the drained item must be counted");
  assert!(
    started.elapsed() < SHORT_WAIT_MAX,
    "pending work must not sleep"
  );
  assert_eq!(
    pending.load(Ordering::Acquire),
    0,
    "the hook must empty its queue"
  );

  // An item pushed from another thread rides its own wake-up.
  let producer_pending = Arc::clone(&pending);
  let producer_wake = wake.clone();
  let producer = thread::spawn(move || {
    thread::sleep(SHORT_WAIT);
    producer_pending.store(2, Ordering::Release);
    producer_wake.wake().expect("wake the parked loop");
  });
  // The timeout bounds the failure mode; the remote wake has to end the wait.
  let done = driver
    .submit_wait(Some(TEST_TIMEOUT))
    .expect("wait for the remote item");
  producer.join().expect("aux producer");
  assert!(
    done >= 2,
    "the remote items must be counted in the same turn"
  );
  assert_eq!(
    pending.load(Ordering::Acquire),
    0,
    "the hook must empty its queue"
  );

  // A dropped owner leaves only a dead hook, which the idle pass prunes.
  drop(aux);
  driver.reclaim_idle();
  assert_eq!(
    driver
      .submit_wait(Some(Duration::ZERO))
      .expect("turn after the prune"),
    0,
    "a pruned hook must not contribute work"
  );
}

#[cfg(feature = "net")]
#[test]
fn ready_table_idle_and_reclaim() {
  let _guard = process_guard();
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  assert_eq!(driver.ready_live_cnt(), 0, "a fresh table owns no slot");
  assert_eq!(driver.ready_seg_cnt(), 0, "a fresh table keeps no segment");
  driver.reclaim_idle();
  assert_eq!(driver.ready_live_cnt(), 0, "an idle table owns no slot");
  assert_eq!(
    driver.ready_seg_cnt(),
    0,
    "an idle table must not open a segment"
  );
}

#[cfg(feature = "net")]
type Sock = <MacDriver as NetDriver>::Sock;

/// Socket handles adopted by one test, in adoption order.
#[cfg(feature = "net")]
fn adopt_batch(driver: &MacDriver, cnt: usize) -> Vec<Sock> {
  (0..cnt)
    .map(|_| {
      let unbound = driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open a stream socket");
      driver.sock_adopt(unbound).expect("adopt the socket")
    })
    .collect()
}

/// Sockets of the segment-boundary test: two full segments plus a partial one.
#[cfg(feature = "net")]
const SEG_TEST_SOCK_CNT: usize = READY_PER_SEG * 2 + 2;

#[cfg(feature = "net")]
#[test]
fn ready_table_crosses_segments_without_slot_collision() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  let (driver, wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");

  let sock_li = adopt_batch(&driver, SEG_TEST_SOCK_CNT);
  assert_eq!(
    driver.ready_live_cnt(),
    SEG_TEST_SOCK_CNT,
    "every adopted socket must own its own slot"
  );
  assert_eq!(
    driver.ready_seg_cnt(),
    SEG_TEST_SOCK_CNT.div_ceil(READY_PER_SEG),
    "the slots must spread over whole segments"
  );
  driver
    .submit_wait(Some(Duration::ZERO))
    .expect("register the batch");
  assert_eq!(
    driver.pending_change_cnt(),
    0,
    "the whole batch must reach the kernel"
  );
  // The batch grew the scratch buffer past the idle bound, which is one reason
  // to reclaim; release that memory so only the segment state is measured.
  driver.reclaim_idle();
  assert!(
    !driver.has_dirty_reclaim(),
    "several segments full of live slots are the steady state"
  );

  // A colliding handout would leave some keys unmatched, so those closes would
  // not release their slot and the live count would stay above zero.
  drop(sock_li);
  assert_eq!(driver.ready_live_cnt(), 0, "every slot must be released");
  assert!(
    driver.has_dirty_reclaim(),
    "the freed segments must ask for one reclaim pass"
  );
  driver.reclaim_idle();
  assert_eq!(
    driver.ready_seg_cnt(),
    0,
    "the idle pass frees the segments"
  );

  // The reclaimed table must serve another full batch from scratch.
  let sock_li = adopt_batch(&driver, SEG_TEST_SOCK_CNT);
  assert_eq!(
    driver.ready_live_cnt(),
    SEG_TEST_SOCK_CNT,
    "a reclaimed table must hand out fresh slots"
  );
  assert_eq!(
    driver.ready_seg_cnt(),
    SEG_TEST_SOCK_CNT.div_ceil(READY_PER_SEG),
    "the fresh batch opens the same number of segments"
  );
  drop(sock_li);
  driver.reclaim_idle();
  assert_eq!(driver.ready_live_cnt(), 0, "the second batch must release");

  drop(driver);
  drop(wake);
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}

#[cfg(feature = "net")]
#[test]
fn early_close_defers_purge_to_the_next_submission() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  // A one-slot submission queue consumes one change per turn, so the filters
  // staged by two adoptions reach the kernel in separate turns.
  let cfg = DriverCfg::new().with_sq_cap(1).with_submit_all(false);
  let (driver, wake) = MacDriver::new(&cfg).expect("create the macOS driver");

  let first = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the first socket"),
    )
    .expect("adopt the first socket");
  let sock = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the second socket"),
    )
    .expect("adopt the second socket");
  assert_eq!(
    driver.pending_change_cnt(),
    2,
    "each adoption stages its read filter"
  );
  assert_eq!(
    driver.flush_submit().expect("submit the first filter"),
    1,
    "a one-slot queue consumes a single change"
  );
  assert_eq!(
    driver.pending_change_cnt(),
    1,
    "the second filter stays staged"
  );

  // Only the first socket is registered, so closing the second only marks its
  // staged read filter; the next submission removes it before anything reaches
  // the kernel.
  drop(sock);
  assert_eq!(
    driver.pending_change_cnt(),
    1,
    "a release defers its purge to the next submission"
  );
  assert_eq!(driver.ready_live_cnt(), 1, "only the first slot stays live");

  // The closed descriptor number is reused at once; the compaction of the next
  // submission must drop the stale change so it can never address the fresh
  // socket with the old key.
  let reused = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the reused socket"),
    )
    .expect("adopt the reused socket");
  assert_eq!(
    driver.pending_change_cnt(),
    2,
    "the stale and the fresh filter are both staged"
  );
  assert_eq!(
    driver.flush_submit().expect("submit the fresh filter"),
    1,
    "compaction drops the stale change and the fresh filter is submitted"
  );
  assert_eq!(
    driver.pending_change_cnt(),
    0,
    "the fresh filter is registered"
  );
  assert_eq!(driver.ready_live_cnt(), 2, "both sockets own live slots");
  drop(reused);
  drop(first);
  assert_eq!(driver.ready_live_cnt(), 0, "every slot must be released");
  driver.reclaim_idle();

  drop(driver);
  drop(wake);
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}

#[cfg(feature = "net")]
#[test]
fn has_dirty_reclaim_boundary() {
  let _guard = process_guard();
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  // A fresh loop keeps no slot and no oversized scratch, so it needs no timer.
  assert_eq!(driver.ready_live_cnt(), 0, "a fresh table owns no slot");
  assert_eq!(driver.ready_seg_cnt(), 0, "a fresh table keeps no segment");
  assert!(
    !driver.has_dirty_reclaim(),
    "a fresh loop must not ask for reclaim"
  );

  // One adopted socket keeps a single segment holding one live slot: the steady
  // state of an active loop, which must not be woken at the idle rate.
  let unbound = driver
    .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
    .expect("open a stream socket");
  let sock = driver.sock_adopt(unbound).expect("adopt the socket");
  assert_eq!(
    driver.ready_live_cnt(),
    1,
    "the adopted socket owns one slot"
  );
  assert_eq!(driver.ready_seg_cnt(), 1, "one slot opens one segment");
  assert!(
    !driver.has_dirty_reclaim(),
    "a live single segment is the steady state"
  );

  // Closing the handle frees the slot but keeps the segment, which is exactly
  // the reclaimable state the idle pass exists for.
  let mut close = pin!(driver.sock_close(sock));
  let mut cx = Context::from_waker(Waker::noop());
  assert!(
    matches!(close.as_mut().poll(&mut cx), Poll::Ready(Ok(()))),
    "closing is immediate on Darwin"
  );
  assert_eq!(driver.ready_live_cnt(), 0, "the closed slot must be free");
  assert!(
    driver.has_dirty_reclaim(),
    "a free slot in a kept segment must ask for reclaim"
  );

  driver.reclaim_idle();
  assert_eq!(driver.ready_seg_cnt(), 0, "the idle pass frees the segment");
  assert!(
    !driver.has_dirty_reclaim(),
    "a reclaimed loop must stop asking for reclaim"
  );

  // A live buffer pool registers a reclaim hook, which is another reclaimable
  // state even without a socket.
  let pool = driver.buf_pool_new(16, 1024).expect("create a buffer pool");
  assert!(
    driver.has_dirty_reclaim(),
    "a live buffer pool must ask for reclaim"
  );
  drop(pool);
  driver.reclaim_idle();
  assert!(
    !driver.has_dirty_reclaim(),
    "a pruned hook must stop asking for reclaim"
  );
}

#[test]
fn driver_reports_requested_tick_and_geometry() {
  let _guard = process_guard();
  let cfg = DriverCfg::new().with_sq_cap(128).with_cq_mult(4);
  let (driver, _wake) = MacDriver::new_with_tick(&cfg, 250_000).expect("create the macOS driver");
  assert_eq!(
    driver.cfg(),
    cfg,
    "the loop must report the geometry it was built with"
  );
  assert_eq!(
    driver.timer_tick_ns(),
    250_000,
    "the profile tick reaches the wait floor"
  );
}

#[test]
fn zero_tick_keeps_the_exact_wait() {
  let _guard = process_guard();
  let (driver, _wake) =
    MacDriver::new_with_tick(&DriverCfg::new(), 0).expect("create the macOS driver");
  assert_eq!(driver.timer_tick_ns(), 0, "no profile means no wait floor");
}
